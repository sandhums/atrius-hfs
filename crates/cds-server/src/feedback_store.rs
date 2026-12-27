//! Persist CDS Hooks feedback (accepted / overridden cards) as FHIR **`GuidanceResponse`**
//! resources on the clinical FHIR server.
//!
//! Each feedback entry is PUT to `{CDS_FEEDBACK_FHIR_BASE_URL}/GuidanceResponse/{id}`.
//! The id is a UUID v5 of tenant, service, hook instance, and card, so a retry of the
//! same card on the same hook instance replaces that resource. Persist failure is
//! returned to the caller (HTTP 502). Success stays 204.

use std::sync::Arc;

use helios_cds_hooks::{CdsHooksError, Feedback, FeedbackOutcome};
use serde::Deserialize;
use serde_json::{Value, json};
use tracing::{debug, error};
use uuid::Uuid;

use crate::canonicals::{
    ATRIUS_IN_GUIDANCERESPONSE_PROFILE, CDS_ACCEPTED_SUGGESTION_EXTENSION,
    CDS_FEEDBACK_CLINICIAN_EXTENSION, CDS_FEEDBACK_OUTCOME_EXTENSION,
    CDS_HOOKS_CARD_IDENTIFIER_SYSTEM, CDS_OVERRIDE_REASON_SYSTEM,
};
use crate::fhir_write_auth::{FhirWriteAuth, authorize_request};
use crate::invocation_ledger::{InvocationLedger, LedgerEntry};

/// RFC 4122 OID namespace used to mint the card-identifier UUID v5 namespace.
const OID_NAMESPACE: Uuid = Uuid::from_bytes([
    0x6b, 0xa7, 0xb8, 0x12, 0x9d, 0xad, 0x11, 0xd1, 0x80, 0xb4, 0x00, 0xc0, 0x4f, 0xd4, 0x30, 0xc8,
]);

/// `oids.ini` `atrius-in-cds-hooks-card-ns`.
const CARD_IDENTIFIER_OID: &str = "1.3.6.1.4.1.66219.1.31.15";

const HOOK_INSTANCE_SYSTEM: &str = "urn:ietf:rfc:3986";

const OVERRIDE_REASON_CODES: &[&str] = &[
    "patient-preference",
    "clinical-judgment",
    "will-address-later",
    "inaccurate-data",
];

/// Launch context the BFF stamps onto feedback. The UI body does not carry these fields.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct AtriusFeedbackContext {
    #[serde(rename = "patientId")]
    pub patient_id: String,
    #[serde(rename = "practitionerId")]
    pub practitioner_id: String,
    #[serde(rename = "hookInstance")]
    pub hook_instance: String,
    #[serde(rename = "tenantId")]
    pub tenant_id: String,
    #[serde(default, rename = "encounterId")]
    pub encounter_id: Option<String>,
}

/// cds-server feedback body: CDS Hooks `feedback` plus BFF-stamped `atriusContext`.
#[derive(Debug, Clone, Deserialize)]
pub struct AtriusFeedbackRequest {
    pub feedback: Vec<Feedback>,
    #[serde(default, rename = "atriusContext")]
    pub atrius_context: Option<AtriusFeedbackContext>,
}

/// Writes feedback GuidanceResponses to a clinical FHIR base.
#[derive(Clone)]
pub struct FeedbackStore {
    http: reqwest::Client,
    fhir_base_url: String,
    auth: Arc<dyn FhirWriteAuth>,
    tenant_id: String,
    ledger: Arc<InvocationLedger>,
}

impl std::fmt::Debug for FeedbackStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FeedbackStore")
            .field("fhir_base_url", &self.fhir_base_url)
            .field("auth_mode", &self.auth.mode())
            .field("tenant_id", &self.tenant_id)
            .finish_non_exhaustive()
    }
}

impl FeedbackStore {
    pub fn new(
        http: reqwest::Client,
        fhir_base_url: impl Into<String>,
        auth: Arc<dyn FhirWriteAuth>,
        tenant_id: String,
        ledger: Arc<InvocationLedger>,
    ) -> Self {
        Self {
            http,
            fhir_base_url: fhir_base_url.into(),
            auth,
            tenant_id,
            ledger,
        }
    }

    pub fn auth_mode(&self) -> &'static str {
        self.auth.mode()
    }

    /// Persist every feedback entry. Every entry is checked against the ledger
    /// before the first write, so a request with one bad entry writes nothing.
    /// The first HFS failure stops the remaining writes.
    pub async fn record(
        &self,
        service_id: &str,
        request: &AtriusFeedbackRequest,
    ) -> Result<(), CdsHooksError> {
        let ctx = validated_context(request, &self.tenant_id)?;
        let mut writes = Vec::with_capacity(request.feedback.len());
        for feedback in &request.feedback {
            let entry = lookup_ledger_entry(&self.ledger, service_id, feedback, ctx)?;
            let id = guidance_response_id(
                &entry.tenant,
                service_id,
                &entry.hook_instance,
                &feedback.card,
            );
            let resource = guidance_response_for_feedback(&id, feedback, &entry)?;
            writes.push((feedback.card.as_str(), id, resource));
        }
        for (card, id, resource) in writes {
            self.put_guidance_response(service_id, card, &id, resource)
                .await?;
        }
        Ok(())
    }

    async fn put_guidance_response(
        &self,
        service_id: &str,
        card: &str,
        id: &str,
        resource: Value,
    ) -> Result<(), CdsHooksError> {
        let url = format!(
            "{}/GuidanceResponse/{id}",
            self.fhir_base_url.trim_end_matches('/')
        );
        let req = self
            .http
            .put(&url)
            .header("Content-Type", "application/fhir+json")
            .json(&resource);
        let req = authorize_request(self.auth.as_ref(), req)
            .await
            .map_err(|e| {
                error!(
                    service_id,
                    card, "cds feedback auth failed before GuidanceResponse write"
                );
                CdsHooksError::BadGateway(format!("feedback write auth failed: {e}"))
            })?;
        match req.send().await {
            Ok(resp) if resp.status().is_success() => {
                debug!(
                    service_id,
                    card, "cds feedback persisted as GuidanceResponse"
                );
                Ok(())
            }
            Ok(resp) => {
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                let diagnostics = operation_outcome_diagnostics(&body);
                error!(
                    service_id,
                    card,
                    %status,
                    diagnostics = %diagnostics,
                    "cds feedback GuidanceResponse write rejected"
                );
                Err(CdsHooksError::BadGateway(format!(
                    "GuidanceResponse write HTTP {status}"
                )))
            }
            Err(e) => {
                error!(
                    service_id,
                    card,
                    error = %e,
                    "cds feedback GuidanceResponse write failed"
                );
                Err(CdsHooksError::BadGateway(format!(
                    "GuidanceResponse write failed: {e}"
                )))
            }
        }
    }
}

/// UUID v5 namespace for GuidanceResponse ids: v5(OID namespace, card NamingSystem OID).
pub fn feedback_id_namespace() -> Uuid {
    Uuid::new_v5(&OID_NAMESPACE, CARD_IDENTIFIER_OID.as_bytes())
}

/// Deterministic GuidanceResponse id for one card on one hook instance.
pub fn guidance_response_id(
    tenant: &str,
    service_id: &str,
    hook_instance: &str,
    card: &str,
) -> String {
    let name = format!("{tenant}|{service_id}|{hook_instance}|{card}");
    Uuid::new_v5(&feedback_id_namespace(), name.as_bytes()).to_string()
}

fn validated_context<'a>(
    request: &'a AtriusFeedbackRequest,
    configured_tenant: &str,
) -> Result<&'a AtriusFeedbackContext, CdsHooksError> {
    let Some(ctx) = request.atrius_context.as_ref() else {
        return Err(CdsHooksError::InvalidContext(
            "atriusContext is required".into(),
        ));
    };
    for (field, value) in [
        ("patientId", ctx.patient_id.as_str()),
        ("practitionerId", ctx.practitioner_id.as_str()),
        ("hookInstance", ctx.hook_instance.as_str()),
        ("tenantId", ctx.tenant_id.as_str()),
    ] {
        if value.trim().is_empty() {
            return Err(CdsHooksError::InvalidContext(format!(
                "atriusContext.{field} is required"
            )));
        }
    }
    if ctx.tenant_id.trim() != configured_tenant {
        return Err(CdsHooksError::InvalidContext(
            "atriusContext.tenantId does not match CDS_TENANT_ID".into(),
        ));
    }
    Ok(ctx)
}

fn lookup_ledger_entry(
    ledger: &InvocationLedger,
    service_id: &str,
    feedback: &Feedback,
    ctx: &AtriusFeedbackContext,
) -> Result<LedgerEntry, CdsHooksError> {
    let Some(entry) = ledger.get(&feedback.card) else {
        return Err(CdsHooksError::NotFound(
            "feedback card uuid is not in the invocation ledger".into(),
        ));
    };
    if entry.service_id != service_id {
        return Err(CdsHooksError::NotFound(
            "feedback card uuid was not issued by this service".into(),
        ));
    }
    let practitioner = format!("Practitioner/{}", ctx.practitioner_id.trim());
    if entry.tenant != ctx.tenant_id.trim()
        || entry.patient_id != ctx.patient_id.trim()
        || entry.hook_instance != ctx.hook_instance.trim()
        || entry.user_id != practitioner
    {
        return Err(CdsHooksError::Conflict(
            "feedback atriusContext does not match the invocation ledger".into(),
        ));
    }
    if let Some(ref accepted) = feedback.accepted_suggestions {
        for suggestion in accepted {
            if !entry.suggestions.contains_key(&suggestion.id) {
                return Err(CdsHooksError::InvalidContext(
                    "acceptedSuggestions id is not a suggestion uuid of this card".into(),
                ));
            }
        }
    }
    Ok(entry)
}

/// Build the FHIR R4 GuidanceResponse for one feedback entry.
fn guidance_response_for_feedback(
    id: &str,
    feedback: &Feedback,
    entry: &LedgerEntry,
) -> Result<Value, CdsHooksError> {
    let outcome_code = match feedback.outcome {
        FeedbackOutcome::Accepted => "accepted",
        FeedbackOutcome::Overridden => "overridden",
    };

    let mut extensions = vec![
        json!({
            "url": CDS_FEEDBACK_OUTCOME_EXTENSION,
            "valueCode": outcome_code
        }),
        json!({
            "url": CDS_FEEDBACK_CLINICIAN_EXTENSION,
            "valueReference": { "reference": entry.user_id.clone() }
        }),
    ];
    if feedback.outcome == FeedbackOutcome::Accepted
        && let Some(ref accepted) = feedback.accepted_suggestions
    {
        for suggestion in accepted {
            let action_id = entry
                .suggestions
                .get(&suggestion.id)
                .cloned()
                .unwrap_or_else(|| suggestion.id.clone());
            extensions.push(json!({
                "url": CDS_ACCEPTED_SUGGESTION_EXTENSION,
                "valueString": action_id
            }));
        }
    }

    let mut resource = json!({
        "resourceType": "GuidanceResponse",
        "id": id,
        "meta": { "profile": [ATRIUS_IN_GUIDANCERESPONSE_PROFILE] },
        "status": "success",
        "identifier": [{
            "system": CDS_HOOKS_CARD_IDENTIFIER_SYSTEM,
            "value": feedback.card
        }],
        "requestIdentifier": {
            "system": HOOK_INSTANCE_SYSTEM,
            "value": hook_instance_urn(&entry.hook_instance)
        },
        "subject": { "reference": format!("Patient/{}", entry.patient_id.trim()) },
        "occurrenceDateTime": feedback.outcome_timestamp.to_rfc3339(),
        "extension": extensions,
        "moduleCanonical": entry.plan_definition
    });

    if let Some(encounter_id) = entry
        .encounter_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        resource["encounter"] = json!({ "reference": format!("Encounter/{encounter_id}") });
    }

    if feedback.outcome == FeedbackOutcome::Overridden {
        resource["reasonCode"] = json!([override_reason_codeable(feedback)?]);
    }

    if let Some(comment) = feedback
        .override_reason
        .as_ref()
        .and_then(|r| r.user_comment.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        resource["note"] = json!([{ "text": comment }]);
    }

    Ok(resource)
}

fn override_reason_codeable(feedback: &Feedback) -> Result<Value, CdsHooksError> {
    let Some(coding) = feedback
        .override_reason
        .as_ref()
        .and_then(|r| r.reason.as_ref())
    else {
        return Err(CdsHooksError::InvalidContext(
            "overridden feedback requires overrideReason.reason".into(),
        ));
    };
    let code = coding.code.trim();
    if !OVERRIDE_REASON_CODES.contains(&code) {
        return Err(CdsHooksError::InvalidContext(format!(
            "unknown override reason code `{code}`"
        )));
    }
    if !coding.system.trim().is_empty() && coding.system.trim() != CDS_OVERRIDE_REASON_SYSTEM {
        return Err(CdsHooksError::InvalidContext(
            "overrideReason.reason.system must be the Atrius CDS override-reason CodeSystem".into(),
        ));
    }
    // The display is the CodeSystem's, never the caller's text.
    let display = override_reason_display(code);
    Ok(json!({
        "coding": [{
            "system": CDS_OVERRIDE_REASON_SYSTEM,
            "code": code,
            "display": display
        }]
    }))
}

fn override_reason_display(code: &str) -> &str {
    match code {
        "patient-preference" => "Patient preference",
        "clinical-judgment" => "Clinical judgment — not applicable",
        "will-address-later" => "Will address later",
        "inaccurate-data" => "Alert based on inaccurate data",
        other => other,
    }
}

fn hook_instance_urn(hook_instance: &str) -> String {
    let trimmed = hook_instance.trim();
    if trimmed.starts_with("urn:uuid:") {
        trimmed.to_string()
    } else {
        format!("urn:uuid:{trimmed}")
    }
}

fn operation_outcome_diagnostics(body: &str) -> String {
    let Ok(value) = serde_json::from_str::<Value>(body) else {
        return String::new();
    };
    if value.get("resourceType").and_then(Value::as_str) != Some("OperationOutcome") {
        return String::new();
    }
    let diagnostics: Vec<&str> = value
        .get("issue")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|issue| issue.get("diagnostics").and_then(Value::as_str))
        .collect();
    diagnostics.join("; ").chars().take(500).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use helios_cds_hooks::{AcceptedSuggestion, Coding, OverrideReason};

    fn ledger_entry() -> LedgerEntry {
        let mut entry = LedgerEntry::new(
            "atrius-gurugram".into(),
            "er-chest-pain-pathway".into(),
            "hook-1".into(),
            "pat-1".into(),
            Some("enc-1".into()),
            "Practitioner/prac-1".into(),
            "https://atrius.in/fhir/PlanDefinition/er-chest-pain-pathway|1.0.0".into(),
            "branch-acs".into(),
        );
        entry
            .suggestions
            .insert("sug-uuid".into(), "acs-ecg".into());
        entry
    }

    fn feedback(outcome: FeedbackOutcome) -> Feedback {
        Feedback {
            card: "card-1".into(),
            outcome,
            accepted_suggestions: Some(vec![AcceptedSuggestion {
                id: "sug-uuid".into(),
            }]),
            override_reason: Some(OverrideReason {
                reason: Some(Coding {
                    code: "clinical-judgment".into(),
                    system: crate::canonicals::CDS_OVERRIDE_REASON_SYSTEM.into(),
                    display: Some("Caller supplied text".into()),
                }),
                user_comment: Some("Not applicable for this patient".into()),
            }),
            outcome_timestamp: "2026-07-11T10:00:00Z".parse().unwrap(),
        }
    }

    #[test]
    fn namespace_uuid_matches_card_oid() {
        let expected = Uuid::new_v5(&Uuid::NAMESPACE_OID, CARD_IDENTIFIER_OID.as_bytes());
        assert_eq!(feedback_id_namespace(), expected);
        assert_eq!(
            OID_NAMESPACE.to_string(),
            "6ba7b812-9dad-11d1-80b4-00c04fd430c8"
        );
    }

    #[test]
    fn put_id_is_stable_and_changes_with_hook_instance() {
        let a = guidance_response_id("t", "svc", "hook-a", "card-1");
        let again = guidance_response_id("t", "svc", "hook-a", "card-1");
        let other = guidance_response_id("t", "svc", "hook-b", "card-1");
        assert_eq!(a, again);
        assert_ne!(a, other);
        assert_eq!(a, a.to_ascii_lowercase());
        assert!(Uuid::parse_str(&a).is_ok());
    }

    #[test]
    fn builds_guidance_response_with_module_canonical() {
        let id = guidance_response_id(
            "atrius-gurugram",
            "er-chest-pain-pathway",
            "hook-1",
            "card-1",
        );
        let gr = guidance_response_for_feedback(
            &id,
            &feedback(FeedbackOutcome::Accepted),
            &ledger_entry(),
        )
        .unwrap();
        assert_eq!(gr["id"], id);
        assert_eq!(gr["meta"]["profile"][0], ATRIUS_IN_GUIDANCERESPONSE_PROFILE);
        assert_eq!(gr["status"], "success");
        assert_eq!(gr["identifier"][0]["value"], "card-1");
        assert_eq!(gr["requestIdentifier"]["value"], "urn:uuid:hook-1");
        assert_eq!(gr["subject"]["reference"], "Patient/pat-1");
        assert_eq!(gr["encounter"]["reference"], "Encounter/enc-1");
        assert_eq!(gr["extension"][0]["url"], CDS_FEEDBACK_OUTCOME_EXTENSION);
        assert_eq!(gr["extension"][0]["valueCode"], "accepted");
        assert_eq!(
            gr["extension"][1]["valueReference"]["reference"],
            "Practitioner/prac-1"
        );
        assert_eq!(gr["extension"][2]["valueString"], "acs-ecg");
        assert_eq!(
            gr["moduleCanonical"],
            "https://atrius.in/fhir/PlanDefinition/er-chest-pain-pathway|1.0.0"
        );
        assert_eq!(gr["note"][0]["text"], "Not applicable for this patient");
        assert!(gr.get("reasonCode").is_none());
    }

    #[test]
    fn overridden_feedback_keeps_module_canonical() {
        let gr = guidance_response_for_feedback(
            "id-1",
            &feedback(FeedbackOutcome::Overridden),
            &ledger_entry(),
        )
        .unwrap();
        assert_eq!(
            gr["moduleCanonical"],
            "https://atrius.in/fhir/PlanDefinition/er-chest-pain-pathway|1.0.0"
        );
        assert_eq!(gr["extension"][0]["valueCode"], "overridden");
        assert_eq!(
            gr["reasonCode"][0]["coding"][0]["code"],
            "clinical-judgment"
        );
        assert_eq!(
            gr["reasonCode"][0]["coding"][0]["system"],
            CDS_OVERRIDE_REASON_SYSTEM
        );
        assert_eq!(
            gr["reasonCode"][0]["coding"][0]["display"],
            "Clinical judgment — not applicable"
        );
    }

    #[test]
    fn missing_override_reason_is_invalid_context() {
        let mut fb = feedback(FeedbackOutcome::Overridden);
        fb.override_reason = None;
        let err = guidance_response_for_feedback("id-1", &fb, &ledger_entry()).unwrap_err();
        assert!(matches!(err, CdsHooksError::InvalidContext(_)));
        assert_eq!(err.status_code(), 400);
    }

    #[test]
    fn unknown_override_reason_is_invalid_context() {
        let mut fb = feedback(FeedbackOutcome::Overridden);
        fb.override_reason
            .as_mut()
            .unwrap()
            .reason
            .as_mut()
            .unwrap()
            .code = "made-up".into();
        let err = guidance_response_for_feedback("id-1", &fb, &ledger_entry()).unwrap_err();
        assert!(matches!(err, CdsHooksError::InvalidContext(_)));
    }

    #[test]
    fn omitted_encounter_when_blank() {
        let mut entry = ledger_entry();
        entry.encounter_id = Some("  ".into());
        let gr =
            guidance_response_for_feedback("id-1", &feedback(FeedbackOutcome::Accepted), &entry)
                .unwrap();
        assert!(gr.get("encounter").is_none());
    }

    #[test]
    fn diagnostics_omit_non_operation_outcome_bodies() {
        let leaked = r#"{"resourceType":"GuidanceResponse","note":[{"text":"secret comment"}]}"#;
        assert!(operation_outcome_diagnostics(leaked).is_empty());
        let oo =
            r#"{"resourceType":"OperationOutcome","issue":[{"diagnostics":"profile failed"}]}"#;
        assert_eq!(operation_outcome_diagnostics(oo), "profile failed");
    }
}
