//! HFS Subscription rest-hook → `atrius-critical-labs` pipeline.
//!
//! `POST /internal/cds/fhir-notifications` accepts FHIR notification Bundles
//! (handshake / heartbeat / event). Event notifications resolve Observation
//! focus resources, invoke the critical-labs CDS service as a synthetic
//! `patient-view`, and persist any cards as FHIR `Flag` resources.

use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use helios_cds_hooks::{CdsRequest, FhirAuthorization, Indicator};
use serde_json::{Value, json};
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::AppState;
use crate::canonicals::{
    ATRIUS_IN_FLAG_PROFILE, CDS_FLAG_SYSTEM, CDS_SUBSCRIPTION_SOURCE_EXTENSION,
};
use crate::catalog::constant_time_eq;
use crate::fhir_write_auth::{FhirWriteAuth, authorize_request};
use crate::operation_outcome::status_error;

const CRITICAL_LABS_SERVICE_ID: &str = "atrius-critical-labs";

/// Wiring for the subscription rest-hook receiver.
#[derive(Clone)]
pub struct SubscriptionNotifyConfig {
    pub webhook_secret: String,
    pub fhir_http: reqwest::Client,
    pub fhir_base_url: String,
    pub fhir_server: String,
    pub fhir_auth: Arc<dyn FhirWriteAuth>,
    /// When false, cards are logged but Flags are not written.
    pub persist_flags: bool,
    /// Wall-clock bound for processing one notification. Production is 30 s.
    pub deadline: Duration,
}

impl SubscriptionNotifyConfig {
    pub fn auth_mode(&self) -> &'static str {
        self.fhir_auth.mode()
    }
}

pub async fn receive_fhir_notification(
    State(state): State<AppState>,
    headers: HeaderMap,
    axum::Json(bundle): axum::Json<Value>,
) -> Response {
    let Some(cfg) = state.subscription_notify.as_ref() else {
        return status_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "subscription notifications disabled",
        );
    };

    if !webhook_authorized(&headers, &cfg.webhook_secret) {
        return status_error(
            StatusCode::UNAUTHORIZED,
            "invalid or missing subscription webhook secret",
        );
    }

    if bundle.get("resourceType").and_then(Value::as_str) != Some("Bundle") {
        return status_error(StatusCode::BAD_REQUEST, "expected a FHIR Bundle");
    }

    let notification_type = notification_type(&bundle);
    if matches!(
        notification_type.as_str(),
        "handshake" | "heartbeat" | "query-status"
    ) {
        debug!(%notification_type, "cds subscription notification ack");
        return StatusCode::OK.into_response();
    }

    let focuses = observation_focuses(&bundle);
    if focuses.is_empty() {
        debug!("cds subscription event with no Observation focus; acking");
        return StatusCode::OK.into_response();
    }

    let snapshot = state.catalog.load();
    let cfg = Arc::clone(cfg);
    let registry = snapshot.registry.clone();
    let processed = tokio::time::timeout(cfg.deadline, async {
        for focus in focuses {
            process_observation_focus(&registry, &cfg, focus).await?;
        }
        Ok::<(), String>(())
    })
    .await;

    match processed {
        Ok(Ok(())) => StatusCode::OK.into_response(),
        Ok(Err(e)) => {
            warn!(error = %e, "cds critical-labs subscription processing failed");
            status_error(StatusCode::SERVICE_UNAVAILABLE, e)
        }
        Err(_) => status_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "critical-labs processing exceeded 30s deadline",
        ),
    }
}

async fn process_observation_focus(
    registry: &crate::services::ServiceRegistry,
    cfg: &SubscriptionNotifyConfig,
    focus: ObservationFocus,
) -> Result<(), String> {
    let observation = match focus.resource {
        Some(obs) => obs,
        None => {
            let id = focus
                .id
                .as_deref()
                .ok_or_else(|| "observation focus missing id".to_string())?;
            fetch_observation(cfg, id).await?
        }
    };

    let patient_id = patient_id_from_observation(&observation)
        .ok_or_else(|| "observation missing Patient subject".to_string())?;
    let obs_id = observation
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let period_start = observation_period_start(&observation);

    let Some(svc) = registry.by_id(CRITICAL_LABS_SERVICE_ID) else {
        return Err(format!(
            "CDS service `{CRITICAL_LABS_SERVICE_ID}` not registered"
        ));
    };

    let token = cfg
        .fhir_auth
        .bearer_token()
        .await?
        .ok_or_else(|| "service token missing for synthetic invoke".to_string())?;

    let obs_bundle = json!({
        "resourceType": "Bundle",
        "type": "collection",
        "entry": [{ "resource": observation.clone() }]
    });
    let hook_instance = Uuid::new_v4().to_string();
    let request = CdsRequest {
        hook: "patient-view".into(),
        hook_instance: hook_instance.clone(),
        fhir_server: Some(cfg.fhir_server.clone()),
        fhir_authorization: Some(FhirAuthorization {
            access_token: token,
            token_type: "Bearer".into(),
            expires_in: 300,
            scope: "system/Patient.rs system/Observation.rs".into(),
            subject: "Device/atrius-cds-subscription".into(),
            patient: Some(patient_id.clone()),
        }),
        context: json!({
            "patientId": patient_id,
            "userId": "Device/atrius-cds-subscription"
        }),
        prefetch: Some(
            [
                (
                    "patient".into(),
                    Some(json!({
                        "resourceType": "Patient",
                        "id": patient_id
                    })),
                ),
                ("observations".into(), Some(obs_bundle.clone())),
                ("observation-1".into(), Some(obs_bundle)),
            ]
            .into_iter()
            .collect(),
        ),
        extension: None,
    };

    let response = svc
        .invoke_unrecorded(&request)
        .await
        .map_err(|e| format!("invoke {CRITICAL_LABS_SERVICE_ID}: {e}"))?;

    if response.cards.is_empty() {
        debug!(
            hook_instance = %hook_instance,
            observation_id = obs_id,
            "critical-labs silent for subscription event"
        );
        return Ok(());
    }

    info!(
        hook_instance = %hook_instance,
        observation_id = obs_id,
        cards = response.cards.len(),
        "critical-labs cards from subscription event"
    );

    if !cfg.persist_flags {
        return Ok(());
    }

    for card in &response.cards {
        post_flag(cfg, &patient_id, obs_id, period_start.as_deref(), card).await?;
    }
    Ok(())
}

async fn fetch_observation(cfg: &SubscriptionNotifyConfig, id: &str) -> Result<Value, String> {
    let url = format!(
        "{}/Observation/{}",
        cfg.fhir_base_url.trim_end_matches('/'),
        id
    );
    let req = cfg
        .fhir_http
        .get(&url)
        .header("Accept", "application/fhir+json");
    let req = authorize_request(cfg.fhir_auth.as_ref(), req).await?;
    let resp = req
        .send()
        .await
        .map_err(|e| format!("fetch Observation/{id}: {e}"))?;
    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        return Err(format!(
            "fetch Observation/{id} → {status}: {}",
            body.chars().take(200).collect::<String>()
        ));
    }
    resp.json()
        .await
        .map_err(|e| format!("decode Observation/{id}: {e}"))
}

fn critical_labs_flag_id(observation_id: &str) -> String {
    format!("flag-{observation_id}")
}

/// The date the Observation itself carries, so a retried notification writes an
/// identical Flag. `None` when the Observation has no effective or issued time.
fn observation_period_start(obs: &Value) -> Option<String> {
    let date = |v: Option<&Value>| {
        v.and_then(Value::as_str)
            .map(|s| s.chars().take(10).collect::<String>())
            .filter(|s| s.len() == 10)
    };
    date(obs.get("effectiveDateTime"))
        .or_else(|| date(obs.get("effectivePeriod").and_then(|p| p.get("start"))))
        .or_else(|| date(obs.get("effectiveInstant")))
        .or_else(|| date(obs.get("issued")))
}

async fn post_flag(
    cfg: &SubscriptionNotifyConfig,
    patient_id: &str,
    observation_id: &str,
    period_start: Option<&str>,
    card: &helios_cds_hooks::Card,
) -> Result<(), String> {
    let code = match card.indicator {
        Indicator::Critical => "critical",
        Indicator::Warning => "warning",
        Indicator::Info => "info",
    };
    let flag_id = critical_labs_flag_id(observation_id);
    let mut flag = json!({
        "resourceType": "Flag",
        "id": flag_id,
        "meta": {
            "profile": [ATRIUS_IN_FLAG_PROFILE]
        },
        "status": "active",
        "category": [{
            "coding": [{
                "system": "http://terminology.hl7.org/CodeSystem/flag-category",
                "code": "clinical",
                "display": "Clinical"
            }]
        }],
        "code": {
            "coding": [{
                "system": CDS_FLAG_SYSTEM,
                "code": code,
                "display": card.summary
            }],
            "text": card.summary
        },
        "subject": { "reference": format!("Patient/{patient_id}") },
        "extension": [{
            "url": CDS_SUBSCRIPTION_SOURCE_EXTENSION,
            "valueReference": { "reference": format!("Observation/{observation_id}") }
        }]
    });
    if let Some(start) = period_start {
        flag["period"] = json!({ "start": start });
    }

    let url = format!("{}/Flag/{flag_id}", cfg.fhir_base_url.trim_end_matches('/'));
    let req = cfg
        .fhir_http
        .put(&url)
        .header("Content-Type", "application/fhir+json")
        .json(&flag);
    let req = authorize_request(cfg.fhir_auth.as_ref(), req).await?;
    let resp = req
        .send()
        .await
        .map_err(|e| format!("Flag write failed: {e}"))?;
    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        return Err(format!(
            "Flag write HTTP {status}: {}",
            body.chars().take(300).collect::<String>()
        ));
    }
    debug!(observation_id, "critical-labs Flag persisted");
    Ok(())
}

#[derive(Debug)]
struct ObservationFocus {
    id: Option<String>,
    resource: Option<Value>,
}

fn notification_type(bundle: &Value) -> String {
    let Some(status) = bundle
        .get("entry")
        .and_then(Value::as_array)
        .and_then(|e| e.first())
        .and_then(|e| e.get("resource"))
    else {
        return "event-notification".into();
    };
    if let Some(code) = status.get("type").and_then(Value::as_str) {
        return code.to_string();
    }
    if let Some(params) = status.get("parameter").and_then(Value::as_array) {
        for p in params {
            if p.get("name").and_then(Value::as_str) == Some("type")
                && let Some(code) = p.get("valueCode").and_then(Value::as_str)
            {
                return code.to_string();
            }
        }
    }
    "event-notification".into()
}

fn observation_focuses(bundle: &Value) -> Vec<ObservationFocus> {
    let mut out = Vec::new();
    let entries = bundle
        .get("entry")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();

    for entry in &entries {
        let Some(resource) = entry.get("resource") else {
            continue;
        };
        if resource.get("resourceType").and_then(Value::as_str) == Some("Observation") {
            out.push(ObservationFocus {
                id: resource
                    .get("id")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                resource: Some(resource.clone()),
            });
        }
    }

    if let Some(status) = entries.first().and_then(|e| e.get("resource"))
        && let Some(params) = status.get("parameter").and_then(Value::as_array)
    {
        for p in params {
            if p.get("name").and_then(Value::as_str) != Some("notification-event") {
                continue;
            }
            let Some(parts) = p.get("part").and_then(Value::as_array) else {
                continue;
            };
            for part in parts {
                if part.get("name").and_then(Value::as_str) != Some("focus") {
                    continue;
                }
                if let Some(id) = part
                    .get("valueReference")
                    .and_then(|r| r.get("reference"))
                    .and_then(Value::as_str)
                    .and_then(|reference| reference.strip_prefix("Observation/"))
                    && !out.iter().any(|f| f.id.as_deref() == Some(id))
                {
                    out.push(ObservationFocus {
                        id: Some(id.to_string()),
                        resource: None,
                    });
                }
            }
        }
    }

    if let Some(status) = entries.first().and_then(|e| e.get("resource"))
        && let Some(events) = status.get("notificationEvent").and_then(Value::as_array)
    {
        for event in events {
            if let Some(reference) = event
                .get("focus")
                .and_then(|f| f.get("reference"))
                .and_then(Value::as_str)
                && let Some(id) = reference.strip_prefix("Observation/")
                && !out.iter().any(|f| f.id.as_deref() == Some(id))
            {
                out.push(ObservationFocus {
                    id: Some(id.to_string()),
                    resource: None,
                });
            }
        }
    }

    out
}

fn patient_id_from_observation(obs: &Value) -> Option<String> {
    let reference = obs
        .get("subject")
        .and_then(|s| s.get("reference"))
        .and_then(Value::as_str)?;
    reference
        .strip_prefix("Patient/")
        .map(str::to_string)
        .or_else(|| {
            if !reference.contains('/') {
                Some(reference.to_string())
            } else {
                None
            }
        })
}

fn webhook_authorized(headers: &HeaderMap, secret: &str) -> bool {
    let Some(auth) = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let Some(bearer) = auth
        .strip_prefix("Bearer ")
        .or_else(|| auth.strip_prefix("bearer "))
    else {
        return false;
    };
    constant_time_eq(bearer.trim(), secret)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[test]
    fn parses_id_only_observation_focus() {
        let bundle = json!({
            "resourceType": "Bundle",
            "type": "history",
            "entry": [{
                "resource": {
                    "resourceType": "Parameters",
                    "parameter": [
                        { "name": "type", "valueCode": "event-notification" },
                        {
                            "name": "notification-event",
                            "part": [
                                {
                                    "name": "focus",
                                    "valueReference": { "reference": "Observation/obs-1" }
                                }
                            ]
                        }
                    ]
                }
            }]
        });
        let focuses = observation_focuses(&bundle);
        assert_eq!(focuses.len(), 1);
        assert_eq!(focuses[0].id.as_deref(), Some("obs-1"));
        assert!(focuses[0].resource.is_none());
    }

    #[test]
    fn parses_full_observation_entry() {
        let bundle = json!({
            "resourceType": "Bundle",
            "type": "history",
            "entry": [
                {
                    "resource": {
                        "resourceType": "Parameters",
                        "parameter": [
                            { "name": "type", "valueCode": "event-notification" }
                        ]
                    }
                },
                {
                    "resource": {
                        "resourceType": "Observation",
                        "id": "obs-2",
                        "subject": { "reference": "Patient/p1" }
                    }
                }
            ]
        });
        let focuses = observation_focuses(&bundle);
        assert_eq!(focuses.len(), 1);
        assert_eq!(focuses[0].id.as_deref(), Some("obs-2"));
        assert_eq!(
            patient_id_from_observation(focuses[0].resource.as_ref().unwrap()).as_deref(),
            Some("p1")
        );
    }

    #[test]
    fn webhook_accepts_bearer_and_rejects_legacy_header() {
        let mut headers = HeaderMap::new();
        headers.insert(
            axum::http::header::AUTHORIZATION,
            HeaderValue::from_static("Bearer secret-1"),
        );
        assert!(webhook_authorized(&headers, "secret-1"));
        let mut legacy = HeaderMap::new();
        legacy.insert("x-cds-webhook-secret", HeaderValue::from_static("secret-1"));
        assert!(!webhook_authorized(&legacy, "secret-1"));
    }

    #[test]
    fn period_start_uses_observation_date() {
        let obs = json!({"effectiveDateTime": "2026-03-04T11:22:33Z"});
        assert_eq!(
            observation_period_start(&obs).as_deref(),
            Some("2026-03-04")
        );
    }

    #[test]
    fn period_start_falls_back_to_the_observation_own_times_only() {
        let issued = json!({"issued": "2026-03-05T08:00:00Z"});
        assert_eq!(
            observation_period_start(&issued).as_deref(),
            Some("2026-03-05")
        );
        let instant = json!({"effectiveInstant": "2026-03-06T08:00:00Z", "issued": "2026-03-07"});
        assert_eq!(
            observation_period_start(&instant).as_deref(),
            Some("2026-03-06")
        );
        assert_eq!(observation_period_start(&json!({"status": "final"})), None);
    }
}
