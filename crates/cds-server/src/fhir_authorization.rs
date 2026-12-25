//! Require exchanged `fhirAuthorization` on every CDS invoke.

use crate::clinical_reasoning::SidecarFhirAuthorization;
use helios_cds_hooks::{CdsHooksError, CdsRequest, FhirAuthorization};

/// Clinical FHIR base + bearer credentials for one invoke.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedClinicalFhirAccess {
    pub hfs_base_url: String,
    pub fhir_authorization: SidecarFhirAuthorization,
}

/// Map CDS Hooks request → sidecar clinical base + exchanged bearer.
pub fn resolve_clinical_fhir_access(
    request: &CdsRequest,
    cds_hfs_base_url: &str,
    cds_fhir_server: &str,
    fhir_scopes: &[String],
    context_patient_id: Option<&str>,
) -> Result<ResolvedClinicalFhirAccess, CdsHooksError> {
    let Some(auth) = request.fhir_authorization.as_ref() else {
        return Err(CdsHooksError::PreconditionFailed(
            "fhirAuthorization is required".into(),
        ));
    };
    let fhir_server = request
        .fhir_server
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            CdsHooksError::PreconditionFailed(
                "fhirServer is required when fhirAuthorization is provided".into(),
            )
        })?;
    validate_fhir_authorization(auth)?;
    if trim_trailing_slash(fhir_server) != trim_trailing_slash(cds_fhir_server) {
        return Err(CdsHooksError::PreconditionFailed(
            "fhirServer does not match CDS_FHIR_SERVER".into(),
        ));
    }
    if let (Some(token_patient), Some(ctx_patient)) = (auth.patient.as_deref(), context_patient_id)
        && token_patient != ctx_patient
    {
        return Err(CdsHooksError::PreconditionFailed(
            "fhirAuthorization.patient differs from context.patientId".into(),
        ));
    }
    refuse_extra_scopes(&auth.scope, fhir_scopes)?;
    Ok(ResolvedClinicalFhirAccess {
        hfs_base_url: trim_trailing_slash(cds_hfs_base_url),
        fhir_authorization: to_sidecar_authorization(auth),
    })
}

fn refuse_extra_scopes(granted: &str, allowed: &[String]) -> Result<(), CdsHooksError> {
    for scope in granted.split_whitespace() {
        if !(scope.starts_with("user/") || scope.starts_with("system/")) {
            continue;
        }
        if !scope_allowed(scope, allowed) {
            return Err(CdsHooksError::PreconditionFailed(format!(
                "fhirAuthorization scope `{scope}` is outside this service's fhirScopes"
            )));
        }
    }
    Ok(())
}

/// `user/X` must be listed. `system/X` is allowed when `user/X` is listed so the
/// tenant service token can drive the synthetic critical-labs invoke.
fn scope_allowed(scope: &str, allowed: &[String]) -> bool {
    if allowed.iter().any(|a| a == scope) {
        return true;
    }
    if let Some(rest) = scope.strip_prefix("system/") {
        let user = format!("user/{rest}");
        return allowed.iter().any(|a| a == &user);
    }
    false
}

fn validate_fhir_authorization(auth: &FhirAuthorization) -> Result<(), CdsHooksError> {
    if auth.access_token.trim().is_empty() {
        return Err(CdsHooksError::PreconditionFailed(
            "fhirAuthorization.access_token must not be empty".into(),
        ));
    }
    if !auth.token_type.eq_ignore_ascii_case("bearer") {
        return Err(CdsHooksError::PreconditionFailed(
            "fhirAuthorization.token_type must be Bearer".into(),
        ));
    }
    if auth.scope.trim().is_empty() {
        return Err(CdsHooksError::PreconditionFailed(
            "fhirAuthorization.scope must not be empty".into(),
        ));
    }
    if auth.subject.trim().is_empty() {
        return Err(CdsHooksError::PreconditionFailed(
            "fhirAuthorization.subject must not be empty".into(),
        ));
    }
    Ok(())
}

fn to_sidecar_authorization(auth: &FhirAuthorization) -> SidecarFhirAuthorization {
    SidecarFhirAuthorization {
        access_token: auth.access_token.clone(),
        token_type: auth.token_type.clone(),
        expires_in: Some(auth.expires_in),
        scope: Some(auth.scope.clone()),
        subject: Some(auth.subject.clone()),
        patient: auth.patient.clone(),
    }
}

fn trim_trailing_slash(s: &str) -> String {
    s.trim().trim_end_matches('/').to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample_auth() -> FhirAuthorization {
        FhirAuthorization {
            access_token: "tok".into(),
            token_type: "Bearer".into(),
            expires_in: 300,
            scope: "openid user/Patient.rs".into(),
            subject: "Practitioner/1".into(),
            patient: Some("p1".into()),
        }
    }

    fn base_request(auth: Option<FhirAuthorization>, fhir_server: Option<&str>) -> CdsRequest {
        CdsRequest {
            hook: "patient-view".into(),
            hook_instance: "i".into(),
            fhir_server: fhir_server.map(str::to_string),
            fhir_authorization: auth,
            context: json!({"patientId": "p1", "userId": "u"}),
            prefetch: None,
            extension: None,
        }
    }

    #[test]
    fn missing_auth_is_412() {
        let err = resolve_clinical_fhir_access(
            &base_request(None, None),
            "http://hfs",
            "http://hfs",
            &["user/Patient.rs".into()],
            Some("p1"),
        )
        .unwrap_err();
        assert!(matches!(err, CdsHooksError::PreconditionFailed(_)));
    }

    #[test]
    fn extra_user_scope_is_412() {
        let mut auth = sample_auth();
        auth.scope = "openid user/Patient.rs user/Observation.rs".into();
        let err = resolve_clinical_fhir_access(
            &base_request(Some(auth), Some("http://hfs")),
            "http://hfs",
            "http://hfs",
            &["user/Patient.rs".into()],
            Some("p1"),
        )
        .unwrap_err();
        assert!(matches!(err, CdsHooksError::PreconditionFailed(_)));
    }

    #[test]
    fn openid_is_ignored() {
        resolve_clinical_fhir_access(
            &base_request(Some(sample_auth()), Some("http://hfs")),
            "http://hfs",
            "http://hfs",
            &["user/Patient.rs".into()],
            Some("p1"),
        )
        .unwrap();
    }

    #[test]
    fn patient_mismatch_is_412() {
        let mut auth = sample_auth();
        auth.patient = Some("other".into());
        let err = resolve_clinical_fhir_access(
            &base_request(Some(auth), Some("http://hfs")),
            "http://hfs",
            "http://hfs",
            &["user/Patient.rs".into()],
            Some("p1"),
        )
        .unwrap_err();
        assert!(matches!(err, CdsHooksError::PreconditionFailed(_)));
    }

    #[test]
    fn fhir_server_mismatch_is_412() {
        let err = resolve_clinical_fhir_access(
            &base_request(Some(sample_auth()), Some("http://other")),
            "http://hfs",
            "http://hfs",
            &["user/Patient.rs".into()],
            Some("p1"),
        )
        .unwrap_err();
        assert!(matches!(err, CdsHooksError::PreconditionFailed(_)));
    }
}
