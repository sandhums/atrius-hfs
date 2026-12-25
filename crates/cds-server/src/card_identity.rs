//! Per-invocation card/suggestion UUIDs and Atrius CDS Hooks extensions.

use std::collections::HashMap;

use helios_cds_hooks::{Card, Suggestion};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::canonicals::{
    CDS_DRAFT_ORDERS_DIGEST_EXTENSION, CDS_PLAN_ACTION_ID_EXTENSION, CDS_PROVENANCE_EXTENSION,
};

/// Assign fresh UUIDs and plan-action-id extensions. `service_id` is the fallback action id.
pub fn stamp_card_identity(card: &mut Card, service_id: &str) {
    let action_id = card
        .uuid
        .clone()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| service_id.to_string());
    card.uuid = Some(Uuid::new_v4().to_string());
    insert_ext(card, CDS_PLAN_ACTION_ID_EXTENSION, json!(action_id));
    if let Some(suggestions) = card.suggestions.as_mut() {
        for suggestion in suggestions {
            stamp_suggestion_identity(suggestion, service_id);
        }
    }
}

fn stamp_suggestion_identity(suggestion: &mut Suggestion, service_id: &str) {
    let action_id = suggestion
        .uuid
        .clone()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| service_id.to_string());
    suggestion.uuid = Some(Uuid::new_v4().to_string());
    let ext = suggestion.extension.get_or_insert_with(HashMap::new);
    ext.insert(CDS_PLAN_ACTION_ID_EXTENSION.to_string(), json!(action_id));
}

pub fn stamp_draft_orders_digest(card: &mut Card, digest: &str) {
    insert_ext(card, CDS_DRAFT_ORDERS_DIGEST_EXTENSION, json!(digest));
}

pub fn stamp_provenance(
    card: &mut Card,
    catalog_version: &str,
    plan_definition: &str,
    library_version: Option<&str>,
) {
    insert_ext(
        card,
        CDS_PROVENANCE_EXTENSION,
        json!({
            "catalogVersion": catalog_version,
            "planDefinition": plan_definition,
            "libraryVersion": library_version,
        }),
    );
}

pub fn plan_action_id(card: &Card) -> Option<String> {
    card.extension
        .as_ref()
        .and_then(|e| e.get(CDS_PLAN_ACTION_ID_EXTENSION))
        .and_then(Value::as_str)
        .map(str::to_string)
}

pub fn suggestion_plan_action_id(suggestion: &Suggestion) -> Option<String> {
    suggestion
        .extension
        .as_ref()
        .and_then(|e| e.get(CDS_PLAN_ACTION_ID_EXTENSION))
        .and_then(Value::as_str)
        .map(str::to_string)
}

fn insert_ext(card: &mut Card, key: &str, value: Value) {
    let ext = card.extension.get_or_insert_with(HashMap::new);
    ext.insert(key.to_string(), value);
}
