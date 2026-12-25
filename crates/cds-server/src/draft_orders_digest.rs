//! Stable digest of CDS Hooks `context.draftOrders` for order-sign cards.

use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

/// First 16 hex characters of SHA-256 over canonical draft-order JSON.
#[must_use]
pub fn draft_orders_digest(draft_orders: &Value) -> String {
    let canonical = canonicalize_draft_orders(draft_orders);
    let bytes = serde_json::to_vec(&canonical).unwrap_or_default();
    let hash = Sha256::digest(bytes);
    hex_prefix(&hash, 16)
}

fn canonicalize_draft_orders(draft_orders: &Value) -> Value {
    let mut entries: Vec<Value> = draft_orders
        .get("entry")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .map(|mut entry| {
            if let Some(resource) = entry.get_mut("resource") {
                strip_volatile(resource);
            }
            sort_value(entry)
        })
        .collect();
    entries.sort_by(|a, b| {
        let left = serde_json::to_string(a).unwrap_or_default();
        let right = serde_json::to_string(b).unwrap_or_default();
        left.cmp(&right)
    });
    let mut bundle = Map::new();
    bundle.insert("resourceType".into(), Value::String("Bundle".into()));
    bundle.insert("type".into(), Value::String("collection".into()));
    bundle.insert("entry".into(), Value::Array(entries));
    Value::Object(bundle)
}

fn strip_volatile(resource: &mut Value) {
    let Some(obj) = resource.as_object_mut() else {
        return;
    };
    obj.remove("id");
    obj.remove("meta");
    obj.remove("identifier");
    obj.remove("text");
}

fn sort_value(value: Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<_> = map.into_iter().collect();
            keys.sort_by(|a, b| a.0.cmp(&b.0));
            let mut out = Map::new();
            for (k, v) in keys {
                out.insert(k, sort_value(v));
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.into_iter().map(sort_value).collect()),
        other => other,
    }
}

fn hex_prefix(bytes: &[u8], n: usize) -> String {
    bytes
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>()
        .chars()
        .take(n)
        .collect()
}

/// Catalog version: first 12 hex characters of SHA-256 of the manifest bytes.
#[must_use]
pub fn catalog_version(manifest_bytes: &[u8]) -> String {
    let hash = Sha256::digest(manifest_bytes);
    hex_prefix(&hash, 12)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn bundle(entries: Vec<Value>) -> Value {
        json!({
            "resourceType": "Bundle",
            "type": "collection",
            "entry": entries
        })
    }

    #[test]
    fn digest_stable_under_reorder_and_volatile_fields() {
        let a = bundle(vec![
            json!({"resource": {"resourceType": "MedicationRequest", "id": "1", "meta": {"versionId": "1"}, "medicationCodeableConcept": {"text": "asa"}}}),
            json!({"resource": {"resourceType": "MedicationRequest", "id": "2", "medicationCodeableConcept": {"text": "warfarin"}}}),
        ]);
        let b = bundle(vec![
            json!({"resource": {"resourceType": "MedicationRequest", "id": "zzz", "meta": {"versionId": "9"}, "identifier": [{"value": "x"}], "text": {"div": "n"}, "medicationCodeableConcept": {"text": "warfarin"}}}),
            json!({"resource": {"resourceType": "MedicationRequest", "medicationCodeableConcept": {"text": "asa"}}}),
        ]);
        assert_eq!(draft_orders_digest(&a), draft_orders_digest(&b));
    }

    #[test]
    fn digest_changes_with_medication_code() {
        let a = bundle(vec![
            json!({"resource": {"resourceType": "MedicationRequest", "medicationCodeableConcept": {"coding": [{"code": "111"}]}}}),
        ]);
        let b = bundle(vec![
            json!({"resource": {"resourceType": "MedicationRequest", "medicationCodeableConcept": {"coding": [{"code": "222"}]}}}),
        ]);
        assert_ne!(draft_orders_digest(&a), draft_orders_digest(&b));
    }
}
