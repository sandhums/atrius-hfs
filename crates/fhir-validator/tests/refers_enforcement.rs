//! `refers` target-type enforcement (#3612) through the public API.

use helios_fhir_validator::{
    ErrorKind, FhirSchema, SchemaRegistry, ValidationError, ValidationOptions, Validator,
};
use serde_json::{Value, json};
use std::sync::Arc;

fn schema(value: Value) -> FhirSchema {
    serde_json::from_value(value).unwrap()
}

/// A `Resource` whose `subject` may point to `refers`, with `known` registered
/// as concrete resource types.
fn registry(refers: &[&str], known: &[&str]) -> SchemaRegistry {
    let mut registry = SchemaRegistry::new();
    registry.insert_named("string", schema(json!({ "kind": "primitive-type" })));
    registry.insert_named(
        "Reference",
        schema(json!({ "elements": { "reference": { "type": "string" } } })),
    );
    registry.insert_named(
        "Resource",
        schema(json!({
            "kind": "resource",
            "type": "Resource",
            "elements": {
                "resourceType": { "type": "string" },
                "subject": { "type": "Reference", "refers": refers }
            }
        })),
    );
    for &name in known {
        registry.insert_named(
            name,
            schema(json!({ "kind": "resource", "type": name, "name": name })),
        );
    }
    registry
}

fn target_errors(registry: SchemaRegistry, reference: &str) -> Vec<ValidationError> {
    Validator::new(Arc::new(registry))
        .validate_sync(
            &json!({ "resourceType": "Resource", "subject": { "reference": reference } }),
            &ValidationOptions::default(),
        )
        .errors
        .into_iter()
        .filter(|e| e.kind == ErrorKind::ReferenceTarget)
        .collect()
}

#[test]
fn a_disallowed_target_type_is_reported_once() {
    let errors = target_errors(
        registry(&["Patient", "Group"], &["Patient", "Group"]),
        "Organization/1",
    );
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(
        errors[0].message.contains("Organization")
            && errors[0].message.contains("is not allowed here"),
        "{}",
        errors[0].message
    );
}

#[test]
fn an_allowed_target_type_passes() {
    let errors = target_errors(
        registry(&["Patient", "Group"], &["Patient", "Group"]),
        "Patient/1",
    );
    assert!(errors.is_empty(), "{errors:?}");
}

#[test]
fn a_target_list_the_resolver_cannot_judge_is_not_checked() {
    let errors = target_errors(registry(&["Patient"], &[]), "Organization/1");
    assert!(errors.is_empty(), "{errors:?}");
}
