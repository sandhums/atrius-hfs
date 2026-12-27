//! Structured invoke logs, plus the Prometheus counters cds-server exports on `/metrics`.

use std::time::Instant;

/// `$apply` OperationOutcome warnings, by service. They never change a card, so
/// this counter is the only place they are visible outside the logs.
pub const APPLY_WARNINGS: &str = "cds_apply_warnings_total";

pub fn count_apply_warnings(service_id: &str, warnings: usize) {
    if warnings > 0 {
        metrics::counter!(APPLY_WARNINGS, "service_id" => service_id.to_string())
            .increment(warnings as u64);
    }
}

/// Log one completed CDS Hooks invoke for aggregation (grep `cds_invoke_metrics` in journald).
pub fn log_invoke_completed(
    service_id: &str,
    eval_path: &str,
    library_id: &str,
    library_version: Option<&str>,
    started: Instant,
    outcome: &str,
    http_status: Option<u16>,
) {
    tracing::info!(
        target: "cds_invoke_metrics",
        service_id = %service_id,
        eval_path = %eval_path,
        library_id = %library_id,
        library_version = ?library_version,
        duration_ms = started.elapsed().as_millis() as u64,
        outcome = %outcome,
        http_status = ?http_status,
        "cds invoke completed"
    );
}
