//! Shared HTTP client for a FHIR terminology server (HTS or compatible).
//!
//! Used by the REST search `:in` path, write-path/`$validate` bindings,
//! FHIRPath `%terminologies`, and the UI ValueSet picker. A process-wide TTL
//! cache is shared across those callers so a miss in one is a hit in another.

use std::sync::OnceLock;
use std::time::{Duration, Instant};

use dashmap::DashMap;
use helios_observability::redact::redact_url;
use reqwest::{Client, RequestBuilder, Response};
use serde_json::{Value, json};

/// Renders a reqwest error with its URL passed through [`redact_url`].
///
/// reqwest ends its message with `for url (...)`, query included, so a
/// credential in the configured terminology-server URL must not ride along
/// (#2149).
fn transport_error_text(error: reqwest::Error) -> String {
    let url = error.url().map(|url| redact_url(url.as_str()));
    let error = error.without_url();
    match url {
        Some(url) => format!("{error} for url ({url})"),
        None => error.to_string(),
    }
}

const VALIDATE_TTL: Duration = Duration::from_secs(300);
const EXPAND_TTL: Duration = Duration::from_secs(300);
const FHIR_JSON: &str = "application/fhir+json";
/// Page size for `$expand`. HTS (and FHIR) page when `count` is omitted — Atrius
/// HTS returns 16 — so `:in` on a 546-code Diabetes ValueSet used to miss
/// `44054006` and score CMS951 IP as empty.
const EXPAND_PAGE_SIZE: i64 = 10_000;
const EXPAND_COLLECT_CAP: usize = 1_000_000;

/// Three retries after the initial request, with 1s, 2s and 4s backoff.
const GATEWAY_RETRY_DELAYS: [Duration; 3] = [
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(4),
];

/// Largest 2xx response body the client reads, in bytes after decompression.
pub const DEFAULT_MAX_RESPONSE_BYTES: u64 = 64 * 1024 * 1024;

/// Largest `$validate-code` body [`ClientOptions::validation`] reads.
pub const VALIDATE_CODE_MAX_RESPONSE_BYTES: u64 = 1024 * 1024;

/// How much of a non-2xx response body is read, in bytes.
const ERROR_BODY_BYTES: usize = 64 * 1024;

/// How much of a failed response's OperationOutcome the error carries, in characters.
const ERROR_DETAIL_CHARS: usize = 500;

/// Resolves a 2xx response-body limit from `raw` (`HFS_TERMINOLOGY_MAX_RESPONSE_BYTES`).
///
/// Falls back to [`DEFAULT_MAX_RESPONSE_BYTES`] when unset or unparseable.
/// `0` means no limit.
pub fn parse_max_response_bytes(raw: Option<&str>) -> u64 {
    match raw.map(|raw| raw.trim().parse::<u64>()) {
        Some(Ok(0)) => u64::MAX,
        Some(Ok(bytes)) => bytes,
        Some(Err(_)) | None => DEFAULT_MAX_RESPONSE_BYTES,
    }
}

/// Errors talking to a terminology server.
#[derive(Debug, thiserror::Error)]
pub enum TerminologyError {
    /// The HTTP request itself failed (network, DNS, timeout).
    #[error("Terminology server request failed: {0}")]
    Network(String),

    /// The server responded with a non-2xx status code.
    #[error("Terminology server returned HTTP {status}{}", detail_suffix(.detail))]
    ServerError {
        /// HTTP status code.
        status: u16,
        /// What the response's OperationOutcome said went wrong, cut to a few
        /// hundred characters; `None` when the body was anything else.
        detail: Option<String>,
        /// Whether the response says the expansion is too large: an
        /// OperationOutcome with an issue whose code is `too-costly`.
        too_costly: bool,
    },

    /// A 2xx response body was larger than the configured limit and was not
    /// read in full.
    #[error("Terminology server response is larger than the {limit}-byte limit")]
    ResponseTooLarge {
        /// The limit, in decoded bytes.
        limit: u64,
    },

    /// The response body could not be parsed as expected.
    #[error("Failed to parse terminology server response: {0}")]
    Parse(String),
}

fn detail_suffix(detail: &Option<String>) -> String {
    match detail {
        Some(detail) => format!(": {detail}"),
        None => String::new(),
    }
}

/// The [`TerminologyError::ServerError`] for a non-2xx response with `status`
/// and `body` (at most [`ERROR_BODY_BYTES`]). The body itself is not kept.
pub fn server_error_from_body(status: u16, body: &str) -> TerminologyError {
    TerminologyError::ServerError {
        status,
        detail: operation_outcome_text(body),
        too_costly: is_too_costly(body),
    }
}

/// Whether a terminology server's error response says the expansion is too
/// large: a JSON body with an issue whose code is `too-costly`. A bare mention
/// of `too-costly` does not count.
fn is_too_costly(body: &str) -> bool {
    serde_json::from_str::<Value>(body).is_ok_and(|json| {
        json["issue"].as_array().is_some_and(|issues| {
            issues
                .iter()
                .any(|issue| issue["code"].as_str() == Some("too-costly"))
        })
    })
}

/// The `diagnostics` (else `details.text`) of each issue of an
/// OperationOutcome `body`, joined and cut to [`ERROR_DETAIL_CHARS`].
/// `None` for any other body and for an OperationOutcome with no such text.
fn operation_outcome_text(body: &str) -> Option<String> {
    let outcome: Value = serde_json::from_str(body).ok()?;
    if outcome["resourceType"] != "OperationOutcome" {
        return None;
    }
    let texts: Vec<&str> = outcome["issue"]
        .as_array()?
        .iter()
        .filter_map(|issue| {
            issue["diagnostics"]
                .as_str()
                .or_else(|| issue["details"]["text"].as_str())
        })
        .filter(|text| !text.trim().is_empty())
        .collect();
    if texts.is_empty() {
        return None;
    }
    Some(truncate_chars(&texts.join("; "), ERROR_DETAIL_CHARS))
}

/// `text` cut to at most `max` characters, with an ellipsis when cut.
fn truncate_chars(text: &str, max: usize) -> String {
    match text.char_indices().nth(max) {
        Some((at, _)) => format!("{}…", &text[..at]),
        None => text.to_string(),
    }
}

/// A single expanded code from a FHIR ValueSet expansion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpandedCode {
    /// Code system URL. May be empty.
    pub system: String,
    /// The code value.
    pub code: String,
    /// Optional human-readable display text.
    pub display: Option<String>,
}

impl ExpandedCode {
    /// Formats the code as `system|code` if a system is present, or just `code`.
    pub fn as_token(&self) -> String {
        if self.system.is_empty() {
            self.code.clone()
        } else {
            format!("{}|{}", self.system, self.code)
        }
    }
}

/// Construction options for [`TerminologyClient`].
#[derive(Debug, Clone)]
pub struct ClientOptions {
    /// Request timeout. `None` means no timeout (reqwest default).
    pub timeout: Option<Duration>,
    /// TCP connect timeout.
    pub connect_timeout: Option<Duration>,
    /// Bypass HTTP(S)_PROXY. Search uses this so an internal HTS fails fast.
    pub no_proxy: bool,
    /// Largest 2xx body read, in decoded bytes. [`u64::MAX`] means no limit.
    pub max_response_bytes: u64,
}

impl ClientOptions {
    /// REST search `:in` / `:below` / `:above` — fail fast, skip proxy.
    pub fn rest_search() -> Self {
        Self {
            timeout: Some(Duration::from_secs(10)),
            connect_timeout: Some(Duration::from_secs(2)),
            no_proxy: true,
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
        }
    }

    /// FHIRPath `%terminologies` — 30s unless the caller overrides `timeout`.
    pub fn fhirpath() -> Self {
        Self {
            timeout: Some(Duration::from_secs(30)),
            connect_timeout: None,
            no_proxy: false,
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
        }
    }

    /// Binding `$validate-code` (write path / `$validate`).
    ///
    /// The body cap is 1 MiB: the answer is a small Parameters resource.
    /// Callers may lower `max_response_bytes` further.
    pub fn validation(timeout: Duration) -> Self {
        Self {
            timeout: Some(timeout),
            connect_timeout: None,
            no_proxy: false,
            max_response_bytes: VALIDATE_CODE_MAX_RESPONSE_BYTES,
        }
    }

    /// UI ValueSet picker — sub-3s UX timeout.
    pub fn ui_expand() -> Self {
        Self {
            timeout: Some(Duration::from_millis(2500)),
            connect_timeout: None,
            no_proxy: false,
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
        }
    }
}

/// Async HTTP client for FHIR terminology operations.
#[derive(Clone)]
pub struct TerminologyClient {
    http: Client,
    base_url: String,
    max_response_bytes: u64,
}

/// The first [`ERROR_BODY_BYTES`] decoded bytes of a non-2xx response body.
async fn read_error_body(mut response: reqwest::Response) -> String {
    let mut body = Vec::new();
    while body.len() < ERROR_BODY_BYTES
        && let Ok(Some(chunk)) = response.chunk().await
    {
        let take = chunk.len().min(ERROR_BODY_BYTES - body.len());
        body.extend_from_slice(&chunk[..take]);
    }
    String::from_utf8_lossy(&body).into_owned()
}

/// How many redirects one terminology request follows within its own origin.
const MAX_SAME_ORIGIN_REDIRECTS: usize = 10;

fn same_origin_redirects() -> reqwest::redirect::Policy {
    reqwest::redirect::Policy::custom(|attempt| {
        let previous = attempt.previous();
        let stays = previous.len() <= MAX_SAME_ORIGIN_REDIRECTS
            && previous
                .first()
                .is_some_and(|first| first.origin() == attempt.url().origin());
        if stays {
            attempt.follow()
        } else {
            attempt.stop()
        }
    })
}

impl TerminologyClient {
    /// Build a client targeting `base_url` (trailing slash is stripped).
    pub fn new(base_url: impl Into<String>, options: ClientOptions) -> Self {
        let mut builder = Client::builder();
        if let Some(timeout) = options.timeout {
            builder = builder.timeout(timeout);
        }
        if let Some(connect) = options.connect_timeout {
            builder = builder.connect_timeout(connect);
        }
        if options.no_proxy {
            builder = builder.no_proxy();
        }
        // A redirect is followed only when it stays on the scheme, host and
        // port the request was sent to. Any other 3xx is returned as the
        // answer, so the call fails like any other non-2xx and nothing is
        // sent to a host the terminology server named (#3639).
        builder = builder.redirect(same_origin_redirects());
        let http = builder.build().expect("terminology HTTP client");
        Self::with_http(http, base_url).with_max_response_bytes(options.max_response_bytes)
    }

    /// These terminology operations only read data, including those sent as POST.
    /// Retry transient gateway/service failures, but preserve transport, parsing and
    /// other HTTP errors. Each attempt retains the configured HTTP client timeout.
    async fn send_with_retry(
        &self,
        request: impl Fn() -> RequestBuilder,
    ) -> Result<Response, TerminologyError> {
        let mut delays = GATEWAY_RETRY_DELAYS.into_iter();
        loop {
            let response = request()
                .send()
                .await
                .map_err(|e| TerminologyError::Network(transport_error_text(e)))?;
            // Cloudflare uses HTTP 530 for tunnel failures, including error 1033
            // when no healthy cloudflared instance can receive the request.
            if !matches!(response.status().as_u16(), 502 | 503 | 504 | 530) {
                return Ok(response);
            }
            let Some(delay) = delays.next() else {
                return Ok(response);
            };
            drop(response);
            tokio::time::sleep(delay).await;
        }
    }

    /// Wrap an existing reqwest client (tests, custom auth).
    ///
    /// The response-body limit is [`DEFAULT_MAX_RESPONSE_BYTES`]; override it
    /// with [`Self::with_max_response_bytes`].
    pub fn with_http(http: Client, base_url: impl Into<String>) -> Self {
        Self {
            http,
            base_url: base_url.into().trim_end_matches('/').to_string(),
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
        }
    }

    /// Caps a 2xx body at `max_response_bytes` decoded bytes. `0` means no limit.
    pub fn with_max_response_bytes(mut self, max_response_bytes: u64) -> Self {
        self.set_max_response_bytes(max_response_bytes);
        self
    }

    /// The 2xx body cap, in decoded bytes.
    pub fn max_response_bytes(&self) -> u64 {
        self.max_response_bytes
    }

    /// Caps a 2xx body at `max_response_bytes` decoded bytes. `0` means no limit.
    pub fn set_max_response_bytes(&mut self, max_response_bytes: u64) {
        self.max_response_bytes = if max_response_bytes == 0 {
            u64::MAX
        } else {
            max_response_bytes
        };
    }

    /// Configured terminology-server root (no trailing slash).
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// `POST {path}` with a FHIR Parameters (or other JSON) body.
    pub async fn post_json(&self, path: &str, body: &Value) -> Result<Value, TerminologyError> {
        let url = format!("{}{path}", self.base_url);
        let response = self
            .send_with_retry(|| {
                self.http
                    .post(&url)
                    .json(body)
                    .header("Content-Type", FHIR_JSON)
                    .header("Accept", FHIR_JSON)
            })
            .await?;
        self.read_json(response).await
    }

    /// `GET {path}` with query pairs.
    pub async fn get_query(
        &self,
        path: &str,
        query: &[(&str, &str)],
    ) -> Result<Value, TerminologyError> {
        let url = format!("{}{path}", self.base_url);
        let response = self
            .send_with_retry(|| self.http.get(&url).query(query).header("Accept", FHIR_JSON))
            .await?;
        self.read_json(response).await
    }

    async fn post_json_optional(
        &self,
        path: &str,
        body: &Value,
    ) -> Result<Option<Value>, TerminologyError> {
        let url = format!("{}{path}", self.base_url);
        let response = self
            .send_with_retry(|| {
                self.http
                    .post(&url)
                    .json(body)
                    .header("Content-Type", FHIR_JSON)
                    .header("Accept", FHIR_JSON)
            })
            .await?;
        self.read_json_optional(response).await
    }

    async fn get_query_optional(
        &self,
        path: &str,
        query: &[(&str, &str)],
    ) -> Result<Option<Value>, TerminologyError> {
        let url = format!("{}{path}", self.base_url);
        let response = self
            .send_with_retry(|| self.http.get(&url).query(query).header("Accept", FHIR_JSON))
            .await?;
        self.read_json_optional(response).await
    }

    /// `POST /ValueSet/$expand` by canonical URL. Cached process-wide for [`EXPAND_TTL`].
    ///
    /// Follows `expansion.total` / page size so `:in` search sees every code, not
    /// the first HTS page.
    pub async fn expand_value_set(
        &self,
        value_set_url: &str,
    ) -> Result<Vec<ExpandedCode>, TerminologyError> {
        let key = format!("post|{}|{value_set_url}", self.base_url);
        if let Some(hit) = cache_get(expand_cache(), &key, EXPAND_TTL) {
            return Ok(hit);
        }
        let codes = self
            .expand_all_pages(vec![json!({ "name": "url", "valueUri": value_set_url })])
            .await?;
        expand_cache().insert(key, (codes.clone(), Instant::now()));
        Ok(codes)
    }

    /// Inline compose `$expand` for `:below` (`is-a`) / `:above` (`generalizes`).
    pub async fn expand_subsumption(
        &self,
        system: &str,
        code: &str,
        op: &str,
    ) -> Result<Vec<ExpandedCode>, TerminologyError> {
        self.expand_all_pages(vec![json!({
            "name": "valueSet",
            "resource": {
                "resourceType": "ValueSet",
                "compose": {
                    "include": [{
                        "system": system,
                        "filter": [{ "property": "concept", "op": op, "value": code }]
                    }]
                }
            }
        })])
        .await
    }

    async fn expand_all_pages(
        &self,
        extra_params: Vec<Value>,
    ) -> Result<Vec<ExpandedCode>, TerminologyError> {
        let mut all = Vec::new();
        let mut offset: i64 = 0;
        loop {
            let mut parameter = extra_params.clone();
            parameter.push(json!({ "name": "count", "valueInteger": EXPAND_PAGE_SIZE }));
            parameter.push(json!({ "name": "offset", "valueInteger": offset }));
            let body = json!({
                "resourceType": "Parameters",
                "parameter": parameter
            });
            let value = self.post_json("/ValueSet/$expand", &body).await?;
            let page = extract_expansion_codes(&value)?;
            let total = expansion_total(&value);
            let page_len = page.len();
            all.extend(page);
            if !should_fetch_next_expand_page(page_len, all.len(), total, EXPAND_PAGE_SIZE as usize)
            {
                break;
            }
            offset = offset.saturating_add(page_len as i64);
            if all.len() >= EXPAND_COLLECT_CAP {
                break;
            }
        }
        Ok(all)
    }

    /// `GET /ValueSet/$expand`.
    pub async fn expand_get(
        &self,
        value_set_url: &str,
        extra: &[(&str, &str)],
    ) -> Result<Value, TerminologyError> {
        let mut query: Vec<(&str, &str)> = vec![("url", value_set_url)];
        query.extend_from_slice(extra);
        self.get_query("/ValueSet/$expand", &query).await
    }

    /// One page of `POST /ValueSet/$expand` as the raw expanded ValueSet.
    ///
    /// `Ok(None)` when the server answers `404` (it knows no value set at
    /// `value_set_url`). Used by SQL-on-FHIR terminology relations (#1824).
    pub async fn expand_value_set_page(
        &self,
        value_set_url: &str,
        offset: usize,
        count: usize,
    ) -> Result<Option<Value>, TerminologyError> {
        let body = json!({
            "resourceType": "Parameters",
            "parameter": [
                {"name": "url", "valueUri": value_set_url},
                {"name": "offset", "valueInteger": offset},
                {"name": "count", "valueInteger": count}
            ]
        });
        self.post_json_optional("/ValueSet/$expand", &body).await
    }

    /// `GET /ConceptMap?url=` (and optional `|version`) — first ConceptMap in
    /// the search Bundle, or `Ok(None)` on 404 / empty.
    pub async fn find_concept_map(
        &self,
        canonical: &str,
    ) -> Result<Option<Value>, TerminologyError> {
        let (url, version) = match canonical.split_once('|') {
            Some((url, version)) => (url, Some(version)),
            None => (canonical, None),
        };
        let mut query = vec![("url", url)];
        if let Some(version) = version {
            query.push(("version", version));
        }
        let Some(bundle) = self.get_query_optional("/ConceptMap", &query).await? else {
            return Ok(None);
        };
        Ok(bundle
            .get("entry")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|entry| entry.get("resource"))
            .find(|r| r.get("resourceType").and_then(Value::as_str) == Some("ConceptMap"))
            .cloned())
    }

    /// `POST /ValueSet/$validate-code`, returning the Parameters `result` boolean.
    ///
    /// Cached process-wide under `cache_key` for [`VALIDATE_TTL`].
    pub async fn validate_code_bool(
        &self,
        cache_key: &str,
        body: &Value,
    ) -> Result<bool, TerminologyError> {
        if let Some(hit) = cache_get(validate_cache(), cache_key, VALIDATE_TTL) {
            return Ok(hit);
        }
        let value = self.post_json("/ValueSet/$validate-code", body).await?;
        let verdict = parameters_result_bool(&value)?;
        validate_cache().insert(cache_key.to_string(), (verdict, Instant::now()));
        Ok(verdict)
    }

    async fn read_json(&self, mut response: reqwest::Response) -> Result<Value, TerminologyError> {
        if !response.status().is_success() {
            let status = response.status().as_u16();
            let body = read_error_body(response).await;
            return Err(server_error_from_body(status, &body));
        }
        let max_bytes = self.max_response_bytes;
        if response
            .content_length()
            .is_some_and(|declared| declared > max_bytes)
        {
            return Err(TerminologyError::ResponseTooLarge { limit: max_bytes });
        }
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|e| TerminologyError::Network(transport_error_text(e)))?
        {
            if (body.len() as u64).saturating_add(chunk.len() as u64) > max_bytes {
                return Err(TerminologyError::ResponseTooLarge { limit: max_bytes });
            }
            body.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&body).map_err(|e| TerminologyError::Parse(e.to_string()))
    }

    async fn read_json_optional(
        &self,
        response: reqwest::Response,
    ) -> Result<Option<Value>, TerminologyError> {
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        self.read_json(response).await.map(Some)
    }
}

/// Pull `ExpandedCode` rows from a ValueSet `expansion.contains` array.
///
/// FHIR lets an empty expansion omit `contains` (`{"expansion": {"total": 0}}`).
/// That is an empty expansion, `Ok(vec![])`, which search turns into a filter
/// that matches nothing (#3466). It is a [`TerminologyError::Parse`] when the
/// body is not a ValueSet, has no `expansion` object, has a `contains` that is
/// not an array, or omits `contains` while `total` says codes exist.
pub fn extract_expansion_codes(value: &Value) -> Result<Vec<ExpandedCode>, TerminologyError> {
    if value.get("resourceType").and_then(Value::as_str) != Some("ValueSet") {
        return Err(TerminologyError::Parse(
            "ValueSet expansion response is not a ValueSet".to_string(),
        ));
    }
    let expansion = value
        .get("expansion")
        .and_then(Value::as_object)
        .ok_or_else(|| {
            TerminologyError::Parse("ValueSet expansion response is missing /expansion".to_string())
        })?;
    let contains: &[Value] = match expansion.get("contains") {
        Some(contains) => contains.as_array().ok_or_else(|| {
            TerminologyError::Parse(
                "ValueSet expansion response has a /expansion/contains that is not an array"
                    .to_string(),
            )
        })?,
        None => match expansion.get("total").and_then(Value::as_u64) {
            Some(total) if total > 0 => {
                return Err(TerminologyError::Parse(format!(
                    "ValueSet expansion response has no /expansion/contains but a total of {total}"
                )));
            }
            _ => &[],
        },
    };

    let mut codes = Vec::with_capacity(contains.len());
    for entry in contains {
        let code = entry
            .get("code")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        if code.is_empty() {
            continue;
        }
        let system = entry
            .get("system")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let display = entry
            .get("display")
            .and_then(|v| v.as_str())
            .map(str::to_string);
        codes.push(ExpandedCode {
            system,
            code,
            display,
        });
    }
    Ok(codes)
}

/// `expansion.total` when the server reports how many codes exist across pages.
pub fn expansion_total(value: &Value) -> Option<usize> {
    value.pointer("/expansion/total").and_then(|v| {
        v.as_u64()
            .map(|n| n as usize)
            .or_else(|| v.as_i64().and_then(|n| usize::try_from(n).ok()))
    })
}

/// Whether another `$expand` page is needed after collecting `collected` codes.
pub fn should_fetch_next_expand_page(
    page_len: usize,
    collected: usize,
    total: Option<usize>,
    page_size: usize,
) -> bool {
    if page_len == 0 {
        return false;
    }
    if let Some(total) = total {
        return collected < total;
    }
    page_len >= page_size
}

/// `Parameters.parameter[name=result].valueBoolean`.
pub fn parameters_result_bool(body: &Value) -> Result<bool, TerminologyError> {
    body.get("parameter")
        .and_then(Value::as_array)
        .and_then(|params| {
            params
                .iter()
                .find(|p| p.get("name").and_then(Value::as_str) == Some("result"))
        })
        .and_then(|p| p.get("valueBoolean"))
        .and_then(Value::as_bool)
        .ok_or_else(|| TerminologyError::Parse("no boolean 'result' parameter in response".into()))
}

/// Drops the process-wide expand and validate caches.
///
/// Test servers reuse loopback ports within the cache TTL, so a later test
/// can be answered with the previous owner's expansion. Production callers
/// do not need this.
#[doc(hidden)]
pub fn clear_caches() {
    expand_cache().clear();
    validate_cache().clear();
}

fn expand_cache() -> &'static DashMap<String, (Vec<ExpandedCode>, Instant)> {
    static CACHE: OnceLock<DashMap<String, (Vec<ExpandedCode>, Instant)>> = OnceLock::new();
    CACHE.get_or_init(DashMap::new)
}

fn validate_cache() -> &'static DashMap<String, (bool, Instant)> {
    static CACHE: OnceLock<DashMap<String, (bool, Instant)>> = OnceLock::new();
    CACHE.get_or_init(DashMap::new)
}

fn cache_get<T: Clone>(
    cache: &DashMap<String, (T, Instant)>,
    key: &str,
    ttl: Duration,
) -> Option<T> {
    let entry = cache.get(key)?;
    let (value, at) = entry.clone();
    if at.elapsed() < ttl {
        Some(value)
    } else {
        drop(entry);
        cache.remove(key);
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_two_codes() {
        let response = json!({
            "resourceType": "ValueSet",
            "expansion": {
                "total": 2,
                "contains": [
                    {"system": "http://example.org/cs", "code": "A", "display": "Alpha"},
                    {"system": "http://example.org/cs", "code": "B", "display": "Beta"}
                ]
            }
        });
        let codes = extract_expansion_codes(&response).unwrap();
        assert_eq!(codes.len(), 2);
        assert_eq!(codes[0].code, "A");
        assert_eq!(codes[0].display.as_deref(), Some("Alpha"));
        assert_eq!(codes[1].code, "B");
    }

    #[test]
    fn extract_empty_expansion() {
        let response = json!({
            "resourceType": "ValueSet",
            "expansion": { "total": 0, "contains": [] }
        });
        assert!(extract_expansion_codes(&response).unwrap().is_empty());
    }

    #[test]
    fn extract_empty_expansion_without_contains() {
        let response = json!({
            "resourceType": "ValueSet",
            "expansion": { "total": 0 }
        });
        assert!(extract_expansion_codes(&response).unwrap().is_empty());
    }

    #[test]
    fn extract_positive_total_without_contains_is_parse_error() {
        let response = json!({
            "resourceType": "ValueSet",
            "expansion": { "total": 3 }
        });
        assert!(matches!(
            extract_expansion_codes(&response),
            Err(TerminologyError::Parse(_))
        ));
    }

    #[test]
    fn extract_missing_expansion() {
        let response = json!({"resourceType": "ValueSet"});
        assert!(matches!(
            extract_expansion_codes(&response),
            Err(TerminologyError::Parse(_))
        ));
    }

    #[test]
    fn extract_skips_empty_codes() {
        let response = json!({
            "resourceType": "ValueSet",
            "expansion": {
                "contains": [
                    {"system": "http://example.org/cs", "code": ""},
                    {"system": "http://example.org/cs", "code": "X"}
                ]
            }
        });
        let codes = extract_expansion_codes(&response).unwrap();
        assert_eq!(codes.len(), 1);
        assert_eq!(codes[0].code, "X");
    }

    #[test]
    fn as_token_with_and_without_system() {
        let with = ExpandedCode {
            system: "http://snomed.info/sct".into(),
            code: "73211009".into(),
            display: None,
        };
        assert_eq!(with.as_token(), "http://snomed.info/sct|73211009");
        let bare = ExpandedCode {
            system: String::new(),
            code: "active".into(),
            display: None,
        };
        assert_eq!(bare.as_token(), "active");
    }

    #[test]
    fn max_response_bytes_parsing_rules() {
        assert_eq!(parse_max_response_bytes(None), DEFAULT_MAX_RESPONSE_BYTES);
        assert_eq!(parse_max_response_bytes(Some("1048576")), 1_048_576);
        assert_eq!(parse_max_response_bytes(Some(" 2048 ")), 2048);
        assert_eq!(parse_max_response_bytes(Some("0")), u64::MAX);
        assert_eq!(
            parse_max_response_bytes(Some("nope")),
            DEFAULT_MAX_RESPONSE_BYTES
        );
    }

    #[test]
    fn server_error_keeps_outcome_text_and_too_costly() {
        let err = server_error_from_body(
            422,
            r#"{"resourceType":"OperationOutcome","issue":[{"code":"too-costly","diagnostics":"expansion exceeds the limit"}]}"#,
        );
        match err {
            TerminologyError::ServerError {
                status: 422,
                detail: Some(detail),
                too_costly: true,
            } => assert!(detail.contains("expansion exceeds the limit")),
            other => panic!("{other:?}"),
        }
        let html = server_error_from_body(502, "<html>gateway</html>");
        assert!(matches!(
            html,
            TerminologyError::ServerError {
                status: 502,
                detail: None,
                too_costly: false,
            }
        ));
    }

    #[test]
    fn client_trims_trailing_slash() {
        let client = TerminologyClient::new("http://localhost:9091/", ClientOptions::rest_search());
        assert_eq!(client.base_url(), "http://localhost:9091");
    }

    #[tokio::test]
    async fn network_error_omits_the_url_query() {
        let client = TerminologyClient::new(
            "http://127.0.0.1:1?token=QUERY-SECRET",
            ClientOptions::rest_search(),
        );
        let err = client
            .expand_value_set("http://hl7.org/fhir/ValueSet/administrative-gender")
            .await
            .expect_err("nothing listens on port 1");
        let message = err.to_string();
        assert!(matches!(err, TerminologyError::Network(_)), "{message}");
        assert!(!message.contains("SECRET"), "query leaked: {message}");
        assert!(message.contains("127.0.0.1:1"), "{message}");
    }

    #[test]
    fn expansion_total_reads_integer() {
        let body = json!({ "expansion": { "total": 546, "contains": [] } });
        assert_eq!(expansion_total(&body), Some(546));
        assert_eq!(expansion_total(&json!({"expansion": {}})), None);
    }

    #[test]
    fn next_expand_page_follows_total_not_page_size() {
        assert!(!should_fetch_next_expand_page(16, 16, Some(16), 10_000));
        assert!(should_fetch_next_expand_page(16, 16, Some(546), 10_000));
        assert!(!should_fetch_next_expand_page(0, 0, Some(546), 10_000));
        assert!(should_fetch_next_expand_page(10_000, 10_000, None, 10_000));
        assert!(!should_fetch_next_expand_page(8, 8, None, 10_000));
    }

    #[test]
    fn parameters_result_bool_reads_result() {
        let body = json!({
            "resourceType": "Parameters",
            "parameter": [
                { "name": "result", "valueBoolean": true },
                { "name": "message", "valueString": "ok" }
            ]
        });
        assert!(parameters_result_bool(&body).unwrap());
    }
}
