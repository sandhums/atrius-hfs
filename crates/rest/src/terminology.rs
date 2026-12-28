//! Terminology service client for HFS/HTS integration.
//!
//! Thin REST-layer wrapper around [`helios_terminology_client`] used by the
//! FHIR search handler to resolve `:in` / `:below` / `:above` via `$expand`,
//! and by SQL-on-FHIR terminology relations (#1824) for paged `$expand` and
//! ConceptMap lookup. Configure the server with `HFS_TERMINOLOGY_SERVER`.
//!
//! A client's terminology operation is forwarded with [`TerminologyServiceClient::forward`]
//! (#4230). Search keeps the shared client's REST-search profile and paged
//! `$expand`; forwarding uses a 30-second timeout because the caller asked for
//! the operation itself.

use serde_json::{Value, json};

#[cfg(test)]
pub(crate) use helios_terminology_client::server_error_from_body;
pub use helios_terminology_client::{ExpandedCode, TerminologyError};

use helios_persistence::core::bulk_submit_input::redact_urls_in;

/// How much of a non-2xx forwarded response body is read, in bytes.
const ERROR_BODY_BYTES: usize = 64 * 1024;

/// How many redirects one terminology request follows within its own origin.
const MAX_SAME_ORIGIN_REDIRECTS: usize = 10;

/// A redirect is followed only when it stays on the scheme, host and port the
/// request was sent to. Any other 3xx is returned as the answer, so the call
/// fails like any other non-2xx and nothing is sent to a host the terminology
/// server named (#3639).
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

/// Drops the process-wide terminology caches. Loopback test servers reuse
/// ports inside the cache TTL, and the next test would otherwise be answered
/// with the previous server's expansion.
#[doc(hidden)]
pub fn clear_shared_caches() {
    helios_terminology_client::clear_caches();
}

/// The inputs of a terminology operation forwarded for a client.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ForwardedInputs {
    /// Sent as the query of a `GET`.
    Query(Vec<(String, String)>),
    /// Sent as the `parameter` array of a `POST`ed `Parameters`.
    Parameters(Vec<Value>),
}

/// Why a forwarded operation has no answer.
#[derive(Debug)]
pub(crate) enum ForwardError {
    /// The terminology server answered with a non-2xx status. `body` is what
    /// was read of the response, at most [`ERROR_BODY_BYTES`].
    Answered { status: u16, body: String },
    /// There is no usable answer.
    Failed(TerminologyError),
}

/// `text` cut to at most `max` characters, with an ellipsis when cut.
pub(crate) fn truncate_chars(text: &str, max: usize) -> String {
    match text.char_indices().nth(max) {
        Some((at, _)) => format!("{}…", &text[..at]),
        None => text.to_string(),
    }
}

/// Async HTTP client for FHIR terminology server operations used by search
/// and by forwarded terminology operations.
#[derive(Clone)]
pub struct TerminologyServiceClient {
    inner: helios_terminology_client::TerminologyClient,
    /// Present on the forwarding client: a 30s reqwest client that can send
    /// `Accept-Language` and keep a non-2xx body for the caller.
    forward_http: Option<reqwest::Client>,
    max_response_bytes: u64,
}

impl TerminologyServiceClient {
    /// Creates a new client targeting the given base URL.
    ///
    /// Trailing slashes are trimmed. Uses the shared client's REST-search
    /// profile: 10s timeout, 2s connect, `no_proxy`, and a 2xx body cap of
    /// `HFS_TERMINOLOGY_MAX_RESPONSE_BYTES` (default 64 MiB; `0` is no limit).
    pub fn new(base_url: String) -> Self {
        Self::with_timeout(base_url, std::time::Duration::from_secs(10), false)
    }

    /// The client for operations forwarded on behalf of a client (#4230): as
    /// [`new`](Self::new), but a request may take 30 seconds, because the
    /// caller asked for the operation itself and a large expansion is slow.
    pub(crate) fn for_forwarding(base_url: String) -> Self {
        Self::with_timeout(base_url, std::time::Duration::from_secs(30), true)
    }

    fn with_timeout(base_url: String, timeout: std::time::Duration, forwarding: bool) -> Self {
        let mut options = helios_terminology_client::ClientOptions::rest_search();
        options.timeout = Some(timeout);
        options.max_response_bytes = helios_terminology_client::parse_max_response_bytes(
            std::env::var("HFS_TERMINOLOGY_MAX_RESPONSE_BYTES")
                .ok()
                .as_deref(),
        );
        let max_response_bytes = options.max_response_bytes;
        let forward_http = forwarding.then(|| {
            reqwest::Client::builder()
                .redirect(same_origin_redirects())
                .timeout(timeout)
                .connect_timeout(std::time::Duration::from_secs(2))
                .no_proxy()
                .build()
                .expect("terminology HTTP client")
        });
        Self {
            inner: helios_terminology_client::TerminologyClient::new(base_url, options),
            forward_http,
            max_response_bytes,
        }
    }

    /// Returns the configured base URL.
    pub fn base_url(&self) -> &str {
        self.inner.base_url()
    }

    /// Expands a ValueSet by URL and returns the codes in its expansion.
    pub async fn expand_value_set(
        &self,
        value_set_url: &str,
    ) -> Result<Vec<ExpandedCode>, TerminologyError> {
        self.inner.expand_value_set(value_set_url).await
    }

    /// Expands the concepts subsumed by (or subsuming) a code.
    ///
    /// - `op = "is-a"` returns the code and all its descendants (`:below`).
    /// - `op = "generalizes"` returns the code and all its ancestors (`:above`).
    pub async fn expand_subsumption(
        &self,
        system: &str,
        code: &str,
        op: &str,
    ) -> Result<Vec<ExpandedCode>, TerminologyError> {
        self.inner.expand_subsumption(system, code, op).await
    }

    /// Fetches one page of a ValueSet expansion as the raw expanded ValueSet:
    /// `POST {base_url}/ValueSet/$expand` with `url`, `offset` and `count`.
    ///
    /// Returns `Ok(None)` when the server answers `404` (it knows no value set
    /// at `value_set_url`). Used by SQL-on-FHIR terminology relations (#1824),
    /// which need nesting, `abstract`, `version` and `inactive` intact.
    pub async fn expand_value_set_page(
        &self,
        value_set_url: &str,
        offset: usize,
        count: usize,
    ) -> Result<Option<Value>, TerminologyError> {
        self.inner
            .expand_value_set_page(value_set_url, offset, count)
            .await
    }

    /// Looks up a ConceptMap by canonical (`url`, or `url|version`) with
    /// `GET {base_url}/ConceptMap?url=…[&version=…]`.
    ///
    /// Returns `Ok(None)` when no map matches, and the first match otherwise
    /// (a server holding several versions of an unversioned canonical decides
    /// the order).
    pub async fn find_concept_map(
        &self,
        canonical: &str,
    ) -> Result<Option<Value>, TerminologyError> {
        self.inner.find_concept_map(canonical).await
    }

    /// Sends a client's operation to `{base_url}/{path}` and returns the
    /// resource it answers with.
    ///
    /// Only the inputs and `accept_language` are sent: the caller's
    /// credentials and other headers stay here.
    pub(crate) async fn forward(
        &self,
        path: &str,
        inputs: &ForwardedInputs,
        accept_language: Option<&str>,
    ) -> Result<Value, ForwardError> {
        let http = self.forward_http.as_ref().ok_or_else(|| {
            ForwardError::Failed(TerminologyError::Network(
                "terminology forwarding client is not configured".into(),
            ))
        })?;
        let endpoint = format!("{}/{path}", self.base_url());
        let mut request = match inputs {
            ForwardedInputs::Query(pairs) => http.get(&endpoint).query(pairs),
            ForwardedInputs::Parameters(parameters) => {
                let mut body = json!({ "resourceType": "Parameters" });
                // FHIR allows no empty array.
                if !parameters.is_empty() {
                    body["parameter"] = json!(parameters);
                }
                http.post(&endpoint)
                    .header("Content-Type", "application/fhir+json")
                    .json(&body)
            }
        }
        .header("Accept", "application/fhir+json");
        if let Some(language) = accept_language {
            request = request.header("Accept-Language", language);
        }
        let response = request.send().await.map_err(|e| {
            ForwardError::Failed(TerminologyError::Network(redact_urls_in(&e.to_string())))
        })?;
        let status = response.status();
        if !status.is_success() {
            return Err(ForwardError::Answered {
                status: status.as_u16(),
                body: read_error_body(response).await,
            });
        }
        read_json(response, self.max_response_bytes)
            .await
            .map_err(ForwardError::Failed)
    }
}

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

async fn read_json(response: reqwest::Response, max_bytes: u64) -> Result<Value, TerminologyError> {
    let mut body = Vec::new();
    let mut response = response;
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|e| TerminologyError::Network(redact_urls_in(&e.to_string())))?
    {
        if max_bytes != u64::MAX
            && (body.len() as u64).saturating_add(chunk.len() as u64) > max_bytes
        {
            return Err(TerminologyError::ResponseTooLarge { limit: max_bytes });
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).map_err(|e| TerminologyError::Parse(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_client_trims_trailing_slash() {
        let client = TerminologyServiceClient::new("http://localhost:9091/".to_string());
        assert_eq!(client.base_url(), "http://localhost:9091");
    }

    #[test]
    fn test_client_no_trailing_slash() {
        let client = TerminologyServiceClient::new("http://localhost:9091".to_string());
        assert_eq!(client.base_url(), "http://localhost:9091");
    }

    /// A request error names the URL it failed on; the configured base URL's
    /// query must not come along with it (#2149).
    #[tokio::test]
    async fn test_network_error_omits_the_url_query() {
        // Port 1 on loopback refuses the connection immediately.
        let client =
            TerminologyServiceClient::new("http://127.0.0.1:1?token=QUERY-SECRET".to_string());
        let err = client
            .expand_value_set("http://hl7.org/fhir/ValueSet/administrative-gender")
            .await
            .expect_err("nothing listens on port 1");
        let message = err.to_string();
        assert!(matches!(err, TerminologyError::Network(_)), "{message}");
        assert!(!message.contains("SECRET"), "query leaked: {message}");
        // reqwest names the URL; it is still there, redacted.
        assert!(message.contains("127.0.0.1:1"), "{message}");
    }
}
