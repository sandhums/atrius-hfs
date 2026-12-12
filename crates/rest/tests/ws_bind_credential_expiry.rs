//! A stream bound on `/ws/subscriptions/bind` lives no longer than the bearer
//! token that authorized the upgrade: the server closes it with code 1008 and
//! the reason `credential-expired` when that token expires, and delivers
//! nothing to it afterwards.
//!
//! It lives no longer than the longest lifetime a stream may have either
//! (`HFS_SUBSCRIPTION_WS_MAX_STREAM_LIFETIME_SECS`, #3556): whichever comes
//! first ends it, and the longest lifetime ends it with the reason
//! `stream-lifetime-exceeded`, also with authentication disabled.
//!
//! The routes are served without the authentication middleware; a layer puts
//! the `Principal` that middleware would have produced into the request
//! extensions.
#![cfg(feature = "subscriptions")]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
use futures::{SinkExt, StreamExt};
use helios_auth::Principal;
use helios_fhir::FhirVersion;
use helios_persistence::backends::sqlite::SqliteBackend;
use helios_persistence::tenant::TenantId;
use helios_rest::{AppState, ServerConfig};
use helios_subscriptions::{
    ResourceEvent, ResourceEventType, SubscriptionConfig, SubscriptionEngine,
};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

type Client = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// The tenant `ServerConfig::for_testing()` resolves requests to.
const TENANT_ID: &str = "test-tenant";
const TOPIC_URL: &str = "http://example.org/topic/encounter-create";
const SUBSCRIPTION_ID: &str = "sub-ws-1";

/// Close code and reason of the frame that ended a connection.
type Closed = Option<(u16, String)>;

fn credential_expired() -> Closed {
    Some((1008, "credential-expired".to_string()))
}

fn stream_lifetime_exceeded() -> Closed {
    Some((1008, "stream-lifetime-exceeded".to_string()))
}

fn principal_at(expires_at: chrono::DateTime<Utc>) -> Principal {
    Principal {
        subject: "client-1".to_string(),
        issuer: "https://issuer.example".to_string(),
        expires_at,
        ..Default::default()
    }
}

fn principal(expires_in: chrono::Duration) -> Principal {
    principal_at(Utc::now() + expires_in)
}

/// The upgrade's token expiry, read when the request arrives. [`ArmedExpiry::arm`]
/// moves it, so work done before the bind (topic registration under a loaded
/// suite) does not use up the lifetime the test is measuring.
#[derive(Clone)]
struct ArmedExpiry(Arc<Mutex<chrono::DateTime<Utc>>>);

impl ArmedExpiry {
    fn arm(&self, expires_in: chrono::Duration) {
        *self.0.lock().expect("expiry") = Utc::now() + expires_in;
    }
}

/// Serves the FHIR routes with a subscription engine on a loopback port. Every
/// request carries a principal whose token expires `expires_in` after the
/// server starts (already expired when negative), as it would behind the
/// authentication middleware; `None` serves them with authentication disabled.
/// The returned clock is present when a principal is, and [`ArmedExpiry::arm`]
/// moves that expiry. `max_stream_lifetime` is the longest a bound stream may
/// live (`HFS_SUBSCRIPTION_WS_MAX_STREAM_LIFETIME_SECS`).
async fn serve_with(
    expires_in: Option<chrono::Duration>,
    max_stream_lifetime: Duration,
) -> (
    std::net::SocketAddr,
    Arc<SubscriptionEngine>,
    Option<ArmedExpiry>,
) {
    let backend = Arc::new(SqliteBackend::in_memory().expect("in-memory sqlite"));
    backend.init_schema().expect("init schema");
    let config = SubscriptionConfig {
        supported_channel_types: vec!["websocket".to_string()],
        ws_max_stream_lifetime: max_stream_lifetime,
        ..Default::default()
    };
    let engine = Arc::new(SubscriptionEngine::new(
        config,
        "http://localhost".to_string(),
    ));
    let state = AppState::new(backend, ServerConfig::for_testing())
        .with_subscription_engine(Arc::clone(&engine));
    let app = helios_rest::routing::fhir_routes::create_routes(state);
    let expiry =
        expires_in.map(|expires_in| ArmedExpiry(Arc::new(Mutex::new(Utc::now() + expires_in))));
    let app = match &expiry {
        Some(expiry) => {
            let expires_at = Arc::clone(&expiry.0);
            app.layer(axum::middleware::from_fn(
                move |mut request: axum::extract::Request, next: axum::middleware::Next| {
                    let expires_at = Arc::clone(&expires_at);
                    async move {
                        let expires_at = *expires_at.lock().expect("expiry");
                        request.extensions_mut().insert(principal_at(expires_at));
                        next.run(request).await
                    }
                },
            ))
        }
        None => app,
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let addr = listener.local_addr().expect("local addr");
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve");
    });
    (addr, engine, expiry)
}

async fn serve(
    expires_in: Option<chrono::Duration>,
) -> (
    std::net::SocketAddr,
    Arc<SubscriptionEngine>,
    Option<ArmedExpiry>,
) {
    serve_with(
        expires_in,
        SubscriptionConfig::default().ws_max_stream_lifetime,
    )
    .await
}

async fn serve_with_stream_lifetime(
    principal: Option<Principal>,
    max_stream_lifetime: Duration,
) -> (std::net::SocketAddr, Arc<SubscriptionEngine>) {
    let expires_in = principal.map(|p| p.expires_at - Utc::now());
    let (addr, engine, _) = serve_with(expires_in, max_stream_lifetime).await;
    (addr, engine)
}

async fn connect(addr: std::net::SocketAddr) -> Client {
    let (socket, _) =
        tokio_tungstenite::connect_async(format!("ws://{addr}/ws/subscriptions/bind"))
            .await
            .expect("upgrade");
    socket
}

/// Reads until the server closes the connection and returns the code and
/// reason of its close frame, or `None` if it ended without one. Frames that
/// are not a close are skipped.
async fn closed(socket: &mut Client) -> Closed {
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(frame) = socket.next().await {
            match frame {
                Ok(Message::Close(Some(close))) => {
                    return Some((close.code.into(), close.reason.to_string()));
                }
                Ok(Message::Close(None)) | Err(_) => return None,
                Ok(_) => {}
            }
        }
        None
    })
    .await
    .expect("the server ends the connection")
}

fn event(resource_type: &str, id: &str, resource: Value) -> ResourceEvent {
    ResourceEvent {
        tenant_id: TenantId::new(TENANT_ID),
        fhir_version: FhirVersion::default(),
        resource_type: resource_type.to_string(),
        resource_id: id.to_string(),
        version_id: "1".to_string(),
        event_type: ResourceEventType::Create,
        resource: Some(resource),
        previous_resource: None,
        timestamp: Utc::now(),
    }
}

/// Registers a topic and a websocket Subscription on it (R4 backport shapes,
/// the default FHIR version) and returns a binding token for the Subscription.
async fn binding_token(engine: &SubscriptionEngine) -> String {
    engine
        .on_resource_event(event(
            "Basic",
            "topic-1",
            json!({
                "resourceType": "Basic",
                "id": "topic-1",
                "code": {
                    "coding": [{
                        "system": "http://hl7.org/fhir/fhir-types",
                        "code": "SubscriptionTopic"
                    }]
                },
                "extension": [{
                    "url": "http://hl7.org/fhir/5.0/StructureDefinition/extension-SubscriptionTopic.url",
                    "valueUri": TOPIC_URL
                }, {
                    "url": "http://hl7.org/fhir/4.3/StructureDefinition/extension-SubscriptionTopic.resourceTrigger",
                    "extension": [{
                        "url": "resource",
                        "valueUri": "http://hl7.org/fhir/StructureDefinition/Encounter"
                    }, {
                        "url": "supportedInteraction",
                        "valueCode": "create"
                    }]
                }]
            }),
        ))
        .await;
    engine
        .on_resource_event(event(
            "Subscription",
            SUBSCRIPTION_ID,
            json!({
                "resourceType": "Subscription",
                "id": SUBSCRIPTION_ID,
                "status": "requested",
                "criteria": TOPIC_URL,
                "channel": {
                    "type": "websocket",
                    "payload": "application/fhir+json"
                }
            }),
        ))
        .await;
    assert!(
        engine
            .manager()
            .get_subscription(TENANT_ID, SUBSCRIPTION_ID)
            .is_some(),
        "the websocket Subscription is registered"
    );
    engine
        .ws_token_manager()
        .generate_token(TENANT_ID, SUBSCRIPTION_ID)
        .expect("a binding token is issued")
        .0
}

/// Sends the bind message and reads the handshake notification that answers
/// an accepted bind.
async fn bind(socket: &mut Client, token: &str) {
    socket
        .send(Message::Text(format!("bind-with-token {token}").into()))
        .await
        .expect("send bind message");
    let handshake = tokio::time::timeout(Duration::from_secs(5), socket.next())
        .await
        .expect("handshake arrives");
    assert!(
        matches!(handshake, Some(Ok(Message::Text(_)))),
        "the bind is accepted and answered with the handshake notification, got {handshake:?}"
    );
}

/// Waits for the server to drop the subscription's last bound client.
async fn no_client_is_bound(engine: &SubscriptionEngine) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while engine.ws_manager().client_count(TENANT_ID, SUBSCRIPTION_ID) != 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the expired client is removed from the manager");
}

#[tokio::test]
async fn a_bound_stream_is_closed_when_its_token_expires() {
    let (addr, engine, expiry) = serve(Some(chrono::Duration::seconds(2))).await;
    let token = binding_token(&engine).await;
    // The two seconds start at the upgrade, after topic registration.
    expiry
        .expect("the principal has an expiry")
        .arm(chrono::Duration::seconds(5));
    let mut socket = connect(addr).await;

    bind(&mut socket, &token).await;
    assert_eq!(
        engine.ws_manager().client_count(TENANT_ID, SUBSCRIPTION_ID),
        1
    );

    assert_eq!(closed(&mut socket).await, credential_expired());
    no_client_is_bound(&engine).await;
    assert_eq!(
        engine.ws_manager().send_to_subscription(
            TENANT_ID,
            SUBSCRIPTION_ID,
            &json!({"resourceType": "Bundle"})
        ),
        0,
        "nothing is delivered for the expired bind"
    );
}

#[tokio::test]
async fn a_bind_with_an_expired_token_is_refused() {
    let (addr, engine, _) = serve(Some(chrono::Duration::seconds(-1))).await;
    let token = binding_token(&engine).await;
    let mut socket = connect(addr).await;

    socket
        .send(Message::Text(format!("bind-with-token {token}").into()))
        .await
        .expect("send bind message");

    let first = tokio::time::timeout(Duration::from_secs(5), socket.next())
        .await
        .expect("the server answers the bind");
    match first {
        Some(Ok(Message::Close(Some(close)))) => {
            assert_eq!(u16::from(close.code), 1008);
            assert_eq!(close.reason.to_string(), "credential-expired");
        }
        other => panic!("expected the close frame and no handshake, got {other:?}"),
    }
    assert_eq!(
        engine.ws_manager().client_count(TENANT_ID, SUBSCRIPTION_ID),
        0
    );
}

#[tokio::test]
async fn a_stream_stays_open_while_its_token_is_valid_or_there_is_none() {
    for expires_in in [Some(chrono::Duration::hours(1)), None] {
        let (addr, engine, _) = serve(expires_in).await;
        let token = binding_token(&engine).await;
        let mut socket = connect(addr).await;

        bind(&mut socket, &token).await;

        assert!(
            tokio::time::timeout(Duration::from_millis(1500), socket.next())
                .await
                .is_err(),
            "the server neither closes the stream nor sends anything further"
        );
        assert_eq!(
            engine.ws_manager().client_count(TENANT_ID, SUBSCRIPTION_ID),
            1
        );
    }
}

#[tokio::test]
async fn a_stream_whose_token_outlives_the_longest_lifetime_is_closed_at_that_lifetime() {
    let (addr, engine) = serve_with_stream_lifetime(
        Some(principal(chrono::Duration::hours(1))),
        Duration::from_millis(700),
    )
    .await;
    let token = binding_token(&engine).await;
    let mut socket = connect(addr).await;

    bind(&mut socket, &token).await;
    assert_eq!(
        engine.ws_manager().client_count(TENANT_ID, SUBSCRIPTION_ID),
        1
    );

    assert_eq!(closed(&mut socket).await, stream_lifetime_exceeded());
    no_client_is_bound(&engine).await;
    assert_eq!(
        engine.ws_manager().send_to_subscription(
            TENANT_ID,
            SUBSCRIPTION_ID,
            &json!({"resourceType": "Bundle"})
        ),
        0,
        "nothing is delivered for the bind past its lifetime"
    );
}

#[tokio::test]
async fn a_token_that_expires_before_the_longest_lifetime_closes_the_stream_as_expired() {
    let (addr, engine, expiry) =
        serve_with(Some(chrono::Duration::seconds(2)), Duration::from_secs(30)).await;
    let token = binding_token(&engine).await;
    // The two seconds start at the upgrade, after topic registration.
    expiry
        .expect("the principal has an expiry")
        .arm(chrono::Duration::seconds(2));
    let mut socket = connect(addr).await;

    bind(&mut socket, &token).await;

    assert_eq!(closed(&mut socket).await, credential_expired());
    no_client_is_bound(&engine).await;
}

#[tokio::test]
async fn a_stream_bound_without_a_token_is_closed_at_the_longest_lifetime() {
    let (addr, engine) = serve_with_stream_lifetime(None, Duration::from_millis(700)).await;
    let token = binding_token(&engine).await;
    let mut socket = connect(addr).await;

    bind(&mut socket, &token).await;
    assert_eq!(
        engine.ws_manager().client_count(TENANT_ID, SUBSCRIPTION_ID),
        1
    );

    assert_eq!(closed(&mut socket).await, stream_lifetime_exceeded());
    no_client_is_bound(&engine).await;
}
