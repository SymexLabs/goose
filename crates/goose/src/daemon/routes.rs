use std::sync::Arc;
use std::time::Duration;

use axum::extract::rejection::{JsonRejection, QueryRejection};
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures::StreamExt;
use serde::Deserialize;

use super::protocol::{
    Command, CommandAccepted, CreateSession, DaemonError, EventId, SessionInfo, SessionSettings,
    UpdateSettings,
};
use super::DaemonHub;

const MAX_BODY_BYTES: usize = 10 * 1024 * 1024;
const KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(15);

struct ApiError {
    status: StatusCode,
    message: String,
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(serde_json::json!({ "error": self.message })),
        )
            .into_response()
    }
}

impl From<DaemonError> for ApiError {
    fn from(error: DaemonError) -> Self {
        let status = match &error {
            DaemonError::NotFound(_) => StatusCode::NOT_FOUND,
            DaemonError::Invalid(_) => StatusCode::BAD_REQUEST,
            DaemonError::Conflict(_) => StatusCode::CONFLICT,
            DaemonError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        Self {
            status,
            message: error.to_string(),
        }
    }
}

impl From<JsonRejection> for ApiError {
    fn from(rejection: JsonRejection) -> Self {
        let status = match &rejection {
            JsonRejection::JsonDataError(_) => StatusCode::BAD_REQUEST,
            other => other.status(),
        };
        Self {
            status,
            message: rejection.body_text(),
        }
    }
}

impl From<QueryRejection> for ApiError {
    fn from(rejection: QueryRejection) -> Self {
        Self {
            status: rejection.status(),
            message: rejection.body_text(),
        }
    }
}

#[derive(Deserialize)]
struct EventsQuery {
    after: Option<String>,
}

/// The session API under `/v1/sessions`. `POST /v1/shutdown` ends the whole process rather
/// than the hub, so the server router adds it.
pub fn routes(hub: Arc<DaemonHub>) -> Router {
    Router::new()
        .route("/v1/sessions", get(list_sessions).post(create_session))
        .route("/v1/sessions/{id}", get(get_session))
        .route(
            "/v1/sessions/{id}/settings",
            get(get_settings).patch(update_settings),
        )
        .route("/v1/sessions/{id}/commands", post(send_command))
        .route("/v1/sessions/{id}/events", get(stream_events))
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .with_state(hub)
}

async fn create_session(
    State(hub): State<Arc<DaemonHub>>,
    request: Result<Json<CreateSession>, JsonRejection>,
) -> Result<(StatusCode, Json<SessionInfo>), ApiError> {
    let Json(request) = request?;
    let session = hub.create_session(request).await?;
    Ok((StatusCode::CREATED, Json(session)))
}

#[derive(Deserialize)]
struct ListQuery {
    #[serde(default)]
    stored: bool,
}

async fn list_sessions(
    State(hub): State<Arc<DaemonHub>>,
    Query(query): Query<ListQuery>,
) -> Result<Json<Vec<SessionInfo>>, ApiError> {
    Ok(Json(if query.stored {
        hub.stored_sessions().await?
    } else {
        hub.list_sessions().await?
    }))
}

async fn get_session(
    State(hub): State<Arc<DaemonHub>>,
    Path(session_id): Path<String>,
) -> Result<Json<SessionInfo>, ApiError> {
    Ok(Json(hub.session(&session_id).await?))
}

async fn get_settings(
    State(hub): State<Arc<DaemonHub>>,
    Path(session_id): Path<String>,
) -> Result<Json<SessionSettings>, ApiError> {
    Ok(Json(hub.settings(&session_id).await?))
}

async fn update_settings(
    State(hub): State<Arc<DaemonHub>>,
    Path(session_id): Path<String>,
    update: Result<Json<UpdateSettings>, JsonRejection>,
) -> Result<Json<SessionSettings>, ApiError> {
    let Json(update) = update?;
    Ok(Json(hub.update_settings(&session_id, update).await?))
}

async fn send_command(
    State(hub): State<Arc<DaemonHub>>,
    Path(session_id): Path<String>,
    command: Result<Json<Command>, JsonRejection>,
) -> Result<(StatusCode, Json<CommandAccepted>), ApiError> {
    let Json(command) = command?;
    let accepted = hub.command(&session_id, command).await?;
    Ok((StatusCode::ACCEPTED, Json(accepted)))
}

async fn stream_events(
    State(hub): State<Arc<DaemonHub>>,
    Path(session_id): Path<String>,
    query: Result<Query<EventsQuery>, QueryRejection>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let Query(query) = query?;
    let after = resume_position(&headers, query.after.as_deref())?;
    let events = hub.subscribe(&session_id, after).await?.map(|event| {
        SseEvent::default()
            .id(event.id.to_string())
            .event(event.event.name())
            .json_data(&event.event)
    });
    // `Sse` itself sends `Cache-Control: no-cache`.
    Ok((
        [("x-accel-buffering", "no")],
        Sse::new(events).keep_alive(KeepAlive::new().interval(KEEP_ALIVE_INTERVAL)),
    )
        .into_response())
}

/// The header wins: a browser's EventSource reconnects to its original URL, so `after` is
/// stale by then.
fn resume_position(
    headers: &HeaderMap,
    after: Option<&str>,
) -> Result<Option<EventId>, DaemonError> {
    let position = match headers.get("last-event-id") {
        Some(value) => Some(
            value
                .to_str()
                .map_err(|_| DaemonError::Invalid("invalid Last-Event-ID header".to_string()))?,
        ),
        None => after,
    };
    position
        .map(|position| {
            position
                .parse()
                .map_err(|_| DaemonError::Invalid(format!("invalid event id '{position}'")))
        })
        .transpose()
}

#[cfg(all(test, feature = "acp-http"))]
mod tests {
    use axum::body::{to_bytes, Body};
    use axum::http::{header, Method, Request};
    use serde_json::Value;
    use tower::ServiceExt;

    use super::*;
    use crate::acp::server::AcpBuiltinSelection;
    use crate::acp::server_factory::{AcpServer, AcpServerFactoryConfig};
    use crate::acp::transport::create_serve_router;
    use crate::agents::GoosePlatform;
    use crate::config::paths::{IsolatedPathRoot, Paths};

    const SECRET: &str = "test-secret-token";
    const JSON: (&str, &str) = ("content-type", "application/json");
    const TOKEN: (&str, &str) = ("x-secret-key", SECRET);
    const LOCAL_HOST: (&str, &str) = ("host", "127.0.0.1:3284");
    const START: &str = r#"{"type":"start","prompt":"hi"}"#;

    fn serve_router(require_token: bool) -> crate::acp::transport::ServeRouter {
        let server = AcpServer::new(AcpServerFactoryConfig {
            builtins: AcpBuiltinSelection::default(),
            config_dir: Paths::config_dir(),
            goose_platform: GoosePlatform::GooseCli,
            additional_source_roots: Vec::new(),
            session_cwd: None,
            enable_scheduler: false,
        });
        create_serve_router(
            Arc::new(server),
            SECRET.to_string(),
            require_token,
            Vec::new(),
        )
    }

    async fn send(
        router: &Router,
        method: Method,
        uri: &str,
        headers: &[(&str, &str)],
        body: impl Into<Body>,
    ) -> Response {
        let mut request = Request::builder().method(method).uri(uri);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        router
            .clone()
            .oneshot(request.body(body.into()).unwrap())
            .await
            .unwrap()
    }

    async fn assert_error(response: Response, status: StatusCode) {
        assert_eq!(response.status(), status);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        let fields = body.as_object().unwrap();
        assert_eq!(fields.len(), 1, "{body}");
        assert!(!fields["error"].as_str().unwrap().is_empty());
    }

    #[tokio::test]
    async fn every_endpoint_requires_the_token() {
        let _root = IsolatedPathRoot::new();
        let serve = serve_router(true);

        for (method, uri) in [
            (Method::GET, "/v1/sessions"),
            (Method::POST, "/v1/sessions"),
            (Method::GET, "/v1/sessions/s"),
            (Method::GET, "/v1/sessions/s/settings"),
            (Method::PATCH, "/v1/sessions/s/settings"),
            (Method::POST, "/v1/sessions/s/commands"),
            (Method::GET, "/v1/sessions/s/events"),
            (Method::GET, "/v1/sessions/s/events?token=wrong"),
            (Method::POST, "/v1/shutdown"),
        ] {
            let response = send(&serve.router, method, uri, &[JSON], START).await;
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{uri}");
        }
        assert!(!serve.shutdown.is_cancelled());
    }

    #[tokio::test]
    async fn posts_from_a_foreign_origin_are_rejected() {
        let _root = IsolatedPathRoot::new();
        let foreign = ("origin", "https://evil.example");

        for require_token in [true, false] {
            let serve = serve_router(require_token);
            for uri in ["/v1/sessions", "/v1/sessions/s/commands", "/v1/shutdown"] {
                let headers = [foreign, LOCAL_HOST, JSON, TOKEN];
                let response = send(&serve.router, Method::POST, uri, &headers, START).await;
                assert_eq!(response.status(), StatusCode::FORBIDDEN, "{uri}");
            }
            assert!(!serve.shutdown.is_cancelled());
        }
    }

    #[tokio::test]
    async fn an_opaque_origin_needs_the_token() {
        let _root = IsolatedPathRoot::new();
        let headers = [("origin", "null"), LOCAL_HOST, TOKEN];

        let open = serve_router(false);
        let response = send(&open.router, Method::POST, "/v1/shutdown", &headers, "").await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);

        let secured = serve_router(true);
        let response = send(&secured.router, Method::POST, "/v1/shutdown", &headers, "").await;
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        assert!(secured.shutdown.is_cancelled());
    }

    #[tokio::test]
    async fn without_a_token_the_host_must_be_local() {
        let _root = IsolatedPathRoot::new();
        let uri = "/v1/sessions/none";

        let open = serve_router(false);
        for host in [
            "localhost",
            "LocalHost:3284",
            "127.0.0.1:3284",
            "[::1]:3284",
        ] {
            let response = send(&open.router, Method::GET, uri, &[("host", host)], "").await;
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{host}");
        }
        for host in [
            "evil.example:3284",
            "127.0.0.1.evil.example",
            "localhost.evil",
        ] {
            let response = send(&open.router, Method::GET, uri, &[("host", host)], "").await;
            assert_eq!(response.status(), StatusCode::FORBIDDEN, "{host}");
        }

        let secured = serve_router(true);
        let headers = [("host", "goose.example"), TOKEN];
        let response = send(&secured.router, Method::GET, uri, &headers, "").await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn preflight_allows_resuming_from_a_loopback_page() {
        let _root = IsolatedPathRoot::new();
        let serve = serve_router(true);

        let response = send(
            &serve.router,
            Method::OPTIONS,
            "/v1/sessions/s/events",
            &[
                ("origin", "http://localhost:5173"),
                ("access-control-request-method", "GET"),
                (
                    "access-control-request-headers",
                    "last-event-id,x-secret-key",
                ),
            ],
            "",
        )
        .await;

        assert_eq!(response.status(), StatusCode::OK);
        let headers = response.headers();
        assert_eq!(
            headers[header::ACCESS_CONTROL_ALLOW_ORIGIN],
            "http://localhost:5173"
        );
        let allowed = headers[header::ACCESS_CONTROL_ALLOW_HEADERS]
            .to_str()
            .unwrap();
        assert!(allowed.contains("last-event-id") && allowed.contains("x-secret-key"));
    }

    #[tokio::test]
    async fn preflight_allows_changing_settings_from_a_loopback_page() {
        let _root = IsolatedPathRoot::new();
        let serve = serve_router(true);

        let response = send(
            &serve.router,
            Method::OPTIONS,
            "/v1/sessions/s/settings",
            &[
                ("origin", "http://localhost:5173"),
                ("access-control-request-method", "PATCH"),
            ],
            "",
        )
        .await;

        let allowed = response.headers()[header::ACCESS_CONTROL_ALLOW_METHODS]
            .to_str()
            .unwrap();
        assert!(allowed.contains("PATCH"));
    }

    #[tokio::test]
    async fn malformed_event_ids_are_bad_requests() {
        let _root = IsolatedPathRoot::new();
        let serve = serve_router(true);
        let events = "/v1/sessions/s/events";

        for (uri, headers) in [
            (format!("{events}?after=7"), vec![TOKEN]),
            (events.to_string(), vec![TOKEN, ("last-event-id", "1-x")]),
            (
                format!("{events}?after=1-1"),
                vec![TOKEN, ("last-event-id", "1-x")],
            ),
        ] {
            let response = send(&serve.router, Method::GET, &uri, &headers, "").await;
            assert_error(response, StatusCode::BAD_REQUEST).await;
        }
    }

    #[tokio::test]
    async fn rejected_bodies_use_the_error_shape() {
        let _root = IsolatedPathRoot::new();
        let serve = serve_router(true);
        let text = ("content-type", "text/plain");
        let too_large = format!(
            r#"{{"type":"start","prompt":"{}"}}"#,
            "a".repeat(MAX_BODY_BYTES)
        );

        for (content_type, body, status) in [
            (JSON, "{".to_string(), StatusCode::BAD_REQUEST),
            (
                JSON,
                r#"{"type":"unknown"}"#.to_string(),
                StatusCode::BAD_REQUEST,
            ),
            (text, START.to_string(), StatusCode::UNSUPPORTED_MEDIA_TYPE),
            (JSON, too_large, StatusCode::PAYLOAD_TOO_LARGE),
        ] {
            let response = send(
                &serve.router,
                Method::POST,
                "/v1/sessions/s/commands",
                &[TOKEN, content_type],
                body,
            )
            .await;
            assert_error(response, status).await;
        }
    }

    #[tokio::test]
    async fn an_unknown_session_is_not_found() {
        let _root = IsolatedPathRoot::new();
        let serve = serve_router(true);

        for (method, uri, body) in [
            (Method::GET, "/v1/sessions/none", ""),
            (Method::GET, "/v1/sessions/none/settings", ""),
            (
                Method::PATCH,
                "/v1/sessions/none/settings",
                r#"{"mode":"auto"}"#,
            ),
        ] {
            let response = send(&serve.router, method, uri, &[TOKEN, JSON], body).await;
            assert_error(response, StatusCode::NOT_FOUND).await;
        }
    }
}
