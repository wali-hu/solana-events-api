//! Axum router, shared state, tower layers, server and process lifecycle (R10..R20).

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::error_handling::HandleErrorLayer;
use axum::extract::ws::rejection::WebSocketUpgradeRejection;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade, close_code};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderName, HeaderValue, Method, Request, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{BoxError, Json, Router, middleware};
use serde_json::json;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use tokio::net::TcpListener;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, broadcast};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tower::ServiceBuilder;
use tower_governor::GovernorError;
use tower_governor::GovernorLayer;
use tower_governor::governor::GovernorConfigBuilder;
use tower_http::catch_panic::CatchPanicLayer;
use tower_http::cors::{AllowOrigin, CorsLayer};
use tower_http::request_id::{MakeRequestUuid, PropagateRequestIdLayer, SetRequestIdLayer};
use tower_http::trace::{DefaultOnResponse, TraceLayer};
use tracing::{Level, error, info, warn};

use crate::config::{Config, CorsOrigins};
use crate::error::ApiError;
use crate::listener;
use crate::model::{Event, Kind, is_valid_pubkey, is_valid_signature};
use crate::stats::{ListenerState, ListenerStats};
use crate::store::{self, EventFilter, MIGRATOR};

const REQUEST_ID: HeaderName = HeaderName::from_static("x-request-id");

/// Shared application state.
#[derive(Clone)]
pub struct AppState {
    pub pool: PgPool,
    pub events_tx: broadcast::Sender<Event>,
    pub stats: Arc<ListenerStats>,
    pub config: Arc<Config>,
    /// One permit per allowed `/stream` client (R14).
    pub ws_slots: Arc<Semaphore>,
    /// Cancelled on shutdown: streams send Close, listener stops (R20).
    pub shutdown: CancellationToken,
    /// Open `/stream` sessions; shutdown waits for them to send their Close frame (R20).
    pub streams: TaskTracker,
}

impl AppState {
    pub fn new(pool: PgPool, config: Arc<Config>, stats: Arc<ListenerStats>) -> Self {
        let (events_tx, _) = broadcast::channel(config.broadcast_capacity);
        AppState {
            pool,
            events_tx,
            stats,
            ws_slots: Arc::new(Semaphore::new(config.max_ws_clients)),
            config,
            shutdown: CancellationToken::new(),
            streams: TaskTracker::new(),
        }
    }
}

/// The full application router with every layer applied.
pub fn router(state: AppState) -> Router {
    let limited = Router::new()
        .route("/events", get(list_events))
        .route("/events/{signature}", get(events_by_signature))
        .route("/stats", get(stats))
        .route("/stream", get(stream));
    let limited = {
        // Per-IP token bucket keyed on the TCP peer address; `X-Forwarded-For` is ignored (R16).
        let period_ns = (1_000_000_000 / state.config.rate_limit_per_second).max(1);
        let conf = GovernorConfigBuilder::default()
            .per_nanosecond(period_ns)
            .burst_size(state.config.rate_limit_burst)
            .finish()
            .expect("rate limit config validated in Config");
        let limiter = conf.limiter().clone();
        spawn_limiter_cleanup(move || limiter.retain_recent(), state.shutdown.clone());
        limited.layer(GovernorLayer::new(conf).error_handler(|e: GovernorError| {
            match e {
                GovernorError::TooManyRequests { wait_time, .. } => ApiError::RateLimited {
                    retry_after_secs: wait_time.max(1),
                }
                .into_response(),
                other => ApiError::Internal(other.to_string()).into_response(),
            }
        }))
    };
    let app = Router::new()
        .route("/health", get(health))
        .merge(limited)
        .with_state(state.clone());
    apply_layers(app, &state.config)
}

/// Periodically forget idle per-IP buckets so memory stays bounded.
fn spawn_limiter_cleanup<F: Fn() + Send + 'static>(retain_recent: F, shutdown: CancellationToken) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(60));
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                _ = tick.tick() => retain_recent(),
            }
        }
    });
}
/// Wrap `router` in the production layer stack (outermost first): request id, trace, request-id
/// propagation, CORS, JSON error bodies, timeout. Also installs JSON 404/405 fallbacks.
pub fn apply_layers(router: Router, config: &Config) -> Router {
    let timeout = Duration::from_millis(config.request_timeout_ms);
    router
        .fallback(|| async { ApiError::NotFound("route not found".into()) })
        .method_not_allowed_fallback(|| async { ApiError::MethodNotAllowed })
        .layer(
            ServiceBuilder::new()
                .layer(SetRequestIdLayer::new(REQUEST_ID, MakeRequestUuid))
                .layer(
                    TraceLayer::new_for_http()
                        .make_span_with(|req: &Request<Body>| {
                            let rid = req.headers().get(REQUEST_ID).and_then(|v| v.to_str().ok()).unwrap_or("-");
                            tracing::info_span!("http", method = %req.method(), path = %req.uri().path(), request_id = %rid)
                        })
                        .on_response(DefaultOnResponse::new().level(Level::INFO)),
                )
                .layer(PropagateRequestIdLayer::new(REQUEST_ID))
                .layer(cors_layer(config))
                .layer(middleware::map_response(json_errors))
                .layer(HandleErrorLayer::new(handle_layer_error))
                .timeout(timeout)
                .layer(CatchPanicLayer::custom(|_| ApiError::Internal("handler panicked".into()).into_response())),
        )
}

fn cors_layer(config: &Config) -> CorsLayer {
    let base = CorsLayer::new()
        .allow_methods([Method::GET])
        .allow_headers([header::CONTENT_TYPE])
        .expose_headers([REQUEST_ID])
        .max_age(Duration::from_secs(3600));
    match &config.cors_allowed_origins {
        CorsOrigins::Any => base.allow_origin(tower_http::cors::Any),
        CorsOrigins::List(list) => base.allow_origin(AllowOrigin::list(
            list.iter().filter_map(|o| HeaderValue::from_str(o).ok()),
        )),
    }
}

async fn handle_layer_error(err: BoxError) -> ApiError {
    if err.is::<tower::timeout::error::Elapsed>() {
        ApiError::Timeout
    } else {
        ApiError::Internal(err.to_string())
    }
}

/// Any error response that is not already JSON (axum rejections, layer errors) gets the §3 body (R15).
async fn json_errors(resp: Response) -> Response {
    let status = resp.status();
    if !(status.is_client_error() || status.is_server_error()) {
        return resp;
    }
    let is_json = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.starts_with("application/json"));
    if is_json {
        return resp;
    }
    let (parts, body) = resp.into_parts();
    let text = axum::body::to_bytes(body, 1024)
        .await
        .ok()
        .and_then(|b| String::from_utf8(b.to_vec()).ok())
        .unwrap_or_default();
    let code = match status.as_u16() {
        404 => "not_found",
        405 => "method_not_allowed",
        429 => "rate_limited",
        400..=499 => "invalid_param",
        _ => "internal",
    };
    let message = if code == "internal" || text.trim().is_empty() {
        status.canonical_reason().unwrap_or("error").to_lowercase()
    } else {
        text.trim().to_string()
    };
    let mut out = (status, Json(json!({ "error": { "code": code, "message": message } }))).into_response();
    for name in [header::RETRY_AFTER, header::ALLOW] {
        if let Some(v) = parts.headers.get(&name) {
            out.headers_mut().insert(name, v.clone());
        }
    }
    out
}

// ------------------------------------------------------------------ handlers

async fn health(State(s): State<AppState>) -> Response {
    let db_up = matches!(
        tokio::time::timeout(Duration::from_secs(2), sqlx::query("SELECT 1").execute(&s.pool)).await,
        Ok(Ok(_))
    );
    let body = json!({
        "status": if db_up { "ok" } else { "degraded" },
        "db": if db_up { "up" } else { "down" },
        "listener": s.stats.snapshot(),
    });
    let status = if db_up {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (status, Json(body)).into_response()
}

/// Query pairs -> map, rejecting unknown and repeated parameters (R11).
fn params(pairs: Vec<(String, String)>, allowed: &[&str]) -> Result<HashMap<String, String>, ApiError> {
    let mut map = HashMap::new();
    for (k, v) in pairs {
        if !allowed.contains(&k.as_str()) {
            return Err(ApiError::InvalidParam(format!("unknown query parameter: {k}")));
        }
        if map.insert(k.clone(), v).is_some() {
            return Err(ApiError::InvalidParam(format!("repeated query parameter: {k}")));
        }
    }
    Ok(map)
}

fn mint_param(p: &HashMap<String, String>) -> Result<Option<String>, ApiError> {
    match p.get("mint") {
        None => Ok(None),
        Some(m) if is_valid_pubkey(m) => Ok(Some(m.clone())),
        Some(_) => Err(ApiError::InvalidParam(
            "mint must be a base58 32-byte public key".into(),
        )),
    }
}

fn kind_param(p: &HashMap<String, String>) -> Result<Option<Kind>, ApiError> {
    match p.get("kind") {
        None => Ok(None),
        Some(k) => k
            .parse::<Kind>()
            .map(Some)
            .map_err(|_| ApiError::InvalidParam("kind must be 'transfer' or 'burn'".into())),
    }
}

fn int_param(p: &HashMap<String, String>, key: &str, default: i64, min: i64, max: i64) -> Result<i64, ApiError> {
    let Some(raw) = p.get(key) else { return Ok(default) };
    match raw.parse::<i64>() {
        Ok(v) if (min..=max).contains(&v) => Ok(v),
        _ => Err(ApiError::InvalidParam(format!("{key} must be between {min} and {max}"))),
    }
}

async fn list_events(
    State(s): State<AppState>,
    Query(pairs): Query<Vec<(String, String)>>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let p = params(pairs, &["mint", "kind", "limit", "before"])?;
    let filter = EventFilter {
        mint: mint_param(&p)?,
        kind: kind_param(&p)?,
        limit: int_param(&p, "limit", 50, 1, 500)?,
        before: match p.get("before") {
            None => None,
            Some(_) => Some(int_param(&p, "before", 1, 1, i64::MAX)?),
        },
    };
    let events = store::list_events(&s.pool, &filter).await?;
    let next_before = if events.len() as i64 == filter.limit {
        events.last().map(|e| e.id)
    } else {
        None
    };
    Ok(Json(json!({ "events": events, "next_before": next_before })))
}

async fn events_by_signature(
    State(s): State<AppState>,
    Path(signature): Path<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    if !is_valid_signature(&signature) {
        return Err(ApiError::InvalidParam(
            "signature must be a base58 64-byte transaction signature".into(),
        ));
    }
    let events = store::events_by_signature(&s.pool, &signature).await?;
    if events.is_empty() {
        return Err(ApiError::NotFound("no events for this signature".into()));
    }
    Ok(Json(json!({ "signature": signature, "events": events })))
}

async fn stats(
    State(s): State<AppState>,
    Query(pairs): Query<Vec<(String, String)>>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let p = params(pairs, &["limit"])?;
    let limit = int_param(&p, "limit", 100, 1, 1000)?;
    let (total, rows) = store::stats(&s.pool, limit).await?;
    Ok(Json(json!({ "total_events": total, "by_mint_kind": rows })))
}

#[derive(Clone)]
struct StreamFilter {
    mint: Option<String>,
    kind: Option<Kind>,
}

impl StreamFilter {
    fn matches(&self, e: &Event) -> bool {
        self.mint.as_ref().is_none_or(|m| *m == e.mint) && self.kind.is_none_or(|k| k == e.kind)
    }
}

/// WS /stream: validate filters and take a client slot before upgrading (R14).
async fn stream(
    State(s): State<AppState>,
    Query(pairs): Query<Vec<(String, String)>>,
    ws: Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
) -> Result<Response, ApiError> {
    let p = params(pairs, &["mint", "kind"])?;
    let filter = StreamFilter {
        mint: mint_param(&p)?,
        kind: kind_param(&p)?,
    };
    let permit = s
        .ws_slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| ApiError::TooManyClients)?;
    let ws = match ws {
        // client->server messages are ignored, so there is no reason to buffer large ones
        Ok(ws) => ws
            .max_message_size(MAX_CLIENT_MESSAGE)
            .max_frame_size(MAX_CLIENT_MESSAGE),
        Err(rejection) => return Ok(rejection.into_response()),
    };
    // subscribe before the upgrade completes so no event after the handshake is missed
    let rx = s.events_tx.subscribe();
    let shutdown = s.shutdown.clone();
    let streams = s.streams.clone();
    Ok(ws.on_upgrade(move |socket| streams.track_future(stream_session(socket, rx, filter, shutdown, permit))))
}

/// Largest client->server WebSocket message or frame accepted on `/stream`.
const MAX_CLIENT_MESSAGE: usize = 64 * 1024;
/// Server ping period on `/stream`; a failed send detects dead peers and frees their slot.
const STREAM_PING_INTERVAL: Duration = Duration::from_secs(30);

async fn stream_session(
    mut socket: WebSocket,
    mut rx: broadcast::Receiver<Event>,
    filter: StreamFilter,
    shutdown: CancellationToken,
    permit: OwnedSemaphorePermit,
) {
    let mut ping = tokio::time::interval(STREAM_PING_INTERVAL);
    ping.tick().await;
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => {
                let frame = CloseFrame { code: close_code::AWAY, reason: "server shutting down".into() };
                // bounded: a client that is not reading must not hold up shutdown
                let _ = tokio::time::timeout(Duration::from_secs(1), socket.send(Message::Close(Some(frame)))).await;
                break;
            }
            _ = ping.tick() => {
                if socket.send(Message::Ping(Vec::new().into())).await.is_err() {
                    break;
                }
            }
            received = rx.recv() => {
                let text = match received {
                    Ok(e) if filter.matches(&e) => json!({ "type": "event", "data": e }).to_string(),
                    Ok(_) => continue,
                    Err(broadcast::error::RecvError::Lagged(n)) => json!({ "type": "lagged", "skipped": n }).to_string(),
                    Err(broadcast::error::RecvError::Closed) => break,
                };
                if socket.send(Message::Text(text.into())).await.is_err() {
                    break;
                }
            }
            incoming = socket.recv() => match incoming {
                None | Some(Err(_)) | Some(Ok(Message::Close(_))) => break,
                Some(Ok(_)) => {} // client messages are ignored; pings are answered by axum
            },
        }
    }
    drop(permit);
}

// ------------------------------------------------------------------ server and lifecycle

/// Serve `router` on `listener` with peer-address info until `shutdown` resolves.
pub async fn serve(
    listener: TcpListener,
    router: Router,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    axum::serve(listener, router.into_make_service_with_connect_info::<SocketAddr>())
        .with_graceful_shutdown(shutdown)
        .await
}

async fn connect_db(config: &Config) -> Result<PgPool, sqlx::Error> {
    let opts = PgPoolOptions::new()
        .max_connections(config.db_max_connections)
        .acquire_timeout(Duration::from_secs(5));
    let mut last = None;
    for attempt in 1..=10 {
        match opts.clone().connect(&config.database_url).await {
            Ok(pool) => return Ok(pool),
            Err(e) => {
                warn!(attempt, error = %e, "database not reachable yet");
                last = Some(e);
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
    Err(last.expect("at least one attempt"))
}

async fn wait_for_signal() {
    use tokio::signal::unix::{SignalKind, signal};
    let mut term = signal(SignalKind::terminate()).expect("SIGTERM handler");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => info!("SIGINT received, shutting down"),
        _ = term.recv() => info!("SIGTERM received, shutting down"),
    }
}

/// Entry point used by `main`: config is already loaded. Returns the process exit code:
/// 0 after a clean shutdown, 1 on startup failure or if shutdown exceeds the grace period (R20).
pub async fn run(config: Config) -> i32 {
    info!(config = ?config, "starting solana-events-api");
    // Signals are handled from the start, so `docker stop` during a slow startup still exits cleanly.
    let shutdown = CancellationToken::new();
    {
        let shutdown = shutdown.clone();
        tokio::spawn(async move {
            wait_for_signal().await;
            shutdown.cancel();
        });
    }

    let pool = tokio::select! {
        _ = shutdown.cancelled() => return 0,
        r = connect_db(&config) => match r {
            Ok(p) => p,
            Err(e) => {
                error!(error = %e, "cannot connect to database");
                return 1;
            }
        },
    };
    let migrated = tokio::select! {
        _ = shutdown.cancelled() => return 0,
        r = MIGRATOR.run(&pool) => r,
    };
    if let Err(e) = migrated {
        error!(error = %e, "migrations failed");
        return 1;
    }
    let initial = if config.listener_enabled {
        ListenerState::Connecting
    } else {
        ListenerState::Disabled
    };
    let stats = Arc::new(ListenerStats::new(initial));
    let config = Arc::new(config);
    let mut state = AppState::new(pool.clone(), config.clone(), stats.clone());
    state.shutdown = shutdown.clone();
    let streams = state.streams.clone();

    let listener_task = config.listener_enabled.then(|| {
        listener::spawn(
            config.clone(),
            pool.clone(),
            state.events_tx.clone(),
            stats.clone(),
            shutdown.clone(),
        )
    });

    let tcp = match TcpListener::bind(config.bind_addr).await {
        Ok(l) => l,
        Err(e) => {
            error!(addr = %config.bind_addr, error = %e, "cannot bind");
            shutdown.cancel();
            return 1;
        }
    };
    info!(addr = %config.bind_addr, "listening");

    let mut server = tokio::spawn(serve(tcp, router(state), shutdown.clone().cancelled_owned()));
    // After a signal both branches can be ready at once (graceful shutdown resolves the server
    // future right after cancellation): prefer the shutdown branch, and treat a server exit as
    // unexpected only if no shutdown was requested.
    let server_finished = tokio::select! {
        biased;
        _ = shutdown.cancelled() => false,
        res = &mut server => {
            if !shutdown.is_cancelled() {
                error!(result = ?res, "server stopped unexpectedly");
                shutdown.cancel();
                return 1;
            }
            true
        }
    };

    let grace = Duration::from_secs(config.shutdown_grace_secs);
    let drained = tokio::time::timeout(grace, async {
        if !server_finished {
            let _ = server.await;
        }
        // axum does not track upgraded connections: wait for every stream to send its Close frame
        streams.close();
        streams.wait().await;
        if let Some(t) = listener_task {
            let _ = t.await;
        }
        pool.close().await;
    })
    .await;
    match drained {
        Ok(()) => {
            info!("shutdown complete");
            0
        }
        Err(_) => {
            error!(
                grace_secs = config.shutdown_grace_secs,
                "shutdown exceeded grace period"
            );
            1
        }
    }
}
