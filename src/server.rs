//! HTTP entry points: LiveKit webhooks and a simple authenticated `join` call.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use livekit_api::access_token::TokenVerifier;
use livekit_api::webhooks::WebhookReceiver;
use serde_json::{Value, json};
use tracing::{info, warn};

use crate::room::Agent;

/// `join` is public: refused calls log at most one line per reason in this time.
const REFUSAL_LOG_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Clone)]
struct AppState {
    agent: Arc<Agent>,
    webhooks: WebhookReceiver,
    join_secret: Option<String>,
    refusals: Arc<RefusalLog>,
}

/// Why a `join` is refused with `401`.
#[derive(Clone, Copy)]
enum Refusal {
    NoHeader,
    NotBearer,
    WrongSecret,
}

impl Refusal {
    fn reason(self) -> &'static str {
        match self {
            Self::NoHeader => "no Authorization header",
            Self::NotBearer => "the Authorization header is not a Bearer secret",
            Self::WrongSecret => "the bearer secret does not match LIVECAP_JOIN_SECRET",
        }
    }
}

/// Logs refused joins, one [`Throttle`] per [`Refusal`].
#[derive(Default)]
struct RefusalLog {
    no_header: Mutex<Throttle>,
    not_bearer: Mutex<Throttle>,
    wrong_secret: Mutex<Throttle>,
}

impl RefusalLog {
    /// Logs the reason only: the caller is not authenticated, so neither what it sent nor the
    /// room name reaches the logs.
    fn warn(&self, refusal: Refusal) {
        let throttle = match refusal {
            Refusal::NoHeader => &self.no_header,
            Refusal::NotBearer => &self.not_bearer,
            Refusal::WrongSecret => &self.wrong_secret,
        };
        let admitted = throttle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .admit(Instant::now());
        if let Some(suppressed) = admitted {
            warn!(suppressed, "rejected join: {}", refusal.reason());
        }
    }
}

/// Lets one event through per [`REFUSAL_LOG_INTERVAL`] and counts the others.
#[derive(Default)]
struct Throttle {
    last: Option<Instant>,
    suppressed: u64,
}

impl Throttle {
    /// The number of events held back since the last one let through, or `None` to hold this one.
    fn admit(&mut self, now: Instant) -> Option<u64> {
        if self
            .last
            .is_some_and(|last| now.duration_since(last) < REFUSAL_LOG_INTERVAL)
        {
            self.suppressed += 1;
            return None;
        }
        self.last = Some(now);
        Some(std::mem::take(&mut self.suppressed))
    }
}

/// Checks the bearer secret of a `join`.
fn authorize(headers: &HeaderMap, secret: &str) -> Result<(), Refusal> {
    let value = headers
        .get(header::AUTHORIZATION)
        .ok_or(Refusal::NoHeader)?;
    let token = value
        .to_str()
        .ok()
        .and_then(|v| v.strip_prefix("Bearer "))
        .ok_or(Refusal::NotBearer)?;
    if constant_time_eq(token.as_bytes(), secret.as_bytes()) {
        Ok(())
    } else {
        Err(Refusal::WrongSecret)
    }
}

pub fn router(
    agent: Arc<Agent>,
    api_key: &str,
    api_secret: &str,
    join_secret: Option<String>,
) -> Router {
    let state = AppState {
        agent,
        webhooks: WebhookReceiver::new(TokenVerifier::with_api_key(api_key, api_secret)),
        join_secret,
        refusals: Arc::default(),
    };
    Router::new()
        .route("/health", get(health))
        .route("/rooms/{room}/join", post(join))
        .route("/webhook", post(webhook))
        .with_state(state)
}

/// LiveKit room names are free text; keep them to something safe to log and pass along.
pub fn valid_room_name(room: &str) -> bool {
    !room.is_empty()
        && room.len() <= 128
        && room
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
}

async fn join(
    State(state): State<AppState>,
    Path(room): Path<String>,
    headers: HeaderMap,
) -> Response {
    let Some(secret) = state.join_secret.as_deref() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if let Err(refusal) = authorize(&headers, secret) {
        state.refusals.warn(refusal);
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if !valid_room_name(&room) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    match state.agent.join(&room).await {
        Ok(()) => (StatusCode::OK, Json(json!({ "status": "joined" }))).into_response(),
        Err(err) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": err.reason() })),
        )
            .into_response(),
    }
}

/// Version and load, without room names.
async fn health(State(state): State<AppState>) -> Json<Value> {
    let load = state.agent.load().await;
    Json(json!({
        "status": if load.draining { "draining" } else { "ok" },
        "version": env!("CARGO_PKG_VERSION"),
        "rooms": load.rooms,
        "sessions": load.sessions,
        "maxRooms": load.max_rooms,
    }))
}

async fn webhook(State(state): State<AppState>, headers: HeaderMap, body: String) -> StatusCode {
    let auth = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    let event = match state.webhooks.receive(&body, auth) {
        Ok(event) => event,
        Err(err) => {
            warn!(%err, "rejected webhook");
            return StatusCode::UNAUTHORIZED;
        }
    };
    let from_agent = event
        .participant
        .as_ref()
        .is_some_and(|p| p.identity == state.agent.identity());
    if event.event == "participant_joined"
        && !from_agent
        && let Some(room) = event.room.filter(|r| valid_room_name(&r.name))
    {
        info!(room = %room.name, "webhook: participant joined");
        // The webhook answers at once; `join` logs its own failures.
        let agent = Arc::clone(&state.agent);
        tokio::spawn(async move { agent.join(&room.name).await });
    }
    StatusCode::OK
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::{REFUSAL_LOG_INTERVAL, Throttle, constant_time_eq, valid_room_name};

    #[test]
    fn room_names() {
        assert!(valid_room_name("tamatave-1"));
        assert!(!valid_room_name(""));
        assert!(!valid_room_name("a/b"));
    }

    #[test]
    fn refusals_log_once_per_interval_and_count_the_rest() {
        let mut throttle = Throttle::default();
        let start = Instant::now();
        assert_eq!(throttle.admit(start), Some(0));
        assert_eq!(throttle.admit(start), None);
        assert_eq!(throttle.admit(start + REFUSAL_LOG_INTERVAL / 2), None);
        assert_eq!(throttle.admit(start + REFUSAL_LOG_INTERVAL), Some(2));
        assert_eq!(throttle.admit(start + REFUSAL_LOG_INTERVAL * 2), Some(0));
    }

    #[test]
    fn secret_comparison() {
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"ab"));
    }
}
