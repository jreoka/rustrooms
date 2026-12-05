use crate::{
    admin::constant_time_eq,
    routes::host_is_allowed,
    state::{AppState, current_unix_secs, is_valid_room_id},
};
use axum::{
    Json,
    extract::{Query, State},
    http::{HeaderMap, StatusCode, header},
    response::IntoResponse,
};
use hmac::{Hmac, Mac, digest::KeyInit};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use uuid::Uuid;

type HmacSha256 = Hmac<Sha256>;

pub(crate) const DEFAULT_POW_DIFFICULTY: u8 = 17;
pub(crate) const MAX_POW_DIFFICULTY: u8 = 28;
pub(crate) const DEFAULT_POW_TTL_SECS: u64 = 180;
const MAX_USED_POW_ENTRIES: usize = 50_000;

#[derive(Debug, Clone, Copy)]
pub(crate) struct PowConfig {
    pub(crate) enabled: bool,
    pub(crate) difficulty: u8,
    pub(crate) challenge_ttl_secs: u64,
}

impl PowConfig {
    pub(crate) fn from_env() -> Self {
        let enabled = std::env::var("POW_ENABLED")
            .ok()
            .map(|v| {
                !matches!(
                    v.trim().to_ascii_lowercase().as_str(),
                    "0" | "false" | "no" | "off"
                )
            })
            .unwrap_or(true);

        let difficulty = std::env::var("POW_DIFFICULTY")
            .ok()
            .and_then(|v| v.trim().parse::<u8>().ok())
            .map(|d| d.min(MAX_POW_DIFFICULTY))
            .unwrap_or(DEFAULT_POW_DIFFICULTY);

        let challenge_ttl_secs = std::env::var("POW_CHALLENGE_TTL_SECS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .map(|s| s.clamp(30, 900))
            .unwrap_or(DEFAULT_POW_TTL_SECS);

        Self {
            enabled: enabled && difficulty > 0,
            difficulty,
            challenge_ttl_secs,
        }
    }

    #[cfg(test)]
    pub(crate) fn disabled() -> Self {
        Self {
            enabled: false,
            difficulty: 0,
            challenge_ttl_secs: DEFAULT_POW_TTL_SECS,
        }
    }

    pub(crate) fn is_active(&self) -> bool {
        self.enabled && self.difficulty > 0
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PowChallengeResponse {
    pub(crate) enabled: bool,
    pub(crate) challenge: Option<String>,
    pub(crate) difficulty: u8,
    pub(crate) expires_at: u64,
}

fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn hex_decode(input: &str) -> Option<Vec<u8>> {
    if !input.len().is_multiple_of(2) {
        return None;
    }
    let mut out = Vec::with_capacity(input.len() / 2);
    let bytes = input.as_bytes();
    for pair in bytes.chunks_exact(2) {
        let s = std::str::from_utf8(pair).ok()?;
        let val = u8::from_str_radix(s, 16).ok()?;
        out.push(val);
    }
    Some(out)
}

fn sign_challenge(
    secret: &[u8],
    action: &str,
    scope: &str,
    difficulty: u8,
    expires_at: u64,
    salt: &str,
) -> String {
    let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC accepts any key length");
    mac.update(b"pow:v1:");
    mac.update(action.as_bytes());
    mac.update(b"\0");
    mac.update(scope.as_bytes());
    mac.update(b"\0");
    mac.update(difficulty.to_string().as_bytes());
    mac.update(b"\0");
    mac.update(expires_at.to_string().as_bytes());
    mac.update(b"\0");
    mac.update(salt.as_bytes());
    hex_encode(&mac.finalize().into_bytes())
}

pub(crate) fn has_leading_zero_bits(digest: &[u8], bits: u8) -> bool {
    let full_bytes = (bits / 8) as usize;
    let rem_bits = bits % 8;
    if full_bytes > digest.len() || (full_bytes == digest.len() && rem_bits > 0) {
        return false;
    }
    if digest[..full_bytes].iter().any(|&b| b != 0) {
        return false;
    }
    if rem_bits > 0 {
        let mask = 0xFFu8 << (8 - rem_bits);
        if (digest[full_bytes] & mask) != 0 {
            return false;
        }
    }
    true
}

pub(crate) fn issue_challenge(
    secret: &[u8],
    config: PowConfig,
    action: &str,
    scope: &str,
) -> (String, u64) {
    let expires_at = current_unix_secs().saturating_add(config.challenge_ttl_secs);
    let salt = hex_encode(Uuid::new_v4().as_bytes());
    let scope_hex = hex_encode(scope.as_bytes());
    let sig = sign_challenge(secret, action, scope, config.difficulty, expires_at, &salt);
    let challenge = format!(
        "{action}.{scope_hex}.{}.{expires_at:x}.{salt}.{sig}",
        config.difficulty
    );
    (challenge, expires_at)
}

pub(crate) async fn verify_and_consume(
    state: &AppState,
    expected_action: &str,
    expected_scope: &str,
    challenge: Option<&str>,
    nonce: Option<&str>,
) -> Result<(), &'static str> {
    if !state.pow_config.is_active() {
        return Ok(());
    }

    let challenge = challenge
        .map(str::trim)
        .filter(|c| !c.is_empty() && c.len() <= 512)
        .ok_or("Missing proof-of-work challenge")?;
    let nonce = nonce
        .map(str::trim)
        .filter(|n| !n.is_empty() && n.len() <= 64 && n.bytes().all(|b| b.is_ascii_graphic()))
        .ok_or("Missing proof-of-work nonce")?;

    let mut parts = challenge.split('.');
    let action = parts.next().ok_or("Malformed proof-of-work challenge")?;
    let scope_hex = parts.next().ok_or("Malformed proof-of-work challenge")?;
    let diff_str = parts.next().ok_or("Malformed proof-of-work challenge")?;
    let expires_hex = parts.next().ok_or("Malformed proof-of-work challenge")?;
    let salt = parts.next().ok_or("Malformed proof-of-work challenge")?;
    let sig = parts.next().ok_or("Malformed proof-of-work challenge")?;
    if parts.next().is_some() || salt.is_empty() || salt.len() > 64 || sig.len() != 64 {
        return Err("Malformed proof-of-work challenge");
    }

    if action != expected_action {
        return Err("Proof-of-work action mismatch");
    }

    let decoded_scope = hex_decode(scope_hex).ok_or("Malformed proof-of-work scope")?;
    if decoded_scope != expected_scope.as_bytes() {
        return Err("Proof-of-work scope mismatch");
    }

    let difficulty = diff_str
        .parse::<u8>()
        .map_err(|_| "Malformed proof-of-work difficulty")?;
    if difficulty < state.pow_config.difficulty || difficulty > MAX_POW_DIFFICULTY {
        return Err("Insufficient proof-of-work difficulty");
    }

    let expires_at =
        u64::from_str_radix(expires_hex, 16).map_err(|_| "Malformed proof-of-work expiry")?;
    let now = current_unix_secs();
    if expires_at <= now
        || expires_at > now.saturating_add(state.pow_config.challenge_ttl_secs + 60)
    {
        return Err("Proof-of-work challenge expired");
    }

    let expected_sig = sign_challenge(
        &state.server_secret,
        action,
        expected_scope,
        difficulty,
        expires_at,
        salt,
    );
    if !constant_time_eq(expected_sig.as_bytes(), sig.as_bytes()) {
        return Err("Invalid proof-of-work signature");
    }

    let mut hasher = Sha256::new();
    hasher.update(challenge.as_bytes());
    hasher.update(b":");
    hasher.update(nonce.as_bytes());
    let digest = hasher.finalize();
    if !has_leading_zero_bits(&digest, difficulty) {
        return Err("Invalid proof-of-work solution");
    }

    let mut used = state.used_pow_challenges.lock().await;
    if used.len() > 1024 {
        used.retain(|_, exp| *exp > now);
    }
    if used.contains_key(sig) {
        return Err("Proof-of-work challenge already used");
    }
    if used.len() >= MAX_USED_POW_ENTRIES {
        used.retain(|_, exp| *exp > now);
        if used.len() >= MAX_USED_POW_ENTRIES {
            let mut entries: Vec<(String, u64)> =
                used.iter().map(|(k, v)| (k.clone(), *v)).collect();
            entries.sort_by_key(|(_, exp)| *exp);
            for (k, _) in entries.into_iter().take(MAX_USED_POW_ENTRIES / 4) {
                used.remove(&k);
            }
        }
    }
    used.insert(sig.to_string(), expires_at);

    Ok(())
}

pub(crate) async fn pow_challenge_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(params): Query<HashMap<String, String>>,
) -> impl IntoResponse {
    if let Some(ref allowed_url) = state.allowed_url
        && !host_is_allowed(&headers, allowed_url)
    {
        return (StatusCode::FORBIDDEN, "Forbidden").into_response();
    }

    let action = params
        .get("action")
        .map(|s| s.trim())
        .filter(|s| matches!(*s, "create" | "join"))
        .unwrap_or("create");

    let scope = if action == "join" {
        let Some(room) = params.get("room").map(|s| s.trim()) else {
            return (StatusCode::BAD_REQUEST, "Missing room parameter").into_response();
        };
        if !is_valid_room_id(room) {
            return (StatusCode::BAD_REQUEST, "Invalid room ID").into_response();
        }
        room.to_string()
    } else {
        String::new()
    };

    if !state.pow_config.is_active() {
        return (
            [(header::CACHE_CONTROL, "no-store")],
            Json(PowChallengeResponse {
                enabled: false,
                challenge: None,
                difficulty: 0,
                expires_at: 0,
            }),
        )
            .into_response();
    }

    let (challenge, expires_at) =
        issue_challenge(&state.server_secret, state.pow_config, action, &scope);

    (
        [(header::CACHE_CONTROL, "no-store")],
        Json(PowChallengeResponse {
            enabled: true,
            challenge: Some(challenge),
            difficulty: state.pow_config.difficulty,
            expires_at,
        }),
    )
        .into_response()
}

#[cfg(test)]
pub(crate) fn solve_for_test(challenge: &str, difficulty: u8) -> String {
    let mut nonce: u64 = 0;
    loop {
        let n = nonce.to_string();
        let mut hasher = Sha256::new();
        hasher.update(challenge.as_bytes());
        hasher.update(b":");
        hasher.update(n.as_bytes());
        let digest = hasher.finalize();
        if has_leading_zero_bits(&digest, difficulty) {
            return n;
        }
        nonce += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::DISTRIBUTED_BROADCAST_CAPACITY;
    use std::collections::{HashSet, VecDeque};
    use std::sync::Arc;

    fn test_state(pow_config: PowConfig) -> AppState {
        AppState {
            rooms: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            room_cleanup_generations: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            room_creation_password: None,
            distributed_tx: tokio::sync::broadcast::channel(DISTRIBUTED_BROADCAST_CAPACITY).0,
            remote_users: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            remote_user_owners: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            channel_creation_times: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            allowed_url: None,
            recent_distributed_msg_ids: Arc::new(tokio::sync::Mutex::new(HashSet::new())),
            distributed_msg_history: Arc::new(tokio::sync::Mutex::new(VecDeque::new())),
            node_id: Uuid::new_v4().to_string(),
            admin_rooms: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            cluster_key: None,
            p2p_runtime: None,
            resume_records: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            away_seats: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            departure_gen: Arc::new(std::sync::atomic::AtomicU64::new(1)),
            server_secret: Arc::new(vec![42u8; 32]),
            pow_config,
            used_pow_challenges: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
        }
    }

    #[test]
    fn leading_zero_bits_checks_byte_and_sub_byte_boundaries() {
        assert!(has_leading_zero_bits(&[0xFF, 0xFF], 0));
        assert!(has_leading_zero_bits(&[0x7F, 0xFF], 1));
        assert!(!has_leading_zero_bits(&[0x80, 0x00], 1));
        assert!(has_leading_zero_bits(&[0x00, 0x7F], 9));
        assert!(!has_leading_zero_bits(&[0x00, 0x80], 9));
        assert!(has_leading_zero_bits(&[0x00, 0x00, 0x3F], 18));
        assert!(!has_leading_zero_bits(&[0x00, 0x00, 0x40], 18));
    }

    #[tokio::test]
    async fn pow_round_trip_verifies_once_and_blocks_replay() {
        let cfg = PowConfig {
            enabled: true,
            difficulty: 8,
            challenge_ttl_secs: 180,
        };
        let state = test_state(cfg);
        let (challenge, _) = issue_challenge(&state.server_secret, cfg, "join", "room.alpha");
        let nonce = solve_for_test(&challenge, cfg.difficulty);

        assert!(
            verify_and_consume(&state, "join", "room.alpha", Some(&challenge), Some(&nonce))
                .await
                .is_ok()
        );
        // Replay must fail
        assert!(
            verify_and_consume(&state, "join", "room.alpha", Some(&challenge), Some(&nonce))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn pow_rejects_wrong_action_scope_or_tampered_signature() {
        let cfg = PowConfig {
            enabled: true,
            difficulty: 8,
            challenge_ttl_secs: 180,
        };
        let state = test_state(cfg);
        let (challenge, _) = issue_challenge(&state.server_secret, cfg, "join", "room-a");
        let nonce = solve_for_test(&challenge, cfg.difficulty);

        // Wrong action
        assert!(
            verify_and_consume(&state, "create", "", Some(&challenge), Some(&nonce))
                .await
                .is_err()
        );
        // Wrong room scope
        assert!(
            verify_and_consume(&state, "join", "room-b", Some(&challenge), Some(&nonce))
                .await
                .is_err()
        );
        // Tampered signature
        let mut tampered = challenge.clone();
        let last = tampered.pop().unwrap();
        tampered.push(if last == '0' { '1' } else { '0' });
        let tampered_nonce = solve_for_test(&tampered, cfg.difficulty);
        assert!(
            verify_and_consume(
                &state,
                "join",
                "room-a",
                Some(&tampered),
                Some(&tampered_nonce)
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn disabled_pow_allows_missing_solution() {
        let state = test_state(PowConfig::disabled());
        assert!(verify_and_consume(&state, "create", "", None, None).await.is_ok());
    }
}
