//! Capped exponential backoff with full jitter (R8).

use std::time::Duration;

/// Upper bound of the delay before attempt `attempt` (0-based): min(max, initial * 2^attempt).
/// Saturates instead of overflowing for any `attempt`.
pub fn backoff_ceiling(initial_ms: u64, max_ms: u64, attempt: u32) -> u64 {
    let factor = 1u64.checked_shl(attempt).unwrap_or(u64::MAX);
    initial_ms.saturating_mul(factor).min(max_ms)
}

/// Uniform random delay in `[0, backoff_ceiling(..)]` ("full jitter").
pub fn backoff_delay(initial_ms: u64, max_ms: u64, attempt: u32) -> Duration {
    let ceiling = backoff_ceiling(initial_ms, max_ms, attempt);
    Duration::from_millis(rand::random_range(0..=ceiling))
}
