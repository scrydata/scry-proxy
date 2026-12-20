//! Per-connection last-request clock (GitHub issue scrydata/scry-proxy#31).
//!
//! `SHOW CLIENTS`'s `request_time` column reports the wall-clock time of the
//! client's most recent request (PgBouncer semantics). It used to be frozen
//! at the registration instant because the only writer
//! (`ClientRegistry::touch`) took the registry's write lock and was never
//! called on the per-query hot path.
//!
//! This cell replaces that mechanism: one tiny `Arc`-shared cell per client
//! connection, created at registration and initialized to the registration
//! instants (so `request_time == connect_time` until the first request, per
//! the issue decision), stored to by the [`ConnectionHandler`] once per
//! logical client request (simple `Query`, and `Bind` for the extended
//! protocol), and read lock-free by `SHOW CLIENTS`.
//!
//! Cost discipline: [`Self::mark_request`] does no locking and no allocation
//! — one vDSO clock read plus a relaxed store — well inside the <1ms
//! added-latency budget.
//! `Ordering::Relaxed` is sufficient: this is best-effort observability state
//! where last-writer-wins is fine, and the `SHOW CLIENTS` read path may
//! momentarily observe a slightly stale value (documented, accepted).
//!
//! A monotonic companion field was specified alongside the wall-clock cell
//! (a `OnceLock<Instant>`), but it is intentionally absent here: nothing
//! reads it, and a `OnceLock` pre-initialized at registration can never be
//! updated by later marks, so it would be frozen at the connect instant
//! while claiming to track the latest request — worse than nothing. If
//! elapsed-time math on this cell is ever needed, it should be an
//! updatable atomic (e.g. monotonic millis), not a one-shot latch.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// Shared "last request" timestamp for one client connection.
///
/// Created (and initialized) once per connection in
/// `ProxyServer::handle_client_connection`, stored in the connection's
/// `ClientEntry` (so `SHOW CLIENTS` can read it) and handed to the
/// `ConnectionHandler` (which marks it per request). [`Clone`] is a cheap
/// `SharedRequestClock` (`Arc`) clone — the entry and the handler share
/// the same cell.
#[derive(Debug)]
pub struct RequestClock {
    /// Seconds since the Unix epoch of the most recent request — what the
    /// `request_time` column renders. Relaxed stores; see module docs.
    last_request_unix_secs: AtomicU64,
}

/// The handle used by both sides of the wire: the `ClientEntry` (which
/// `SHOW CLIENTS` reads from) and the `ConnectionHandler` (which marks it
/// per request). `Clone` is an `Arc` clone — both share the one cell.
pub type SharedRequestClock = Arc<RequestClock>;

impl RequestClock {
    /// Create a clock initialized to the registration instants, so a
    /// connection that has issued no request yet honestly reports
    /// `request_time == connect_time` (per the issue decision).
    ///
    /// The `connect_wall` value must be the *same* capture stored in the
    /// `ClientEntry`'s `connect_time_wall`, so the two columns agree before
    /// the first request.
    pub fn new(connect_wall: SystemTime) -> Self {
        Self { last_request_unix_secs: AtomicU64::new(Self::unix_secs(connect_wall)) }
    }

    /// Record that this connection's client issued a request.
    ///
    /// Called once per *logical request* by the `ConnectionHandler` — the
    /// simple-`Query` arm, and the extended-protocol `Bind` arm (Bind is the
    /// point an extended-protocol query becomes executable; marking there
    /// counts a Parse/Bind/Execute sequence exactly once and tolerates
    /// named-statement reuse). Never per wire message, never per response.
    ///
    /// One vDSO clock read + one relaxed store; no locks, no allocation.
    pub fn mark_request(&self) {
        let wall = SystemTime::now();
        self.last_request_unix_secs.store(Self::unix_secs(wall), Ordering::Relaxed);
    }

    /// Seconds since the Unix epoch for a [`SystemTime`] (0 for pre-epoch,
    /// unreachable in practice — captures come from `SystemTime::now()`).
    fn unix_secs(t: SystemTime) -> u64 {
        match t.duration_since(UNIX_EPOCH) {
            Ok(d) => d.as_secs(),
            Err(_) => 0,
        }
    }

    /// Seconds since the Unix epoch of the most recent request — the value
    /// `SHOW CLIENTS` renders as `request_time`.
    pub fn last_request_unix_secs(&self) -> u64 {
        self.last_request_unix_secs.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clock_starts_at_connect_time() {
        let connect_wall = SystemTime::now();
        let clock = RequestClock::new(connect_wall);
        assert_eq!(clock.last_request_unix_secs(), RequestClock::unix_secs(connect_wall));
    }

    #[test]
    fn mark_request_advances_wall_clock() {
        // Anchor connect_wall to a known second boundary so the mark's
        // capture (>=1.1s later) provably lands in a later second,
        // regardless of test-thread scheduling.
        let boundary =
            SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs().saturating_sub(2); // two seconds in the past, boundary-aligned
        let connect_wall = UNIX_EPOCH + std::time::Duration::from_secs(boundary);
        let clock = RequestClock::new(connect_wall);
        let before = clock.last_request_unix_secs();
        clock.mark_request();
        let after = clock.last_request_unix_secs();
        assert!(after >= before, "mark must not move the clock backwards");
        assert!(
            after > before,
            "mark now (>2s past the aligned connect) must advance the second-precision clock"
        );
    }

    #[test]
    fn marks_are_monotonic_under_rapid_writes() {
        let clock = RequestClock::new(SystemTime::now());
        let mut last = clock.last_request_unix_secs();
        for _ in 0..1000 {
            clock.mark_request();
            let now = clock.last_request_unix_secs();
            assert!(now >= last, "second-precision clock must never go backwards");
            last = now;
        }
    }
}
