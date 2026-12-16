//! What the drainer remembers about rows it has already decoded once.
//!
//! Ordering and gating a row needs only its route, its queued time and its
//! persisted retry time, but those sit inside a JSON payload with the full
//! request and queued record, so finding them means decoding the whole row.
//! While a backlog drains, most rows on a page belong to routes already at
//! their in-flight limit and are skipped. Without this cache each of them is
//! decoded again every time the drainer's sweep comes back to its page.
//!
//! An entry is keyed by the row's token and checked against a fingerprint of
//! the row's bytes, so a row rewritten in place (a persisted retry changes its
//! retry time) is decoded afresh. The cache only saves work: a miss decodes
//! the row exactly as before.

use std::collections::HashMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use engine_core::storage_contract::OutboxEntryToken;

use super::{DecodedDispatchOutboxEntry, DispatchRouteKey};

/// Most rows remembered per partition. At about 200 bytes an entry this caps
/// a partition's cache near 13 MiB, held only while a backlog that large is
/// waiting. A row past the cap is decoded on each visit, as before the cache.
pub(super) const DEFAULT_MAX_ROWS: usize = 65_536;

/// The parts of a decoded row that order and gate it.
#[derive(Clone)]
pub(super) struct RowHeader {
    pub(super) route: Arc<DispatchRouteKey>,
    pub(super) source_timestamp_ns: i64,
    pub(super) next_attempt_at_ms: i64,
}

struct CachedHeader {
    fingerprint: u64,
    header: RowHeader,
    /// The sweep that last saw the row.
    sweep: u64,
}

/// Whether [`RowHeaders::insert`] kept the header.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Remembered {
    Yes,
    /// The cache is full, or turned off with a capacity of zero.
    Full,
}

pub(super) struct RowHeaders {
    entries: HashMap<OutboxEntryToken, CachedHeader>,
    max_rows: usize,
    sweep: u64,
}

/// Identifies one version of a row's bytes.
pub(super) fn fingerprint(payload: &[u8]) -> u64 {
    let mut hasher = DefaultHasher::new();
    payload.hash(&mut hasher);
    hasher.finish()
}

impl RowHeaders {
    /// A cache holding at most `max_rows` rows; zero turns it off.
    pub(super) fn new(max_rows: usize) -> Self {
        Self {
            entries: HashMap::new(),
            max_rows,
            sweep: 0,
        }
    }

    /// Marks a row as present in the outbox for this sweep, whatever the
    /// drainer then does with it, so its header outlives the sweep.
    pub(super) fn saw(&mut self, token: &OutboxEntryToken) {
        if let Some(cached) = self.entries.get_mut(token) {
            cached.sweep = self.sweep;
        }
    }

    /// The header of `token`'s row if these are the bytes it was decoded from.
    pub(super) fn get(&self, token: &OutboxEntryToken, fingerprint: u64) -> Option<RowHeader> {
        self.entries
            .get(token)
            .filter(|cached| cached.fingerprint == fingerprint)
            .map(|cached| cached.header.clone())
    }

    /// The header of a row just decoded from bytes with `fingerprint`, kept
    /// for later sweeps if there is room.
    pub(super) fn insert(
        &mut self,
        entry: &DecodedDispatchOutboxEntry,
        fingerprint: u64,
    ) -> (RowHeader, Remembered) {
        let header = RowHeader {
            route: Arc::new(entry.route_key()),
            source_timestamp_ns: entry.source_record.timestamp_ns,
            next_attempt_at_ms: entry.next_attempt_at_ms,
        };
        if self.entries.len() >= self.max_rows && !self.entries.contains_key(&entry.token) {
            return (header, Remembered::Full);
        }
        self.entries.insert(
            entry.token.clone(),
            CachedHeader {
                fingerprint,
                header: header.clone(),
                sweep: self.sweep,
            },
        );
        (header, Remembered::Yes)
    }

    /// Starts a sweep from the partition's first row. Rows the last sweep
    /// did not see are gone from the outbox, so they are forgotten.
    pub(super) fn start_sweep(&mut self) {
        let finished = self.sweep;
        self.entries.retain(|_, cached| cached.sweep == finished);
        self.sweep = finished.wrapping_add(1);
    }

    /// Forgets everything, for when this node stops leading the partition.
    pub(super) fn clear(&mut self) {
        self.entries.clear();
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dispatch_outbox_drain::tests::{decoded_entry_for_route, encoded_row_for_route};

    #[test]
    fn a_header_is_reused_only_for_the_bytes_it_was_decoded_from() {
        let mut headers = RowHeaders::new(DEFAULT_MAX_ROWS);
        headers.start_sweep();
        let first = encoded_row_for_route("a-1", 1, "deployment-a", 0);
        // The same row after a persisted retry rewrote it in place.
        let retried = encoded_row_for_route("a-1", 1, "deployment-a", 1_234);
        assert_ne!(fingerprint(&first.payload), fingerprint(&retried.payload));

        let entry = super::super::decode_entry(first.clone()).unwrap();
        let (header, remembered) = headers.insert(&entry, fingerprint(&first.payload));
        assert_eq!(remembered, Remembered::Yes);
        assert_eq!(header.route.deployment_id, "deployment-a");
        assert_eq!(header.source_timestamp_ns, entry.source_record.timestamp_ns);

        let cached = headers
            .get(&first.token, fingerprint(&first.payload))
            .expect("same bytes");
        assert_eq!(cached.next_attempt_at_ms, 0);
        assert!(headers
            .get(&first.token, fingerprint(&retried.payload))
            .is_none());

        let retried_entry = super::super::decode_entry(retried.clone()).unwrap();
        let (header, _) = headers.insert(&retried_entry, fingerprint(&retried.payload));
        assert_eq!(header.next_attempt_at_ms, 1_234);
        let cached = headers
            .get(&retried.token, fingerprint(&retried.payload))
            .unwrap();
        assert_eq!(cached.next_attempt_at_ms, 1_234);
    }

    #[test]
    fn a_sweep_forgets_rows_the_last_sweep_did_not_see() {
        let mut headers = RowHeaders::new(DEFAULT_MAX_ROWS);
        headers.start_sweep();
        let kept = decoded_entry_for_route("a-1", 1, "deployment-a");
        let gone = decoded_entry_for_route("b-1", 3, "deployment-b");
        headers.insert(&kept, 1);
        headers.insert(&gone, 3);

        headers.start_sweep();
        headers.saw(&kept.token);
        headers.start_sweep();
        assert_eq!(headers.len(), 1);
        assert!(headers.get(&kept.token, 1).is_some());
        assert!(headers.get(&gone.token, 3).is_none());

        headers.clear();
        assert_eq!(headers.len(), 0);
    }

    #[test]
    fn a_full_cache_still_returns_headers_but_keeps_no_more() {
        let mut headers = RowHeaders::new(2);
        let rows = ["a-1", "a-2", "a-3"].map(|run| {
            let offset = run[2..].parse().unwrap();
            decoded_entry_for_route(run, offset, "deployment-a")
        });
        assert_eq!(headers.insert(&rows[0], 1).1, Remembered::Yes);
        assert_eq!(headers.insert(&rows[1], 2).1, Remembered::Yes);
        let (header, remembered) = headers.insert(&rows[2], 3);
        assert_eq!(remembered, Remembered::Full);
        assert_eq!(header.route.deployment_id, "deployment-a");
        assert_eq!(headers.len(), 2);
        // A row already kept is still updated when the cache is full.
        assert_eq!(headers.insert(&rows[0], 9).1, Remembered::Yes);
        assert!(headers.get(&rows[0].token, 9).is_some());
    }

    #[test]
    fn a_cache_of_no_rows_is_off() {
        let mut headers = RowHeaders::new(0);
        let row = decoded_entry_for_route("a-1", 1, "deployment-a");
        assert_eq!(headers.insert(&row, 1).1, Remembered::Full);
        assert!(headers.get(&row.token, 1).is_none());
    }
}
