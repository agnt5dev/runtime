//! The durability level a journal write is confirmed at.
//!
//! `Replicated`, the default: confirmed once it is in memory on 2 of 3
//! nodes. It keeps the same replica rounds and quorum as `Strict` but skips
//! the disk syncs in the confirmation path; each replica syncs in the
//! background every `AGNT5_JOURNAL_SYNC_INTERVAL_MS`. It survives a process
//! crash on any node and the loss of any one node.
//!
//! `Strict`: also synced to disk on the write quorum before it is confirmed,
//! so it also survives every replica losing power at once.

use std::sync::OnceLock;

use crate::traits::SyncMode;

/// The runtime default level: `strict` or `replicated`.
pub const JOURNAL_DURABILITY_ENV: &str = "AGNT5_JOURNAL_DURABILITY";

/// The default when the variable is unset. `AGNT5_JOURNAL_DURABILITY=strict`
/// switches a whole runtime back to syncing every write.
pub const BUILT_IN_DEFAULT: JournalDurability = JournalDurability::Replicated;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum JournalDurability {
    Strict,
    Replicated,
}

impl JournalDurability {
    pub fn as_str(self) -> &'static str {
        match self {
            JournalDurability::Strict => "strict",
            JournalDurability::Replicated => "replicated",
        }
    }

    pub fn parse(value: &str) -> Result<Self, String> {
        match value.trim().to_ascii_lowercase().as_str() {
            "strict" => Ok(JournalDurability::Strict),
            "replicated" => Ok(JournalDurability::Replicated),
            other => Err(format!(
                "{JOURNAL_DURABILITY_ENV}={other:?} is not a journal durability level; \
                 expected `strict` or `replicated`"
            )),
        }
    }

    /// Read the runtime default from the environment. An unknown value is an
    /// error, which the runtime treats as fatal at startup.
    pub fn from_env() -> Result<Self, String> {
        match std::env::var(JOURNAL_DURABILITY_ENV) {
            Ok(value) if !value.trim().is_empty() => Self::parse(&value),
            _ => Ok(BUILT_IN_DEFAULT),
        }
    }

    /// The runtime default, read once per process. Startup validates the
    /// variable with [`JournalDurability::from_env`] and refuses to boot on an
    /// unknown value; anything reading it without that check gets `Strict`.
    pub fn runtime_default() -> Self {
        static DEFAULT: OnceLock<JournalDurability> = OnceLock::new();
        *DEFAULT.get_or_init(|| Self::from_env().unwrap_or(JournalDurability::Strict))
    }

    /// The level a write gets. Asking for `Strict` always gets it; anything
    /// else gets the runtime default, so a `strict` default is a floor no
    /// request can lower.
    pub fn resolve(requested: Option<Self>, default: Self) -> Self {
        match requested {
            Some(JournalDurability::Strict) => JournalDurability::Strict,
            _ => default,
        }
    }

    /// The disk sync a replica uses for a write at this level.
    pub fn sync_mode(self) -> SyncMode {
        match self {
            JournalDurability::Strict => SyncMode::Synced,
            JournalDurability::Replicated => SyncMode::Unsynced,
        }
    }

    /// The `skip_sync` flag a leader sets on its Store and Commit requests.
    pub fn skip_sync(sync: SyncMode) -> bool {
        sync == SyncMode::Unsynced
    }

    /// The sync a follower uses for a leader's Store or Commit. A leader
    /// older than the flag never sets it, so it means sync. A follower whose
    /// own default is `strict` syncs whatever the leader asked, so switching
    /// a runtime back to `strict` takes effect on each node as it restarts.
    pub fn follower_sync_mode(skip_sync: bool, local_default: Self) -> SyncMode {
        if skip_sync && local_default == JournalDurability::Replicated {
            SyncMode::Unsynced
        } else {
            SyncMode::Synced
        }
    }

    /// Decode the wire enum. `UNSPECIFIED` is `None`, the runtime default;
    /// a value this runtime does not know is an error.
    pub fn from_proto(value: i32) -> Result<Option<Self>, String> {
        match engine_proto::JournalDurability::try_from(value) {
            Ok(engine_proto::JournalDurability::Unspecified) => Ok(None),
            Ok(engine_proto::JournalDurability::Strict) => Ok(Some(JournalDurability::Strict)),
            Ok(engine_proto::JournalDurability::Replicated) => {
                Ok(Some(JournalDurability::Replicated))
            }
            Err(_) => Err(format!("unknown journal durability level {value}")),
        }
    }

    pub fn to_proto(level: Option<Self>) -> i32 {
        match level {
            None => engine_proto::JournalDurability::Unspecified as i32,
            Some(JournalDurability::Strict) => engine_proto::JournalDurability::Strict as i32,
            Some(JournalDurability::Replicated) => {
                engine_proto::JournalDurability::Replicated as i32
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strict_requests_are_strict_and_everything_else_takes_the_default() {
        use JournalDurability::{Replicated, Strict};
        assert_eq!(JournalDurability::resolve(Some(Strict), Replicated), Strict);
        assert_eq!(JournalDurability::resolve(Some(Strict), Strict), Strict);
        assert_eq!(JournalDurability::resolve(None, Replicated), Replicated);
        assert_eq!(JournalDurability::resolve(None, Strict), Strict);
        assert_eq!(
            JournalDurability::resolve(Some(Replicated), Replicated),
            Replicated
        );
        // A strict runtime default is a floor.
        assert_eq!(JournalDurability::resolve(Some(Replicated), Strict), Strict);
    }

    #[test]
    fn a_follower_skips_a_sync_only_when_its_own_default_is_replicated() {
        use JournalDurability::{Replicated, Strict};
        assert_eq!(
            JournalDurability::follower_sync_mode(true, Replicated),
            SyncMode::Unsynced
        );
        assert_eq!(
            JournalDurability::follower_sync_mode(true, Strict),
            SyncMode::Synced
        );
        assert_eq!(
            JournalDurability::follower_sync_mode(false, Replicated),
            SyncMode::Synced
        );
        assert!(JournalDurability::skip_sync(SyncMode::Unsynced));
        assert!(!JournalDurability::skip_sync(SyncMode::Synced));
    }

    #[test]
    fn parsing_accepts_the_two_levels_and_names_the_variable_otherwise() {
        assert_eq!(
            JournalDurability::parse(" Replicated "),
            Ok(JournalDurability::Replicated)
        );
        assert_eq!(
            JournalDurability::parse("strict"),
            Ok(JournalDurability::Strict)
        );
        // `fast` was the level's earlier name; it is not accepted.
        for unknown in ["fast", "durable", ""] {
            let error = JournalDurability::parse(unknown).unwrap_err();
            assert!(error.contains(JOURNAL_DURABILITY_ENV), "{error}");
        }
    }

    #[test]
    fn the_built_in_default_is_replicated() {
        assert_eq!(BUILT_IN_DEFAULT, JournalDurability::Replicated);
    }

    #[test]
    fn the_wire_enum_round_trips_and_rejects_unknown_values() {
        for level in [
            None,
            Some(JournalDurability::Strict),
            Some(JournalDurability::Replicated),
        ] {
            assert_eq!(
                JournalDurability::from_proto(JournalDurability::to_proto(level)),
                Ok(level)
            );
        }
        assert!(JournalDurability::from_proto(7).is_err());
    }
}
