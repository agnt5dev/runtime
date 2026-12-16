//! How often the journal syncs unsynced writes to disk in the background.
//!
//! This is the one place the two settings are parsed. The journal reads them
//! when it opens, and startup checks read them to refuse a bad value, so the
//! two can never disagree about what a value means.

use std::time::Duration;

/// How often the background task syncs unsynced journal writes to disk, in
/// milliseconds. `0` stops the background sync: unsynced writes then reach
/// the disk only with a later synced write, a clean close or the kernel's
/// own writeback, which widens what a power loss can take.
pub const SYNC_INTERVAL_ENV: &str = "AGNT5_JOURNAL_SYNC_INTERVAL_MS";
/// How long past the interval the oldest unsynced write may wait before an
/// unsynced write syncs on its own before returning, in milliseconds.
pub const SYNC_MAX_LAG_ENV: &str = "AGNT5_JOURNAL_SYNC_MAX_LAG_MS";

pub const DEFAULT_SYNC_INTERVAL: Duration = Duration::from_millis(10);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JournalSyncSettings {
    pub interval: Duration,
    /// Unset, this is one interval: the time one background sync may take
    /// before writers start syncing on their own.
    pub max_lag: Duration,
}

impl Default for JournalSyncSettings {
    fn default() -> Self {
        Self {
            interval: DEFAULT_SYNC_INTERVAL,
            max_lag: DEFAULT_SYNC_INTERVAL,
        }
    }
}

impl JournalSyncSettings {
    pub fn from_env() -> Result<Self, String> {
        Self::parse(
            std::env::var(SYNC_INTERVAL_ENV).ok().as_deref(),
            std::env::var(SYNC_MAX_LAG_ENV).ok().as_deref(),
        )
    }

    /// Parse the two values as the environment holds them. Unset or blank
    /// takes the default; anything else must be whole milliseconds.
    pub fn parse(interval: Option<&str>, max_lag: Option<&str>) -> Result<Self, String> {
        let millis = |name: &str, value: Option<&str>| -> Result<Option<Duration>, String> {
            match value.map(str::trim).filter(|value| !value.is_empty()) {
                None => Ok(None),
                Some(value) => value
                    .parse::<u64>()
                    .map(|ms| Some(Duration::from_millis(ms)))
                    .map_err(|_| format!("{name}={value:?} is not a whole number of milliseconds")),
            }
        };
        let interval = millis(SYNC_INTERVAL_ENV, interval)?.unwrap_or(DEFAULT_SYNC_INTERVAL);
        let max_lag = millis(SYNC_MAX_LAG_ENV, max_lag)?.unwrap_or(interval);
        Ok(Self { interval, max_lag })
    }

    /// How old the oldest unsynced write may get before writers sync on
    /// their own; `None` when the background sync is off.
    pub fn lag_bound(&self) -> Option<Duration> {
        (!self.interval.is_zero()).then(|| self.interval.saturating_add(self.max_lag))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unset_values_take_ten_milliseconds_and_one_interval_of_lag() {
        let settings = JournalSyncSettings::parse(None, None).unwrap();
        assert_eq!(settings, JournalSyncSettings::default());
        assert_eq!(settings.lag_bound(), Some(Duration::from_millis(20)));
        assert_eq!(
            JournalSyncSettings::parse(Some(" "), Some("")).unwrap(),
            settings
        );
    }

    #[test]
    fn the_lag_follows_the_interval_unless_set() {
        let settings = JournalSyncSettings::parse(Some("50"), None).unwrap();
        assert_eq!(settings.interval, Duration::from_millis(50));
        assert_eq!(settings.max_lag, Duration::from_millis(50));
        let settings = JournalSyncSettings::parse(Some("50"), Some("5")).unwrap();
        assert_eq!(settings.lag_bound(), Some(Duration::from_millis(55)));
    }

    #[test]
    fn an_interval_of_zero_turns_the_background_sync_and_its_bound_off() {
        let settings = JournalSyncSettings::parse(Some("0"), None).unwrap();
        assert!(settings.interval.is_zero());
        assert_eq!(settings.lag_bound(), None);
    }

    #[test]
    fn a_value_that_is_not_whole_milliseconds_names_the_variable() {
        for (interval, max_lag, name) in [
            (Some("10ms"), None, SYNC_INTERVAL_ENV),
            (Some("-1"), None, SYNC_INTERVAL_ENV),
            (None, Some("1.5"), SYNC_MAX_LAG_ENV),
        ] {
            let error = JournalSyncSettings::parse(interval, max_lag).unwrap_err();
            assert!(error.contains(name), "{error}");
        }
    }
}
