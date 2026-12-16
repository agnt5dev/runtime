//! Active durability profile and startup-safety evaluation.

use std::path::Path;
use std::sync::OnceLock;
use std::time::Duration;

use engine_core::journal_durability::JournalDurability;
use engine_core::journal_sync::{JournalSyncSettings, SYNC_INTERVAL_ENV, SYNC_MAX_LAG_ENV};

use opentelemetry::metrics::Gauge;
use opentelemetry::KeyValue;
use serde::Serialize;

pub const DURABILITY_PROFILE_ENV: &str = "AGNT5_DURABILITY_PROFILE";
pub const BREAK_GLASS_ACK_ENV: &str = "AGNT5_DURABILITY_BREAK_GLASS_ACK";
pub const BREAK_GLASS_ACK_VALUE: &str = "I_ACKNOWLEDGE_DURABILITY_DEGRADATION";
/// Release gate for pause results by reference: when on, the runtime offers
/// workers `resume_state_by_reference_v1`. Default off.
pub const PAUSE_BY_REFERENCE_ENABLED_ENV: &str = "AGNT5_RUNTIME_PAUSE_BY_REFERENCE_ENABLED";
pub const DURABILITY_DEGRADED_REASONS: [&str; 4] = [
    "journal_fsync_disabled",
    "durability_storage_ephemeral",
    "lease_backed_push_disabled",
    "write_quorum_below_majority",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DurabilityProfile {
    Development,
    Production,
    BreakGlass,
}

impl DurabilityProfile {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Development => "development",
            Self::Production => "production",
            Self::BreakGlass => "break_glass",
        }
    }

    pub fn from_env() -> Result<Self, String> {
        Self::parse(
            &std::env::var(DURABILITY_PROFILE_ENV).unwrap_or_else(|_| "development".to_string()),
        )
    }

    pub fn parse(value: &str) -> Result<Self, String> {
        match value.trim().to_ascii_lowercase().as_str() {
            "development" | "dev" => Ok(Self::Development),
            "production" | "prod" => Ok(Self::Production),
            "break-glass" | "break_glass" => Ok(Self::BreakGlass),
            _ => Err(format!(
                "{DURABILITY_PROFILE_ENV} must be development, production, or break-glass; got {value:?}"
            )),
        }
    }

    /// Capabilities a production profile expects workers to honor for its
    /// durability guarantees. Optional protocol upgrades such as the pull
    /// completion lifecycle bundle are supported but never required.
    pub fn required_protocol_capabilities(self) -> Vec<String> {
        if self == Self::Production {
            durability_protocol_capabilities()
        } else {
            Vec::new()
        }
    }
}

/// Prevent a production deployment marker from silently falling back to the
/// development durability contract when profile wiring drifts.
///
/// The managed runtime's entry points (engine, coordinator, gateway) run this
/// at startup, so it also refuses an unreadable
/// `AGNT5_RUNTIME_PAUSE_BY_REFERENCE_ENABLED` instead of letting a typo leave
/// the capability silently off. `server` runs no profile check; there an
/// unreadable value just offers nothing.
///
/// It also refuses an unknown `AGNT5_JOURNAL_DURABILITY` and journal sync
/// settings that are not whole milliseconds: a typo must not leave a node at
/// a level or a loss window nobody chose. The production profile also bounds
/// the background sync (see [`validate_journal_sync`]).
pub fn validate_environment_profile(
    environment: &str,
    profile: DurabilityProfile,
) -> Result<(), String> {
    if environment.trim().eq_ignore_ascii_case("production")
        && profile == DurabilityProfile::Development
    {
        return Err(format!(
            "AGNT5_ENVIRONMENT=production requires {DURABILITY_PROFILE_ENV}=production or break-glass"
        ));
    }
    JournalDurability::from_env()?;
    validate_journal_sync(profile, &JournalSyncSettings::from_env()?)?;
    pause_by_reference_flag().clone().map(|_| ())
}

/// The longest background sync interval the production profile accepts.
pub const PRODUCTION_MAX_SYNC_INTERVAL: Duration = Duration::from_secs(1);
/// The longest lag past the interval the production profile accepts. A
/// power loss can take at most interval plus lag of confirmed writes, so
/// together they bound that window at two seconds.
pub const PRODUCTION_MAX_SYNC_LAG: Duration = Duration::from_secs(1);

/// The production profile accepts the replicated level only with a bounded
/// background sync: it refuses a journal whose unsynced writes would never
/// be synced in the background, or wait longer than a second for it, or a
/// lag bound above a second.
pub fn validate_journal_sync(
    profile: DurabilityProfile,
    settings: &JournalSyncSettings,
) -> Result<(), String> {
    if profile != DurabilityProfile::Production {
        return Ok(());
    }
    if settings.interval.is_zero() {
        return Err(format!(
            "production durability profile requires a background journal sync; \
             {SYNC_INTERVAL_ENV}=0 turns it off"
        ));
    }
    if settings.interval > PRODUCTION_MAX_SYNC_INTERVAL {
        return Err(format!(
            "production durability profile allows {SYNC_INTERVAL_ENV} up to {} ms; got {} ms",
            PRODUCTION_MAX_SYNC_INTERVAL.as_millis(),
            settings.interval.as_millis()
        ));
    }
    if settings.max_lag > PRODUCTION_MAX_SYNC_LAG {
        return Err(format!(
            "production durability profile allows {SYNC_MAX_LAG_ENV} up to {} ms; got {} ms",
            PRODUCTION_MAX_SYNC_LAG.as_millis(),
            settings.max_lag.as_millis()
        ));
    }
    Ok(())
}

/// Publish the active, startup-validated durability contract using only
/// closed-set labels. This is called after telemetry initialization.
pub fn record_durability_status(status: &DurabilityStatus) {
    let metrics = durability_metrics();
    let profile = status.profile.as_str();
    let profile_labels = [KeyValue::new("profile", profile)];
    metrics.profile.record(1, &profile_labels);
    metrics
        .startup_validated
        .record(u64::from(status.startup_validated), &profile_labels);
    metrics.production_guarantees_eligible.record(
        u64::from(status.production_guarantees_eligible),
        &profile_labels,
    );

    for reason in DURABILITY_DEGRADED_REASONS {
        metrics.degraded.record(
            u64::from(
                status
                    .degraded_reasons
                    .iter()
                    .any(|candidate| candidate == reason),
            ),
            &[
                KeyValue::new("profile", profile),
                KeyValue::new("reason", reason),
            ],
        );
    }

    for capability in supported_protocol_capabilities() {
        metrics.capability.record(
            1,
            &[
                KeyValue::new("profile", profile),
                KeyValue::new("capability", capability.clone()),
                KeyValue::new(
                    "required",
                    status
                        .required_protocol_capabilities
                        .contains(&capability)
                        .to_string(),
                ),
            ],
        );
    }
}

struct DurabilityMetrics {
    profile: Gauge<u64>,
    startup_validated: Gauge<u64>,
    production_guarantees_eligible: Gauge<u64>,
    degraded: Gauge<u64>,
    capability: Gauge<u64>,
}

fn durability_metrics() -> &'static DurabilityMetrics {
    static METRICS: OnceLock<DurabilityMetrics> = OnceLock::new();
    METRICS.get_or_init(|| {
        let meter = opentelemetry::global::meter("agnt5.runtime");
        DurabilityMetrics {
            profile: meter
                .u64_gauge("agnt5.runtime.durability.profile")
                .with_description("Active runtime durability profile; value is always 1.")
                .build(),
            startup_validated: meter
                .u64_gauge("agnt5.runtime.durability.startup_validated")
                .with_description("Whether engine-owned durability inputs passed startup validation.")
                .build(),
            production_guarantees_eligible: meter
                .u64_gauge("agnt5.runtime.durability.production_guarantees_eligible")
                .with_description("Whether the active runtime configuration is eligible for production durability claims.")
                .build(),
            degraded: meter
                .u64_gauge("agnt5.runtime.durability.degraded")
                .with_description("Fixed durability degradation reasons, recorded as 0 or 1.")
                .build(),
            capability: meter
                .u64_gauge("agnt5.runtime.durability.capability")
                .with_description("Supported worker protocol capabilities and whether the active profile requires them.")
                .build(),
        }
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurabilityInputs<'a> {
    pub sync_writes: bool,
    pub data_dir: &'a Path,
    pub lease_backed_push: bool,
    pub cluster_size: Option<usize>,
    pub write_quorum: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DurabilityStatus {
    pub profile: DurabilityProfile,
    pub startup_validated: bool,
    pub production_guarantees_eligible: bool,
    pub break_glass_acknowledged: bool,
    pub supported_protocol_capabilities: Vec<String>,
    pub required_protocol_capabilities: Vec<String>,
    pub degraded_reasons: Vec<String>,
    /// The level a write that does not ask for one is confirmed at.
    pub journal_durability: &'static str,
    /// How often journals sync unsynced writes in the background; 0 is off.
    pub journal_sync_interval_ms: u64,
    /// How far past the interval the oldest unsynced write may get before
    /// writers sync on their own. Interval plus this bounds what a power
    /// loss of every confirming node can take.
    pub journal_sync_max_lag_ms: u64,
}

/// The journal level and sync settings this process runs with, as startup
/// validated them.
fn journal_settings() -> (&'static str, u64, u64) {
    let sync = JournalSyncSettings::from_env().unwrap_or_default();
    (
        JournalDurability::runtime_default().as_str(),
        sync.interval.as_millis() as u64,
        sync.max_lag.as_millis() as u64,
    )
}

impl DurabilityStatus {
    /// Gateway-only processes publish the profile and protocol contract while
    /// leaving engine-owned storage/quorum validation explicitly unearned.
    pub fn remote_engine(profile: DurabilityProfile) -> Self {
        let (journal_durability, journal_sync_interval_ms, journal_sync_max_lag_ms) =
            journal_settings();
        Self {
            profile,
            startup_validated: false,
            production_guarantees_eligible: false,
            break_glass_acknowledged: false,
            supported_protocol_capabilities: supported_protocol_capabilities(),
            required_protocol_capabilities: profile.required_protocol_capabilities(),
            degraded_reasons: Vec::new(),
            journal_durability,
            journal_sync_interval_ms,
            journal_sync_max_lag_ms,
        }
    }

    pub fn development_default() -> Self {
        Self::remote_engine(DurabilityProfile::Development)
    }
}

pub fn evaluate_durability_profile(
    profile: DurabilityProfile,
    inputs: &DurabilityInputs<'_>,
    break_glass_ack: Option<&str>,
) -> Result<DurabilityStatus, String> {
    let mut degraded_reasons = Vec::new();
    let (journal_durability, journal_sync_interval_ms, journal_sync_max_lag_ms) =
        journal_settings();
    // A `replicated` default with the background sync off never syncs most
    // writes either: they reach the disk only with a later synced write, a
    // clean close or the kernel's own writeback.
    let never_syncs = journal_durability == JournalDurability::Replicated.as_str()
        && journal_sync_interval_ms == 0;
    if !inputs.sync_writes || never_syncs {
        degraded_reasons.push("journal_fsync_disabled".to_string());
    }
    if is_ephemeral_data_path(inputs.data_dir) {
        degraded_reasons.push("durability_storage_ephemeral".to_string());
    }
    if !inputs.lease_backed_push {
        degraded_reasons.push("lease_backed_push_disabled".to_string());
    }
    if let (Some(cluster_size), Some(write_quorum)) = (inputs.cluster_size, inputs.write_quorum) {
        let majority = cluster_size / 2 + 1;
        if write_quorum < majority {
            degraded_reasons.push("write_quorum_below_majority".to_string());
        }
    }

    let break_glass_acknowledged = validate_break_glass_ack(profile, break_glass_ack)?;
    if profile == DurabilityProfile::Production && !degraded_reasons.is_empty() {
        return Err(format!(
            "production durability profile rejected unsafe configuration: {}",
            degraded_reasons.join(",")
        ));
    }

    Ok(DurabilityStatus {
        journal_durability,
        journal_sync_interval_ms,
        journal_sync_max_lag_ms,
        profile,
        startup_validated: true,
        production_guarantees_eligible: profile == DurabilityProfile::Production,
        break_glass_acknowledged,
        supported_protocol_capabilities: supported_protocol_capabilities(),
        required_protocol_capabilities: profile.required_protocol_capabilities(),
        degraded_reasons,
    })
}

pub fn validate_break_glass_ack(
    profile: DurabilityProfile,
    break_glass_ack: Option<&str>,
) -> Result<bool, String> {
    let acknowledged = profile == DurabilityProfile::BreakGlass
        && break_glass_ack.map(str::trim) == Some(BREAK_GLASS_ACK_VALUE);
    if profile == DurabilityProfile::BreakGlass && !acknowledged {
        return Err(format!(
            "break-glass durability profile requires {BREAK_GLASS_ACK_ENV}={BREAK_GLASS_ACK_VALUE}"
        ));
    }
    Ok(acknowledged)
}

/// Capabilities that carry a durability guarantee.
pub fn durability_protocol_capabilities() -> Vec<String> {
    vec![
        engine_core::activation::DURABLE_ACTIVATION_V1_CAPABILITY.to_string(),
        engine_core::activation::DURABLE_SUSPENSION_V1_CAPABILITY.to_string(),
    ]
}

/// Every worker protocol capability this runtime negotiates: the durability
/// set plus additive optimizations a worker may opt into.
pub fn supported_protocol_capabilities() -> Vec<String> {
    protocol_capabilities_offered(
        pause_by_reference_enabled(),
        engine_core::pull_dispatch::lease_revocations_enabled(),
    )
}

fn protocol_capabilities_offered(pause_by_reference: bool, lease_revocations: bool) -> Vec<String> {
    let mut capabilities = durability_protocol_capabilities();
    capabilities.push(engine_core::activation::PULL_COMPLETION_LIFECYCLE_V1_CAPABILITY.to_string());
    capabilities.push(engine_core::activation::SERVER_SLOT_SCALING_V1_CAPABILITY.to_string());
    // Supported whatever AGNT5_TOOL_POLICY_MODE says: it means only that this
    // runtime has the two policy outcomes and CommitApprovalWait.
    capabilities.push(engine_core::activation::TOOL_POLICY_V1_CAPABILITY.to_string());
    // Off, new sessions stop negotiating it, and the runtime also stops
    // publishing revocations, so sessions that negotiated it already see none.
    if lease_revocations {
        capabilities.push(engine_core::activation::LEASE_REVOCATIONS_V1_CAPABILITY.to_string());
    }
    // The flag gates only the offer. Nothing the runtime serves to resume a
    // paused run depends on it, so turning it off strands no run paused while
    // it was on; later sessions just stop negotiating it.
    if pause_by_reference {
        capabilities
            .push(engine_core::activation::RESUME_STATE_BY_REFERENCE_V1_CAPABILITY.to_string());
    }
    capabilities
}

/// Whether the runtime offers `resume_state_by_reference_v1`, read once per
/// process. An unreadable value offers nothing here; the managed runtime's
/// startup refuses it through [`validate_environment_profile`].
pub fn pause_by_reference_enabled() -> bool {
    matches!(pause_by_reference_flag(), Ok(true))
}

fn pause_by_reference_flag() -> &'static Result<bool, String> {
    static FLAG: OnceLock<Result<bool, String>> = OnceLock::new();
    FLAG.get_or_init(|| {
        parse_pause_by_reference_enabled(
            std::env::var(PAUSE_BY_REFERENCE_ENABLED_ENV)
                .ok()
                .as_deref(),
        )
    })
}

fn parse_pause_by_reference_enabled(value: Option<&str>) -> Result<bool, String> {
    match value.unwrap_or("false").trim() {
        "true" | "1" => Ok(true),
        "false" | "0" | "" => Ok(false),
        other => Err(format!(
            "invalid {PAUSE_BY_REFERENCE_ENABLED_ENV}: {other} (expected true, false, 1 or 0)"
        )),
    }
}

fn is_ephemeral_data_path(path: &Path) -> bool {
    ["/tmp", "/private/tmp", "/var/tmp", "/dev/shm", "/run/shm"]
        .into_iter()
        .any(|prefix| path.starts_with(prefix))
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    fn safe_inputs() -> DurabilityInputs<'static> {
        DurabilityInputs {
            sync_writes: true,
            data_dir: Path::new("/var/lib/agnt5-runtime"),
            lease_backed_push: true,
            cluster_size: Some(3),
            write_quorum: Some(2),
        }
    }

    #[test]
    fn production_rejects_each_unsafe_durability_setting() {
        let cases = [
            (
                DurabilityInputs {
                    sync_writes: false,
                    ..safe_inputs()
                },
                "journal_fsync_disabled",
            ),
            (
                DurabilityInputs {
                    data_dir: Path::new("/tmp/agnt5-engine"),
                    ..safe_inputs()
                },
                "durability_storage_ephemeral",
            ),
            (
                DurabilityInputs {
                    data_dir: Path::new("/dev/shm/agnt5-engine"),
                    ..safe_inputs()
                },
                "durability_storage_ephemeral",
            ),
            (
                DurabilityInputs {
                    lease_backed_push: false,
                    ..safe_inputs()
                },
                "lease_backed_push_disabled",
            ),
            (
                DurabilityInputs {
                    write_quorum: Some(1),
                    ..safe_inputs()
                },
                "write_quorum_below_majority",
            ),
        ];

        for (inputs, reason) in cases {
            let error = evaluate_durability_profile(DurabilityProfile::Production, &inputs, None)
                .unwrap_err();
            assert!(error.contains(reason), "{error}");
        }
    }

    #[test]
    fn production_requires_worker_protocol_capabilities_and_earns_claim() {
        let status =
            evaluate_durability_profile(DurabilityProfile::Production, &safe_inputs(), None)
                .unwrap();
        assert!(status.production_guarantees_eligible);
        assert_eq!(status.required_protocol_capabilities.len(), 2);
        assert!(status.degraded_reasons.is_empty());
    }

    #[test]
    fn development_reports_degradation_without_earning_production_claim() {
        let status = evaluate_durability_profile(
            DurabilityProfile::Development,
            &DurabilityInputs {
                sync_writes: false,
                data_dir: Path::new("/tmp/agnt5-engine"),
                lease_backed_push: false,
                cluster_size: Some(3),
                write_quorum: Some(1),
            },
            None,
        )
        .unwrap();
        assert_eq!(status.degraded_reasons.len(), 4);
        assert!(!status.production_guarantees_eligible);
        assert!(status.required_protocol_capabilities.is_empty());
    }

    #[test]
    fn break_glass_requires_exact_ack_and_stays_degraded() {
        let inputs = DurabilityInputs {
            sync_writes: false,
            ..safe_inputs()
        };
        assert!(
            evaluate_durability_profile(DurabilityProfile::BreakGlass, &inputs, None,).is_err()
        );

        let status = evaluate_durability_profile(
            DurabilityProfile::BreakGlass,
            &inputs,
            Some(BREAK_GLASS_ACK_VALUE),
        )
        .unwrap();
        assert!(status.break_glass_acknowledged);
        assert!(!status.production_guarantees_eligible);
        assert_eq!(status.degraded_reasons, vec!["journal_fsync_disabled"]);
    }

    #[test]
    fn observability_dimensions_are_fixed_and_complete() {
        assert_eq!(
            DURABILITY_DEGRADED_REASONS,
            [
                "journal_fsync_disabled",
                "durability_storage_ephemeral",
                "lease_backed_push_disabled",
                "write_quorum_below_majority",
            ]
        );
        assert_eq!(protocol_capabilities_offered(false, false).len(), 5);
        assert_eq!(protocol_capabilities_offered(false, true).len(), 6);
        assert!(protocol_capabilities_offered(false, true)
            .contains(&engine_core::activation::LEASE_REVOCATIONS_V1_CAPABILITY.to_string()));
        assert!(!DurabilityProfile::Production
            .required_protocol_capabilities()
            .contains(&engine_core::activation::LEASE_REVOCATIONS_V1_CAPABILITY.to_string()));
        assert!(protocol_capabilities_offered(false, false)
            .contains(&engine_core::activation::TOOL_POLICY_V1_CAPABILITY.to_string()));
        assert_eq!(durability_protocol_capabilities().len(), 2);
        assert!(protocol_capabilities_offered(false, false).contains(
            &engine_core::activation::PULL_COMPLETION_LIFECYCLE_V1_CAPABILITY.to_string()
        ));
        assert!(protocol_capabilities_offered(false, false)
            .contains(&engine_core::activation::SERVER_SLOT_SCALING_V1_CAPABILITY.to_string()));
        assert!(!DurabilityProfile::Production
            .required_protocol_capabilities()
            .contains(
                &engine_core::activation::PULL_COMPLETION_LIFECYCLE_V1_CAPABILITY.to_string()
            ));
        assert!(!DurabilityProfile::Production
            .required_protocol_capabilities()
            .contains(&engine_core::activation::SERVER_SLOT_SCALING_V1_CAPABILITY.to_string()));
        assert_eq!(DurabilityProfile::Production.as_str(), "production");
    }

    #[test]
    fn production_environment_cannot_silently_use_development_profile() {
        assert!(
            validate_environment_profile("production", DurabilityProfile::Development).is_err()
        );
        assert!(validate_environment_profile("production", DurabilityProfile::Production).is_ok());
        assert!(validate_environment_profile("production", DurabilityProfile::BreakGlass).is_ok());
        assert!(
            validate_environment_profile("development", DurabilityProfile::Development).is_ok()
        );
    }

    #[test]
    fn pause_by_reference_capability_is_offered_only_with_the_flag_on() {
        let by_reference =
            engine_core::activation::RESUME_STATE_BY_REFERENCE_V1_CAPABILITY.to_string();
        assert_eq!(by_reference, "resume_state_by_reference_v1");

        let off = protocol_capabilities_offered(false, false);
        assert!(!off.contains(&by_reference));
        assert_eq!(off.len(), 5);

        let on = protocol_capabilities_offered(true, false);
        assert!(on.contains(&by_reference));
        assert_eq!(on.len(), 6);
        // The flag adds the offer and changes nothing else.
        assert_eq!(&on[..5], &off[..]);

        // Never a durability requirement: an old SDK that doesn't ask for it
        // keeps today's pause.
        for profile in [
            DurabilityProfile::Development,
            DurabilityProfile::Production,
            DurabilityProfile::BreakGlass,
        ] {
            assert!(!profile
                .required_protocol_capabilities()
                .contains(&by_reference));
        }
    }

    #[test]
    fn the_production_profile_bounds_the_background_journal_sync() {
        let settings = |interval: &str| JournalSyncSettings::parse(Some(interval), None).unwrap();
        for profile in [
            DurabilityProfile::Development,
            DurabilityProfile::BreakGlass,
            DurabilityProfile::Production,
        ] {
            assert!(validate_journal_sync(profile, &settings("10")).is_ok());
            assert!(validate_journal_sync(profile, &settings("1000")).is_ok());
        }
        for interval in ["0", "1001"] {
            let error = validate_journal_sync(DurabilityProfile::Production, &settings(interval))
                .unwrap_err();
            assert!(error.contains(SYNC_INTERVAL_ENV), "{error}");
            assert!(
                validate_journal_sync(DurabilityProfile::Development, &settings(interval)).is_ok()
            );
        }
    }

    #[test]
    fn the_production_profile_bounds_the_journal_sync_lag() {
        let settings = |lag: &str| JournalSyncSettings::parse(Some("10"), Some(lag)).unwrap();
        assert!(validate_journal_sync(DurabilityProfile::Production, &settings("1000")).is_ok());
        let error =
            validate_journal_sync(DurabilityProfile::Production, &settings("1001")).unwrap_err();
        assert!(error.contains(SYNC_MAX_LAG_ENV), "{error}");
        assert!(validate_journal_sync(DurabilityProfile::Development, &settings("1001")).is_ok());
    }

    #[test]
    fn the_status_reports_the_lag_bound() {
        let status = DurabilityStatus::development_default();
        let expected = JournalSyncSettings::from_env().unwrap_or_default();
        assert_eq!(
            status.journal_sync_max_lag_ms,
            expected.max_lag.as_millis() as u64
        );
    }

    #[test]
    fn pause_by_reference_flag_defaults_off_and_rejects_unknown_values() {
        assert_eq!(parse_pause_by_reference_enabled(None), Ok(false));
        assert_eq!(parse_pause_by_reference_enabled(Some("")), Ok(false));
        assert_eq!(parse_pause_by_reference_enabled(Some("false")), Ok(false));
        assert_eq!(parse_pause_by_reference_enabled(Some("0")), Ok(false));
        assert_eq!(parse_pause_by_reference_enabled(Some("true")), Ok(true));
        assert_eq!(parse_pause_by_reference_enabled(Some(" 1 ")), Ok(true));
        for invalid in ["yes", "on", "TRUE", "enabled"] {
            let error = parse_pause_by_reference_enabled(Some(invalid)).unwrap_err();
            assert!(error.contains(PAUSE_BY_REFERENCE_ENABLED_ENV), "{error}");
        }
    }
}
