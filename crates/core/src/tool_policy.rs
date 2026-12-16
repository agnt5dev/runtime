//! The tool policy's decision at call start.
//!
//! The first version decides only one thing: on an agent instance's run that
//! was started under the policy, a tool registered as needing confirmation
//! requires a person's approval before its code runs. Every other call is
//! allowed. Taint, rules and policy versions come later; they add fields to
//! [`CallFacts`] and a `Full` mode, and change no caller.
//!
//! [`decide`] is pure. The service gathers the facts (the run's stamp, the
//! tool's registered care, an answer already recorded for this call) and
//! passes the verdict to `decide_begin`.

use serde_json::Value;
use sha2::{Digest, Sha256};

/// Runtime environment variable that turns the policy on for new instance
/// runs. Read once, when the supervisor starts a run.
pub const TOOL_POLICY_MODE_ENV: &str = "AGNT5_TOOL_POLICY_MODE";

/// Run metadata stamped on an instance run's `run.queued` when it starts
/// under the policy. The stamp, not the mode at the time of a call, decides
/// whether the run's calls are decided, so a run keeps its answer across
/// retries, resumes and a mode turned off.
pub const META_TOOL_POLICY: &str = "tool_policy";

/// The runtime's record of a call held for approval, written at the call's
/// begin. It isn't a request: requests are written only with their wait.
pub const POLICY_DECIDED_EVENT: &str = "policy.decided";

/// The runtime's record of a committed wait. Agent-outbox turns it into the
/// `approval.requested` project webhook event. Only the runtime writes it.
pub const APPROVAL_WAITING_EVENT: &str = "approval.waiting";

/// Metadata naming the kind of an approval record. Tool-policy requests,
/// answers and resolutions carry [`APPROVAL_KIND_TOOL_POLICY`], which keeps
/// them apart from a workflow's `wait_for_user` approvals.
pub const META_APPROVAL_KIND: &str = "approval_kind";
pub const APPROVAL_KIND_TOOL_POLICY: &str = "tool_policy";
/// Metadata naming the wait a tool-policy record belongs to.
pub const META_WAIT_ID: &str = "wait_id";
/// Metadata naming the approval request a record is about.
pub const META_APPROVAL_ID: &str = "approval_id";
/// Metadata carrying a tool-policy answer's decision.
pub const META_DECISION: &str = "decision";

/// The `workflow.paused` reason for an approval wait.
pub const PAUSE_REASON_APPROVAL: &str = "approval";

/// Who may answer a tool call's request in the first version: the run's
/// principals and project members with the approver role (PERM-97, PERM-126).
pub const TOOL_CALL_ANSWERABLE_BY: [&str; 2] = ["principals", "approver_role"];

/// The run's label in `approval.waiting` until taint tracking exists.
pub const UNKNOWN_LABEL: &str = "unknown";

/// The key kind of an instance run in the first version, which has only
/// `user` keys.
pub const USER_KEY_KIND: &str = "user";

/// A sample `approval.waiting` payload with exactly PERM-127's fields. The
/// runtime's tests check the record it writes against it, and agent-outbox's
/// tests build their event from it, so the two never drift apart.
#[doc(hidden)]
pub const APPROVAL_WAITING_FIXTURE: &str = include_str!("fixtures/approval_waiting.json");

/// What a rejected call returns to the model.
pub const REJECTED_RESULT: &str = r#"{"error":"rejected"}"#;
/// Resume source prefix for a wait's resume request: answers to one wait
/// share one request.
pub const APPROVAL_WAIT_RESUME_SOURCE_PREFIX: &str = "approval_wait:";

/// How the policy treats new runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PolicyMode {
    /// Today's behavior: nothing is decided.
    Off,
    /// Only tools registered as needing confirmation require approval.
    ConfirmationOnly,
}

impl PolicyMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::ConfirmationOnly => "confirmation_only",
        }
    }

    /// Parse the environment's value. Unset or empty is `off`; anything else
    /// unknown stops startup rather than guessing.
    pub fn from_value(value: Option<&str>) -> Result<Self, String> {
        match value.map(str::trim).unwrap_or_default() {
            "" | "off" => Ok(Self::Off),
            "confirmation_only" => Ok(Self::ConfirmationOnly),
            other => Err(format!(
                "{TOOL_POLICY_MODE_ENV} must be off or confirmation_only; got {other:?}"
            )),
        }
    }

    pub fn from_env() -> Result<Self, String> {
        Self::from_value(std::env::var(TOOL_POLICY_MODE_ENV).ok().as_deref())
    }

    /// A run's mode from its start stamp. A run without one isn't decided.
    pub fn from_stamp(stamp: Option<&str>) -> Self {
        match stamp {
            Some("confirmation_only") => Self::ConfirmationOnly,
            _ => Self::Off,
        }
    }
}

/// How careful a tool is, as its worker registered it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Care {
    /// `confirmation=True` on a keyed agent (PERM-7, PERM-114).
    AlwaysRequireApproval,
    /// Nothing declared.
    Unspecified,
}

/// An answer already recorded for this call's request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordedDecision {
    Approved,
    Rejected,
    /// The request expired unanswered (PERM-88).
    Expired,
    /// The request was approved, but its expiry passed before the call
    /// started (PERM-89).
    CallExpired,
}

/// What the policy knows about one durable call.
#[derive(Clone, Debug)]
pub struct CallFacts<'a> {
    /// The tool's name, the activation's display name.
    pub tool: &'a str,
    /// The call's step id: its activation id.
    pub step_id: &'a str,
    /// The call's argument hash: its input digest.
    pub input_digest: &'a [u8],
    pub instance_run: bool,
    pub care: Care,
    /// An answer recorded for this call's request, if any.
    pub prior: Option<RecordedDecision>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub enum Verdict {
    #[default]
    Allow,
    RequireApproval {
        request_id: String,
    },
    Denied {
        result: Value,
        reason: &'static str,
    },
}

/// The policy decision for one durable tool call (PERM-1). `mode` is the
/// run's start stamp, never the mode at the time of the call.
pub fn decide(mode: PolicyMode, facts: &CallFacts<'_>) -> Verdict {
    if mode == PolicyMode::Off || !facts.instance_run {
        return Verdict::Allow;
    }
    match (facts.care, facts.prior) {
        (Care::Unspecified, _) => Verdict::Allow,
        (Care::AlwaysRequireApproval, Some(RecordedDecision::Approved)) => Verdict::Allow,
        (Care::AlwaysRequireApproval, Some(RecordedDecision::Rejected)) => Verdict::Denied {
            result: rejected_result(),
            reason: "rejected",
        },
        (Care::AlwaysRequireApproval, Some(RecordedDecision::Expired)) => Verdict::Denied {
            result: expired_result(),
            reason: DECISION_EXPIRED,
        },
        (Care::AlwaysRequireApproval, Some(RecordedDecision::CallExpired)) => Verdict::Denied {
            result: call_expired_result(),
            reason: CALL_EXPIRED_REASON,
        },
        (Care::AlwaysRequireApproval, None) => Verdict::RequireApproval {
            request_id: request_id(facts.step_id, facts.input_digest),
        },
    }
}

/// The result a rejected call returns (PERM-65).
pub fn rejected_result() -> Value {
    serde_json::json!({"error": "rejected"})
}

/// What an expired request's call returns to the model (PERM-88).
pub fn expired_result() -> Value {
    serde_json::json!({"error": DECISION_EXPIRED})
}

/// What a call returns when its approval outlived its request (PERM-89).
pub fn call_expired_result() -> Value {
    serde_json::json!({"error": DECISION_EXPIRED, "reason": CALL_EXPIRED_REASON})
}

/// Whether a request's expiry has passed. A request committed before
/// requests expired has none, and never expires.
pub fn approval_outlived(expires_at_ns: Option<i64>, now_ns: i64) -> bool {
    expires_at_ns.is_some_and(|expires_at_ns| now_ns > expires_at_ns)
}

/// A request's id: derived from the call's step id and argument hash, so a
/// retry or a failover reaches the same request.
pub fn request_id(step_id: &str, input_digest: &[u8]) -> String {
    let mut hasher = Sha256::new();
    for value in [
        b"agnt5.approval.request.v1".as_slice(),
        step_id.as_bytes(),
        input_digest,
    ] {
        hasher.update((value.len() as u64).to_be_bytes());
        hasher.update(value);
    }
    hex(&hasher.finalize())
}

/// A wait's id: derived from the run and its sorted request ids, so a
/// repeated commit of the same requests is the same wait (PERM-63).
pub fn wait_id(run_id: &str, request_ids: &[String]) -> String {
    let mut sorted: Vec<&str> = request_ids.iter().map(String::as_str).collect();
    sorted.sort_unstable();
    sorted.dedup();
    let mut hasher = Sha256::new();
    for value in std::iter::once(b"agnt5.approval.wait.v1".as_slice())
        .chain(std::iter::once(run_id.as_bytes()))
        .chain(sorted.iter().map(|id| id.as_bytes()))
    {
        hasher.update((value.len() as u64).to_be_bytes());
        hasher.update(value);
    }
    hex(&hasher.finalize())
}

/// Read a tool's care from an agent's registered definition: the
/// `requires_confirmation` flag the SDK sends for each tool. Returns `None`
/// when the definition doesn't carry the flag at all, which is an older
/// worker's registration: its calls are allowed, as today.
pub fn care_from_definition(definition: &Value, tool: &str) -> Option<Care> {
    let tools = definition.get("tools")?.as_array()?;
    if !tools
        .iter()
        .any(|entry| entry.get("requires_confirmation").is_some())
    {
        return None;
    }
    let needs = tools.iter().any(|entry| {
        entry.get("name").and_then(Value::as_str) == Some(tool)
            && entry
                .get("requires_confirmation")
                .and_then(Value::as_bool)
                .unwrap_or(false)
    });
    Some(if needs {
        Care::AlwaysRequireApproval
    } else {
        Care::Unspecified
    })
}

/// Route config key carrying the names of an agent's tools that need
/// confirmation, as a JSON array. Present only when the worker registered the
/// flag, so an older worker's agent has no key at all.
pub const ROUTE_CONFIG_CONFIRMATION_TOOLS: &str = "tool_policy_confirmation_tools";

/// The route config value for an agent's registered definition, if the
/// worker sent `requires_confirmation`.
pub fn confirmation_tools_route_config(definition: &str) -> Option<String> {
    let definition: Value = serde_json::from_str(definition).ok()?;
    let tools = definition.get("tools")?.as_array()?;
    if !tools
        .iter()
        .any(|entry| entry.get("requires_confirmation").is_some())
    {
        return None;
    }
    let mut names: Vec<&str> = tools
        .iter()
        .filter(|entry| {
            entry
                .get("requires_confirmation")
                .and_then(Value::as_bool)
                .unwrap_or(false)
        })
        .filter_map(|entry| entry.get("name").and_then(Value::as_str))
        .collect();
    names.sort_unstable();
    names.dedup();
    serde_json::to_string(&names).ok()
}

/// A tool's care from its agent's route config.
pub fn care_from_route_config(value: Option<&str>, tool: &str) -> Option<Care> {
    let names: Vec<String> = serde_json::from_str(value?).ok()?;
    Some(if names.iter().any(|name| name == tool) {
        Care::AlwaysRequireApproval
    } else {
        Care::Unspecified
    })
}

/// The agent's registered config entry for how long its requests wait, in
/// seconds, as `Agent(approval_expiry=)` sends it.
pub const COMPONENT_CONFIG_APPROVAL_EXPIRY_S: &str = "approval_expiry_s";
/// Route config key carrying an agent's request expiry, in seconds. Present
/// only when the agent set a valid one.
pub const ROUTE_CONFIG_APPROVAL_EXPIRY_S: &str = "tool_policy_approval_expiry_s";
/// How long a request waits when its agent sets nothing: 72 hours.
pub const DEFAULT_APPROVAL_EXPIRY_S: u64 = 72 * 60 * 60;
/// The shortest expiry an agent may set. It also keeps clock skew between
/// the committing node and the deciding one small beside it.
pub const MIN_APPROVAL_EXPIRY_S: u64 = 60;

/// The route config value for an agent's registered expiry, if it set a
/// valid one. The SDK refuses less than a minute; an older or foreign SDK's
/// value below it is dropped here, so the default applies.
pub fn approval_expiry_route_config(
    config: &std::collections::HashMap<String, String>,
) -> Option<String> {
    let seconds: u64 = config
        .get(COMPONENT_CONFIG_APPROVAL_EXPIRY_S)?
        .trim()
        .parse()
        .ok()?;
    (seconds >= MIN_APPROVAL_EXPIRY_S).then(|| seconds.to_string())
}

/// An agent's request expiry from its route config, in seconds.
pub fn approval_expiry_s(value: Option<&str>) -> u64 {
    value
        .and_then(|value| value.trim().parse::<u64>().ok())
        .filter(|seconds| *seconds >= MIN_APPROVAL_EXPIRY_S)
        .unwrap_or(DEFAULT_APPROVAL_EXPIRY_S)
}

/// The decision, `decided_by` and channel an expiry records.
pub const DECISION_EXPIRED: &str = "expired";
pub const EXPIRY_DECIDED_BY: &str = "agnt5";
pub const EXPIRY_CHANNEL: &str = "expiry";
/// The begin's record that an approved call's request expired before the
/// call started (PERM-89). Its slot is the request's, so it's written once.
pub const APPROVAL_CALL_EXPIRED_EVENT: &str = "approval.call_expired";
pub const CALL_EXPIRED_REASON: &str = "approval_expired";
/// Metadata on `approval.waiting` with the wait's expiry, in Unix
/// nanoseconds. Its payload stays PERM-127's fields.
pub const META_EXPIRES_AT_NS: &str = "expires_at_ns";

/// A sample of an expiry's `approval.resolved` payload, with what
/// `approval.expired` announces (PERM-127). Agent-outbox builds the event
/// from it.
#[doc(hidden)]
pub const APPROVAL_EXPIRED_FIXTURE: &str = include_str!("fixtures/approval_expired.json");

/// The `schedule_payload` key of a wait's expiry timer.
pub const APPROVAL_EXPIRY_PAYLOAD_KEY: &str = "approval_expiry";

/// What a wait's expiry timer carries: the wait and its requests.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ApprovalExpiry {
    pub wait_id: String,
    pub request_ids: Vec<String>,
}

impl ApprovalExpiry {
    pub fn from_schedule_payload(schedule_payload: &[u8]) -> Option<Self> {
        let mut payload: Value = serde_json::from_slice(schedule_payload).ok()?;
        serde_json::from_value(payload.get_mut(APPROVAL_EXPIRY_PAYLOAD_KEY)?.take()).ok()
    }
}

/// A wait's expiry timer id, derived from the wait, so a repeated commit
/// schedules the same timer.
pub fn approval_expiry_timer_id(wait_id: &str) -> String {
    format!("approval-expiry-{wait_id}")
}

/// The `timer.scheduled` a wait's commit adds on its run, firing at the
/// wait's expiry.
pub fn approval_expiry_timer(
    project_id: &str,
    run_id: &str,
    wait_id: &str,
    request_ids: &[String],
    fire_at_ns: i64,
    timestamp_ns: i64,
) -> Result<crate::types::Record, String> {
    let data = serde_json::to_vec(&serde_json::json!({
        "fire_at_ns": fire_at_ns,
        "schedule_payload": {
            APPROVAL_EXPIRY_PAYLOAD_KEY: ApprovalExpiry {
                wait_id: wait_id.to_string(),
                request_ids: request_ids.to_vec(),
            },
        },
    }))
    .map_err(|error| format!("encode approval expiry timer: {error}"))?;
    Ok(crate::types::Record {
        offset: crate::types::Offset::ZERO,
        project_id: project_id.to_string(),
        run_id: run_id.to_string(),
        event_type: "timer.scheduled".to_string(),
        data: data.into(),
        timestamp_ns,
        step_key: None,
        correlation_id: Some(format!("approval-wait-{wait_id}")),
        parent_event_id: None,
        metadata: std::collections::HashMap::from([
            ("timer_id".to_string(), approval_expiry_timer_id(wait_id)),
            (
                "timer_key".to_string(),
                format!("approval-expiry:{wait_id}"),
            ),
            ("schedule_type".to_string(), "absolute".to_string()),
            (META_WAIT_ID.to_string(), wait_id.to_string()),
        ]),
        data_type: "json".to_string(),
        data_checksum: None,
        data_compressed: false,
    })
}

/// The instance a run belongs to, as its key kind and key. A run from before
/// key kinds is a `user` instance's.
pub fn instance_key_of(metadata: &std::collections::HashMap<String, String>) -> (String, String) {
    use crate::instance::{META_INSTANCE_KEY, META_INSTANCE_KEY_KIND};
    let kind = metadata
        .get(META_INSTANCE_KEY_KIND)
        .filter(|kind| !kind.is_empty())
        .cloned()
        .unwrap_or_else(|| USER_KEY_KIND.to_string());
    let key = metadata
        .get(META_INSTANCE_KEY)
        .or_else(|| metadata.get("user_id"))
        .cloned()
        .unwrap_or_default();
    (kind, key)
}

/// A run's thread: the conversation its input names.
pub fn thread_of(input_data: &[u8]) -> String {
    serde_json::from_slice::<Value>(input_data)
        .ok()
        .and_then(|input| input["conversation_id"].as_str().map(str::to_string))
        .unwrap_or_default()
}

/// The batch a wait's expiry timer appends when it fires (PERM-88): its
/// `timer.fired`, then `approval.resolved` with `expired` for each request
/// still waiting, in that request's own slot and naming the wait, so the
/// instance projection counts it as it counts an answer, then one resume
/// request for the leader, shared with the wait's answers. A run that has
/// ended, or a wait with nothing left waiting, gets only `timer.fired`.
///
/// `waiting` is what the caller read as still waiting. If an answer took one
/// of them first, the journal refuses the batch whole, and the caller reads
/// again and retries without it (PERM-82).
pub fn expiry_batch(
    fired: crate::types::Record,
    run: &engine_proto::Run,
    wait_id: &str,
    waiting: &[String],
) -> Vec<crate::types::Record> {
    use crate::lease_fence::{strip_stale_resume_metadata, META_RESUME_SOURCE_ID};
    let ended = matches!(run.status.as_str(), "completed" | "failed" | "cancelled");
    if ended || waiting.is_empty() {
        return vec![fired];
    }
    let timestamp_ns = fired.timestamp_ns;
    let (key_kind, key) = instance_key_of(&run.metadata);
    let thread_id = thread_of(&run.input_data);
    let record = |event_type: &str, data: Vec<u8>, metadata| crate::types::Record {
        offset: crate::types::Offset::ZERO,
        project_id: run.project_id.clone(),
        run_id: run.run_id.clone(),
        event_type: event_type.to_string(),
        data: data.into(),
        timestamp_ns,
        step_key: None,
        correlation_id: Some(format!("approval-wait-{wait_id}")),
        parent_event_id: None,
        metadata,
        data_type: "json".to_string(),
        data_checksum: None,
        data_compressed: false,
    };
    let mut batch = vec![fired];
    for request_id in waiting {
        let data = serde_json::to_vec(&serde_json::json!({
            "approval_id": request_id,
            "decision": DECISION_EXPIRED,
            "decided_by": EXPIRY_DECIDED_BY,
            "channel": EXPIRY_CHANNEL,
            "actors": [EXPIRY_DECIDED_BY],
            "wait_id": wait_id,
            "instance": {
                "agent": run.component_name,
                "key_kind": key_kind,
                "key": key,
            },
            "run_id": run.run_id,
            "thread_id": thread_id,
        }))
        .unwrap_or_default();
        batch.push(record(
            "approval.resolved",
            data,
            std::collections::HashMap::from([
                (META_APPROVAL_ID.to_string(), request_id.clone()),
                (META_DECISION.to_string(), DECISION_EXPIRED.to_string()),
                (
                    META_APPROVAL_KIND.to_string(),
                    APPROVAL_KIND_TOOL_POLICY.to_string(),
                ),
                (META_WAIT_ID.to_string(), wait_id.to_string()),
                ("decided_by".to_string(), EXPIRY_DECIDED_BY.to_string()),
                ("channel".to_string(), EXPIRY_CHANNEL.to_string()),
            ]),
        ));
    }
    // The same resume an answer writes: its source is the wait, so the
    // wait's answers and its expiry share one request, which the leader
    // decides once nothing in the wait is left waiting.
    let mut metadata = run.metadata.clone();
    strip_stale_resume_metadata(&mut metadata);
    metadata.insert(
        META_RESUME_SOURCE_ID.to_string(),
        format!("{APPROVAL_WAIT_RESUME_SOURCE_PREFIX}{wait_id}"),
    );
    metadata.insert(META_WAIT_ID.to_string(), wait_id.to_string());
    let mut resumed = record("run.resumed", run.input_data.clone(), metadata);
    if crate::instance::defer_instance_resume(&mut resumed) {
        batch.push(resumed);
    }
    batch
}

/// Whether a record is one of the tool policy's own: its metadata names the
/// kind. The service refuses such a record from a worker, so this is the one
/// test every reader uses, and a payload's own `kind` is never trusted.
pub fn is_tool_policy_record(record: &crate::types::Record) -> bool {
    record
        .metadata
        .get(META_APPROVAL_KIND)
        .is_some_and(|kind| kind == APPROVAL_KIND_TOOL_POLICY)
}

/// Whether a stored approval's payload is a tool-policy request's. The
/// approvals projection stores that payload only from a record that passes
/// [`is_tool_policy_record`].
pub fn is_tool_policy_payload(payload: &[u8]) -> bool {
    serde_json::from_slice::<Value>(payload)
        .ok()
        .is_some_and(|payload| {
            payload.get("kind").and_then(Value::as_str) == Some(APPROVAL_KIND_TOOL_POLICY)
        })
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn facts(care: Care, prior: Option<RecordedDecision>) -> CallFacts<'static> {
        CallFacts {
            tool: "github.request_review",
            step_id: "act-1",
            input_digest: b"digest-1",
            instance_run: true,
            care,
            prior,
        }
    }

    #[test]
    fn mode_parses_off_and_confirmation_only_and_refuses_anything_else() {
        assert_eq!(PolicyMode::from_value(None), Ok(PolicyMode::Off));
        assert_eq!(PolicyMode::from_value(Some("")), Ok(PolicyMode::Off));
        assert_eq!(PolicyMode::from_value(Some("off")), Ok(PolicyMode::Off));
        assert_eq!(
            PolicyMode::from_value(Some(" confirmation_only ")),
            Ok(PolicyMode::ConfirmationOnly)
        );
        for bad in ["on", "full", "Confirmation_Only", "true"] {
            assert!(PolicyMode::from_value(Some(bad)).is_err(), "{bad}");
        }
        assert_eq!(
            PolicyMode::from_stamp(Some("confirmation_only")),
            PolicyMode::ConfirmationOnly
        );
        assert_eq!(PolicyMode::from_stamp(None), PolicyMode::Off);
        assert_eq!(PolicyMode::from_stamp(Some("off")), PolicyMode::Off);
    }

    // PERM-7: a tool that always requires approval requires it for every
    // call, including the same arguments at another step.
    #[test]
    fn always_require_approval_requires_it_for_every_call() {
        let first = decide(
            PolicyMode::ConfirmationOnly,
            &facts(Care::AlwaysRequireApproval, None),
        );
        let Verdict::RequireApproval { request_id: one } = first else {
            panic!("expected approval, got {first:?}");
        };
        let mut other_step = facts(Care::AlwaysRequireApproval, None);
        other_step.step_id = "act-2";
        let second = decide(PolicyMode::ConfirmationOnly, &other_step);
        let Verdict::RequireApproval { request_id: two } = second else {
            panic!("expected approval, got {second:?}");
        };
        assert_ne!(one, two, "each step is its own request");
        // The same call decided again reaches the same request.
        assert_eq!(
            decide(
                PolicyMode::ConfirmationOnly,
                &facts(Care::AlwaysRequireApproval, None)
            ),
            Verdict::RequireApproval { request_id: one }
        );
    }

    // PERM-1: every other call is allowed, and nothing is decided off the
    // policy or outside an instance run.
    #[test]
    fn allows_every_other_call() {
        assert_eq!(
            decide(
                PolicyMode::ConfirmationOnly,
                &facts(Care::Unspecified, None)
            ),
            Verdict::Allow
        );
        assert_eq!(
            decide(PolicyMode::Off, &facts(Care::AlwaysRequireApproval, None)),
            Verdict::Allow
        );
        let mut plain = facts(Care::AlwaysRequireApproval, None);
        plain.instance_run = false;
        assert_eq!(decide(PolicyMode::ConfirmationOnly, &plain), Verdict::Allow);
    }

    // PERM-1's narrowing: the first version has no taint, so a write in a run
    // woken by an outside event, from a tool that doesn't ask for
    // confirmation, is allowed. `CallFacts` has no field that could say
    // otherwise.
    #[test]
    fn confirmation_only_allows_a_write_in_a_run_woken_by_an_outside_event() {
        let write = CallFacts {
            tool: "github.create_comment",
            step_id: "act-9",
            input_digest: b"comment",
            instance_run: true,
            care: Care::Unspecified,
            prior: None,
        };
        assert_eq!(decide(PolicyMode::ConfirmationOnly, &write), Verdict::Allow);
    }

    // PERM-65: a recorded approval lets the call run, and a rejection is the
    // call's result.
    #[test]
    fn a_recorded_answer_wins() {
        assert_eq!(
            decide(
                PolicyMode::ConfirmationOnly,
                &facts(
                    Care::AlwaysRequireApproval,
                    Some(RecordedDecision::Approved)
                )
            ),
            Verdict::Allow
        );
        assert_eq!(
            decide(
                PolicyMode::ConfirmationOnly,
                &facts(
                    Care::AlwaysRequireApproval,
                    Some(RecordedDecision::Rejected)
                )
            ),
            Verdict::Denied {
                result: serde_json::json!({"error": "rejected"}),
                reason: "rejected",
            }
        );
        assert_eq!(
            serde_json::to_string(&rejected_result()).unwrap(),
            REJECTED_RESULT
        );
    }

    #[test]
    fn a_wait_id_follows_its_run_and_its_requests_in_any_order() {
        let a = vec!["r1".to_string(), "r2".to_string()];
        let b = vec!["r2".to_string(), "r1".to_string(), "r1".to_string()];
        assert_eq!(wait_id("run-1", &a), wait_id("run-1", &b));
        assert_ne!(wait_id("run-1", &a), wait_id("run-2", &a));
        assert_ne!(wait_id("run-1", &a), wait_id("run-1", &a[..1]));
        assert_eq!(request_id("act-1", b"d").len(), 64);
    }

    #[test]
    fn care_comes_from_the_registered_definition() {
        let definition = serde_json::json!({"tools": [
            {"name": "github.request_review", "requires_confirmation": true},
            {"name": "github.read_pr", "requires_confirmation": false},
        ]});
        assert_eq!(
            care_from_definition(&definition, "github.request_review"),
            Some(Care::AlwaysRequireApproval)
        );
        assert_eq!(
            care_from_definition(&definition, "github.read_pr"),
            Some(Care::Unspecified)
        );
        let old_worker = serde_json::json!({"tools": [{"name": "github.request_review"}]});
        assert_eq!(
            care_from_definition(&old_worker, "github.request_review"),
            None
        );

        let route = confirmation_tools_route_config(&definition.to_string()).unwrap();
        assert_eq!(route, r#"["github.request_review"]"#);
        assert_eq!(
            care_from_route_config(Some(&route), "github.request_review"),
            Some(Care::AlwaysRequireApproval)
        );
        assert_eq!(
            care_from_route_config(Some(&route), "github.read_pr"),
            Some(Care::Unspecified)
        );
        assert_eq!(care_from_route_config(None, "github.read_pr"), None);
        assert_eq!(
            confirmation_tools_route_config(&old_worker.to_string()),
            None
        );
    }

    // PERM-87: an agent's own expiry rides on its route, checked at
    // registration; a route without it, or with a value below a minute,
    // gets the 72-hour default at the commit.
    #[test]
    fn an_agents_expiry_rides_on_its_route() {
        let config = |value: &str| {
            std::collections::HashMap::from([(
                COMPONENT_CONFIG_APPROVAL_EXPIRY_S.to_string(),
                value.to_string(),
            )])
        };
        assert_eq!(
            approval_expiry_route_config(&config("3600")).as_deref(),
            Some("3600")
        );
        for bad in ["59", "0", "-5", "ten", ""] {
            assert_eq!(approval_expiry_route_config(&config(bad)), None, "{bad}");
        }
        assert_eq!(
            approval_expiry_route_config(&Default::default()),
            None,
            "an agent that set nothing has no entry"
        );
        assert_eq!(approval_expiry_s(Some("3600")), 3600);
        assert_eq!(approval_expiry_s(None), DEFAULT_APPROVAL_EXPIRY_S);
        assert_eq!(approval_expiry_s(Some("30")), DEFAULT_APPROVAL_EXPIRY_S);
        assert_eq!(DEFAULT_APPROVAL_EXPIRY_S, 72 * 60 * 60);
    }

    // PERM-88, PERM-89: an expired request is its call's result, and so is an
    // approval that outlived its request before the call started.
    #[test]
    fn an_expiry_is_the_calls_result() {
        assert_eq!(
            decide(
                PolicyMode::ConfirmationOnly,
                &facts(Care::AlwaysRequireApproval, Some(RecordedDecision::Expired))
            ),
            Verdict::Denied {
                result: serde_json::json!({"error": "expired"}),
                reason: "expired",
            }
        );
        assert_eq!(
            decide(
                PolicyMode::ConfirmationOnly,
                &facts(
                    Care::AlwaysRequireApproval,
                    Some(RecordedDecision::CallExpired)
                )
            ),
            Verdict::Denied {
                result: serde_json::json!({"error": "expired", "reason": "approval_expired"}),
                reason: "approval_expired",
            }
        );
        assert!(approval_outlived(Some(10), 11));
        assert!(!approval_outlived(Some(10), 10));
        assert!(
            !approval_outlived(None, i64::MAX),
            "an older request never expires"
        );
    }

    fn expiry_run() -> engine_proto::Run {
        engine_proto::Run {
            project_id: "project-1".into(),
            run_id: "61676e35-0000-8000-8000-000000000001".into(),
            component_name: "pr-followup".into(),
            status: "paused".into(),
            input_data: br#"{"conversation_id":"pr-42"}"#.to_vec(),
            metadata: std::collections::HashMap::from([
                (
                    crate::instance::META_INSTANCE_KEY.to_string(),
                    "u_alex".to_string(),
                ),
                (
                    crate::instance::META_INSTANCE_KEY_KIND.to_string(),
                    "user".to_string(),
                ),
                (
                    crate::lease_fence::META_RESUME_SOURCE_ID.to_string(),
                    "lease:old".to_string(),
                ),
            ]),
            ..Default::default()
        }
    }

    fn fired(run: &engine_proto::Run, wait: &str) -> crate::types::Record {
        crate::types::Record {
            offset: crate::types::Offset::ZERO,
            project_id: run.project_id.clone(),
            run_id: run.run_id.clone(),
            event_type: "timer.fired".into(),
            data: Default::default(),
            timestamp_ns: 50,
            step_key: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: std::collections::HashMap::from([(
                "timer_id".to_string(),
                approval_expiry_timer_id(wait),
            )]),
            data_type: "json".into(),
            data_checksum: None,
            data_compressed: false,
        }
    }

    // PERM-87: the commit's timer names its wait and requests, from an id the
    // wait derives, so the poller can find what to expire.
    #[test]
    fn a_waits_expiry_timer_names_its_requests() {
        let requests = vec!["r1".to_string(), "r2".to_string()];
        let timer =
            approval_expiry_timer("project-1", "run-1", "wait-1", &requests, 900, 100).unwrap();
        assert_eq!(timer.event_type, "timer.scheduled");
        assert_eq!(
            timer.metadata.get("timer_id"),
            Some(&approval_expiry_timer_id("wait-1"))
        );
        let data: serde_json::Value = serde_json::from_slice(&timer.data).unwrap();
        assert_eq!(data["fire_at_ns"], 900);
        let payload = serde_json::to_vec(&data["schedule_payload"]).unwrap();
        assert_eq!(
            ApprovalExpiry::from_schedule_payload(&payload),
            Some(ApprovalExpiry {
                wait_id: "wait-1".into(),
                request_ids: requests,
            })
        );
        assert_eq!(ApprovalExpiry::from_schedule_payload(b"{}"), None);
    }

    // PERM-88: the expiry ends each request still waiting in its own slot,
    // naming its wait, with the fields `approval.expired` announces, and
    // asks the leader to resume the run once.
    #[test]
    fn an_expiry_ends_each_waiting_request_and_resumes_once() {
        let run = expiry_run();
        let waiting = vec!["r1".to_string(), "r2".to_string()];
        let batch = expiry_batch(fired(&run, "wait-1"), &run, "wait-1", &waiting);
        let types: Vec<&str> = batch.iter().map(|r| r.event_type.as_str()).collect();
        assert_eq!(
            types,
            [
                "timer.fired",
                "approval.resolved",
                "approval.resolved",
                crate::instance::INSTANCE_RESUME_REQUESTED_EVENT
            ]
        );
        for (record, request_id) in batch[1..3].iter().zip(&waiting) {
            assert!(is_tool_policy_record(record));
            assert_eq!(record.metadata.get(META_APPROVAL_ID), Some(request_id));
            assert_eq!(
                record.metadata.get(META_WAIT_ID).map(String::as_str),
                Some("wait-1")
            );
            assert_eq!(
                record.metadata.get(META_DECISION).map(String::as_str),
                Some("expired")
            );
            assert_eq!(
                record.metadata.get("decided_by").map(String::as_str),
                Some("agnt5")
            );
            assert_eq!(
                record.metadata.get("channel").map(String::as_str),
                Some("expiry")
            );
            let data: serde_json::Value = serde_json::from_slice(&record.data).unwrap();
            let fixture: serde_json::Value =
                serde_json::from_str(APPROVAL_EXPIRED_FIXTURE).unwrap();
            let keys = |value: &serde_json::Value| {
                let mut keys: Vec<String> = value.as_object().unwrap().keys().cloned().collect();
                keys.sort();
                keys
            };
            assert_eq!(keys(&data), keys(&fixture));
            assert_eq!(keys(&data["instance"]), keys(&fixture["instance"]));
            assert_eq!(data["approval_id"], request_id.as_str());
            assert_eq!(data["wait_id"], "wait-1");
            assert_eq!(data["run_id"], run.run_id.as_str());
            assert_eq!(data["thread_id"], "pr-42");
            assert_eq!(data["instance"]["agent"], "pr-followup");
            assert_eq!(data["instance"]["key_kind"], "user");
            assert_eq!(data["instance"]["key"], "u_alex");
        }
        let resume = &batch[3];
        assert_eq!(
            resume
                .metadata
                .get(crate::lease_fence::META_RESUME_SOURCE_ID)
                .map(String::as_str),
            Some("approval_wait:wait-1")
        );
        assert_eq!(
            resume.metadata.get(META_WAIT_ID).map(String::as_str),
            Some("wait-1")
        );
        assert_eq!(resume.data.as_ref(), run.input_data.as_slice());

        // With every request already ended, only the timer fires.
        let batch = expiry_batch(fired(&run, "wait-1"), &run, "wait-1", &[]);
        assert_eq!(batch.len(), 1);
        // A run that ended first leaves its timer nothing to do.
        let mut cancelled = run.clone();
        cancelled.status = "cancelled".into();
        let batch = expiry_batch(fired(&cancelled, "wait-1"), &cancelled, "wait-1", &waiting);
        assert_eq!(batch.len(), 1);
    }
}
