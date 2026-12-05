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
        (Care::AlwaysRequireApproval, None) => Verdict::RequireApproval {
            request_id: request_id(facts.step_id, facts.input_digest),
        },
    }
}

/// The result a rejected call returns (PERM-65).
pub fn rejected_result() -> Value {
    serde_json::json!({"error": "rejected"})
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
}
