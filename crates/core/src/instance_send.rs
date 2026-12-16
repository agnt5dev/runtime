//! What an agent instance's run sends with `ctx.send`: the checks a send
//! passes before anything is recorded, who it goes to, and the
//! `instance.message` it becomes on the instance's inbox.
//!
//! A refusal is an answer, not an error: each carries a stable code and one
//! sentence saying what happened and what to do next, which the SDK raises to
//! the agent's code and a harness may show the model. Nothing is recorded for
//! a refused send.

use std::collections::HashMap;

use crate::instance::{
    InstanceError, StoredMessage, INSTANCE_MESSAGE_EVENT, META_INSTANCE_INBOX_RUN_ID,
    META_INSTANCE_KEY_KIND, META_INSTANCE_MESSAGE_ID, META_INSTANCE_THREAD_ID,
};
use crate::key_kind::KeyKind;

/// The most text one message may hold, counted as the text's JSON-encoded
/// bytes without its quotes. Counted that way, a text of control characters,
/// which grows six times when encoded, still keeps its record under the
/// journal's record limit.
pub const MAX_MESSAGE_TEXT_BYTES: usize = 512 * 1024;

/// How many messages one instance may send in an hour, so an agent stuck in
/// a loop can't flood its recipients. A constant until per-project limits
/// are configuration.
pub const MAX_MESSAGES_PER_HOUR: usize = 100;

/// The window the hourly limit counts over.
pub const MESSAGE_RATE_WINDOW_NS: i64 = 3_600 * 1_000_000_000;

/// Why a send was refused. Every code but `NotAnInstance` is raised to the
/// agent's code as a send refusal; that one is the SDK's "not an agent
/// instance" error, since the run has no instance to send from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SendRefusalCode {
    NotAnInstance,
    EmptyText,
    InvalidKey,
    TooLarge,
    NoRecipient,
    InvalidRecipient,
    WaitingLimit,
    InstanceHourlyLimit,
}

impl SendRefusalCode {
    pub const ALL: [SendRefusalCode; 8] = [
        SendRefusalCode::NotAnInstance,
        SendRefusalCode::EmptyText,
        SendRefusalCode::InvalidKey,
        SendRefusalCode::TooLarge,
        SendRefusalCode::NoRecipient,
        SendRefusalCode::InvalidRecipient,
        SendRefusalCode::WaitingLimit,
        SendRefusalCode::InstanceHourlyLimit,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NotAnInstance => "not_an_instance",
            Self::EmptyText => "empty_text",
            Self::InvalidKey => "invalid_key",
            Self::TooLarge => "too_large",
            Self::NoRecipient => "no_recipient",
            Self::InvalidRecipient => "invalid_recipient",
            Self::WaitingLimit => "waiting_limit",
            Self::InstanceHourlyLimit => "instance_hourly_limit",
        }
    }

    /// The sentence the refusal carries: what happened and what to do next.
    pub const fn reason(self) -> &'static str {
        match self {
            Self::NotAnInstance => "send is only available in an agent instance's run",
            Self::EmptyText => "text must not be empty",
            Self::InvalidKey => "key must be 1 to 128 bytes of letters, digits and -_.:#",
            Self::TooLarge => "the message is over 512 KiB; send a shorter one",
            Self::NoRecipient => {
                "this run has no single recipient to default to; name the recipient with to"
            }
            Self::InvalidRecipient => "to must be 1 to 256 bytes with no control character",
            Self::WaitingLimit => "too many messages are still being delivered; try again later",
            Self::InstanceHourlyLimit => "the hourly message limit is reached; try again later",
        }
    }
}

/// One send, as the RPC carries it. Empty strings in the RPC are `None` here.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SendRequest {
    pub text: String,
    pub to: Option<String>,
    pub key: Option<String>,
    pub step_key: Option<String>,
}

/// Why `send_record` didn't build a message.
#[derive(Debug, PartialEq, Eq)]
pub enum SendError {
    /// A refusal the caller answers with its code and sentence.
    Refused(SendRefusalCode),
    /// A request no SDK sends, such as a run that names no thread.
    Invalid(InstanceError),
}

/// The text's size as the limit counts it: its JSON-encoded bytes without
/// the two quotes.
pub fn message_text_size(text: &str) -> usize {
    // Encoding a string can't fail; the fallback only keeps this total.
    serde_json::to_string(text)
        .map(|encoded| encoded.len().saturating_sub(2))
        .unwrap_or(usize::MAX)
}

/// Who a send goes to. A named recipient must follow the key rules; with
/// none, a `user` instance's send goes to its user, and every other kind has
/// no single recipient to default to, since no run records principals yet.
/// Any recipient that follows the key rules is sent to, with no policy
/// decision, until the recipient policy ships.
pub fn resolve_recipient(
    run_metadata: &HashMap<String, String>,
    to: Option<&str>,
) -> Result<String, SendRefusalCode> {
    if let Some(to) = to {
        return crate::instance_placement::validate_inbox_key(to)
            .map(|()| to.to_string())
            .map_err(|_| SendRefusalCode::InvalidRecipient);
    }
    // A run stamped before key kinds existed is a `user` instance's, as an
    // item without a kind is.
    let kind = run_metadata
        .get(META_INSTANCE_KEY_KIND)
        .map(String::as_str)
        .unwrap_or(KeyKind::User.as_str());
    if kind != KeyKind::User.as_str() {
        return Err(SendRefusalCode::NoRecipient);
    }
    run_metadata
        .get(META_INSTANCE_INBOX_RUN_ID)
        .and_then(|inbox| crate::instance_placement::parse_inbox_run_id(inbox))
        .map(|identity| identity.inbox_key().to_string())
        .ok_or(SendRefusalCode::NoRecipient)
}

/// Check a send and build the `instance.message` it records on the run's
/// inbox. The inbox, the thread and the dispatch metadata come from the run as
/// projected, never from the worker. The checks run in a fixed order, so a
/// send that breaks several rules always gets the same code; the limits,
/// which read the store, are the caller's.
pub fn send_record(
    project_id: &str,
    run_id: &str,
    run_metadata: &HashMap<String, String>,
    request: &SendRequest,
    now_ns: i64,
) -> Result<crate::types::Record, SendError> {
    use SendRefusalCode::*;
    if !crate::instance_placement::is_instance_run_id(run_id) {
        return Err(SendError::Refused(NotAnInstance));
    }
    let inbox_run_id = run_metadata
        .get(META_INSTANCE_INBOX_RUN_ID)
        .filter(|inbox| crate::instance_placement::parse_inbox_run_id(inbox).is_some())
        .ok_or_else(|| invalid("the run names no instance inbox"))?;
    crate::instance::validate_message_inbox(inbox_run_id).map_err(SendError::Invalid)?;
    // The runtime sets the thread from the run; the request has no field
    // that could name another.
    let thread_id = run_metadata
        .get(META_INSTANCE_THREAD_ID)
        .filter(|thread| !thread.is_empty())
        .ok_or_else(|| invalid("the run names no thread"))?;
    if request.text.is_empty() {
        return Err(SendError::Refused(EmptyText));
    }
    if let Some(key) = &request.key {
        crate::instance::validate_key("key", key).map_err(|_| SendError::Refused(InvalidKey))?;
    }
    let message_id = match &request.step_key {
        // An older SDK sends no step key, and keeps the id it gets today.
        None => crate::instance::message_id(
            run_id,
            &legacy_message_key(request).map_err(|_| SendError::Refused(InvalidKey))?,
        ),
        Some(step_key) => {
            check_step_key(step_key, request).map_err(SendError::Invalid)?;
            message_id_for_step(run_id, step_key)
        }
    };
    if message_text_size(&request.text) > MAX_MESSAGE_TEXT_BYTES {
        return Err(SendError::Refused(TooLarge));
    }
    let recipient =
        resolve_recipient(run_metadata, request.to.as_deref()).map_err(SendError::Refused)?;
    let stored = StoredMessage {
        message_id: message_id.clone(),
        // Today's receivers read the thread here.
        conversation_id: thread_id.clone(),
        content: serde_json::json!({ "text": request.text }),
        sender_run_id: run_id.to_string(),
        recipient: Some(recipient),
        thread_id: Some(thread_id.clone()),
        key: request.key.clone(),
        step_key: request.step_key.clone(),
    };
    let mut metadata: HashMap<String, String> = crate::instance::FOLLOWUP_TEMPLATE_KEYS
        .iter()
        .filter_map(|key| {
            run_metadata
                .get(*key)
                .map(|value| (key.to_string(), value.clone()))
        })
        .collect();
    metadata.insert(META_INSTANCE_MESSAGE_ID.to_string(), message_id);
    Ok(crate::types::Record {
        offset: crate::types::Offset::ZERO,
        project_id: project_id.to_string(),
        run_id: inbox_run_id.clone(),
        event_type: INSTANCE_MESSAGE_EVENT.to_string(),
        data: serde_json::to_vec(&stored)
            .map_err(|error| SendError::Invalid(InstanceError::Encoding(error.to_string())))?
            .into(),
        timestamp_ns: now_ns,
        step_key: None,
        correlation_id: None,
        parent_event_id: None,
        metadata,
        data_type: "json".to_string(),
        data_checksum: None,
        data_compressed: false,
    })
}

fn invalid(reason: &str) -> SendError {
    SendError::Invalid(InstanceError::Invalid(reason.to_string()))
}

/// The lowercase hex SHA-256 of a send's arguments as canonical JSON: the
/// keys sorted, no whitespace, `null` for a missing `to` or `key`. The SDK
/// computes the same, so its step key and the runtime agree on it.
pub fn arguments_hash(text: &str, to: Option<&str>, key: Option<&str>) -> String {
    use sha2::{Digest, Sha256};
    // serde_json's map is sorted by key, which makes this canonical.
    let arguments = serde_json::json!({ "key": key, "text": text, "to": to });
    hex(&Sha256::digest(arguments.to_string().as_bytes()))
}

/// A send's message id from its run and its step key, which holds the
/// arguments' hash: the same in every attempt of the step.
pub fn message_id_for_step(run_id: &str, step_key: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(b"agnt5.message.v2");
    hasher.update(run_id.as_bytes());
    hasher.update(step_key.as_bytes());
    format!("msg-{}", &hex(&hasher.finalize())[..32])
}

/// A step key is `{parent_activation_id}/send:{args_hash}:{n}`, and its hash
/// must be the request's own, so a worker can't send one text under the id
/// of another.
fn check_step_key(step_key: &str, request: &SendRequest) -> Result<(), InstanceError> {
    crate::instance::validate_id("step_key", step_key)?;
    let expected = arguments_hash(&request.text, request.to.as_deref(), request.key.as_deref());
    let matches = step_key
        .rsplit_once("/send:")
        .and_then(|(_, tail)| tail.split_once(':'))
        .is_some_and(|(hash, n)| {
            hash == expected && !n.is_empty() && n.bytes().all(|byte| byte.is_ascii_digit())
        });
    if !matches {
        return Err(InstanceError::Invalid(
            "step_key must be {parent}/send:{arguments hash}:{n}, with this send's hash".into(),
        ));
    }
    Ok(())
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The key an older SDK's message id is made from: the send's key, `send` by
/// default, plus 16 hex of the text's hash. The key rules count the whole of
/// it, as they do today.
fn legacy_message_key(request: &SendRequest) -> Result<String, InstanceError> {
    use sha2::{Digest, Sha256};
    let hash: String = Sha256::digest(request.text.as_bytes())[..8]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let message_key = format!("{}.{hash}", request.key.as_deref().unwrap_or("send"));
    crate::instance::validate_key("message_key", &message_key)?;
    Ok(message_key)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::instance_placement::{inbox_run_id, instance_run_id, InstanceIdentity};

    fn identity(kind_key: &str) -> InstanceIdentity {
        InstanceIdentity::new("project", "env-1", "support", kind_key, 1).unwrap()
    }

    /// A `user` instance run's metadata, as the supervisor stamps it.
    fn user_run() -> (String, HashMap<String, String>) {
        let identity = identity("u_1");
        let inbox = inbox_run_id(&identity, 0, 1).unwrap();
        let run_id = instance_run_id(&identity, 0, 0, 1).unwrap();
        let metadata = HashMap::from([
            (META_INSTANCE_INBOX_RUN_ID.to_string(), inbox),
            (META_INSTANCE_THREAD_ID.to_string(), "t-run".to_string()),
            (META_INSTANCE_KEY_KIND.to_string(), "user".to_string()),
            ("deployment_id".to_string(), "dep-1".to_string()),
            ("workspace_id".to_string(), "workspace".to_string()),
            ("lease_id".to_string(), "lease-9".to_string()),
        ]);
        (run_id, metadata)
    }

    fn resource_run() -> (String, HashMap<String, String>) {
        let identity = identity("acme/api");
        let inbox = inbox_run_id(&identity, 0, 1).unwrap();
        let run_id = instance_run_id(&identity, 0, 0, 1).unwrap();
        let metadata = HashMap::from([
            (META_INSTANCE_INBOX_RUN_ID.to_string(), inbox),
            (META_INSTANCE_THREAD_ID.to_string(), "t-run".to_string()),
            (META_INSTANCE_KEY_KIND.to_string(), "resource".to_string()),
        ]);
        (run_id, metadata)
    }

    fn send(text: &str) -> SendRequest {
        SendRequest {
            text: text.to_string(),
            to: None,
            key: None,
            step_key: None,
        }
    }

    fn stored(record: &crate::types::Record) -> StoredMessage {
        serde_json::from_slice(&record.data).unwrap()
    }

    // OUT-15: every code has its sentence, the same one the SDKs show.
    #[test]
    fn every_refusal_code_has_its_sentence() {
        let table = [
            (
                "not_an_instance",
                "send is only available in an agent instance's run",
            ),
            ("empty_text", "text must not be empty"),
            (
                "invalid_key",
                "key must be 1 to 128 bytes of letters, digits and -_.:#",
            ),
            (
                "too_large",
                "the message is over 512 KiB; send a shorter one",
            ),
            (
                "no_recipient",
                "this run has no single recipient to default to; name the recipient with to",
            ),
            (
                "invalid_recipient",
                "to must be 1 to 256 bytes with no control character",
            ),
            (
                "waiting_limit",
                "too many messages are still being delivered; try again later",
            ),
            (
                "instance_hourly_limit",
                "the hourly message limit is reached; try again later",
            ),
        ];
        let codes: Vec<_> = SendRefusalCode::ALL
            .iter()
            .map(|code| (code.as_str(), code.reason()))
            .collect();
        assert_eq!(codes, table);
    }

    // OUT-5, OUT-6, OUT-18, OUT-141: each invalid send is refused with its
    // code, and nothing is built for it.
    #[test]
    fn each_invalid_send_is_refused_with_its_code_and_records_nothing() {
        let (run_id, metadata) = user_run();
        let refused =
            |request: SendRequest| match send_record("project", &run_id, &metadata, &request, 1) {
                Err(SendError::Refused(code)) => code,
                other => panic!("expected a refusal for {request:?}, got {other:?}"),
            };
        assert_eq!(refused(send("")), SendRefusalCode::EmptyText);
        let mut long_key = send("hi");
        long_key.key = Some("k".repeat(129));
        assert_eq!(refused(long_key), SendRefusalCode::InvalidKey);
        let mut spaced_key = send("hi");
        spaced_key.key = Some("a key".into());
        assert_eq!(refused(spaced_key), SendRefusalCode::InvalidKey);
        // Plain text at the limit is accepted; one byte over is refused.
        let at_limit = "a".repeat(MAX_MESSAGE_TEXT_BYTES);
        assert!(send_record("project", &run_id, &metadata, &send(&at_limit), 1).is_ok());
        assert_eq!(
            refused(send(&"a".repeat(MAX_MESSAGE_TEXT_BYTES + 1))),
            SendRefusalCode::TooLarge
        );
        // A text that grows when encoded is counted as encoded.
        let quoted = "\"".repeat(MAX_MESSAGE_TEXT_BYTES / 2 + 1);
        assert_eq!(refused(send(&quoted)), SendRefusalCode::TooLarge);
        let mut long_to = send("hi");
        long_to.to = Some("u".repeat(257));
        assert_eq!(refused(long_to), SendRefusalCode::InvalidRecipient);
        let mut control_to = send("hi");
        control_to.to = Some("u_\u{7}".into());
        assert_eq!(refused(control_to), SendRefusalCode::InvalidRecipient);
        let mut empty_to = send("hi");
        empty_to.to = Some(String::new());
        assert_eq!(refused(empty_to), SendRefusalCode::InvalidRecipient);
    }

    #[test]
    fn the_size_counts_json_encoded_bytes_without_the_quotes() {
        assert_eq!(message_text_size("hi"), 2);
        assert_eq!(message_text_size("a\"b"), 4);
        assert_eq!(message_text_size("\u{1}"), 6);
        assert_eq!(message_text_size("é"), 2);
    }

    // OUT-7: a plain run has no instance to send from.
    #[test]
    fn a_plain_runs_send_is_refused_not_an_instance() {
        let (_, metadata) = user_run();
        assert_eq!(
            send_record(
                "project",
                "0190d4a8-0000-7000-8000-000000000001",
                &metadata,
                &send("hi"),
                1
            ),
            Err(SendError::Refused(SendRefusalCode::NotAnInstance))
        );
    }

    // OUT-8, OUT-9: the message is on the run's inbox, in the run's thread,
    // with the run's dispatch metadata, whatever the worker sent.
    #[test]
    fn a_message_takes_its_inbox_thread_and_metadata_from_the_run() {
        let (run_id, metadata) = user_run();
        let record = send_record("project", &run_id, &metadata, &send("hi"), 7).unwrap();
        assert_eq!(&record.run_id, &metadata[META_INSTANCE_INBOX_RUN_ID]);
        assert_eq!(record.event_type, INSTANCE_MESSAGE_EVENT);
        assert_eq!(record.timestamp_ns, 7);
        assert_eq!(record.metadata["deployment_id"], "dep-1");
        assert!(!record.metadata.contains_key("lease_id"));
        let message = stored(&record);
        assert_eq!(message.thread_id.as_deref(), Some("t-run"));
        assert_eq!(message.conversation_id, "t-run");
        assert_eq!(message.sender_run_id, run_id);
        assert_eq!(message.content, serde_json::json!({"text": "hi"}));
        assert_eq!(
            record.metadata[META_INSTANCE_MESSAGE_ID],
            message.message_id
        );
        crate::journal_contract::validate_append_records(std::slice::from_ref(&record)).unwrap();
        // A run that names no thread or no inbox can't send.
        let mut no_thread = metadata.clone();
        no_thread.remove(META_INSTANCE_THREAD_ID);
        assert!(matches!(
            send_record("project", &run_id, &no_thread, &send("hi"), 7),
            Err(SendError::Invalid(_))
        ));
        let mut no_inbox = metadata;
        no_inbox.remove(META_INSTANCE_INBOX_RUN_ID);
        assert!(matches!(
            send_record("project", &run_id, &no_inbox, &send("hi"), 7),
            Err(SendError::Invalid(_))
        ));
    }

    // Without a step key, the id is the one an older SDK's send gets: the run
    // plus the key and the text's hash. A repeat builds the same record.
    #[test]
    fn a_send_without_a_step_key_keeps_todays_id() {
        let (run_id, metadata) = user_run();
        let mut request = send("hi");
        request.key = Some("greet".into());
        let first = send_record("project", &run_id, &metadata, &request, 1).unwrap();
        let again = send_record("project", &run_id, &metadata, &request, 2).unwrap();
        let hash = {
            use sha2::{Digest, Sha256};
            Sha256::digest(b"hi")[..8]
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        };
        assert_eq!(
            stored(&first).message_id,
            crate::instance::message_id(&run_id, &format!("greet.{hash}"))
        );
        assert_eq!(
            crate::journal_contract::record_idempotency_validation_fingerprint(&first),
            crate::journal_contract::record_idempotency_validation_fingerprint(&again)
        );
        // With the hash, the message key keeps today's limit: 111 bytes of
        // key are the most that fit.
        request.key = Some("k".repeat(111));
        assert!(send_record("project", &run_id, &metadata, &request, 1).is_ok());
        request.key = Some("k".repeat(112));
        assert_eq!(
            send_record("project", &run_id, &metadata, &request, 1),
            Err(SendError::Refused(SendRefusalCode::InvalidKey))
        );
    }

    // The canonical arguments hash the SDK computes too: the same vector is
    // in the Python SDK's tests.
    #[test]
    fn the_arguments_hash_matches_the_sdks() {
        assert_eq!(
            arguments_hash("hi", None, None),
            "6ee0c1fb0ac60386036e62b3b6ce49542bf2ebb5065cef5ec1ba617196f9d2c3"
        );
        assert_ne!(
            arguments_hash("hi", Some("u_1"), None),
            arguments_hash("hi", None, None)
        );
        assert_ne!(
            arguments_hash("hi", None, Some("k")),
            arguments_hash("hi", Some("k"), None)
        );
    }

    fn step_send(text: &str, step_key: &str) -> SendRequest {
        SendRequest {
            step_key: Some(step_key.to_string()),
            ..send(text)
        }
    }

    // OUT-20: one step key gives one id in every attempt; another step key
    // another id; a step key whose hash doesn't match its arguments is
    // refused.
    #[test]
    fn the_message_id_is_the_step_key_with_the_arguments_hash() {
        let (run_id, metadata) = user_run();
        let hash = arguments_hash("hi", None, None);
        let first = format!("act-1/send:{hash}:0");
        let id = |request: &SendRequest| {
            stored(&send_record("project", &run_id, &metadata, request, 1).unwrap()).message_id
        };
        let one = id(&step_send("hi", &first));
        assert_eq!(one, id(&step_send("hi", &first)));
        assert_eq!(one, message_id_for_step(&run_id, &first));
        assert!(one.starts_with("msg-") && one.len() == 36, "{one}");
        // The same arguments in a second call are a second message (OUT-22).
        assert_ne!(one, id(&step_send("hi", &format!("act-1/send:{hash}:1"))));
        // A send with no parent activation keeps the slash.
        assert!(send_record(
            "project",
            &run_id,
            &metadata,
            &step_send("hi", &format!("/send:{hash}:0")),
            1
        )
        .is_ok());
        // Another text under this step key is refused.
        for bad in [
            step_send("bye", &first),
            step_send("hi", "act-1/send:abc:0"),
            step_send("hi", &format!("act-1/send:{hash}:x")),
            step_send("hi", &format!("act-1/send:{hash}")),
            step_send("hi", &format!("act-1/{hash}:0")),
        ] {
            assert!(
                matches!(
                    send_record("project", &run_id, &metadata, &bad, 1),
                    Err(SendError::Invalid(_))
                ),
                "{bad:?}"
            );
        }
        // With a step key the message key counts the key alone (OUT-6).
        let mut keyed = step_send("hi", "");
        keyed.key = Some("k".repeat(128));
        keyed.step_key = Some(format!(
            "act-1/send:{}:0",
            arguments_hash("hi", None, keyed.key.as_deref())
        ));
        let record = send_record("project", &run_id, &metadata, &keyed, 1).unwrap();
        assert_eq!(stored(&record).key, keyed.key);
        assert_eq!(stored(&record).step_key, keyed.step_key);
    }

    // OUT-11, OUT-138: a `user` run without `to` sends to its user; a
    // `resource` run without `to` has no recipient; with `to`, any recipient
    // that follows the key rules is sent to, on either kind.
    #[test]
    fn resolve_recipient_follows_the_kind_and_the_key_rules() {
        let (_, user) = user_run();
        let (_, resource) = resource_run();
        let mut unmarked = user.clone();
        unmarked.remove(META_INSTANCE_KEY_KIND);
        type Case<'a> = (
            &'a HashMap<String, String>,
            Option<&'a str>,
            Result<&'a str, SendRefusalCode>,
        );
        let cases: [Case; 9] = [
            (&user, None, Ok("u_1")),
            // A run from before kinds were stamped is a user instance's.
            (&unmarked, None, Ok("u_1")),
            (&resource, None, Err(SendRefusalCode::NoRecipient)),
            (&user, Some("u_other"), Ok("u_other")),
            (&resource, Some("u_other"), Ok("u_other")),
            (&user, Some("alex@example.com"), Ok("alex@example.com")),
            (&resource, Some(""), Err(SendRefusalCode::InvalidRecipient)),
            (
                &user,
                Some("tab\there"),
                Err(SendRefusalCode::InvalidRecipient),
            ),
            (
                &user,
                Some(&"é".repeat(129)),
                Err(SendRefusalCode::InvalidRecipient),
            ),
        ];
        for (metadata, to, expected) in cases {
            assert_eq!(
                resolve_recipient(metadata, to),
                expected.map(str::to_string),
                "{to:?}"
            );
        }
        // The recipient is stored on the message.
        let (run_id, metadata) = resource_run();
        let mut request = send("hi");
        request.to = Some("u_other".into());
        let record = send_record("project", &run_id, &metadata, &request, 1).unwrap();
        assert_eq!(stored(&record).recipient.as_deref(), Some("u_other"));
    }
}
