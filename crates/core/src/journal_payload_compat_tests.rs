//! A journal record outlives the build that wrote it, and during a rolling
//! deploy a replica on the older build applies records a newer one wrote.
//! Every replica must apply them alike: one that refused a record a newer
//! field was added to would skip it while the others applied it, and their
//! state would differ for good. So each payload read while a record is
//! applied ignores fields it doesn't know, at every level.

use serde::de::DeserializeOwned;
use serde_json::{json, Value};

/// `value` with a field no build knows added to every object in it.
fn with_later_fields(mut value: Value) -> Value {
    fn add(value: &mut Value) {
        match value {
            Value::Object(fields) => {
                for field in fields.values_mut() {
                    add(field);
                }
                fields.insert("added_by_a_later_build".into(), json!({"x": 1}));
            }
            Value::Array(items) => items.iter_mut().for_each(add),
            _ => {}
        }
    }
    add(&mut value);
    value
}

fn reads<T: DeserializeOwned>(name: &str, payload: Value) {
    read_as::<T>(name, with_later_fields(payload));
}

fn read_as<T: DeserializeOwned>(name: &str, payload: Value) {
    if let Err(error) = serde_json::from_value::<T>(payload) {
        panic!("{name} refuses a field a later build added: {error}");
    }
}

#[test]
fn payloads_applied_from_the_journal_ignore_fields_a_later_build_adds() {
    use crate::instance::{InstanceTimerCancel, PrincipalsSet, StoredMessage};
    use crate::instance_cron::{CronCancel, CronFire, CronHeld, CronOccurrence, CronSet};
    use crate::instance_dead_letters::DeadLetterOp;
    use crate::instance_state::{StateChange, StateReads};
    use crate::runtime_work::RuntimeWork;

    let definition = json!({"cron": "0 9 * * *", "timezone": "UTC", "content": "hi"});
    reads::<StateChange>(
        "StateChange",
        json!({
            "change_id": "c1",
            "op": {"op": "set", "key": "notes", "value": 1},
            "expect": "any",
            "actor": {"kind": "run", "run_id": "r1", "step_key": "s1", "model_proposed": false},
            "generation": 1,
            "reads": [{"read_id": "x", "result": ""}],
        }),
    );
    // `expect` names its variant as its one key, so it has no fields to add.
    let mut from_api = with_later_fields(json!({
        "change_id": "c1",
        "op": {"op": "edit", "key": "notes", "old_text": "a", "new_text": "b"},
        "actor": {"kind": "api", "caller": "key", "edit_id": "e1"},
        "generation": 1,
    }));
    from_api["expect"] = json!({"version": 3});
    read_as::<StateChange>("StateChange from the API", from_api);
    reads::<StateReads>(
        "StateReads",
        json!({"run_id": "r1", "reads": [{"read_id": "x", "result": ""}]}),
    );
    reads::<PrincipalsSet>(
        "PrincipalsSet",
        json!({"principals": [{"user_id": "u_1", "role": "owner"}]}),
    );
    reads::<InstanceTimerCancel>(
        "InstanceTimerCancel",
        json!({"cancel_id": "c1", "key": "k", "cancelled_by_run_id": "r1"}),
    );
    reads::<StoredMessage>(
        "StoredMessage",
        json!({"message_id": "m1", "conversation_id": "t1", "content": "hi", "sender_run_id": "r1"}),
    );
    reads::<CronSet>(
        "CronSet",
        json!({"set_id": "s1", "key": "daily", "definition": definition}),
    );
    reads::<CronCancel>("CronCancel", json!({"cancel_id": "c1", "key": "daily"}));
    reads::<CronOccurrence>(
        "CronOccurrence",
        json!({"key": "daily", "version": 1, "definition": definition, "instant_ns": 1}),
    );
    reads::<CronFire>(
        "CronFire",
        json!({
            "key": "daily", "version": 1, "instant_ns": 1,
            "first_occurrence_ns": 1, "last_occurrence_ns": 1, "count": 1,
        }),
    );
    reads::<CronHeld>(
        "CronHeld",
        json!({"key": "daily", "version": 1, "instant_ns": 1, "held_at_ns": 2}),
    );
    reads::<DeadLetterOp>("DeadLetterOp", json!({"op_id": "o1", "event_id": "e1"}));
    reads::<RuntimeWork>(
        "RuntimeWork",
        json!({
            "partition_id": 0, "project_id": "p", "run_id": "r1", "work_id": "w1",
            "kind": "eval_batch", "version": 1, "due_at_ms": 0,
            "lease": {"owner": "node-1", "expires_at_ms": 5},
            "terminal": false, "payload": null,
        }),
    );
}

// An event a delivery carries ignores a later build's fields too. The
// subscription and configuration it carries are what the runtime events API
// accepts, and refuse a field they don't know so that a typo in a PUT is
// caught; they are left as they are.
#[test]
fn an_event_ignores_fields_a_later_build_adds() {
    use crate::runtime_events::Event;
    reads::<Event>(
        "Event",
        json!({
            "schema_version": "1", "event_id": "e1", "namespace": "n", "project_id": "p",
            "partition_id": 0, "terminal_offset": 1, "run_id": "r1", "event_type": "message",
            "occurred_at_ms": 1, "deployment_id": "d1", "environment_id": null,
            "component_type": "agent", "component_name": "support", "tenant_id": "t",
            "message": {
                "message_id": "m1", "user_id": "u_1", "conversation_id": "t1",
                "content": "hi", "sender_run_id": "r1",
            },
        }),
    );
}
