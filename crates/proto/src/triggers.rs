//! Deterministic trigger identity.
//!
//! Per ADR-004, a trigger's logical id is derived from
//! (project, deployment, component, trigger spec) — never from worker id —
//! so horizontally replicated workers advertise the same logical trigger
//! and event fanout dedupes correctly. Both the gateway's read-side
//! normalization and the coordinator's CF_TRIGGERS sync must mint ids
//! through this one function so the derivation can never drift.

use uuid::Uuid;

use crate::TriggerSpec;

const TRIGGER_ID_NAMESPACE: u128 = 0x8c0a_80df_9cf0_4d8e_8b04_8f8c_399f_2a9d;

/// Mint the deterministic trigger id for a declared trigger. Stable across
/// worker replicas and re-registrations: same (project, deployment,
/// component, spec) always yields the same id. `trigger.trigger_id` itself
/// is not part of the derivation.
pub fn deterministic_trigger_id(
    project_id: &str,
    deployment_id: &str,
    component_type: i32,
    component_name: &str,
    trigger: &TriggerSpec,
) -> String {
    let mut name = format!(
        "agnt5-trigger-v1\0{project_id}\0{deployment_id}\0{component_type}\0{component_name}\0{}\0{}\0{}\0{}\0{}\0{}",
        trigger.trigger_type,
        trigger.event_name,
        trigger.filter_expression,
        trigger.input_mapping,
        trigger.batch_window_ms,
        trigger.delay_expression,
    );
    // A per-user agent's routing fields join the derivation only when set, so
    // every trigger declared before they existed keeps its id.
    if !trigger.key_field.is_empty()
        || !trigger.mapping_provider.is_empty()
        || !trigger.thread_field.is_empty()
    {
        name.push_str(&format!(
            "\0{}\0{}\0{}",
            trigger.key_field, trigger.mapping_provider, trigger.thread_field
        ));
    }
    Uuid::new_v5(&Uuid::from_u128(TRIGGER_ID_NAMESPACE), name.as_bytes()).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn trigger() -> TriggerSpec {
        TriggerSpec {
            trigger_type: "event".into(),
            event_name: "github.pull_request.opened".into(),
            ..Default::default()
        }
    }

    #[test]
    fn a_trigger_without_routing_fields_keeps_its_id() {
        // Pinned: the id the derivation gave this trigger before the routing
        // fields existed (uuid5 over the same name, computed apart).
        assert_eq!(
            deterministic_trigger_id("p", "d", 2, "review", &trigger()),
            "8d215d0d-bf30-57a3-9ca6-88c7652301fd"
        );
    }

    #[test]
    fn routing_fields_tell_two_triggers_apart() {
        let plain = deterministic_trigger_id("p", "d", 2, "review", &trigger());
        let keyed = TriggerSpec {
            key_field: "sender.login".into(),
            mapping_provider: "github".into(),
            ..trigger()
        };
        let threaded = TriggerSpec {
            thread_field: "pull_request.id".into(),
            ..keyed.clone()
        };
        let keyed_id = deterministic_trigger_id("p", "d", 2, "review", &keyed);
        let threaded_id = deterministic_trigger_id("p", "d", 2, "review", &threaded);
        assert_ne!(plain, keyed_id);
        assert_ne!(keyed_id, threaded_id);
        assert_eq!(
            keyed_id,
            deterministic_trigger_id("p", "d", 2, "review", &keyed)
        );
    }
}
