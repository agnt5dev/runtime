/// Generated protobuf types for the AGNT5 Engine.
///
/// Contains the `EngineService` gRPC definition and the core message types:
/// `Record`, `Run`, and every request and response.
pub mod api {
    pub mod v1 {
        tonic::include_proto!("api.v1");
    }
}

pub mod buckets;
pub mod labels;
pub mod triggers;

/// Encoded descriptors for gRPC reflection in runtime profiles.
pub const FILE_DESCRIPTOR_SET: &[u8] = tonic::include_file_descriptor_set!("engine_descriptor");

// Re-export at crate root for convenience.
pub use api::v1::*;

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::{JobAssignment, PollJobResponse, RevokedRun, SlotScalingDecision, SlotScalingHint};

    #[derive(Clone, PartialEq, Message)]
    struct LegacyPollJobResponse {
        #[prost(message, optional, tag = "1")]
        job: Option<JobAssignment>,
    }

    #[test]
    fn slot_scaling_is_additive_on_the_poll_response_wire() {
        let legacy_bytes = LegacyPollJobResponse { job: None }.encode_to_vec();
        let decoded_new = PollJobResponse::decode(legacy_bytes.as_slice()).unwrap();
        assert!(decoded_new.job.is_none());
        assert!(decoded_new.slot_scaling.is_none());

        let new_bytes = PollJobResponse {
            job: None,
            slot_scaling: Some(SlotScalingHint {
                decision: SlotScalingDecision::ScaleUp as i32,
                suggested_delta: 3,
            }),
            revoked_runs: Vec::new(),
        }
        .encode_to_vec();
        let decoded_legacy = LegacyPollJobResponse::decode(new_bytes.as_slice()).unwrap();
        assert!(decoded_legacy.job.is_none());
    }

    #[test]
    fn revoked_runs_are_additive_on_the_poll_response_wire() {
        let bytes = PollJobResponse {
            job: None,
            slot_scaling: None,
            revoked_runs: vec![RevokedRun {
                run_id: "run-a".into(),
                lease_id: "lease-a".into(),
            }],
        }
        .encode_to_vec();
        // An older worker sees an ordinary timeout and polls again.
        let decoded_legacy = LegacyPollJobResponse::decode(bytes.as_slice()).unwrap();
        assert!(decoded_legacy.job.is_none());
        let decoded = PollJobResponse::decode(bytes.as_slice()).unwrap();
        assert_eq!(decoded.revoked_runs[0].lease_id, "lease-a");
    }
}
