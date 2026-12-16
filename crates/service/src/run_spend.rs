//! A run's cost cap where a model call begins: the reservation the `started`
//! record carries, and the refusal recorded when the call doesn't fit.
//!
//! The service only prices the call. Whether it fits is decided by the
//! activation authority fold in the same append that writes `started`, so
//! two calls racing on one run can't both slip under the cap.

use engine_core::activation::{
    self, ActivationJournalRecord, ActivationState, BeginActivationCommand, BeginDecision,
    FailActivationCommand,
};
use engine_core::activation_authority::ActivationLeaseGuard;
use engine_core::error::EngineError;
use engine_core::run_spend::{self, PriceQuote, ReservationStamp};
use engine_core::traits::Segment;
use engine_core::types::Offset;
use engine_proto::{
    ActivationExternalOutcomeCertainty, ActivationKind, ActivationPayload, BeginActivationRequest,
    FailActivationRequest, Run,
};
use tonic::Status;

use crate::EngineServiceImpl;

/// The SDK release that first sends a model call's bounds, named in the
/// error an older worker gets on a capped run.
const BOUNDS_SDK_RELEASE: &str = "agnt5 0.18.2";

/// What the cap asks of one model call about to start.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum SpendPlan {
    /// Stamp this reservation on the call's `started` record.
    Reserve(ReservationStamp),
    /// Record the call as refused, without running it.
    Refuse {
        error_code: &'static str,
        error_data: Vec<u8>,
    },
}

/// How a model call's reservation is priced: its bounds and its quote.
/// Pure, so the rules can be tested without a service.
pub(crate) fn plan_for_quote(
    bounds: &engine_proto::ModelCallBounds,
    quote: PriceQuote,
) -> Result<SpendPlan, Status> {
    let (prices, catalog_max_output) = match quote {
        PriceQuote::Listed {
            prices,
            max_output_tokens,
        }
        | PriceQuote::ProviderCeiling {
            prices,
            max_output_tokens,
        } => (prices, max_output_tokens),
        PriceQuote::Unpriced => {
            return Ok(SpendPlan::Refuse {
                error_code: run_spend::UNPRICED_MODEL_ERROR,
                error_data: serde_json::to_vec(&serde_json::json!({
                    "provider": bounds.provider,
                    "model": bounds.model,
                }))
                .unwrap_or_default(),
            });
        }
        PriceQuote::NotLoaded => {
            return Err(Status::unavailable(
                "model prices have not loaded yet, so a call on a run with a cost cap can't be reserved; retry shortly",
            ));
        }
    };
    // The worker sends exactly this limit to the provider (the receipt says
    // so), which is what keeps the call inside its reservation.
    let max_output_tokens = if bounds.max_output_tokens > 0 {
        bounds.max_output_tokens
    } else {
        catalog_max_output.unwrap_or(run_spend::FALLBACK_MAX_OUTPUT_TOKENS)
    };
    Ok(SpendPlan::Reserve(ReservationStamp {
        micros: prices.reservation_micros(bounds.input_bytes, max_output_tokens),
        max_output_tokens,
        prices,
    }))
}

impl<S: Segment> EngineServiceImpl<S> {
    /// What the cap asks of a model call that would write `started` on
    /// `run`, or `None` when the run has no cap.
    pub(crate) fn plan_model_call_spend(
        &self,
        run: &Run,
        request: &BeginActivationRequest,
    ) -> Result<Option<SpendPlan>, Status> {
        if request.kind != ActivationKind::Model as i32 {
            return Ok(None);
        }
        if run_spend::run_cap(&run.metadata).is_none() {
            return Ok(None);
        }
        let Some(bounds) = request
            .model_bounds
            .as_ref()
            .filter(|bounds| !bounds.provider.is_empty() && !bounds.model.is_empty())
        else {
            self.count_spend_refusal("bounds_missing");
            return Err(Status::failed_precondition(format!(
                "run {} has a cost cap, and a model call on it must say its provider, model and size; upgrade the Python SDK to {BOUNDS_SDK_RELEASE} or later",
                run.run_id
            )));
        };
        let Some(prices) = self.model_prices.as_ref() else {
            return Err(Status::unavailable(
                "this runtime has no model prices, so a call on a run with a cost cap can't be reserved",
            ));
        };
        let plan = plan_for_quote(bounds, prices.quote(&bounds.provider, &bounds.model))?;
        if let SpendPlan::Refuse { error_code, .. } = &plan {
            self.count_spend_refusal(error_code);
        }
        Ok(Some(plan))
    }

    /// What a reserved model call cost, completed or failed, priced at the
    /// rates its reservation saved: the fold books the same amount, and with
    /// it on the call's record the run's `model_usage` agrees with its
    /// ledger. `None` for a call with no reservation or no reported usage,
    /// which is priced as any other.
    pub(crate) async fn capped_call_cost(
        &self,
        state: &ActivationState,
        activation_id: &str,
        usage: Option<&engine_proto::ActivationUsage>,
    ) -> Result<Option<i64>, EngineError> {
        let Some(usage) = usage.filter(|_| state.identity.kind == ActivationKind::Model as i32)
        else {
            return Ok(None);
        };
        let Some(lease) = self
            .segment
            .load_run_lease_authority(&state.identity.project_id, &state.identity.run_id)
            .await?
        else {
            return Ok(None);
        };
        Ok(lease
            .spend_open
            .iter()
            .find(|open| open.activation_id == activation_id)
            .map(|open| {
                open.prices()
                    .cost_micros(run_spend::TokenUsage::from_activation(usage))
            }))
    }

    /// Compute each keyed agent's run cost cap from this runtime's prices
    /// into its registered config, which becomes its route config and what
    /// the control plane stores. A worker's own cap keys are dropped from
    /// every component, so none can set its cap.
    pub(crate) fn stamp_agent_caps(&self, components: &mut [engine_proto::ComponentInfo]) {
        for component in components {
            let keyed_agent = component.component_type == engine_proto::ComponentType::Agent as i32
                && engine_core::key_kind::KeyKind::from_per(
                    component.metadata.get("per").map(String::as_str),
                )
                .ok()
                .flatten()
                .is_some_and(|kind| kind.is_served());
            let prices = self.model_prices.as_deref().filter(|_| keyed_agent);
            run_spend::stamp_agent_cap(&mut component.config, prices);
        }
    }

    pub(crate) fn count_spend_refusal(&self, reason: &'static str) {
        if let Some(metrics) = &self.metrics {
            metrics
                .activation_spend_refusals
                .add(1, &[opentelemetry::KeyValue::new("reason", reason)]);
        }
    }

    /// Record a model call as refused: its `started` record, without a
    /// reservation, and a non-retryable failure, in one append. The begin
    /// then answers as for any failed call, so a retry of the step reads the
    /// same refusal from the journal instead of asking again.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn append_spend_refusal(
        &self,
        current: Option<ActivationState>,
        started: &ActivationJournalRecord,
        command: &BeginActivationCommand,
        attempt: u32,
        validated_run: Option<&Run>,
        error_code: &str,
        error_data: Vec<u8>,
    ) -> Result<BeginDecision, Status> {
        let request = &command.request;
        let activation_id = activation::activation_id(
            &request.project_id,
            &request.run_id,
            &request.parent_activation_id,
            request.kind,
            &request.stable_key,
        );
        // The failure is decided against the attempt the started record
        // opens; its offset is only a placeholder until the append assigns
        // one.
        let opened = activation::apply_journal_record(current.clone(), started, Offset::ZERO)
            .map_err(crate::activation_error_to_status)?;
        let fail = FailActivationCommand {
            request: FailActivationRequest {
                project_id: request.project_id.clone(),
                run_id: request.run_id.clone(),
                activation_id: activation_id.clone(),
                attempt,
                fence_token: command.issued_fence_token.clone(),
                error_code: error_code.to_string(),
                error_data: Some(ActivationPayload {
                    value: Some(engine_proto::activation_payload::Value::InlineData(
                        error_data,
                    )),
                }),
                retryable: false,
                external_outcome_certainty: ActivationExternalOutcomeCertainty::NoEffect as i32,
                evidence: Vec::new(),
                latency_ms: 0,
                usage: None,
            },
        };
        let failure = activation::decide_fail(&opened, &fail)
            .map_err(crate::activation_error_to_status)?
            .records
            .into_iter()
            .next()
            .ok_or_else(|| Status::internal("a refused model call produced no failure"))?;

        let now = crate::now_unix_ns();
        let mut records = Vec::with_capacity(2);
        for canonical in [started, &failure] {
            let mut record = activation::to_engine_record(canonical, now)
                .map_err(crate::activation_error_to_status)?;
            if let Some(run) = validated_run {
                ActivationLeaseGuard {
                    lease_id: run.lease_id.clone(),
                    attempt: run.attempt,
                }
                .stamp(&mut record);
            }
            records.push(record);
        }
        let outcome = self
            .segment
            .append_batch_with_outcome(&records)
            .await
            .map_err(|error| {
                crate::engine_err_to_status(crate::activation_append_error(&activation_id, error))
            })?;
        outcome
            .validate_cardinality(2, "spend refusal append")
            .map_err(|error| {
                crate::engine_err_to_status(crate::activation_append_error(&activation_id, error))
            })?;

        // Answer from what the journal now holds: this append's records, or
        // a racing begin's that won the same attempt.
        let accepted = if outcome.appended.iter().all(|appended| *appended) {
            let state = activation::apply_journal_record(current, started, outcome.offsets[0])
                .map_err(crate::activation_error_to_status)?;
            Some(
                activation::apply_journal_record(Some(state), &failure, outcome.offsets[1])
                    .map_err(crate::activation_error_to_status)?,
            )
        } else {
            self.load_activation_state(&request.project_id, &request.run_id, &activation_id)
                .await
                .map_err(crate::engine_err_to_status)?
        };
        let Some(accepted) = accepted else {
            return Err(Status::internal(
                "a refused model call left no activation state",
            ));
        };
        let replay = activation::decide_begin(Some(&accepted), command)
            .map_err(crate::activation_error_to_status)?;
        match replay.decision {
            activation::ActivationDecision::Begin(decision) => Ok(decision),
            _ => Err(Status::internal(
                "a refused model call produced a non-begin decision",
            )),
        }
    }
}

/// The refusal a cap-check error from the fold becomes, if it is one and
/// it refused a call of `run_id`. An append can come back with a refusal of
/// another run (a write shared a commit group with it), and that is not a
/// verdict on this call.
pub(crate) fn cap_refusal(error: &EngineError, run_id: &str) -> Option<Vec<u8>> {
    match error {
        EngineError::RunCostCap {
            run_id: refused_run,
            cap_micros,
            spent_micros,
            reservation_micros,
        } if refused_run == run_id => Some(run_spend::refusal_error_data(&run_spend::Refusal {
            cap_micros: *cap_micros,
            spent_micros: *spent_micros,
            reservation_micros: *reservation_micros,
        })),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use engine_core::run_spend::TokenPrices;
    use engine_proto::ModelCallBounds;

    const PRICES: TokenPrices = TokenPrices {
        input: 3_000_000,
        output: 15_000_000,
        cache_read: None,
        cache_write: None,
    };

    fn bounds(max_output_tokens: u32) -> ModelCallBounds {
        ModelCallBounds {
            provider: "anthropic".into(),
            model: "claude-sonnet-5-5".into(),
            max_output_tokens,
            input_bytes: 10_000,
        }
    }

    #[test]
    fn reserves_the_limit_the_worker_sends() {
        let quote = PriceQuote::Listed {
            prices: PRICES,
            max_output_tokens: Some(128_000),
        };
        // 10,000 bytes at $3/M plus 64,000 tokens at $15/M.
        assert_eq!(
            plan_for_quote(&bounds(64_000), quote).unwrap(),
            SpendPlan::Reserve(ReservationStamp {
                micros: 30_000 + 960_000,
                max_output_tokens: 64_000,
                prices: PRICES,
            })
        );
    }

    #[test]
    fn a_call_without_a_limit_reserves_the_models_own() {
        let listed = |max_output_tokens| PriceQuote::Listed {
            prices: PRICES,
            max_output_tokens,
        };
        let SpendPlan::Reserve(stamp) = plan_for_quote(&bounds(0), listed(Some(8_192))).unwrap()
        else {
            panic!("expected a reservation");
        };
        assert_eq!(stamp.max_output_tokens, 8_192);
        let SpendPlan::Reserve(stamp) = plan_for_quote(&bounds(0), listed(None)).unwrap() else {
            panic!("expected a reservation");
        };
        assert_eq!(
            stamp.max_output_tokens,
            run_spend::FALLBACK_MAX_OUTPUT_TOKENS
        );
    }

    #[test]
    fn an_unpriced_model_is_refused_and_unloaded_prices_wait() {
        assert!(matches!(
            plan_for_quote(&bounds(1_000), PriceQuote::Unpriced).unwrap(),
            SpendPlan::Refuse {
                error_code: run_spend::UNPRICED_MODEL_ERROR,
                ..
            }
        ));
        assert_eq!(
            plan_for_quote(&bounds(1_000), PriceQuote::NotLoaded)
                .unwrap_err()
                .code(),
            tonic::Code::Unavailable
        );
    }

    #[test]
    fn only_a_refusal_of_this_run_is_this_calls_refusal() {
        let refusal = EngineError::RunCostCap {
            run_id: "run-a".into(),
            cap_micros: 1_000_000,
            spent_micros: 600_000,
            reservation_micros: 600_000,
        };
        assert!(cap_refusal(&refusal, "run-a").is_some());
        // Another run's refusal says nothing about this call; recording it
        // as this call's `run_cost_cap` would fail a run that never hit
        // its cap.
        assert!(cap_refusal(&refusal, "run-b").is_none());
        assert!(cap_refusal(&EngineError::Sealed, "run-a").is_none());
    }
}
