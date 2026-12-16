//! A run's spend against its run cost cap.
//!
//! The ledger lives in the run's lease entry in the activation authority
//! index ([`RunLeaseEntry`]): the cap, the micro-dollars booked, and the
//! reservations of model calls still in flight. Every journal backend folds
//! it in the same atomic write as the record that changes it, and every
//! append for one run is decided in partition order. So a reservation always
//! sees every other open reservation of its run, whichever node served the
//! begin, and parallel calls can't pass the cap together.
//!
//! A model call reserves the most it can cost before it runs. Its completion
//! books what it cost and closes the reservation. A failure books what the
//! provider reported, or nothing when the provider answered with an error, or
//! the whole reservation when nobody knows whether the provider billed it.

use std::collections::HashMap;

use prost::Message;

use crate::activation_authority::{AuthorityMode, RunLeaseEntry};
use crate::types::Record;

/// The run's cap in micro-dollars, stamped by pull dispatch on an instance
/// run's `run.assigned` and kept on the run. Callers can't set it.
pub const RUN_COST_CAP_MICROS_META: &str = "run_cost_cap_micros";

/// The cap an instance run gets when nothing computed one for its agent: $1.
pub const DEFAULT_RUN_COST_CAP_MICROS: i64 = 1_000_000;

/// The cap computed for a keyed agent when its worker registers, in its
/// component config. From there it reaches pull dispatch through the route
/// and the control plane through the registration, which the CLI prints.
pub const ROUTE_CONFIG_RUN_COST_CAP_MICROS: &str = "run_cost_cap_micros";

/// A keyed agent's model that has no price, in its component config. Its
/// calls are refused with `unpriced_model`.
pub const ROUTE_CONFIG_UNPRICED_MODELS: &str = "unpriced_models";

/// An agent's model as it registers it: `provider/model`.
const AGENT_MODEL_CONFIG: &str = "model";

/// The largest output an agent's call can ask for, as it registers it.
const AGENT_MAX_OUTPUT_TOKENS_CONFIG: &str = "max_output_tokens";

/// Replace the cap keys of an agent's registered config with the ones this
/// runtime computes, so a worker can't set its own cap.
///
/// The cap is the larger of the $1 floor and twice the agent's largest call:
/// its registered output limit, else the catalog's, at its model's output
/// price, or its provider's highest when the model isn't listed. Input isn't
/// known at deploy, so it isn't counted. A model of a provider with nothing
/// listed adds no cap and is named as unpriced. Without prices, or before
/// they load, nothing is computed and pull dispatch's floor applies.
pub fn stamp_agent_cap(config: &mut HashMap<String, String>, prices: Option<&dyn ModelPrices>) {
    config.remove(ROUTE_CONFIG_RUN_COST_CAP_MICROS);
    config.remove(ROUTE_CONFIG_UNPRICED_MODELS);
    let Some(prices) = prices else {
        return;
    };
    let Some(model) = config
        .get(AGENT_MODEL_CONFIG)
        .map(|model| model.trim().to_string())
        .filter(|model| !model.is_empty())
    else {
        return;
    };
    let provider = model
        .split_once('/')
        .map(|(provider, _)| provider)
        .unwrap_or("");
    let (token_prices, catalog_max_output) = match prices.quote(provider, &model) {
        PriceQuote::Listed {
            prices,
            max_output_tokens,
        }
        | PriceQuote::ProviderCeiling {
            prices,
            max_output_tokens,
        } => (prices, max_output_tokens),
        PriceQuote::Unpriced => {
            config.insert(ROUTE_CONFIG_UNPRICED_MODELS.to_string(), model);
            return;
        }
        PriceQuote::NotLoaded => return,
    };
    let max_output_tokens = config
        .get(AGENT_MAX_OUTPUT_TOKENS_CONFIG)
        .and_then(|value| value.trim().parse::<u32>().ok())
        .filter(|tokens| *tokens > 0)
        .or(catalog_max_output)
        .unwrap_or(FALLBACK_MAX_OUTPUT_TOKENS);
    let largest_call = token_prices.reservation_micros(0, max_output_tokens);
    let cap = DEFAULT_RUN_COST_CAP_MICROS.max(largest_call.saturating_mul(2));
    config.insert(
        ROUTE_CONFIG_RUN_COST_CAP_MICROS.to_string(),
        cap.to_string(),
    );
}

/// The cap pull dispatch stamps on an instance run of a component with this
/// route config: the one computed at registration, else the $1 floor.
pub fn route_run_cap(config: Option<&HashMap<String, String>>) -> i64 {
    config
        .and_then(|config| config.get(ROUTE_CONFIG_RUN_COST_CAP_MICROS))
        .and_then(|value| value.parse::<i64>().ok())
        .filter(|cap| *cap > 0)
        .unwrap_or(DEFAULT_RUN_COST_CAP_MICROS)
}

/// A model call's reservation, on its `started` record: see
/// [`encode_reservation`].
pub const META_SPEND_RESERVATION: &str = "agnt5_spend_reservation";

/// The step error of a call the cap refused.
pub const RUN_COST_CAP_ERROR: &str = "run_cost_cap";

/// The step error of a call to a model with no price.
pub const UNPRICED_MODEL_ERROR: &str = "unpriced_model";

/// When neither the worker nor the price table knows a model's output limit,
/// the call is reserved, and sent, at this many output tokens.
pub const FALLBACK_MAX_OUTPUT_TOKENS: u32 = 16_384;

/// Per-token prices, in micro-dollars per million tokens: $15 per million
/// tokens is 15,000,000. Integers, so every replica books the same amount.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TokenPrices {
    pub input: i64,
    pub output: i64,
    pub cache_read: Option<i64>,
    pub cache_write: Option<i64>,
}

/// Token counts for one model call. `input` includes cached tokens.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TokenUsage {
    pub input: i64,
    pub output: i64,
    pub cache_read: i64,
    pub cache_write: i64,
}

impl TokenUsage {
    /// The tokens an activation reported. `tokens_in` counts cached tokens
    /// too, and the SDKs report no cache writes.
    pub fn from_activation(usage: &engine_proto::ActivationUsage) -> Self {
        Self {
            input: usage.tokens_in,
            output: usage.tokens_out,
            cache_read: usage.cached_tokens,
            cache_write: 0,
        }
    }
}

impl TokenPrices {
    /// What a call with this usage cost, rounded up to a whole micro-dollar.
    pub fn cost_micros(&self, usage: TokenUsage) -> i64 {
        let input = usage.input.max(0);
        let cache_read = usage.cache_read.clamp(0, input);
        let cache_write = usage.cache_write.clamp(0, input - cache_read);
        let uncached = input - cache_read - cache_write;
        let scaled = i128::from(uncached) * i128::from(self.input)
            + i128::from(cache_read) * i128::from(self.cache_read.unwrap_or(self.input))
            + i128::from(cache_write) * i128::from(self.cache_write.unwrap_or(self.input))
            + i128::from(usage.output.max(0)) * i128::from(self.output);
        per_million(scaled)
    }

    /// The most a call can cost: every input byte a token, priced at the
    /// dearer of the input and cache-write rates, plus its output limit.
    pub fn reservation_micros(&self, input_bytes: u64, max_output_tokens: u32) -> i64 {
        let input_rate = self.input.max(self.cache_write.unwrap_or(0));
        let scaled = i128::from(input_bytes) * i128::from(input_rate)
            + i128::from(max_output_tokens) * i128::from(self.output);
        per_million(scaled)
    }
}

fn per_million(value: i128) -> i64 {
    let rounded = (value.max(0) + 999_999) / 1_000_000;
    i64::try_from(rounded).unwrap_or(i64::MAX)
}

/// What the price table says about one model.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PriceQuote {
    /// The table lists the model.
    Listed {
        prices: TokenPrices,
        max_output_tokens: Option<u32>,
    },
    /// The table lists other models of its provider, and none of this one:
    /// the provider's highest price per token stands in.
    ProviderCeiling {
        prices: TokenPrices,
        max_output_tokens: Option<u32>,
    },
    /// Nothing of its provider is listed.
    Unpriced,
    /// The table hasn't loaded yet, so nothing can be priced.
    NotLoaded,
}

/// The runtime's model prices, read where a call is reserved and booked.
pub trait ModelPrices: Send + Sync {
    fn quote(&self, provider: &str, model: &str) -> PriceQuote;
}

/// One model call's reservation, as the `started` record carries it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReservationStamp {
    pub micros: i64,
    pub max_output_tokens: u32,
    pub prices: TokenPrices,
}

/// `micros,max_output_tokens,input,output,cache_read,cache_write`, with an
/// empty field for a missing cache rate.
pub fn encode_reservation(stamp: &ReservationStamp) -> String {
    let rate = |value: Option<i64>| value.map(|value| value.to_string()).unwrap_or_default();
    format!(
        "{},{},{},{},{},{}",
        stamp.micros,
        stamp.max_output_tokens,
        stamp.prices.input,
        stamp.prices.output,
        rate(stamp.prices.cache_read),
        rate(stamp.prices.cache_write)
    )
}

pub fn decode_reservation(value: &str) -> Option<ReservationStamp> {
    let parts: Vec<&str> = value.split(',').collect();
    let [micros, max_output_tokens, input, output, cache_read, cache_write] = parts[..] else {
        return None;
    };
    let rate = |value: &str| -> Option<Option<i64>> {
        if value.is_empty() {
            Some(None)
        } else {
            value.parse().ok().map(Some)
        }
    };
    let stamp = ReservationStamp {
        micros: micros.parse().ok()?,
        max_output_tokens: max_output_tokens.parse().ok()?,
        prices: TokenPrices {
            input: input.parse().ok()?,
            output: output.parse().ok()?,
            cache_read: rate(cache_read)?,
            cache_write: rate(cache_write)?,
        },
    };
    (stamp.micros >= 0).then_some(stamp)
}

/// An open reservation in the run's ledger.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct SpendReservation {
    #[prost(string, tag = "1")]
    pub activation_id: String,
    #[prost(int64, tag = "2")]
    pub micros: i64,
    #[prost(uint32, tag = "3")]
    pub max_output_tokens: u32,
    #[prost(int64, tag = "4")]
    pub input_price: i64,
    #[prost(int64, tag = "5")]
    pub output_price: i64,
    #[prost(int64, optional, tag = "6")]
    pub cache_read_price: Option<i64>,
    #[prost(int64, optional, tag = "7")]
    pub cache_write_price: Option<i64>,
}

impl SpendReservation {
    pub fn prices(&self) -> TokenPrices {
        TokenPrices {
            input: self.input_price,
            output: self.output_price,
            cache_read: self.cache_read_price,
            cache_write: self.cache_write_price,
        }
    }
}

/// How a reserved call ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Settlement {
    Completed,
    /// The provider answered with an error, or the call never reached it.
    KnownFailure,
    /// Nobody knows whether the provider billed it.
    UnknownOutcome,
}

/// A record's effect on its run's ledger.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SpendEffect {
    /// The cap refused this call: its failure is the refusal. It reserved
    /// nothing and costs nothing, and the run's ledger keeps that a call was
    /// refused, which is how the cap usually ends a run.
    CapRefused { activation_id: String },
    Reserve {
        activation_id: String,
        stamp: ReservationStamp,
    },
    Settle {
        activation_id: String,
        settlement: Settlement,
        /// The tokens the call reported, priced at the rates its reservation
        /// saved, so replaying the journal books the same amount.
        usage: Option<TokenUsage>,
    },
}

/// Why a reservation didn't fit. All three are micro-dollars; `spent`
/// counts what is booked and what other calls have reserved.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub cap_micros: i64,
    pub spent_micros: i64,
    pub reservation_micros: i64,
}

/// What a run has booked plus what its calls in flight have reserved.
pub fn spent_micros(entry: &RunLeaseEntry) -> i64 {
    entry
        .spend_open
        .iter()
        .fold(entry.spend_booked_micros, |total, open| {
            total.saturating_add(open.micros)
        })
}

/// Apply one effect to a run's ledger. Returns whether the entry changed.
///
/// In `Live` mode a reservation that, with everything booked and reserved,
/// would pass the cap is refused and nothing changes. Records the journal
/// already accepted (`TrustedHistory`) always fold.
pub fn apply(
    entry: &mut RunLeaseEntry,
    effect: &SpendEffect,
    mode: AuthorityMode,
) -> Result<bool, Refusal> {
    match effect {
        SpendEffect::CapRefused { activation_id } => {
            let reserved = entry.spend_open.len();
            entry
                .spend_open
                .retain(|open| &open.activation_id != activation_id);
            let changed = !entry.spend_cap_refused || entry.spend_open.len() != reserved;
            entry.spend_cap_refused = true;
            Ok(changed)
        }
        SpendEffect::Reserve {
            activation_id,
            stamp,
        } => {
            entry
                .spend_open
                .retain(|open| &open.activation_id != activation_id);
            if let Some(cap_micros) = entry.spend_cap_micros {
                let spent_micros = spent_micros(entry);
                if mode == AuthorityMode::Live
                    && spent_micros.saturating_add(stamp.micros) > cap_micros
                {
                    return Err(Refusal {
                        cap_micros,
                        spent_micros,
                        reservation_micros: stamp.micros,
                    });
                }
            }
            entry.spend_open.push(SpendReservation {
                activation_id: activation_id.clone(),
                micros: stamp.micros,
                max_output_tokens: stamp.max_output_tokens,
                input_price: stamp.prices.input,
                output_price: stamp.prices.output,
                cache_read_price: stamp.prices.cache_read,
                cache_write_price: stamp.prices.cache_write,
            });
            Ok(true)
        }
        SpendEffect::Settle {
            activation_id,
            settlement,
            usage,
        } => {
            let Some(index) = entry
                .spend_open
                .iter()
                .position(|open| &open.activation_id == activation_id)
            else {
                return Ok(false);
            };
            let open = entry.spend_open.remove(index);
            let cost_micros = usage.map(|usage| open.prices().cost_micros(usage));
            let booked = match settlement {
                Settlement::Completed | Settlement::UnknownOutcome => {
                    cost_micros.unwrap_or(open.micros)
                }
                Settlement::KnownFailure => cost_micros.unwrap_or(0),
            };
            entry.spend_booked_micros = entry.spend_booked_micros.saturating_add(booked.max(0));
            Ok(true)
        }
    }
}

/// A new assignment carries the run's ledger into the new lease and sets the
/// cap it was stamped with, so spend belongs to the run, not its attempt.
pub fn carry_into_assignment(
    previous: Option<&RunLeaseEntry>,
    assignment: &mut RunLeaseEntry,
    cap_micros: Option<i64>,
) {
    carry(previous, assignment);
    // Only a released lease is replaced, and its end booked what it left
    // open; this covers history written before that booking existed.
    book_open(assignment);
    assignment.spend_cap_micros = cap_micros;
}

/// A lease's end or the run's end books every call still open at its full
/// reservation: nobody will report what those calls cost, and the provider
/// may have billed them (FLEET-29). Returns whether anything was booked.
pub fn book_open(entry: &mut RunLeaseEntry) -> bool {
    if entry.spend_open.is_empty() {
        return false;
    }
    let open: i64 = entry.spend_open.drain(..).fold(0_i64, |total, open| {
        total.saturating_add(open.micros.max(0))
    });
    entry.spend_booked_micros = entry.spend_booked_micros.saturating_add(open);
    true
}

/// Whether a run has booked its whole cap, so no call can fit: the terminal
/// supervisor ends such a run.
pub fn cap_reached(entry: &RunLeaseEntry) -> bool {
    entry
        .spend_cap_micros
        .is_some_and(|cap| entry.spend_booked_micros >= cap)
}

/// Every lease transition keeps the ledger as it was.
pub fn carry(previous: Option<&RunLeaseEntry>, next: &mut RunLeaseEntry) {
    if let Some(previous) = previous {
        next.spend_cap_micros = previous.spend_cap_micros;
        next.spend_booked_micros = previous.spend_booked_micros;
        next.spend_open = previous.spend_open.clone();
        next.spend_cap_refused = previous.spend_cap_refused;
    }
}

/// The cap a `run.assigned` was stamped with.
pub fn assignment_cap(record: &Record) -> Option<i64> {
    run_cap(&record.metadata)
}

/// The cap on a record's or a run's metadata.
pub fn run_cap(metadata: &HashMap<String, String>) -> Option<i64> {
    metadata
        .get(RUN_COST_CAP_MICROS_META)
        .and_then(|value| value.parse::<i64>().ok())
        .filter(|value| *value > 0)
}

/// The step error data of a refused call: the three numbers FLEET-33 names.
pub fn refusal_error_data(refusal: &Refusal) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "cap_micros": refusal.cap_micros,
        "spent_micros": refusal.spent_micros,
        "reservation_micros": refusal.reservation_micros,
    }))
    .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    const DOLLAR: i64 = 1_000_000;

    fn capped(cap: i64) -> RunLeaseEntry {
        RunLeaseEntry {
            lease_id: "lease-1".into(),
            attempt: 1,
            spend_cap_micros: Some(cap),
            ..Default::default()
        }
    }

    fn reserve(id: &str, micros: i64) -> SpendEffect {
        SpendEffect::Reserve {
            activation_id: id.into(),
            stamp: ReservationStamp {
                micros,
                max_output_tokens: 1_000,
                // A dollar per million tokens: a token costs one micro-dollar.
                prices: TokenPrices {
                    input: DOLLAR,
                    output: DOLLAR,
                    cache_read: None,
                    cache_write: None,
                },
            },
        }
    }

    /// Settle a call that reported `cost` output tokens, so `cost`
    /// micro-dollars at the test price.
    fn settle(id: &str, settlement: Settlement, cost: Option<i64>) -> SpendEffect {
        SpendEffect::Settle {
            activation_id: id.into(),
            settlement,
            usage: cost.map(|output| TokenUsage {
                output,
                ..Default::default()
            }),
        }
    }

    /// A refused call's failure marks the ledger, costs nothing, and the mark
    /// stays with the run into its next lease.
    #[test]
    fn a_cap_refusal_is_kept_with_the_run() {
        let mut entry = capped(DOLLAR);
        let refused = SpendEffect::CapRefused {
            activation_id: "refused".into(),
        };
        assert_eq!(apply(&mut entry, &refused, AuthorityMode::Live), Ok(true));
        assert!(entry.spend_cap_refused);
        assert_eq!(spent_micros(&entry), 0, "a refused call costs nothing");
        assert_eq!(
            apply(&mut entry, &refused, AuthorityMode::TrustedHistory),
            Ok(false),
            "a replay changes nothing"
        );
        let mut next = RunLeaseEntry::default();
        carry_into_assignment(Some(&entry), &mut next, Some(DOLLAR));
        assert!(next.spend_cap_refused);
    }

    #[test]
    fn refuses_reservation_past_cap() {
        let mut entry = capped(DOLLAR);
        entry.spend_booked_micros = 50_000;
        assert_eq!(
            apply(&mut entry, &reserve("a", 960_000), AuthorityMode::Live),
            Err(Refusal {
                cap_micros: DOLLAR,
                spent_micros: 50_000,
                reservation_micros: 960_000,
            })
        );
        assert!(entry.spend_open.is_empty(), "a refusal changes nothing");
        // Exactly at the cap fits.
        assert!(apply(&mut entry, &reserve("a", 950_000), AuthorityMode::Live).is_ok());
    }

    /// Two calls in flight count each other: the second is refused while the
    /// first holds its reservation, and fits once the first is booked lower.
    #[test]
    fn parallel_reservations_count_each_other() {
        let mut entry = capped(DOLLAR);
        apply(&mut entry, &reserve("a", 600_000), AuthorityMode::Live).unwrap();
        let refusal = apply(&mut entry, &reserve("b", 600_000), AuthorityMode::Live).unwrap_err();
        assert_eq!(refusal.spent_micros, 600_000);
        apply(
            &mut entry,
            &settle("a", Settlement::Completed, Some(10_000)),
            AuthorityMode::Live,
        )
        .unwrap();
        assert!(apply(&mut entry, &reserve("b", 600_000), AuthorityMode::Live).is_ok());
        assert_eq!(spent_micros(&entry), 610_000);
    }

    #[test]
    fn settlement_books_what_the_call_cost() {
        let mut entry = capped(DOLLAR);
        for id in ["ok", "err", "lost", "err-billed"] {
            apply(&mut entry, &reserve(id, 100_000), AuthorityMode::Live).unwrap();
        }
        let live = AuthorityMode::Live;
        apply(
            &mut entry,
            &settle("ok", Settlement::Completed, Some(7)),
            live,
        )
        .unwrap();
        apply(
            &mut entry,
            &settle("err", Settlement::KnownFailure, None),
            live,
        )
        .unwrap();
        apply(
            &mut entry,
            &settle("lost", Settlement::UnknownOutcome, None),
            live,
        )
        .unwrap();
        apply(
            &mut entry,
            &settle("err-billed", Settlement::KnownFailure, Some(30)),
            live,
        )
        .unwrap();
        assert!(entry.spend_open.is_empty());
        assert_eq!(entry.spend_booked_micros, 7 + 100_000 + 30);
        // A completion that reported no usage is booked at its reservation.
        apply(&mut entry, &reserve("silent", 5), live).unwrap();
        apply(
            &mut entry,
            &settle("silent", Settlement::Completed, None),
            live,
        )
        .unwrap();
        assert_eq!(entry.spend_booked_micros, 7 + 100_000 + 30 + 5);
    }

    #[test]
    fn settling_an_unreserved_call_changes_nothing() {
        let mut entry = capped(DOLLAR);
        assert_eq!(
            apply(
                &mut entry,
                &settle("x", Settlement::Completed, Some(5)),
                AuthorityMode::Live
            ),
            Ok(false)
        );
        assert_eq!(entry.spend_booked_micros, 0);
    }

    #[test]
    fn accepted_history_always_folds() {
        let mut entry = capped(10);
        assert!(apply(
            &mut entry,
            &reserve("a", 100),
            AuthorityMode::TrustedHistory
        )
        .is_ok());
        assert_eq!(spent_micros(&entry), 100);
    }

    #[test]
    fn an_uncapped_ledger_never_refuses() {
        let mut entry = RunLeaseEntry::default();
        assert!(apply(&mut entry, &reserve("a", i64::MAX / 2), AuthorityMode::Live).is_ok());
    }

    #[test]
    fn spend_survives_new_attempt() {
        let mut first = capped(DOLLAR);
        first.spend_booked_micros = 400_000;
        let mut second = RunLeaseEntry {
            lease_id: "lease-2".into(),
            attempt: 2,
            ..Default::default()
        };
        carry_into_assignment(Some(&first), &mut second, Some(2 * DOLLAR));
        assert_eq!(second.spend_booked_micros, 400_000);
        assert_eq!(second.spend_cap_micros, Some(2 * DOLLAR));
    }

    struct Catalog;

    impl ModelPrices for Catalog {
        fn quote(&self, provider: &str, model: &str) -> PriceQuote {
            let sonnet = TokenPrices {
                input: 3 * DOLLAR,
                output: 15 * DOLLAR,
                cache_read: None,
                cache_write: None,
            };
            match (provider, model) {
                ("anthropic", "anthropic/claude-sonnet-5-5") => PriceQuote::Listed {
                    prices: sonnet,
                    max_output_tokens: Some(64_000),
                },
                ("anthropic", "anthropic/claude-haiku-5-5") => PriceQuote::Listed {
                    prices: TokenPrices {
                        output: 5 * DOLLAR,
                        ..sonnet
                    },
                    max_output_tokens: Some(64_000),
                },
                ("anthropic", _) => PriceQuote::ProviderCeiling {
                    prices: sonnet,
                    max_output_tokens: Some(64_000),
                },
                _ => PriceQuote::Unpriced,
            }
        }
    }

    fn agent(model: &str, max_output_tokens: Option<&str>) -> HashMap<String, String> {
        let mut config = HashMap::from([("model".to_string(), model.to_string())]);
        if let Some(tokens) = max_output_tokens {
            config.insert("max_output_tokens".to_string(), tokens.to_string());
        }
        config
    }

    fn cap_of(config: &HashMap<String, String>) -> Option<&str> {
        config
            .get(ROUTE_CONFIG_RUN_COST_CAP_MICROS)
            .map(String::as_str)
    }

    // FLEET-37: the larger of $1 and twice the agent's largest call, output
    // tokens only.
    #[test]
    fn default_cap_is_larger_of_floor_and_twice_reservation() {
        let prices: Option<&dyn ModelPrices> = Some(&Catalog);
        // 64,000 tokens at $15 per million is $0.96, so the cap is $1.92.
        let mut sonnet = agent("anthropic/claude-sonnet-5-5", Some("64000"));
        stamp_agent_cap(&mut sonnet, prices);
        assert_eq!(cap_of(&sonnet), Some("1920000"));
        // 4,000 tokens at $15 per million is $0.06, so the floor holds.
        let mut small = agent("anthropic/claude-sonnet-5-5", Some("4000"));
        stamp_agent_cap(&mut small, prices);
        assert_eq!(cap_of(&small), Some("1000000"));
        // No registered limit: the catalog's, 64,000 at $5 is $0.32, so $1.
        let mut haiku = agent("anthropic/claude-haiku-5-5", None);
        stamp_agent_cap(&mut haiku, prices);
        assert_eq!(cap_of(&haiku), Some("1000000"));
        // An unlisted model takes its provider's ceiling.
        let mut next = agent("anthropic/claude-next", Some("64000"));
        stamp_agent_cap(&mut next, prices);
        assert_eq!(cap_of(&next), Some("1920000"));
        // An unknown provider adds nothing and is named as unpriced.
        let mut grok = agent("xai/grok-next", Some("64000"));
        stamp_agent_cap(&mut grok, prices);
        assert_eq!(cap_of(&grok), None);
        assert_eq!(
            grok.get(ROUTE_CONFIG_UNPRICED_MODELS).map(String::as_str),
            Some("xai/grok-next")
        );
        assert_eq!(route_run_cap(Some(&grok)), DEFAULT_RUN_COST_CAP_MICROS);
        assert_eq!(route_run_cap(Some(&sonnet)), 1_920_000);
        assert_eq!(route_run_cap(None), DEFAULT_RUN_COST_CAP_MICROS);
    }

    // A worker can't set its own cap: the runtime's value replaces it, and a
    // runtime without prices drops it.
    #[test]
    fn a_registered_cap_is_replaced() {
        let mut forged = agent("anthropic/claude-sonnet-5-5", Some("4000"));
        forged.insert(
            ROUTE_CONFIG_RUN_COST_CAP_MICROS.to_string(),
            "999999999".to_string(),
        );
        forged.insert(ROUTE_CONFIG_UNPRICED_MODELS.to_string(), "x".to_string());
        let mut unpriced = forged.clone();
        stamp_agent_cap(&mut forged, Some(&Catalog));
        assert_eq!(cap_of(&forged), Some("1000000"));
        assert!(!forged.contains_key(ROUTE_CONFIG_UNPRICED_MODELS));
        stamp_agent_cap(&mut unpriced, None);
        assert_eq!(cap_of(&unpriced), None);
        assert!(!unpriced.contains_key(ROUTE_CONFIG_UNPRICED_MODELS));
    }

    // FLEET-29: a call whose outcome is unknown, or that was cancelled, is
    // booked at its reservation; one that failed for certain books what it
    // reported, and nothing if it reported nothing.
    #[test]
    fn unknown_failure_books_reservation() {
        let live = AuthorityMode::Live;
        let mut entry = capped(DOLLAR);
        apply(&mut entry, &reserve("lost", 300_000), live).unwrap();
        apply(&mut entry, &reserve("refused", 300_000), live).unwrap();
        apply(
            &mut entry,
            &settle("lost", Settlement::UnknownOutcome, None),
            live,
        )
        .unwrap();
        apply(
            &mut entry,
            &settle("refused", Settlement::KnownFailure, None),
            live,
        )
        .unwrap();
        assert_eq!(entry.spend_booked_micros, 300_000);
        assert!(entry.spend_open.is_empty());
    }

    #[test]
    fn provider_error_books_reported_usage() {
        let live = AuthorityMode::Live;
        let mut entry = capped(DOLLAR);
        apply(&mut entry, &reserve("billed", 300_000), live).unwrap();
        apply(
            &mut entry,
            &settle("billed", Settlement::KnownFailure, Some(1_234)),
            live,
        )
        .unwrap();
        assert_eq!(entry.spend_booked_micros, 1_234);
    }

    // FLEET-38: whatever order calls begin, finish, fail, get lost and lose
    // their lease in, what a run has booked plus what it holds never passes
    // its cap, as long as no call reports more than it reserved. A call that
    // does, such as one whose image input outran its byte bound, is what the
    // supervisor's cap check catches.
    #[test]
    fn spend_never_passes_the_cap_by_a_decision() {
        // A small deterministic generator: no new dependency for one test.
        let mut seed: u64 = 0x2545_f491_4f6c_dd1d;
        let mut next = move |bound: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % bound
        };
        let live = AuthorityMode::Live;
        for _ in 0..500 {
            let mut entry = capped(DOLLAR);
            let mut open: Vec<(String, i64)> = Vec::new();
            for step in 0..60 {
                match next(5) {
                    0 | 1 => {
                        let id = format!("call-{step}");
                        let micros = 1 + next(400_000) as i64;
                        if apply(&mut entry, &reserve(&id, micros), live).is_ok() {
                            open.push((id, micros));
                        }
                    }
                    2 | 3 if !open.is_empty() => {
                        let (id, micros) = open.remove(next(open.len() as u64) as usize);
                        // Reported usage never exceeds the reservation: the
                        // SDK sends the reserved output limit to the provider.
                        let (settlement, usage) = match next(3) {
                            0 => (Settlement::Completed, Some(next(micros as u64 + 1) as i64)),
                            1 => (
                                Settlement::KnownFailure,
                                Some(next(micros as u64 + 1) as i64),
                            ),
                            _ => (Settlement::UnknownOutcome, None),
                        };
                        apply(&mut entry, &settle(&id, settlement, usage), live).unwrap();
                    }
                    _ => {
                        book_open(&mut entry);
                        open.clear();
                    }
                }
                assert!(
                    spent_micros(&entry) <= DOLLAR,
                    "booked {} and held {} past a {} cap",
                    entry.spend_booked_micros,
                    spent_micros(&entry) - entry.spend_booked_micros,
                    DOLLAR
                );
            }
        }
    }

    // FLEET-29: a call nobody reports on is booked at its reservation when
    // its lease or its run ends, and a ledger at its cap is reached.
    #[test]
    fn lease_end_books_open_reservations() {
        let mut entry = capped(DOLLAR);
        entry.spend_booked_micros = 100_000;
        apply(&mut entry, &reserve("lost", 900_000), AuthorityMode::Live).unwrap();
        assert!(
            !cap_reached(&entry),
            "a reservation alone doesn't reach the cap"
        );
        assert!(book_open(&mut entry));
        assert!(entry.spend_open.is_empty());
        assert_eq!(entry.spend_booked_micros, DOLLAR);
        assert!(cap_reached(&entry));
        assert!(!book_open(&mut entry), "nothing left to book");
        assert!(
            !cap_reached(&RunLeaseEntry::default()),
            "no cap, never reached"
        );
    }

    #[test]
    fn prices_are_integer_micro_dollars() {
        let prices = TokenPrices {
            input: 3 * DOLLAR,
            output: 15 * DOLLAR,
            cache_read: Some(300_000),
            cache_write: Some(3_750_000),
        };
        // FLEET-37's example: 64,000 output tokens at $15 per million.
        assert_eq!(prices.reservation_micros(0, 64_000), 960_000);
        // Input bytes are priced at the cache-write rate when it is dearer.
        assert_eq!(prices.reservation_micros(1_000, 0), 3_750);
        let usage = TokenUsage {
            input: 1_500,
            output: 200,
            cache_read: 1_000,
            cache_write: 0,
        };
        // 500 at $3/M, 1,000 at $0.30/M, 200 at $15/M.
        assert_eq!(prices.cost_micros(usage), 1_500 + 300 + 3_000);
        // One cached token at $0.30 per million is 0.3 micro-dollars, which
        // rounds up to 1.
        let tiny = TokenUsage {
            input: 1,
            cache_read: 1,
            ..Default::default()
        };
        assert_eq!(prices.cost_micros(tiny), 1);
    }

    #[test]
    fn reservation_stamp_round_trips() {
        let stamp = ReservationStamp {
            micros: 960_123,
            max_output_tokens: 64_000,
            prices: TokenPrices {
                input: 3 * DOLLAR,
                output: 15 * DOLLAR,
                cache_read: None,
                cache_write: Some(3_750_000),
            },
        };
        assert_eq!(decode_reservation(&encode_reservation(&stamp)), Some(stamp));
        assert_eq!(decode_reservation("1,2,3"), None);
        assert_eq!(decode_reservation("-1,2,3,4,,"), None);
    }
}
