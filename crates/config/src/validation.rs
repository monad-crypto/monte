use crate::{
    ActorConfig, CrystalVenueConfig, FeedConfig, FeedSettings, GlobalPositionProjectorConfig,
    HelloTradeVenueConfig, KuruVenueConfig, LookaheadConfig, PerplVenueConfig, PnlMarkSignalConfig,
    PnlMonitorParams, PostTradeConfig, SamplerConfig, SignalConfig, StrategyConfig, VenueConfig,
};
use algo_mm_core::{InstrumentId, SignalId, StrategyId};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use crate::iteration_validation::{
    GLOBAL_ITERATION_FIELDS, LOCAL_ITERATION_FIELDS, validate_iteration_params,
};

impl SignalConfig {
    pub fn dependencies(&self) -> BTreeSet<SignalId> {
        let mut dependencies = BTreeSet::new();
        for value in self.params.values() {
            collect_signal_references(value, &mut dependencies);
        }
        dependencies
    }
}

#[derive(Clone, Debug)]
pub struct ValidationRegistry {
    signal_types: BTreeSet<String>,
    actor_types: BTreeSet<String>,
    sampler_types: BTreeSet<String>,
}

impl ValidationRegistry {
    pub fn new(
        signal_types: impl IntoIterator<Item = impl Into<String>>,
        actor_types: impl IntoIterator<Item = impl Into<String>>,
        sampler_types: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        Self {
            signal_types: signal_types.into_iter().map(Into::into).collect(),
            actor_types: actor_types.into_iter().map(Into::into).collect(),
            sampler_types: sampler_types.into_iter().map(Into::into).collect(),
        }
    }

    pub fn contains_signal_type(&self, signal_type: &str) -> bool {
        self.signal_types.contains(signal_type)
    }

    pub fn contains_actor_type(&self, actor_type: &str) -> bool {
        self.actor_types.contains(actor_type)
    }

    pub fn contains_sampler_type(&self, sampler_type: &str) -> bool {
        self.sampler_types.contains(sampler_type)
    }
}

impl Default for ValidationRegistry {
    fn default() -> Self {
        Self::new(
            [
                "PriceForSize",
                "PriceForNotional",
                "PriceForRestingQuantity",
                "Midpoint",
                "LinearCombination",
                "Constant",
                "Invalid",
                "Cond",
                "TimeClock",
                "EMA",
                "WeightedEMA",
                "VolumeClockedEMA",
                "BollingerBand",
                "Expression",
                "Accumulator",
                "Hold",
                "PreviousPacket",
                "BookField",
                "BlockchainAttr",
                "TradeAttrImpulse",
                "TradePacketAccumulatorImpulse",
                "MarketDataCounter",
                "Now",
            ],
            ["Quoter", "Aggressor"],
            [
                "BookSampler",
                "TradeSampler",
                "ClockSampler",
                "EOPSignalSampler",
                "ImpulseSampler",
            ],
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ValidationError {
    pub path: String,
    pub message: String,
}

impl ValidationError {
    pub(crate) fn new(path: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            message: message.into(),
        }
    }
}

impl fmt::Display for ValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.path, self.message)
    }
}

#[derive(Debug)]
pub enum ConfigError {
    Json(serde_json::Error),
    Validation(Vec<ValidationError>),
}

impl ConfigError {
    pub fn validation_errors(&self) -> &[ValidationError] {
        match self {
            Self::Validation(errors) => errors,
            Self::Json(_) => &[],
        }
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Json(error) => error.fmt(f),
            Self::Validation(errors) => {
                write!(f, "config validation failed")?;
                for error in errors {
                    write!(f, "\n- {error}")?;
                }
                Ok(())
            }
        }
    }
}

impl std::error::Error for ConfigError {}

impl From<serde_json::Error> for ConfigError {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error)
    }
}

#[derive(Default)]
pub(crate) struct SignalGraph {
    pub(crate) signal_ids: BTreeSet<SignalId>,
    pub(crate) dependencies: BTreeMap<SignalId, BTreeSet<SignalId>>,
}

pub(crate) fn validate_signals(
    signals: &[SignalConfig],
    registry: &ValidationRegistry,
    errors: &mut Vec<ValidationError>,
) -> SignalGraph {
    let mut graph = SignalGraph::default();

    for (index, signal) in signals.iter().enumerate() {
        let path = format!("signals[{index}]");
        let Some(id) = &signal.id else {
            errors.push(ValidationError::new(path, "missing signal id"));
            continue;
        };

        if !is_valid_signal_id(id.as_str()) {
            errors.push(ValidationError::new(
                format!("{path}.id"),
                "signal id must have the form SignalName:identifier",
            ));
        }

        if !graph.signal_ids.insert(id.clone()) {
            errors.push(ValidationError::new(
                format!("{path}.id"),
                format!("duplicate signal id {id}"),
            ));
        }

        let Some(signal_type) = &signal.signal_type else {
            errors.push(ValidationError::new(
                format!("{path}.type"),
                "missing signal type",
            ));
            continue;
        };

        if !registry.contains_signal_type(signal_type) {
            errors.push(ValidationError::new(
                format!("{path}.type"),
                format!("unknown signal type {signal_type}"),
            ));
        }

        if let Some((family, _)) = id.as_str().split_once(':')
            && family != signal_type
        {
            errors.push(ValidationError::new(
                format!("{path}.id"),
                format!("signal id family {family} does not match type {signal_type}"),
            ));
        }
    }

    for (index, signal) in signals.iter().enumerate() {
        let Some(id) = &signal.id else {
            continue;
        };
        let dependencies = signal.dependencies();

        for dependency in &dependencies {
            if !graph.signal_ids.contains(dependency) {
                errors.push(ValidationError::new(
                    format!("signals[{index}]"),
                    format!("unknown signal dependency {dependency}"),
                ));
            }
        }

        graph.dependencies.insert(id.clone(), dependencies);
    }

    if let Some(cycle) = find_signal_cycle(&graph.dependencies) {
        let cycle = cycle
            .into_iter()
            .map(|id| id.to_string())
            .collect::<Vec<_>>()
            .join(" -> ");
        errors.push(ValidationError::new(
            "signals",
            format!("signal dependency cycle detected: {cycle}"),
        ));
    }

    graph
}

pub(crate) fn validate_output_signals(
    output_signals: &[SignalId],
    signal_ids: &BTreeSet<SignalId>,
    errors: &mut Vec<ValidationError>,
) {
    let mut seen = BTreeSet::new();
    for (index, signal_id) in output_signals.iter().enumerate() {
        if !signal_ids.contains(signal_id) {
            errors.push(ValidationError::new(
                format!("output_signals[{index}]"),
                format!("unknown output signal {signal_id}"),
            ));
        }
        if !seen.insert(signal_id.clone()) {
            errors.push(ValidationError::new(
                format!("output_signals[{index}]"),
                format!("duplicate output signal {signal_id}"),
            ));
        }
    }
}

pub(crate) fn validate_lookaheads(
    lookaheads: &[LookaheadConfig],
    signal_ids: &BTreeSet<SignalId>,
    errors: &mut Vec<ValidationError>,
) {
    let mut lookahead_ids = BTreeSet::new();
    for (index, lookahead) in lookaheads.iter().enumerate() {
        let path = format!("lookaheads[{index}]");
        match &lookahead.id {
            Some(id) if lookahead_ids.insert(id.clone()) => {}
            Some(id) => errors.push(ValidationError::new(
                format!("{path}.id"),
                format!("duplicate lookahead id {id}"),
            )),
            None => errors.push(ValidationError::new(
                format!("{path}.id"),
                "missing lookahead id",
            )),
        }

        let Some(lookahead_type) = &lookahead.lookahead_type else {
            errors.push(ValidationError::new(
                format!("{path}.type"),
                "missing lookahead type",
            ));
            continue;
        };

        match lookahead_type.as_str() {
            "TimeLookahead" => {
                validate_lookahead_signal_ref(
                    &lookahead.params,
                    &path,
                    "signal",
                    signal_ids,
                    errors,
                );
                validate_positive_param(&lookahead.params, &path, "seconds", errors);
            }
            "TradeCountLookahead" | "BBOPriceChangeLookahead" | "BBOQuantityChangeLookahead" => {
                validate_lookahead_signal_ref(
                    &lookahead.params,
                    &path,
                    "signal",
                    signal_ids,
                    errors,
                );
                validate_string_param(&lookahead.params, &path, "instrument", errors);
                validate_positive_integer_param(&lookahead.params, &path, "length", errors);
            }
            "VolumeLookahead" => {
                validate_lookahead_signal_ref(
                    &lookahead.params,
                    &path,
                    "signal",
                    signal_ids,
                    errors,
                );
                validate_string_param(&lookahead.params, &path, "instrument", errors);
                validate_positive_param(&lookahead.params, &path, "volume", errors);
            }
            "SignalLookahead" => {
                for field in ["observation_signal", "clock_signal", "threshold_signal"] {
                    validate_lookahead_signal_ref(
                        &lookahead.params,
                        &path,
                        field,
                        signal_ids,
                        errors,
                    );
                }
            }
            other => errors.push(ValidationError::new(
                format!("{path}.type"),
                format!("unknown lookahead type {other}"),
            )),
        }
    }
}

pub(crate) fn validate_actors(
    actors: &[ActorConfig],
    signal_ids: &BTreeSet<SignalId>,
    global_projectors: &BTreeMap<String, usize>,
    registry: &ValidationRegistry,
    errors: &mut Vec<ValidationError>,
) {
    let mut actor_ids = BTreeSet::new();

    for (index, actor) in actors.iter().enumerate() {
        let path = format!("actors[{index}]");
        let owner = actor
            .id
            .as_ref()
            .map(ToString::to_string)
            .unwrap_or_else(|| path.clone());

        let Some(actor_id) = &actor.id else {
            errors.push(ValidationError::new(
                format!("{path}.id"),
                "missing actor id",
            ));
            continue;
        };

        if !actor_ids.insert(actor_id.clone()) {
            errors.push(ValidationError::new(
                format!("{path}.id"),
                format!("duplicate actor id {actor_id}"),
            ));
        }

        let Some(actor_type) = &actor.actor_type else {
            errors.push(ValidationError::new(
                format!("{path}.type"),
                "missing actor type",
            ));
            continue;
        };

        if !registry.contains_actor_type(actor_type) {
            errors.push(ValidationError::new(
                format!("{path}.type"),
                format!("unknown actor type {actor_type}"),
            ));
        }

        match &actor.valuation {
            Some(valuation) if !signal_ids.contains(valuation) => {
                errors.push(ValidationError::new(
                    format!("{path}.valuation"),
                    format!("unknown valuation signal {valuation}"),
                ));
            }
            None => errors.push(ValidationError::new(
                format!("{path}.valuation"),
                "missing valuation signal",
            )),
            _ => {}
        }

        if actor.instrument.is_none() {
            errors.push(ValidationError::new(
                format!("{path}.instrument"),
                "missing instrument",
            ));
        }

        // Iterations divide by the quantity, so it must be positive.
        validate_positive_param(&actor.params, &owner, "quantity", errors);
        for field in ["baseline_edge_bps", "prop_skew_entry", "prop_skew_exit"] {
            validate_non_negative_param(&actor.params, &owner, field, errors);
        }
        let is_quoter = actor_type == "Quoter";
        validate_iteration_params(
            &actor.params,
            &owner,
            is_quoter,
            LOCAL_ITERATION_FIELDS,
            errors,
        );
        validate_actor_global_position_params(
            &actor.params,
            &owner,
            is_quoter,
            global_projectors,
            errors,
        );

        if actor_type == "Quoter" {
            validate_non_negative_param(&actor.params, &owner, "prop_maintain", errors);
            validate_optional_non_negative_param(&actor.params, &owner, "prop_improve", errors);
            validate_quoter_price_change_mode(&actor.params, &owner, errors);
            validate_optional_bool_param(&actor.params, &owner, "post_only", errors);
            validate_quoter_levels(&actor.params, &owner, errors);
        }
    }
}

pub(crate) fn validate_global_position_projectors(
    projectors: &[GlobalPositionProjectorConfig],
    errors: &mut Vec<ValidationError>,
) -> BTreeMap<String, usize> {
    let mut projector_ids = BTreeMap::new();

    for (index, projector) in projectors.iter().enumerate() {
        let path = format!("global_position_projectors[{index}]");
        let Some(id) = &projector.id else {
            errors.push(ValidationError::new(
                format!("{path}.id"),
                "missing projector id",
            ));
            continue;
        };

        if !is_valid_component_id(id) {
            errors.push(ValidationError::new(
                format!("{path}.id"),
                "projector id must have the form ProjectorName:identifier",
            ));
        }

        if projector_ids.insert(id.clone(), 0).is_some() {
            errors.push(ValidationError::new(
                format!("{path}.id"),
                format!("duplicate projector id {id}"),
            ));
        }

        let Some(projector_type) = &projector.projector_type else {
            errors.push(ValidationError::new(
                format!("{path}.type"),
                "missing projector type",
            ));
            continue;
        };

        if let Some((family, _)) = id.split_once(':')
            && family != projector_type
        {
            errors.push(ValidationError::new(
                format!("{path}.id"),
                format!("projector id family {family} does not match type {projector_type}"),
            ));
        }

        match projector_type.as_str() {
            "LinearProjector" => {
                if let Some(len) = validate_linear_projector(&projector.params, &path, errors) {
                    projector_ids.insert(id.clone(), len);
                }
            }
            other => errors.push(ValidationError::new(
                format!("{path}.type"),
                format!("unknown global position projector type {other}"),
            )),
        }
    }

    projector_ids
}

pub(crate) fn validate_pnl_monitor_params(
    params: &PnlMonitorParams,
    errors: &mut Vec<ValidationError>,
) {
    let reduce = validate_non_negative_option(
        params.drawdown_reduce,
        "pnl_monitor_params.drawdown_reduce",
        errors,
    );
    let shutdown = validate_non_negative_option(
        params.drawdown_shutdown,
        "pnl_monitor_params.drawdown_shutdown",
        errors,
    );
    validate_optional_non_negative_number(
        params.pnl_mark_resume_delay_seconds,
        "pnl_monitor_params.pnl_mark_resume_delay_seconds",
        errors,
    );

    if let (Some(reduce), Some(shutdown)) = (reduce, shutdown)
        && reduce > shutdown
    {
        errors.push(ValidationError::new(
            "pnl_monitor_params",
            "drawdown_reduce must be less than or equal to drawdown_shutdown",
        ));
    }
}

fn validate_linear_projector(
    params: &Map<String, Value>,
    owner: &str,
    errors: &mut Vec<ValidationError>,
) -> Option<usize> {
    let instruments = validate_instrument_array_param(params, owner, "instruments", errors)?;
    let weights = validate_number_array_param(params, owner, "weights", errors)?;

    if instruments.is_empty() {
        errors.push(ValidationError::new(
            format!("{owner}.instruments"),
            "must be non-empty",
        ));
        return None;
    }
    if instruments.len() != weights.len() {
        errors.push(ValidationError::new(
            owner,
            "instruments and weights must have the same length",
        ));
        return None;
    }
    for (index, weight) in weights.iter().enumerate() {
        if *weight == 0.0 {
            errors.push(ValidationError::new(
                format!("{owner}.weights[{index}]"),
                "must be non-zero",
            ));
        }
    }

    Some(instruments.len())
}

fn validate_actor_global_position_params(
    params: &Map<String, Value>,
    owner: &str,
    is_quoter: bool,
    global_projectors: &BTreeMap<String, usize>,
    errors: &mut Vec<ValidationError>,
) {
    let global_fields = [
        "global_iterations_widen",
        "global_iterations_max",
        "global_iterations_max_with_inflights",
        "prop_skew_global_entry_widen",
        "max_global_position",
        "prop_skew_global_entry",
        "prop_skew_global_exit",
        "global_position_projector_output_index",
    ];
    let projector = match params.get("global_position_projector") {
        Some(Value::String(projector)) => Some(projector.as_str()),
        Some(_) => {
            errors.push(ValidationError::new(
                format!("{owner}.global_position_projector"),
                "must be a string",
            ));
            None
        }
        None => None,
    };

    let any_global_field = global_fields
        .iter()
        .any(|field| params.contains_key(*field));
    let Some(projector) = projector else {
        if any_global_field {
            errors.push(ValidationError::new(
                owner,
                "global position params require global_position_projector",
            ));
        }
        return;
    };

    let projector_len = match global_projectors.get(projector) {
        Some(projector_len) => Some(*projector_len),
        None => {
            errors.push(ValidationError::new(
                format!("{owner}.global_position_projector"),
                format!("unknown global position projector {projector}"),
            ));
            None
        }
    };

    validate_iteration_params(params, owner, is_quoter, GLOBAL_ITERATION_FIELDS, errors);
    validate_non_negative_param(params, owner, "prop_skew_global_entry", errors);
    validate_non_negative_param(params, owner, "prop_skew_global_exit", errors);
    if let Some(output_index) = validate_non_negative_integer_param(
        params,
        owner,
        "global_position_projector_output_index",
        errors,
    ) && let Some(projector_len) = projector_len
        && output_index as usize >= projector_len
    {
        errors.push(ValidationError::new(
            format!("{owner}.global_position_projector_output_index"),
            format!("must be less than projector output length {projector_len}"),
        ));
    }
}

pub(crate) fn validate_optional_non_negative_number(
    value: Option<f64>,
    path: &str,
    errors: &mut Vec<ValidationError>,
) -> Option<f64> {
    let value = value?;
    if !value.is_finite() {
        errors.push(ValidationError::new(path, "must be finite"));
        return None;
    }
    if value < 0.0 {
        errors.push(ValidationError::new(path, "must be non-negative"));
        return None;
    }
    Some(value)
}

pub(crate) fn validate_samplers(
    samplers: &[SamplerConfig],
    registry: &ValidationRegistry,
    signal_ids: &BTreeSet<SignalId>,
    errors: &mut Vec<ValidationError>,
) {
    let mut sampler_ids = BTreeSet::new();
    for (index, sampler) in samplers.iter().enumerate() {
        let path = format!("samplers[{index}]");
        if let Some(id) = &sampler.id
            && !sampler_ids.insert(id.clone())
        {
            errors.push(ValidationError::new(
                format!("{path}.id"),
                format!("duplicate sampler id {id}"),
            ));
        }

        let Some(sampler_type) = &sampler.sampler_type else {
            errors.push(ValidationError::new(
                format!("{path}.type"),
                "missing sampler type",
            ));
            continue;
        };

        if !registry.contains_sampler_type(sampler_type) {
            errors.push(ValidationError::new(
                format!("{path}.type"),
                format!("unknown sampler type {sampler_type}"),
            ));
        }

        match sampler_type.as_str() {
            "BookSampler" => {
                validate_string_param(&sampler.params, &path, "instrument", errors);
                if sampler.params.contains_key("bbo_only") {
                    errors.push(ValidationError::new(
                        format!("{path}.bbo_only"),
                        "use bbo_price_only or bbo_quantity_only",
                    ));
                }
                if let Some(value) = sampler.params.get("bbo_price_only") {
                    validate_bool_value(value, &path, "bbo_price_only", errors);
                }
                if let Some(value) = sampler.params.get("bbo_quantity_only") {
                    validate_bool_value(value, &path, "bbo_quantity_only", errors);
                }
                if let Some(value) = sampler.params.get("intra_packet") {
                    validate_bool_value(value, &path, "intra_packet", errors);
                }
            }
            "TradeSampler" => {
                validate_string_param(&sampler.params, &path, "instrument", errors);
                if sampler.params.contains_key("end_of_packet") {
                    errors.push(ValidationError::new(
                        format!("{path}.end_of_packet"),
                        "use intra_packet",
                    ));
                }
                if sampler.params.contains_key("min_quantity") {
                    validate_non_negative_param(&sampler.params, &path, "min_quantity", errors);
                }
                if let Some(value) = sampler.params.get("intra_packet") {
                    validate_bool_value(value, &path, "intra_packet", errors);
                }
            }
            "ClockSampler" => {
                validate_positive_param(&sampler.params, &path, "interval_ms", errors);
            }
            "EOPSignalSampler" => {
                validate_sampler_signal_ref(
                    &sampler.params,
                    &path,
                    "input_signal",
                    signal_ids,
                    errors,
                );
                validate_sampler_signal_ref(
                    &sampler.params,
                    &path,
                    "threshold",
                    signal_ids,
                    errors,
                );
                match sampler.params.get("mode").and_then(Value::as_str) {
                    Some("absolute" | "relative") => {}
                    Some(other) => errors.push(ValidationError::new(
                        format!("{path}.mode"),
                        format!("must be absolute or relative, got {other}"),
                    )),
                    None if sampler.params.contains_key("mode") => errors.push(
                        ValidationError::new(format!("{path}.mode"), "must be a string"),
                    ),
                    None => errors.push(ValidationError::new(
                        format!("{path}.mode"),
                        "missing string field",
                    )),
                }
            }
            "ImpulseSampler" => {
                validate_sampler_signal_ref(
                    &sampler.params,
                    &path,
                    "input_signal",
                    signal_ids,
                    errors,
                );
            }
            _ => {}
        }
    }
}

fn validate_sampler_signal_ref(
    params: &Map<String, Value>,
    owner: &str,
    field: &str,
    signal_ids: &BTreeSet<SignalId>,
    errors: &mut Vec<ValidationError>,
) {
    let path = format!("{owner}.{field}");
    match params.get(field) {
        Some(Value::String(value)) => {
            let id = SignalId::from(value.as_str());
            if !signal_ids.contains(&id) {
                errors.push(ValidationError::new(
                    path,
                    format!("unknown signal {value}"),
                ));
            }
        }
        Some(_) => errors.push(ValidationError::new(path, "must be a string")),
        None => errors.push(ValidationError::new(path, "missing string field")),
    }
}

fn validate_lookahead_signal_ref(
    params: &Map<String, Value>,
    owner: &str,
    field: &str,
    signal_ids: &BTreeSet<SignalId>,
    errors: &mut Vec<ValidationError>,
) {
    let path = format!("{owner}.{field}");
    match params.get(field) {
        Some(Value::String(value)) => {
            let id = SignalId::from(value.as_str());
            if !signal_ids.contains(&id) {
                errors.push(ValidationError::new(
                    path,
                    format!("unknown signal {value}"),
                ));
            }
        }
        Some(_) => errors.push(ValidationError::new(path, "must be a string")),
        None => errors.push(ValidationError::new(path, "missing string field")),
    }
}

pub(crate) fn validate_feeds(feeds: &[FeedConfig], errors: &mut Vec<ValidationError>) {
    for (index, feed) in feeds.iter().enumerate() {
        validate_string_param(
            &feed.params,
            &format!("feeds[{index}]"),
            "instrument",
            errors,
        );
    }
}

/// A feed setting names an instrument the strategy has a feed for, and asks
/// for a depth that can be kept.
pub(crate) fn validate_feed_settings(
    feed_settings: &BTreeMap<InstrumentId, FeedSettings>,
    feeds: &[FeedConfig],
    errors: &mut Vec<ValidationError>,
) {
    let subscribed: BTreeSet<&str> = feeds
        .iter()
        .filter_map(|feed| feed.params.get("instrument").and_then(Value::as_str))
        .collect();
    for (instrument, settings) in feed_settings {
        let owner = format!("feed_settings.{instrument}");
        if !subscribed.contains(instrument.as_str()) {
            errors.push(ValidationError::new(
                owner.clone(),
                "names an instrument with no feed",
            ));
        }
        if let Some(bps) = settings.max_book_depth_bps
            && !(bps.is_finite() && bps >= 0.0)
        {
            errors.push(ValidationError::new(
                format!("{owner}.max_book_depth_bps"),
                "must be a non-negative number of basis points, or 0 to keep every level",
            ));
        }
    }
}

pub(crate) fn validate_strategy_id(
    strategy_id: Option<&StrategyId>,
    errors: &mut Vec<ValidationError>,
) {
    let Some(strategy_id) = strategy_id else {
        errors.push(ValidationError::new("strategy_id", "missing strategy id"));
        return;
    };

    if !is_valid_component_id(strategy_id.as_str()) {
        errors.push(ValidationError::new(
            "strategy_id",
            "strategy id must have the form StrategyName:identifier",
        ));
    }
}

pub(crate) fn validate_venue(venue: &VenueConfig, errors: &mut Vec<ValidationError>) {
    validate_optional_non_negative_number(
        venue.target_base_quantity(),
        "venue.target_base_quantity",
        errors,
    );
    match venue {
        VenueConfig::Kuru(config) => validate_kuru_venue(config, errors),
        VenueConfig::Kuru2(config) => validate_kuru2_venue(config, errors),
        VenueConfig::Crystal(config) => validate_crystal_venue(config, errors),
        VenueConfig::HelloTrade(config) => validate_hellotrade_venue(config, errors),
        VenueConfig::Perpl(config) => validate_perpl_venue(config, errors),
    }
}

/// The venue's instrument, which must be one of its own: `VENUE.SYMBOL`.
fn validate_venue_instrument(
    instrument: Option<&InstrumentId>,
    prefix: &str,
    venue: &str,
    errors: &mut Vec<ValidationError>,
) {
    match instrument {
        None => errors.push(ValidationError::new(
            "venue.instrument",
            "missing instrument",
        )),
        Some(instrument) if !instrument.as_str().starts_with(prefix) => {
            errors.push(ValidationError::new(
                "venue.instrument",
                format!("{venue} instruments start with {prefix}"),
            ))
        }
        Some(_) => {}
    }
}

/// Optional limits such as timeouts and gas caps: unset takes the default,
/// but zero is a mistake, not "none".
fn validate_nonzero_options(values: &[(Option<u64>, &str)], errors: &mut Vec<ValidationError>) {
    for (value, path) in values {
        if *value == Some(0) {
            errors.push(ValidationError::new(*path, "must be positive"));
        }
    }
}

/// The per-order caps every live venue enforces; unset leaves one unchecked.
fn validate_order_caps(
    max_order_quantity: Option<f64>,
    max_order_quote_notional: Option<f64>,
    errors: &mut Vec<ValidationError>,
) {
    for (value, path) in [
        (max_order_quantity, "venue.max_order_quantity"),
        (max_order_quote_notional, "venue.max_order_quote_notional"),
    ] {
        if value.is_some() {
            validate_positive_option(value, path, errors);
        }
    }
}

fn validate_hellotrade_venue(venue: &HelloTradeVenueConfig, errors: &mut Vec<ValidationError>) {
    validate_venue_instrument(
        venue.instrument.as_ref(),
        "HELLOTRADE.",
        "HelloTrade",
        errors,
    );
    validate_positive_option(venue.tick_size, "venue.tick_size", errors);
    validate_required_string_option(venue.native_id.as_deref(), "venue.native_id", errors);
    // HelloTrade takes whole leverage; its cap is checked at startup.
    if let Some(leverage) = validate_positive_option(venue.leverage, "venue.leverage", errors)
        && (leverage.fract() != 0.0 || leverage > f64::from(u32::MAX / 100))
    {
        errors.push(ValidationError::new(
            "venue.leverage",
            "must be a whole number, e.g. 5",
        ));
    }
    for (value, path) in [
        (venue.maker_fee_rate, "venue.maker_fee_rate"),
        (venue.taker_fee_rate, "venue.taker_fee_rate"),
    ] {
        // A rate in bps instead of a fraction would charge 10,000 times over.
        if value.is_some_and(|rate| !rate.is_finite() || rate.abs() >= 0.01) {
            errors.push(ValidationError::new(
                path,
                "must be a fraction of notional below 0.01 (0.0002 is 2 bps)",
            ));
        }
    }
    validate_nonzero_options(
        &[(venue.shutdown_grace_secs, "venue.shutdown_grace_secs")],
        errors,
    );
    validate_order_caps(
        venue.max_order_quantity,
        venue.max_order_quote_notional,
        errors,
    );
}

fn validate_crystal_venue(venue: &CrystalVenueConfig, errors: &mut Vec<ValidationError>) {
    validate_venue_instrument(venue.instrument.as_ref(), "CRYSTAL.", "Crystal", errors);
    validate_positive_option(venue.tick_size, "venue.tick_size", errors);
    validate_required_string_option(
        venue.market_address.as_deref(),
        "venue.market_address",
        errors,
    );
    if let Some(router) = venue.router_address.as_deref() {
        validate_required_string_option(Some(router), "venue.router_address", errors);
    }
    if venue.deposited_balances.is_none() {
        errors.push(ValidationError::new(
            "venue.deposited_balances",
            "required: true settles from Crystal deposits, false from the wallet",
        ));
    }
    validate_nonzero_options(
        &[
            (venue.pending_timeout_secs, "venue.pending_timeout_secs"),
            (venue.shutdown_grace_secs, "venue.shutdown_grace_secs"),
        ],
        errors,
    );
    validate_order_caps(
        venue.max_order_quantity,
        venue.max_order_quote_notional,
        errors,
    );
}

fn validate_perpl_venue(venue: &PerplVenueConfig, errors: &mut Vec<ValidationError>) {
    validate_venue_instrument(venue.instrument.as_ref(), "PERPL.", "Perpl", errors);
    validate_positive_option(venue.tick_size, "venue.tick_size", errors);
    // The exchange takes leverage in hundredths, and its own cap is checked
    // per order.
    if let Some(leverage) = validate_positive_option(venue.leverage, "venue.leverage", errors)
        && ((leverage * 100.0).round() - leverage * 100.0).abs() > 1e-6
    {
        errors.push(ValidationError::new(
            "venue.leverage",
            "must be a whole number of hundredths, e.g. 5 or 2.5",
        ));
    }
    if let Some(exchange) = venue.exchange_address.as_deref() {
        validate_required_string_option(Some(exchange), "venue.exchange_address", errors);
    }
    validate_nonzero_options(
        &[
            (venue.pending_timeout_secs, "venue.pending_timeout_secs"),
            (venue.shutdown_grace_secs, "venue.shutdown_grace_secs"),
        ],
        errors,
    );
    validate_order_caps(
        venue.max_order_quantity,
        venue.max_order_quote_notional,
        errors,
    );
}

fn validate_kuru_venue(venue: &KuruVenueConfig, errors: &mut Vec<ValidationError>) {
    if venue.instrument.is_none() {
        errors.push(ValidationError::new(
            "venue.instrument",
            "missing instrument",
        ));
    }
    validate_positive_option(venue.tick_size, "venue.tick_size", errors);
    validate_required_string_option(
        venue.market_address.as_deref(),
        "venue.market_address",
        errors,
    );
    validate_required_string_option(venue.symbol.as_deref(), "venue.symbol", errors);
    validate_kuru_order_params(venue, errors);
    if venue.target_base_quantity.is_some() {
        errors.push(ValidationError::new(
            "venue.target_base_quantity",
            "Kuru is retired and starts flat; target_base_quantity is for KURU2 and Crystal",
        ));
    }
}

const KURU2_PARAMS: [&str; 4] = [
    "account_id",
    "max_order_quantity",
    "max_order_quote_notional",
    "order_entry",
];

/// KURU2 takes Kuru's fields, but its own instruments, an AccountCore
/// `account_id` (a `uint40`), and `order_entry`; `symbol` is not needed.
/// `order_entry` is `relay` (the default: signed intents sent by Kuru Relay)
/// or `direct` (the signer's own transactions). Relay needs `account_id`,
/// since a Relay trading key owns no account.
fn validate_kuru2_venue(venue: &KuruVenueConfig, errors: &mut Vec<ValidationError>) {
    validate_venue_instrument(venue.instrument.as_ref(), "KURU2.", "Kuru2", errors);
    validate_positive_option(venue.tick_size, "venue.tick_size", errors);
    validate_required_string_option(
        venue.market_address.as_deref(),
        "venue.market_address",
        errors,
    );
    // A misspelt safety limit must fail loudly, not fall back to no limit.
    for key in venue.params.keys() {
        if !KURU2_PARAMS.contains(&key.as_str()) {
            errors.push(ValidationError::new(
                format!("venue.{key}"),
                format!(
                    "unknown Kuru2 field; expected one of {}",
                    KURU2_PARAMS.join(", ")
                ),
            ));
        }
    }
    if let Some(account_id) = venue.params.get("account_id")
        && !account_id
            .as_u64()
            .is_some_and(|id| id > 0 && id < (1 << 40))
    {
        errors.push(ValidationError::new(
            "venue.account_id",
            "must be a positive integer below 2^40",
        ));
    }
    match venue.params.get("order_entry").map(Value::as_str) {
        None | Some(Some("relay")) => {
            if !venue.params.contains_key("account_id") {
                errors.push(ValidationError::new(
                    "venue.account_id",
                    "is required when venue.order_entry is relay (the default); a Relay \
                     trading key owns no account, so name the owner's, or set \
                     venue.order_entry to direct",
                ));
            }
        }
        Some(Some("direct")) => {}
        _ => errors.push(ValidationError::new(
            "venue.order_entry",
            "must be \"relay\" or \"direct\"",
        )),
    }
    validate_kuru_order_params(venue, errors);
}

fn validate_kuru_order_params(venue: &KuruVenueConfig, errors: &mut Vec<ValidationError>) {
    if venue.params.contains_key("limit_post_only") {
        errors.push(ValidationError::new(
            "venue.limit_post_only",
            "post-only behavior belongs on Quoter.post_only",
        ));
    }
    if venue.params.contains_key("ioc_fill_or_kill") {
        errors.push(ValidationError::new(
            "venue.ioc_fill_or_kill",
            "Kuru IOC orders always allow partial fills",
        ));
    }
    if venue.params.contains_key("ioc_use_margin") {
        errors.push(ValidationError::new(
            "venue.ioc_use_margin",
            "Kuru IOC orders always use spot mode",
        ));
    }
    if venue.params.contains_key("max_order_quantity") {
        validate_positive_param(&venue.params, "venue", "max_order_quantity", errors);
    }
    if venue.params.contains_key("max_order_quote_notional") {
        validate_positive_param(&venue.params, "venue", "max_order_quote_notional", errors);
    }
}

pub(crate) fn validate_post_trade(
    post_trade: Option<&PostTradeConfig>,
    errors: &mut Vec<ValidationError>,
) {
    let Some(post_trade) = post_trade else {
        return;
    };
    validate_required_string_option(
        post_trade.jsonl_path.as_deref(),
        "post_trade.jsonl_path",
        errors,
    );
    validate_optional_string_option(
        post_trade.actions_csv_path.as_deref(),
        "post_trade.actions_csv_path",
        errors,
    );
    validate_optional_string_option(
        post_trade.responses_csv_path.as_deref(),
        "post_trade.responses_csv_path",
        errors,
    );
    if matches!(post_trade.async_queue_capacity, Some(0)) {
        errors.push(ValidationError::new(
            "post_trade.async_queue_capacity",
            "must be positive",
        ));
    }
}

pub(crate) fn validate_output_format(
    output_format: Option<&str>,
    errors: &mut Vec<ValidationError>,
) {
    match output_format {
        Some("hdf5" | "csv") | None => {}
        Some(output_format) => errors.push(ValidationError::new(
            "output_format",
            format!("unknown output format {output_format}"),
        )),
    }
}

pub(crate) fn validate_strategy_venue_compatibility(
    strategy: &StrategyConfig,
    venue: &VenueConfig,
    errors: &mut Vec<ValidationError>,
) {
    validate_modify_support(strategy, venue, errors);
    let Some(venue_instrument) = venue.instrument() else {
        return;
    };
    // KURU2 learns of maker fills, and frees order slots, only from its own
    // market's feed; without it the venue runs out of slots.
    if matches!(venue, VenueConfig::Kuru2(_))
        && !strategy.feeds.iter().any(|feed| {
            feed.params.get("instrument").and_then(Value::as_str) == Some(venue_instrument.as_str())
        })
    {
        errors.push(ValidationError::new(
            "strategy.feeds",
            format!("must include the Kuru2 venue instrument {venue_instrument}"),
        ));
    }
    for (index, actor) in strategy.actors.iter().enumerate() {
        if let Some(actor_instrument) = &actor.instrument
            && actor_instrument != venue_instrument
        {
            errors.push(ValidationError::new(
                format!("strategy.actors[{index}].instrument"),
                format!(
                    "actor instrument {actor_instrument} does not match venue instrument {venue_instrument}"
                ),
            ));
        }
        // Crystal and Perpl refuse resting orders that could take liquidity,
        // so a Quoter left at the default post_only=false would have every
        // order rejected.
        if matches!(venue, VenueConfig::Crystal(_) | VenueConfig::Perpl(_))
            && actor.actor_type.as_deref() == Some("Quoter")
            && actor.params.get("post_only").and_then(Value::as_bool) != Some(true)
        {
            errors.push(ValidationError::new(
                format!("strategy.actors[{index}].post_only"),
                format!(
                    "{} only accepts post-only resting orders; set post_only to true",
                    venue.venue_type()
                ),
            ));
        }
    }
}

/// A Quoter in `modify` mode needs a venue with a native modify. Sent as a
/// cancel and a separate submit, a modify of an order that has just filled
/// still rests the new order, while the strategy sees the filled one as
/// resting; each requote then stacks another order.
fn validate_modify_support(
    strategy: &StrategyConfig,
    venue: &VenueConfig,
    errors: &mut Vec<ValidationError>,
) {
    if venue.supports_native_modify() {
        return;
    }
    for (index, actor) in strategy.actors.iter().enumerate() {
        if actor.actor_type.as_deref() == Some("Quoter")
            && actor
                .params
                .get("price_change_mode")
                .and_then(Value::as_str)
                == Some("modify")
        {
            errors.push(ValidationError::new(
                format!("strategy.actors[{index}].price_change_mode"),
                format!(
                    "{} has no native modify; use cancel_then_submit, cancel_and_submit, or submit_then_cancel",
                    venue.venue_type()
                ),
            ));
        }
    }
}

pub(crate) fn validate_pnl_mark_signal(
    pnl_mark_signal: Option<&PnlMarkSignalConfig>,
    strategy: &StrategyConfig,
    path: impl Into<String>,
    errors: &mut Vec<ValidationError>,
) {
    let Some(pnl_mark_signal) = pnl_mark_signal else {
        return;
    };
    let path = path.into();
    if let PnlMarkSignalConfig::ByInstrument(signals) = pnl_mark_signal
        && signals.is_empty()
    {
        errors.push(ValidationError::new(
            path.clone(),
            "must contain at least one instrument valuation",
        ));
    }
    for (instrument, signal_id) in pnl_mark_signal.signal_ids() {
        if !strategy
            .signals
            .iter()
            .any(|signal| signal.id.as_ref() == Some(signal_id))
        {
            let signal_path = instrument
                .map(|instrument| format!("{path}.{instrument}"))
                .unwrap_or_else(|| path.clone());
            errors.push(ValidationError::new(
                signal_path,
                format!("unknown PnL mark signal {signal_id}"),
            ));
        }
    }
}

pub(crate) fn validate_non_negative_param(
    params: &Map<String, Value>,
    owner: &str,
    field: &str,
    errors: &mut Vec<ValidationError>,
) -> Option<f64> {
    let path = format!("{owner}.{field}");
    let Some(value) = params.get(field) else {
        errors.push(ValidationError::new(path, "missing numeric field"));
        return None;
    };
    validate_non_negative_value(value, &path, errors)
}

pub(crate) fn validate_optional_non_negative_param(
    params: &Map<String, Value>,
    owner: &str,
    field: &str,
    errors: &mut Vec<ValidationError>,
) -> Option<f64> {
    let path = format!("{owner}.{field}");
    let Some(value) = params.get(field) else {
        return None;
    };
    validate_non_negative_value(value, &path, errors)
}

pub(crate) fn validate_positive_param(
    params: &Map<String, Value>,
    owner: &str,
    field: &str,
    errors: &mut Vec<ValidationError>,
) -> Option<f64> {
    let path = format!("{owner}.{field}");
    let Some(value) = params.get(field) else {
        errors.push(ValidationError::new(path, "missing numeric field"));
        return None;
    };
    let value = validate_number_value(value, &path, errors)?;
    if value <= 0.0 {
        errors.push(ValidationError::new(path, "must be positive"));
        return None;
    }
    Some(value)
}

fn validate_positive_integer_param(
    params: &Map<String, Value>,
    owner: &str,
    field: &str,
    errors: &mut Vec<ValidationError>,
) -> Option<u64> {
    let path = format!("{owner}.{field}");
    match params.get(field).and_then(Value::as_u64) {
        Some(value) if value > 0 => Some(value),
        Some(_) => {
            errors.push(ValidationError::new(path, "must be positive"));
            None
        }
        None if params.contains_key(field) => {
            errors.push(ValidationError::new(path, "must be a positive integer"));
            None
        }
        None => {
            errors.push(ValidationError::new(path, "missing integer field"));
            None
        }
    }
}

fn validate_non_negative_integer_param(
    params: &Map<String, Value>,
    owner: &str,
    field: &str,
    errors: &mut Vec<ValidationError>,
) -> Option<u64> {
    let path = format!("{owner}.{field}");
    match params.get(field).and_then(Value::as_u64) {
        Some(value) => Some(value),
        None if params.contains_key(field) => {
            errors.push(ValidationError::new(path, "must be a non-negative integer"));
            None
        }
        None => {
            errors.push(ValidationError::new(path, "missing integer field"));
            None
        }
    }
}

fn validate_non_negative_option(
    value: Option<f64>,
    path: &str,
    errors: &mut Vec<ValidationError>,
) -> Option<f64> {
    let Some(value) = value else {
        errors.push(ValidationError::new(path, "missing numeric field"));
        return None;
    };
    if value < 0.0 {
        errors.push(ValidationError::new(path, "must be non-negative"));
        return None;
    }
    Some(value)
}

pub(crate) fn validate_positive_option(
    value: Option<f64>,
    path: &str,
    errors: &mut Vec<ValidationError>,
) -> Option<f64> {
    let Some(value) = value else {
        errors.push(ValidationError::new(path, "missing numeric field"));
        return None;
    };
    if !value.is_finite() {
        errors.push(ValidationError::new(path, "must be finite"));
        return None;
    }
    if value <= 0.0 {
        errors.push(ValidationError::new(path, "must be positive"));
        return None;
    }
    Some(value)
}

fn validate_non_negative_value(
    value: &Value,
    path: &str,
    errors: &mut Vec<ValidationError>,
) -> Option<f64> {
    let value = validate_number_value(value, path, errors)?;
    if value < 0.0 {
        errors.push(ValidationError::new(path, "must be non-negative"));
        return None;
    }
    Some(value)
}

fn validate_number_value(
    value: &Value,
    path: &str,
    errors: &mut Vec<ValidationError>,
) -> Option<f64> {
    match value.as_f64() {
        Some(value) => Some(value),
        None => {
            errors.push(ValidationError::new(path, "must be a number"));
            None
        }
    }
}

fn validate_instrument_array_param(
    params: &Map<String, Value>,
    owner: &str,
    field: &str,
    errors: &mut Vec<ValidationError>,
) -> Option<Vec<InstrumentId>> {
    let path = format!("{owner}.{field}");
    let Some(value) = params.get(field) else {
        errors.push(ValidationError::new(path, "missing array field"));
        return None;
    };
    let Some(values) = value.as_array() else {
        errors.push(ValidationError::new(path, "must be an array"));
        return None;
    };

    let mut instruments = Vec::with_capacity(values.len());
    for (index, value) in values.iter().enumerate() {
        match value.as_str() {
            Some(instrument) if !instrument.is_empty() => {
                instruments.push(InstrumentId::from(instrument))
            }
            Some(_) => errors.push(ValidationError::new(
                format!("{path}[{index}]"),
                "must be non-empty",
            )),
            None => errors.push(ValidationError::new(
                format!("{path}[{index}]"),
                "must be a string",
            )),
        }
    }
    Some(instruments)
}

fn validate_number_array_param(
    params: &Map<String, Value>,
    owner: &str,
    field: &str,
    errors: &mut Vec<ValidationError>,
) -> Option<Vec<f64>> {
    let path = format!("{owner}.{field}");
    let Some(value) = params.get(field) else {
        errors.push(ValidationError::new(path, "missing array field"));
        return None;
    };
    let Some(values) = value.as_array() else {
        errors.push(ValidationError::new(path, "must be an array"));
        return None;
    };

    let mut numbers = Vec::with_capacity(values.len());
    for (index, value) in values.iter().enumerate() {
        let item_path = format!("{path}[{index}]");
        if let Some(number) = validate_number_value(value, &item_path, errors) {
            if !number.is_finite() {
                errors.push(ValidationError::new(item_path, "must be finite"));
            } else {
                numbers.push(number);
            }
        }
    }
    Some(numbers)
}

fn validate_string_param(
    params: &Map<String, Value>,
    owner: &str,
    field: &str,
    errors: &mut Vec<ValidationError>,
) {
    let path = format!("{owner}.{field}");
    match params.get(field) {
        Some(Value::String(_)) => {}
        Some(_) => errors.push(ValidationError::new(path, "must be a string")),
        None => errors.push(ValidationError::new(path, "missing string field")),
    }
}

fn validate_quoter_price_change_mode(
    params: &Map<String, Value>,
    owner: &str,
    errors: &mut Vec<ValidationError>,
) {
    let Some(value) = params.get("price_change_mode") else {
        return;
    };
    let path = format!("{owner}.price_change_mode");
    match value.as_str() {
        Some(
            "cancel_then_submit" | "cancel_and_submit" | "submit_then_cancel"
            | "submit-then-cancel" | "modify",
        ) => {}
        Some(_) => errors.push(ValidationError::new(
            path,
            "must be one of cancel_then_submit, cancel_and_submit, submit_then_cancel, modify",
        )),
        None => errors.push(ValidationError::new(path, "must be a string")),
    }
}

/// The strategy build also checks `level_spacing` against the tick size,
/// which a strategy config does not carry.
fn validate_quoter_levels(
    params: &Map<String, Value>,
    owner: &str,
    errors: &mut Vec<ValidationError>,
) {
    let num_levels = match params.get("num_levels") {
        None => 1,
        Some(value) => match value.as_u64() {
            Some(num_levels) if num_levels >= 1 => num_levels,
            _ => {
                errors.push(ValidationError::new(
                    format!("{owner}.num_levels"),
                    "must be a positive integer",
                ));
                return;
            }
        },
    };
    let level_spacing = match params.get("level_spacing") {
        None | Some(Value::Null) => None,
        Some(value) => match value.as_f64() {
            Some(spacing) if spacing.is_finite() && spacing > 0.0 => Some(spacing),
            _ => {
                errors.push(ValidationError::new(
                    format!("{owner}.level_spacing"),
                    "must be a positive number",
                ));
                return;
            }
        },
    };
    if num_levels > 1 {
        if level_spacing.is_none() {
            errors.push(ValidationError::new(
                format!("{owner}.level_spacing"),
                "is required when num_levels is greater than 1",
            ));
        }
        if params.get("price_change_mode").and_then(Value::as_str) == Some("modify") {
            errors.push(ValidationError::new(
                format!("{owner}.price_change_mode"),
                "modify is not supported when num_levels is greater than 1",
            ));
        }
    }
}

fn validate_optional_bool_param(
    params: &Map<String, Value>,
    owner: &str,
    field: &str,
    errors: &mut Vec<ValidationError>,
) {
    let Some(value) = params.get(field) else {
        return;
    };
    if !value.is_boolean() {
        errors.push(ValidationError::new(
            format!("{owner}.{field}"),
            "must be a boolean",
        ));
    }
}

fn validate_required_string_option(
    value: Option<&str>,
    path: &str,
    errors: &mut Vec<ValidationError>,
) {
    match value {
        Some(value) if !value.trim().is_empty() => {}
        Some(_) => errors.push(ValidationError::new(path, "must be non-empty")),
        None => errors.push(ValidationError::new(path, "missing string field")),
    }
}

fn validate_optional_string_option(
    value: Option<&str>,
    path: &str,
    errors: &mut Vec<ValidationError>,
) {
    if matches!(value, Some(value) if value.trim().is_empty()) {
        errors.push(ValidationError::new(path, "must be non-empty"));
    }
}

fn validate_bool_value(value: &Value, owner: &str, field: &str, errors: &mut Vec<ValidationError>) {
    if !value.is_boolean() {
        errors.push(ValidationError::new(
            format!("{owner}.{field}"),
            "must be a boolean",
        ));
    }
}

pub(crate) fn finish_validation(errors: Vec<ValidationError>) -> Result<(), ConfigError> {
    if errors.is_empty() {
        Ok(())
    } else {
        Err(ConfigError::Validation(errors))
    }
}

fn collect_signal_references(value: &Value, dependencies: &mut BTreeSet<SignalId>) {
    match value {
        Value::String(value) if is_valid_signal_id(value) => {
            dependencies.insert(SignalId::from(value.as_str()));
        }
        Value::Array(values) => {
            for value in values {
                collect_signal_references(value, dependencies);
            }
        }
        Value::Object(values) => {
            for value in values.values() {
                collect_signal_references(value, dependencies);
            }
        }
        _ => {}
    }
}

fn is_valid_signal_id(value: &str) -> bool {
    is_valid_component_id(value)
}

fn is_valid_component_id(value: &str) -> bool {
    let Some((family, identifier)) = value.split_once(':') else {
        return false;
    };
    !family.is_empty()
        && !identifier.is_empty()
        && family
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || character == '_')
        && identifier.chars().all(|character| {
            character.is_ascii_alphanumeric() || character == '_' || character == '-'
        })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum VisitState {
    Visiting,
    Visited,
}

fn find_signal_cycle(graph: &BTreeMap<SignalId, BTreeSet<SignalId>>) -> Option<Vec<SignalId>> {
    let mut states = BTreeMap::new();
    let mut stack = Vec::new();

    for signal_id in graph.keys() {
        if states.get(signal_id) == Some(&VisitState::Visited) {
            continue;
        }
        if let Some(cycle) = visit_signal(signal_id, graph, &mut states, &mut stack) {
            return Some(cycle);
        }
    }

    None
}

fn visit_signal(
    signal_id: &SignalId,
    graph: &BTreeMap<SignalId, BTreeSet<SignalId>>,
    states: &mut BTreeMap<SignalId, VisitState>,
    stack: &mut Vec<SignalId>,
) -> Option<Vec<SignalId>> {
    match states.get(signal_id) {
        Some(VisitState::Visited) => return None,
        Some(VisitState::Visiting) => {
            let start = stack
                .iter()
                .position(|stacked_id| stacked_id == signal_id)
                .unwrap_or(0);
            let mut cycle = stack[start..].to_vec();
            cycle.push(signal_id.clone());
            return Some(cycle);
        }
        None => {}
    }

    states.insert(signal_id.clone(), VisitState::Visiting);
    stack.push(signal_id.clone());

    if let Some(dependencies) = graph.get(signal_id) {
        for dependency in dependencies {
            if graph.contains_key(dependency)
                && let Some(cycle) = visit_signal(dependency, graph, states, stack)
            {
                return Some(cycle);
            }
        }
    }

    stack.pop();
    states.insert(signal_id.clone(), VisitState::Visited);
    None
}
