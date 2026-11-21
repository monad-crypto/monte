use super::test_support::{apply_book, apply_book_from_levels, assert_notification, signal_config};
use super::*;
use algo_mm_core::Side;
use algo_mm_feed::{BookUpdate, Feed, FeedBookLevel, FeedBookUpdate};

#[test]
fn builds_runtime_in_topological_order() {
    let runtime = sample_runtime();

    assert_eq!(
        runtime.topological_order(),
        &[
            SignalId::from("Midpoint:a"),
            SignalId::from("Midpoint:b"),
            SignalId::from("LinearCombination:fair"),
        ]
    );
}

#[test]
fn builds_feed_local_book_subscriptions() {
    let mut runtime = sample_runtime();

    assert_eq!(
        runtime
            .feed_subscriptions(&InstrumentId::from("EX.A"))
            .book_update_subscribers(),
        &[SignalId::from("Midpoint:a")]
    );
    assert_eq!(
        runtime
            .feed_subscriptions(&InstrumentId::from("EX.B"))
            .book_update_subscribers(),
        &[SignalId::from("Midpoint:b")]
    );

    let unsubscribed_feed = Feed::from_levels(
        "EX.A",
        vec![FeedBookLevel::aggregate(10.0, 1.0)],
        vec![FeedBookLevel::aggregate(12.0, 1.0)],
    );
    let updates = runtime.on_book_update(&FeedBookUpdate::new(
        unsubscribed_feed,
        BookUpdate::new(1, Side::Buy, 0.0, 0.0, 0.0),
    ));

    assert!(updates.is_empty());
    assert!(!runtime.is_valid(&SignalId::from("Midpoint:a")));
}

#[test]
fn propagates_value_and_validity_updates_to_dependent_signals() {
    let mut runtime = sample_runtime();

    let first = apply_book(&mut runtime, "EX.A", 10.0, 12.0);
    assert_notification(&first, "Midpoint:a", true, true);
    assert!(!runtime.is_valid(&SignalId::from("LinearCombination:fair")));

    let second = apply_book(&mut runtime, "EX.B", 100.0, 104.0);
    assert_notification(&second, "Midpoint:b", true, true);
    assert_notification(&second, "LinearCombination:fair", true, true);
    assert_eq!(
        runtime.signal_value(&SignalId::from("LinearCombination:fair")),
        Some(SignalValue::Number(56.5))
    );
    assert!(runtime.is_valid(&SignalId::from("LinearCombination:fair")));
}

#[test]
fn propagates_validity_changes_without_value_changes() {
    let mut runtime = sample_runtime();
    apply_book(&mut runtime, "EX.A", 10.0, 12.0);
    apply_book(&mut runtime, "EX.B", 100.0, 104.0);

    let updates = apply_book_from_levels(&mut runtime, "EX.A", vec![(10.0, 1.0)], vec![]);

    assert_notification(&updates, "Midpoint:a", false, true);
    assert_notification(&updates, "LinearCombination:fair", false, true);
    assert!(!runtime.is_valid(&SignalId::from("LinearCombination:fair")));
    assert_eq!(
        runtime.signal_value(&SignalId::from("LinearCombination:fair")),
        Some(SignalValue::Number(56.5))
    );
}

#[test]
fn propagates_value_changes_when_validity_is_unchanged() {
    let mut runtime = sample_runtime();
    apply_book(&mut runtime, "EX.A", 10.0, 12.0);
    apply_book(&mut runtime, "EX.B", 100.0, 104.0);

    let updates = apply_book(&mut runtime, "EX.A", 12.0, 14.0);

    assert_notification(&updates, "Midpoint:a", true, false);
    assert_notification(&updates, "LinearCombination:fair", true, false);
    assert_eq!(
        runtime.signal_value(&SignalId::from("LinearCombination:fair")),
        Some(SignalValue::Number(57.5))
    );
}

#[test]
fn value_dirty_bits_set_during_signal_update_trigger_downstream_signals() {
    let configs = [
        signal_config(
            "Midpoint:a",
            "Midpoint",
            vec![("instrument", Value::String("EX.A".to_owned()))],
        ),
        signal_config(
            "LinearCombination:intermediate",
            "LinearCombination",
            vec![
                ("weights", Value::Array(vec![Value::from(1.0)])),
                (
                    "signals",
                    Value::Array(vec![Value::String("Midpoint:a".to_owned())]),
                ),
            ],
        ),
        signal_config(
            "LinearCombination:downstream",
            "LinearCombination",
            vec![
                ("weights", Value::Array(vec![Value::from(1.0)])),
                (
                    "signals",
                    Value::Array(vec![Value::String(
                        "LinearCombination:intermediate".to_owned(),
                    )]),
                ),
            ],
        ),
    ];
    let mut runtime =
        SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap();

    let updates = apply_book(&mut runtime, "EX.A", 10.0, 12.0);

    assert_notification(&updates, "Midpoint:a", true, true);
    assert_notification(&updates, "LinearCombination:intermediate", true, true);
    assert_notification(&updates, "LinearCombination:downstream", true, true);
    assert_eq!(
        runtime.signal_value(&SignalId::from("LinearCombination:downstream")),
        Some(SignalValue::Number(11.0))
    );
}

#[test]
fn signal_value_callbacks_run_before_signal_validity_callbacks() {
    let mut registry = SignalRegistry::with_builtins();
    registry.register("PhaseProbe", build_phase_probe_signal);
    let configs = [
        signal_config(
            "Midpoint:a",
            "Midpoint",
            vec![("instrument", Value::String("EX.A".to_owned()))],
        ),
        signal_config(
            "PhaseProbe:probe",
            "PhaseProbe",
            vec![(
                "signals",
                Value::Array(vec![Value::String("Midpoint:a".to_owned())]),
            )],
        ),
        signal_config(
            "LinearCombination:downstream",
            "LinearCombination",
            vec![
                ("weights", Value::Array(vec![Value::from(1.0)])),
                (
                    "signals",
                    Value::Array(vec![Value::String("PhaseProbe:probe".to_owned())]),
                ),
            ],
        ),
    ];
    let mut runtime = SignalGraph::from_configs(&configs, &registry).unwrap();

    let updates = apply_book(&mut runtime, "EX.A", 10.0, 12.0);

    assert_eq!(
        notification_summary(&updates),
        vec![
            ("Midpoint:a".to_owned(), true, true),
            ("PhaseProbe:probe".to_owned(), true, true),
            ("PhaseProbe:probe".to_owned(), true, false),
            ("LinearCombination:downstream".to_owned(), true, true),
        ]
    );
    assert_eq!(
        runtime.signal_value(&SignalId::from("LinearCombination:downstream")),
        Some(SignalValue::Number(11.0))
    );
}

#[test]
fn after_packet_subscribers_run_in_topological_order() {
    let mut registry = SignalRegistry::with_builtins();
    registry.register("AfterPacketProbe", build_after_packet_probe_signal);
    let configs = [
        signal_config(
            "AfterPacketProbe:root",
            "AfterPacketProbe",
            vec![("signals", Value::Array(Vec::new()))],
        ),
        signal_config(
            "AfterPacketProbe:child",
            "AfterPacketProbe",
            vec![(
                "signals",
                Value::Array(vec![Value::String("AfterPacketProbe:root".to_owned())]),
            )],
        ),
    ];
    let mut runtime = SignalGraph::from_configs(&configs, &registry).unwrap();

    let updates = runtime.on_after_packet();

    assert_eq!(
        notification_summary(&updates),
        vec![
            ("AfterPacketProbe:root".to_owned(), true, true),
            ("AfterPacketProbe:child".to_owned(), true, true),
        ]
    );
    assert_eq!(
        runtime.signal_value(&SignalId::from("AfterPacketProbe:root")),
        Some(SignalValue::Number(1.0))
    );
    assert_eq!(
        runtime.signal_value(&SignalId::from("AfterPacketProbe:child")),
        Some(SignalValue::Number(2.0))
    );
}

#[test]
fn rejects_unknown_signal_type() {
    let error = SignalGraph::from_configs(
        &[signal_config("Custom:x", "Custom", vec![])],
        &SignalRegistry::with_builtins(),
    )
    .unwrap_err();

    assert_eq!(error, BuildError::UnknownSignalType("Custom".to_owned()));
}

#[test]
fn rejects_unknown_signal_dependency() {
    let error = SignalGraph::from_configs(
        &[signal_config(
            "LinearCombination:fair",
            "LinearCombination",
            vec![
                ("weights", Value::Array(vec![Value::from(1.0)])),
                (
                    "signals",
                    Value::Array(vec![Value::String("Midpoint:missing".to_owned())]),
                ),
            ],
        )],
        &SignalRegistry::with_builtins(),
    )
    .unwrap_err();

    assert_eq!(
        error,
        BuildError::UnknownDependency {
            signal: SignalId::from("LinearCombination:fair"),
            dependency: SignalId::from("Midpoint:missing")
        }
    );
}

#[test]
fn rejects_signal_dependency_cycle() {
    let configs = [
        signal_config(
            "LinearCombination:a",
            "LinearCombination",
            vec![
                ("weights", Value::Array(vec![Value::from(1.0)])),
                (
                    "signals",
                    Value::Array(vec![Value::String("LinearCombination:b".to_owned())]),
                ),
            ],
        ),
        signal_config(
            "LinearCombination:b",
            "LinearCombination",
            vec![
                ("weights", Value::Array(vec![Value::from(1.0)])),
                (
                    "signals",
                    Value::Array(vec![Value::String("LinearCombination:a".to_owned())]),
                ),
            ],
        ),
    ];

    let error = SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap_err();

    assert!(matches!(error, BuildError::DependencyCycle(_)));
}

fn sample_runtime() -> SignalGraph {
    let configs = [
        signal_config(
            "Midpoint:a",
            "Midpoint",
            vec![("instrument", Value::String("EX.A".to_owned()))],
        ),
        signal_config(
            "Midpoint:b",
            "Midpoint",
            vec![("instrument", Value::String("EX.B".to_owned()))],
        ),
        signal_config(
            "LinearCombination:fair",
            "LinearCombination",
            vec![
                (
                    "weights",
                    Value::Array(vec![Value::from(0.5), Value::from(0.5)]),
                ),
                (
                    "signals",
                    Value::Array(vec![
                        Value::String("Midpoint:a".to_owned()),
                        Value::String("Midpoint:b".to_owned()),
                    ]),
                ),
            ],
        ),
    ];

    SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap()
}

#[derive(Clone, Debug)]
struct PhaseProbeSignal {
    id: SignalId,
    dependencies: Vec<SignalId>,
    value: SignalValue,
    is_valid: bool,
}

impl Signal for PhaseProbeSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn on_signal_update(&mut self, _ctx: &SignalContext) -> SignalUpdate {
        self.set_value(1.0)
    }

    fn on_signal_valid_update(&mut self, _ctx: &SignalContext) -> SignalUpdate {
        self.set_value(self.value.as_f64().unwrap_or(0.0) + 10.0)
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

#[derive(Clone, Debug)]
struct AfterPacketProbeSignal {
    id: SignalId,
    dependencies: Vec<SignalId>,
    value: SignalValue,
    is_valid: bool,
}

impl Signal for AfterPacketProbeSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn after_packet_subscribed(&self) -> bool {
        true
    }

    fn on_after_packet(&mut self, ctx: &SignalContext) -> SignalUpdate {
        let dependency_value = self
            .dependencies
            .first()
            .and_then(|dependency| ctx.number(dependency))
            .unwrap_or(0.0);
        self.set_value(dependency_value + 1.0)
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl AfterPacketProbeSignal {
    fn set_value(&mut self, value: f64) -> SignalUpdate {
        let old_value = self.value.clone();
        let old_validity = self.is_valid;
        self.value = SignalValue::Number(value);
        self.is_valid = true;
        SignalUpdate {
            value_dirty: old_value != self.value,
            validity_changed: old_validity != self.is_valid,
        }
    }
}

impl PhaseProbeSignal {
    fn set_value(&mut self, value: f64) -> SignalUpdate {
        let old_value = self.value.clone();
        let old_validity = self.is_valid;
        self.value = SignalValue::Number(value);
        self.is_valid = true;
        SignalUpdate {
            value_dirty: old_value != self.value,
            validity_changed: old_validity != self.is_valid,
        }
    }
}

fn build_phase_probe_signal(config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
    Ok(Box::new(PhaseProbeSignal {
        id: required_id(config)?,
        dependencies: required_signal_id_array_param(config, "signals")?,
        value: SignalValue::default(),
        is_valid: false,
    }))
}

fn build_after_packet_probe_signal(config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
    Ok(Box::new(AfterPacketProbeSignal {
        id: required_id(config)?,
        dependencies: required_signal_id_array_param(config, "signals")?,
        value: SignalValue::default(),
        is_valid: false,
    }))
}

fn notification_summary(notifications: &[SignalNotification]) -> Vec<(String, bool, bool)> {
    notifications
        .iter()
        .map(|notification| {
            (
                notification.id.to_string(),
                notification.update.value_dirty,
                notification.update.validity_changed,
            )
        })
        .collect()
}

#[test]
fn every_built_in_signal_type_passes_config_validation() {
    // Configs are validated against `ValidationRegistry::default()` before the
    // graph is built, so a type registered only here fails to load as
    // `unknown signal type`, and one listed only there fails to build.
    let registry = SignalRegistry::with_builtins();
    let built: BTreeSet<&str> = registry
        .constructors
        .keys()
        .map(String::as_str)
        .collect();
    let validation = algo_mm_config::ValidationRegistry::default();
    let validated: BTreeSet<&str> = validation.signal_types().collect();

    assert_eq!(
        built, validated,
        "SignalRegistry::with_builtins() and ValidationRegistry::default() \
         (crates/config/src/validation.rs) must list the same signal types"
    );
}
