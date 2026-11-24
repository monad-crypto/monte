use super::*;
use crate::{
    SignalGraph, SignalRegistry,
    test_support::{assert_notification, signal_config},
};
use algo_mm_core::Side;
use algo_mm_feed::{Feed, FeedTradeUpdate, TradeUpdate};
use serde_json::Value;

#[test]
fn expression_evaluates_arithmetic_functions_and_comparisons() {
    let runtime = SignalGraph::from_configs(
            &[
                signal_config("Constant:a", "Constant", vec![("value", Value::from(2.0))]),
                signal_config("Constant:b", "Constant", vec![("value", Value::from(3.0))]),
                signal_config("Constant:c", "Constant", vec![("value", Value::from(-4.0))]),
                signal_config(
                    "Expression:math",
                    "Expression",
                    vec![
                        (
                            "expression",
                            Value::String(
                                "min(s0 + s1 * 2, max(s2, -1), exp(0), abs(s2 + 1))".to_owned(),
                            ),
                        ),
                        (
                            "signals",
                            Value::Array(vec![
                                Value::String("Constant:a".to_owned()),
                                Value::String("Constant:b".to_owned()),
                                Value::String("Constant:c".to_owned()),
                            ]),
                        ),
                    ],
                ),
                signal_config(
                    "Expression:compare",
                    "Expression",
                    vec![
                        (
                            "expression",
                            Value::String(
                                "!(s0 == 0) + (s1 >= 3) + (s0 != s1) + (s0 != 2) + -s2".to_owned(),
                            ),
                        ),
                        (
                            "signals",
                            Value::Array(vec![
                                Value::String("Constant:a".to_owned()),
                                Value::String("Constant:b".to_owned()),
                                Value::String("Constant:c".to_owned()),
                            ]),
                        ),
                    ],
                ),
                signal_config(
                    "Expression:functions",
                    "Expression",
                    vec![
                        (
                            "expression",
                            Value::String(
                                "clamp(s2, -2, 2) + ln(exp(0)) + sqrt(s0 + s1 + 11) + pow(s0, s1 - 1) + sign(s2) + sign(0) + sign(s1) + if(s0 > s1, 100, 7)"
                                    .to_owned(),
                            ),
                        ),
                        (
                            "signals",
                            Value::Array(vec![
                                Value::String("Constant:a".to_owned()),
                                Value::String("Constant:b".to_owned()),
                                Value::String("Constant:c".to_owned()),
                            ]),
                        ),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

    assert!(runtime.is_valid(&SignalId::from("Expression:math")));
    assert_eq!(
        runtime.signal_value(&SignalId::from("Expression:math")),
        Some(SignalValue::Number(-1.0))
    );
    assert!(runtime.is_valid(&SignalId::from("Expression:compare")));
    assert_eq!(
        runtime.signal_value(&SignalId::from("Expression:compare")),
        Some(SignalValue::Number(7.0))
    );
    assert!(runtime.is_valid(&SignalId::from("Expression:functions")));
    assert_eq!(
        runtime.signal_value(&SignalId::from("Expression:functions")),
        Some(SignalValue::Number(13.0))
    );
}

#[test]
fn if_evaluates_only_selected_branch() {
    let runtime = SignalGraph::from_configs(
        &[
            signal_config(
                "Constant:true",
                "Constant",
                vec![("value", Value::from(1.0))],
            ),
            signal_config(
                "Constant:false",
                "Constant",
                vec![("value", Value::from(0.0))],
            ),
            signal_config(
                "Constant:selected",
                "Constant",
                vec![("value", Value::from(42.0))],
            ),
            signal_config(
                "Midpoint:missing",
                "Midpoint",
                vec![("instrument", Value::String("EX.MISSING".to_owned()))],
            ),
            signal_config(
                "Expression:true_branch",
                "Expression",
                vec![
                    ("expression", Value::String("if(s0, s1, s2)".to_owned())),
                    (
                        "signals",
                        Value::Array(vec![
                            Value::String("Constant:true".to_owned()),
                            Value::String("Constant:selected".to_owned()),
                            Value::String("Midpoint:missing".to_owned()),
                        ]),
                    ),
                ],
            ),
            signal_config(
                "Expression:false_branch",
                "Expression",
                vec![
                    ("expression", Value::String("if(s0, s2, s1)".to_owned())),
                    (
                        "signals",
                        Value::Array(vec![
                            Value::String("Constant:false".to_owned()),
                            Value::String("Constant:selected".to_owned()),
                            Value::String("Midpoint:missing".to_owned()),
                        ]),
                    ),
                ],
            ),
            signal_config(
                "Expression:invalid_condition",
                "Expression",
                vec![
                    ("expression", Value::String("if(s0, s1, s1)".to_owned())),
                    (
                        "signals",
                        Value::Array(vec![
                            Value::String("Midpoint:missing".to_owned()),
                            Value::String("Constant:selected".to_owned()),
                        ]),
                    ),
                ],
            ),
        ],
        &SignalRegistry::with_builtins(),
    )
    .unwrap();

    assert!(!runtime.is_valid(&SignalId::from("Midpoint:missing")));
    for id in ["Expression:true_branch", "Expression:false_branch"] {
        assert!(runtime.is_valid(&SignalId::from(id)));
        assert_eq!(
            runtime.signal_value(&SignalId::from(id)),
            Some(SignalValue::Number(42.0))
        );
    }
    assert!(!runtime.is_valid(&SignalId::from("Expression:invalid_condition")));
}

#[test]
fn expression_updates_with_trade_attr_impulse_and_resets_after_packet() {
    let mut runtime = SignalGraph::from_configs(
        &[
            signal_config(
                "TradeAttrImpulse:signed_quantity",
                "TradeAttrImpulse",
                vec![
                    ("instrument", Value::String("EX.A".to_owned())),
                    ("attr", Value::String("signed_quantity".to_owned())),
                ],
            ),
            signal_config(
                "Expression:is_trade",
                "Expression",
                vec![
                    ("expression", Value::String("!(s0 == 0)".to_owned())),
                    (
                        "signals",
                        Value::Array(vec![Value::String(
                            "TradeAttrImpulse:signed_quantity".to_owned(),
                        )]),
                    ),
                ],
            ),
        ],
        &SignalRegistry::with_builtins(),
    )
    .unwrap();

    assert!(runtime.is_valid(&SignalId::from("Expression:is_trade")));
    assert_eq!(
        runtime.signal_value(&SignalId::from("Expression:is_trade")),
        Some(SignalValue::Number(0.0))
    );

    let mut feed = Feed::new("EX.A");
    runtime.apply_feed_subscriptions(&mut feed);
    let updates = runtime.on_trade_update(&FeedTradeUpdate::new(
        &feed,
        TradeUpdate::new(1, Side::Buy, 10.25, 7.5),
    ));

    assert_notification(&updates, "Expression:is_trade", true, false);
    assert_eq!(
        runtime.signal_value(&SignalId::from("Expression:is_trade")),
        Some(SignalValue::Number(1.0))
    );

    let updates = runtime.on_after_packet();

    assert_notification(&updates, "Expression:is_trade", true, false);
    assert_eq!(
        runtime.signal_value(&SignalId::from("Expression:is_trade")),
        Some(SignalValue::Number(0.0))
    );
}

#[test]
fn rejects_expression_signal_with_unknown_variable_reference() {
    let error = SignalGraph::from_configs(
        &[
            signal_config("Constant:a", "Constant", vec![("value", Value::from(2.0))]),
            signal_config(
                "Expression:bad",
                "Expression",
                vec![
                    ("expression", Value::String("s1 + 1".to_owned())),
                    (
                        "signals",
                        Value::Array(vec![Value::String("Constant:a".to_owned())]),
                    ),
                ],
            ),
        ],
        &SignalRegistry::with_builtins(),
    )
    .unwrap_err();

    assert_eq!(
        error,
        BuildError::InvalidField {
            signal: Some(SignalId::from("Expression:bad")),
            field: "expression".to_owned(),
            message: "references s1, but only 1 input signals were provided".to_owned(),
        }
    );
}

#[test]
fn rejects_expression_signal_with_invalid_syntax() {
    let error = SignalGraph::from_configs(
        &[signal_config(
            "Expression:bad",
            "Expression",
            vec![
                ("expression", Value::String("min()".to_owned())),
                ("signals", Value::Array(Vec::new())),
            ],
        )],
        &SignalRegistry::with_builtins(),
    )
    .unwrap_err();

    assert_eq!(
        error,
        BuildError::InvalidField {
            signal: Some(SignalId::from("Expression:bad")),
            field: "expression".to_owned(),
            message: "min requires at least one argument".to_owned(),
        }
    );
}

#[test]
fn rejects_functions_with_wrong_argument_count() {
    let cases = [
        ("abs(1, 2)", "abs requires exactly one argument"),
        ("clamp(1, 2)", "clamp requires exactly three arguments"),
        ("ln()", "ln requires exactly one argument"),
        ("sqrt(1, 2)", "sqrt requires exactly one argument"),
        ("pow(2)", "pow requires exactly two arguments"),
        ("sign()", "sign requires exactly one argument"),
        ("if(1, 2)", "if requires exactly three arguments"),
    ];

    for (expression, message) in cases {
        assert_eq!(parse_expression(expression).unwrap_err(), message);
    }
}
