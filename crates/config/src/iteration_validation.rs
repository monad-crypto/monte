//! Validation of an Actor's position limits, in iterations of its quantity
//! (`iterations_widen`, `iterations_max`, the entry widen, and an Aggressor's
//! `iterations_max_with_inflights`), local and global.

use serde_json::{Map, Value};

use crate::validation::{
    ValidationError, validate_optional_non_negative_param, validate_positive_param,
};

/// An actor's position limits, in iterations of its quantity, and the field
/// they replaced.
#[derive(Clone, Copy)]
pub(crate) struct IterationFields {
    /// Quoter only: where the entry skew is full and the widen starts.
    iterations_widen: &'static str,
    /// Where the entry side stops.
    iterations_max: &'static str,
    /// Quoter only: extra entry skew from `iterations_widen`.
    widen: &'static str,
    /// Aggressor only: where the entry side stops counting in-flight IOCs.
    with_inflights: &'static str,
    replaced: &'static str,
}

pub(crate) const LOCAL_ITERATION_FIELDS: IterationFields = IterationFields {
    iterations_widen: "iterations_widen",
    iterations_max: "iterations_max",
    widen: "prop_skew_entry_widen",
    with_inflights: "iterations_max_with_inflights",
    replaced: "max_position",
};

pub(crate) const GLOBAL_ITERATION_FIELDS: IterationFields = IterationFields {
    iterations_widen: "global_iterations_widen",
    iterations_max: "global_iterations_max",
    widen: "prop_skew_global_entry_widen",
    with_inflights: "global_iterations_max_with_inflights",
    replaced: "max_global_position",
};

/// A Quoter needs `iterations_max >= iterations_widen > 0` and, if set, a
/// non-negative widen;
/// an Aggressor takes `iterations_max > 0` and, if set,
/// `iterations_max_with_inflights >= iterations_max`.
pub(crate) fn validate_iteration_params(
    params: &Map<String, Value>,
    owner: &str,
    is_quoter: bool,
    fields: IterationFields,
    errors: &mut Vec<ValidationError>,
) {
    if params.contains_key(fields.replaced) {
        let replacement = if is_quoter {
            format!(
                "replaced by {} and {}, in multiples of quantity",
                fields.iterations_widen, fields.iterations_max
            )
        } else {
            format!(
                "replaced by {}, in multiples of quantity",
                fields.iterations_max
            )
        };
        errors.push(ValidationError::new(
            format!("{owner}.{}", fields.replaced),
            replacement,
        ));
    }
    let iterations_max = validate_positive_param(params, owner, fields.iterations_max, errors);
    if !is_quoter {
        for field in [fields.iterations_widen, fields.widen] {
            if params.contains_key(field) {
                errors.push(ValidationError::new(
                    format!("{owner}.{field}"),
                    format!(
                        "only applies to a Quoter; an Aggressor stops at {}",
                        fields.iterations_max
                    ),
                ));
            }
        }
        if params.contains_key(fields.with_inflights)
            && let Some(with_inflights) =
                validate_positive_param(params, owner, fields.with_inflights, errors)
            && let Some(iterations_max) = iterations_max
            && with_inflights < iterations_max
        {
            errors.push(ValidationError::new(
                format!("{owner}.{}", fields.with_inflights),
                format!("must be at least {}", fields.iterations_max),
            ));
        }
        return;
    }
    if params.contains_key(fields.with_inflights) {
        errors.push(ValidationError::new(
            format!("{owner}.{}", fields.with_inflights),
            "only applies to an Aggressor; a Quoter sends no IOCs",
        ));
    }
    let iterations_widen = validate_positive_param(params, owner, fields.iterations_widen, errors);
    // Optional: without it the entry side does not widen at iterations_widen.
    validate_optional_non_negative_param(params, owner, fields.widen, errors);
    if let (Some(iterations_widen), Some(iterations_max)) = (iterations_widen, iterations_max)
        && iterations_max < iterations_widen
    {
        errors.push(ValidationError::new(
            format!("{owner}.{}", fields.iterations_max),
            format!("must be at least {}", fields.iterations_widen),
        ));
    }
}
