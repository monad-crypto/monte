//! Validation of an Actor's position limits, in iterations of its quantity
//! (`iterations0`, `iterations1`, and the entry widen), local and global.

use serde_json::{Map, Value};

use crate::validation::{
    ValidationError, validate_optional_non_negative_param, validate_positive_param,
};

/// An actor's position limits, in iterations of its quantity, and the field
/// they replaced.
#[derive(Clone, Copy)]
pub(crate) struct IterationFields {
    /// Quoter only: where the entry skew is full and the widen starts.
    iterations0: &'static str,
    /// Where the entry side stops.
    iterations1: &'static str,
    /// Quoter only: extra entry skew from `iterations0`.
    widen: &'static str,
    replaced: &'static str,
}

pub(crate) const LOCAL_ITERATION_FIELDS: IterationFields = IterationFields {
    iterations0: "iterations0",
    iterations1: "iterations1",
    widen: "prop_skew_entry_widen",
    replaced: "max_position",
};

pub(crate) const GLOBAL_ITERATION_FIELDS: IterationFields = IterationFields {
    iterations0: "global_iterations0",
    iterations1: "global_iterations1",
    widen: "prop_skew_global_entry_widen",
    replaced: "max_global_position",
};

/// A Quoter needs `iterations1 >= iterations0 > 0` and, if set, a
/// non-negative widen;
/// an Aggressor takes only `iterations1 > 0`.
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
                fields.iterations0, fields.iterations1
            )
        } else {
            format!(
                "replaced by {}, in multiples of quantity",
                fields.iterations1
            )
        };
        errors.push(ValidationError::new(
            format!("{owner}.{}", fields.replaced),
            replacement,
        ));
    }
    let iterations1 = validate_positive_param(params, owner, fields.iterations1, errors);
    if !is_quoter {
        for field in [fields.iterations0, fields.widen] {
            if params.contains_key(field) {
                errors.push(ValidationError::new(
                    format!("{owner}.{field}"),
                    format!(
                        "only applies to a Quoter; an Aggressor stops at {}",
                        fields.iterations1
                    ),
                ));
            }
        }
        return;
    }
    let iterations0 = validate_positive_param(params, owner, fields.iterations0, errors);
    // Optional: without it the entry side does not widen at iterations0.
    validate_optional_non_negative_param(params, owner, fields.widen, errors);
    if let (Some(iterations0), Some(iterations1)) = (iterations0, iterations1)
        && iterations1 < iterations0
    {
        errors.push(ValidationError::new(
            format!("{owner}.{}", fields.iterations1),
            format!("must be at least {}", fields.iterations0),
        ));
    }
}
