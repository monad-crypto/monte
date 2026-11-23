//! Validation of an Actor's position limits, in iterations of its quantity
//! (`iterations_widen`, `iterations_max`, the entry widen, and an Aggressor's
//! `iterations_max_with_inflights`), local and global.

use crate::IterationConfig;
use crate::validation::{ValidationError, validate_non_negative_option, validate_positive_option};

/// The names of an actor's position limits, for messages, and of the field
/// they replaced.
#[derive(Clone, Copy)]
pub(crate) struct IterationFields {
    /// Quoter only: where the entry skew is full and the widen starts.
    iterations_widen: &'static str,
    /// Where the entry side stops.
    iterations_max: &'static str,
    /// Quoter only: extra entry skew from `iterations_widen`.
    widen: &'static str,
    /// Aggressor only: the limit on the position plus in-flight IOCs.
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
    config: &IterationConfig,
    owner: &str,
    is_quoter: bool,
    fields: IterationFields,
    errors: &mut Vec<ValidationError>,
) {
    let path = |field: &str| format!("{owner}.{field}");
    if config.names_replaced_field {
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
        errors.push(ValidationError::new(path(fields.replaced), replacement));
    }
    let iterations_max =
        validate_positive_option(config.iterations_max, &path(fields.iterations_max), errors);
    if !is_quoter {
        for (field, value) in [
            (fields.iterations_widen, config.iterations_widen),
            (fields.widen, config.entry_widen),
        ] {
            if value.is_some() {
                errors.push(ValidationError::new(
                    path(field),
                    format!(
                        "only applies to a Quoter; an Aggressor stops at {}",
                        fields.iterations_max
                    ),
                ));
            }
        }
        if config.iterations_max_with_inflights.is_some()
            && let Some(with_inflights) = validate_positive_option(
                config.iterations_max_with_inflights,
                &path(fields.with_inflights),
                errors,
            )
            && let Some(iterations_max) = iterations_max
            && with_inflights < iterations_max
        {
            errors.push(ValidationError::new(
                path(fields.with_inflights),
                format!("must be at least {}", fields.iterations_max),
            ));
        }
        return;
    }
    if config.iterations_max_with_inflights.is_some() {
        errors.push(ValidationError::new(
            path(fields.with_inflights),
            "only applies to an Aggressor; a Quoter sends no IOCs",
        ));
    }
    let iterations_widen = validate_positive_option(
        config.iterations_widen,
        &path(fields.iterations_widen),
        errors,
    );
    // Optional: without it the entry side does not widen at iterations_widen.
    if config.entry_widen.is_some() {
        validate_non_negative_option(config.entry_widen, &path(fields.widen), errors);
    }
    if let (Some(iterations_widen), Some(iterations_max)) = (iterations_widen, iterations_max)
        && iterations_max < iterations_widen
    {
        errors.push(ValidationError::new(
            path(fields.iterations_max),
            format!("must be at least {}", fields.iterations_widen),
        ));
    }
}
