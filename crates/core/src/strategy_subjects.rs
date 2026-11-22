//! NATS subjects a strategy publishes status and logs on and takes control
//! requests from. The bot and the live viewer must derive the same subject
//! from a strategy ID, so both build them here.

pub fn default_status_subject(strategy_id: &str) -> String {
    format!("strategy.{}.status", subject_token(strategy_id))
}

pub fn default_control_subject(strategy_id: &str) -> String {
    format!("strategy.{}.control", subject_token(strategy_id))
}

/// Not configurable: the viewer subscribes to `strategy.*.log`.
pub fn default_log_subject(strategy_id: &str) -> String {
    format!("strategy.{}.log", subject_token(strategy_id))
}

/// Lowercases `value` and collapses each run of non-alphanumeric characters
/// into one `_`, so it is a single NATS subject token.
pub fn subject_token(value: &str) -> String {
    let mut token = String::new();
    let mut last_was_separator = false;
    for ch in value.chars().flat_map(char::to_lowercase) {
        if ch.is_ascii_alphanumeric() {
            token.push(ch);
            last_was_separator = false;
        } else if !last_was_separator {
            token.push('_');
            last_was_separator = true;
        }
    }
    let token = token.trim_matches('_');
    if token.is_empty() {
        "default".to_owned()
    } else {
        token.to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subject_token_collapses_separators_and_lowercases() {
        assert_eq!(subject_token("My Strategy--1"), "my_strategy_1");
        assert_eq!(subject_token("--"), "default");
        assert_eq!(default_control_subject("A.B"), "strategy.a_b.control");
    }
}
