//! Every strategy config committed with the simulation fixtures still loads
//! and validates now that unknown keys are rejected.

use std::fs;
use std::path::{Path, PathBuf};

use algo_mm_config::StrategyConfig;

fn strategy_configs(dir: &Path, found: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            strategy_configs(&path, found);
        } else if path.file_name().is_some_and(|name| name == "strategy.json") {
            found.push(path);
        }
    }
}

#[test]
fn every_committed_strategy_config_validates() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/simulations");
    let mut paths = Vec::new();
    strategy_configs(&root, &mut paths);
    // 13 fixture directories and the 5 cases of the multi-strategy fixture.
    assert!(paths.len() >= 18, "found only {paths:?}");
    for path in paths {
        let input = fs::read_to_string(&path).unwrap();
        if let Err(error) = StrategyConfig::from_json(&input) {
            panic!("{}: {error}", path.display());
        }
    }
}
