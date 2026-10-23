//! Shared build script for the deployed binaries (recorders, `algo_mm_bot`, the
//! market data viewer): sets `ALGO_MM_GIT_COMMIT` to the checkout's commit so
//! each binary can log which code it runs. The value is a 12-character hash,
//! with `-dirty` when anything under `crates/` or the workspace manifests
//! differs from it, or `unknown` when the build is not inside a git checkout.

use std::path::{Path, PathBuf};
use std::process::Command;

// What a binary is built from. Dirtiness is judged on these alone, and they
// are watched so editing one re-stamps the binaries.
const SOURCE_PATHS: [&str; 3] = ["crates", "Cargo.toml", "Cargo.lock"];

fn main() {
    let commit = git_commit().unwrap_or_else(|| "unknown".to_owned());
    println!("cargo:rustc-env=ALGO_MM_GIT_COMMIT={commit}");
}

fn git_commit() -> Option<String> {
    let root = PathBuf::from(git(&["rev-parse", "--show-toplevel"])?);
    watch_head(&root);
    for path in SOURCE_PATHS {
        println!("cargo:rerun-if-changed={}", root.join(path).display());
    }

    let hash = git_in(&root, &["rev-parse", "--short=12", "HEAD"])?;
    // A build must not write to the checkout: `--no-optional-locks` keeps
    // status from refreshing the index, which could race a concurrent git.
    let mut status = vec!["--no-optional-locks", "status", "--porcelain", "--"];
    status.extend(SOURCE_PATHS);
    let dirty = !git_in(&root, &status)?.is_empty();
    Some(if dirty { format!("{hash}-dirty") } else { hash })
}

/// Rerun when HEAD moves: a checkout rewrites `HEAD`, a commit rewrites the
/// branch ref (loose or packed) and appends to the reflog. Only existing files
/// are watched, since Cargo reruns on every build for a missing one.
fn watch_head(root: &Path) {
    let mut paths = vec![
        "HEAD".to_owned(),
        "logs/HEAD".to_owned(),
        "packed-refs".to_owned(),
    ];
    paths.extend(git_in(root, &["symbolic-ref", "-q", "HEAD"]));
    for path in paths {
        let Some(path) = git_in(root, &["rev-parse", "--git-path", &path]) else {
            continue;
        };
        let path = root.join(path);
        if path.exists() {
            println!("cargo:rerun-if-changed={}", path.display());
        }
    }
}

fn git(args: &[&str]) -> Option<String> {
    run_git(Command::new("git").args(args))
}

fn git_in(dir: &Path, args: &[&str]) -> Option<String> {
    run_git(Command::new("git").current_dir(dir).args(args))
}

fn run_git(command: &mut Command) -> Option<String> {
    let output = command.output().ok()?;
    if !output.status.success() {
        return None;
    }
    Some(String::from_utf8(output.stdout).ok()?.trim().to_owned())
}
