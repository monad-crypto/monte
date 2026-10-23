//! What a deployed binary logs at startup so an operator can tell which build
//! a service runs and where it was started from.

/// `<binary> git_commit=<hash> exe=<path>` for the calling binary. Expands in
/// the binary's own crate, which must use `crates/build_git_commit.rs` as its
/// build script to define `ALGO_MM_GIT_COMMIT`.
#[macro_export]
macro_rules! startup_line {
    () => {
        $crate::build_info::startup_line(env!("CARGO_BIN_NAME"), env!("ALGO_MM_GIT_COMMIT"))
    };
}

pub fn startup_line(binary: &str, git_commit: &str) -> String {
    // Resolved now, at startup: once a rebuild replaces the file, Linux
    // reports a running process's executable as `<path> (deleted)`.
    let exe = std::env::current_exe()
        .map(|path| path.display().to_string())
        .unwrap_or_else(|_| "unknown".to_owned());
    format!("{binary} git_commit={git_commit} exe={exe}")
}

#[cfg(test)]
mod tests {
    #[test]
    fn startup_line_names_binary_commit_and_executable() {
        let line = super::startup_line("kuru_recorder", "0123456789ab");
        let exe = std::env::current_exe().unwrap();
        assert_eq!(
            line,
            format!(
                "kuru_recorder git_commit=0123456789ab exe={}",
                exe.display()
            )
        );
    }
}
