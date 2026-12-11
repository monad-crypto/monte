//! Offline Sui account key generation and inspection CLI.
//!
//! Zero network access and zero transaction broadcasting. Defaults to
//! post-quantum ML-DSA-65 (NIST FIPS 204, Sui scheme flag `0x07`, Mainnet
//! Protocol Version 145+).
//!
//! Usage:
//! - `sui_account new [--scheme mldsa65|ed25519|hybrid] [--output <PATH>] [--stdout]`
//! - `sui_account inspect --key-file <PATH>`

use monte_sui_exec::{
    Ed25519Signer, HybridPqMultisigSigner, MlDsa65Signer, Signer, SuiAccountSigner,
};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;

const USAGE: &str = "\
Offline Sui account management (zero network, zero broadcast).

USAGE:
  sui_account new [--scheme mldsa65|ed25519|hybrid] [--output <PATH> | --stdout]
  sui_account inspect --key-file <PATH>

OPTIONS (new):
  --scheme <SCHEME>   Key scheme: mldsa65 (default, post-quantum), ed25519, or hybrid (2-of-2)
  --output <PATH>     Write secret key to a new mode-0600 file (recommended; refuses overwrite)
  --stdout            Print secret key explicitly to stdout

OPTIONS (inspect):
  --key-file <PATH>   Path to a suiprivkey, Base64 keystore entry, or hybrid JSON key file
";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum KeyScheme {
    MlDsa65,
    Ed25519,
    Hybrid,
}

impl KeyScheme {
    fn parse(s: &str) -> Result<Self, String> {
        match s.to_ascii_lowercase().as_str() {
            "mldsa65" | "ml-dsa-65" => Ok(Self::MlDsa65),
            "ed25519" => Ok(Self::Ed25519),
            "hybrid" => Ok(Self::Hybrid),
            other => Err(format!(
                "unknown --scheme `{other}` (expected mldsa65, ed25519, or hybrid)"
            )),
        }
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match run(&args) {
        Ok(output) => {
            print!("{output}");
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: &[String]) -> Result<String, String> {
    let Some(cmd) = args.first().map(String::as_str) else {
        return Err(format!("missing subcommand\n\n{USAGE}"));
    };
    match cmd {
        "-h" | "--help" | "help" => Ok(USAGE.to_owned()),
        "new" => run_new(&args[1..]),
        "inspect" => run_inspect(&args[1..]),
        other => Err(format!("unknown subcommand `{other}`\n\n{USAGE}")),
    }
}

fn run_new(args: &[String]) -> Result<String, String> {
    let mut scheme = KeyScheme::MlDsa65;
    let mut output_path: Option<PathBuf> = None;
    let mut to_stdout = false;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "-h" | "--help" => return Ok(USAGE.to_owned()),
            "--scheme" => {
                i += 1;
                let value = args
                    .get(i)
                    .ok_or_else(|| "missing value after --scheme".to_owned())?;
                scheme = KeyScheme::parse(value)?;
            }
            "--output" => {
                i += 1;
                let value = args
                    .get(i)
                    .ok_or_else(|| "missing path after --output".to_owned())?;
                output_path = Some(PathBuf::from(value));
            }
            "--stdout" => {
                to_stdout = true;
            }
            other => {
                return Err(format!("unexpected argument `{other}` for `new`\n\n{USAGE}"));
            }
        }
        i += 1;
    }

    if output_path.is_none() && !to_stdout {
        return Err(
            "refusing to print secret key without an explicit destination: pass `--output <PATH>` \
             (recommended, creates a mode-0600 file and refuses overwrite) or `--stdout` to print \
             the secret key explicitly"
                .to_owned(),
        );
    }
    if output_path.is_some() && to_stdout {
        return Err("cannot combine `--output <PATH>` and `--stdout`; choose one".to_owned());
    }

    match scheme {
        KeyScheme::MlDsa65 => {
            let signer = MlDsa65Signer::generate().map_err(|err| err.to_string())?;
            let secret = signer.to_suiprivkey().map_err(|err| err.to_string())?;
            let pk_bytes = signer.public_key().as_bytes().len();
            let mut out = format!(
                "address: {}\nscheme: mldsa65\npublic_key_bytes: {pk_bytes}\npost_quantum_safe: true\n",
                signer.address()
            );
            if let Some(path) = output_path.as_deref() {
                write_secret_file(path, &format!("{secret}\n"))?;
                out.push_str(&format!("key_file: {} (mode 0600)\n", path.display()));
            } else {
                out.push_str(&format!("suiprivkey: {secret}\n"));
            }
            Ok(out)
        }
        KeyScheme::Ed25519 => {
            let signer = Ed25519Signer::generate().map_err(|err| err.to_string())?;
            let secret = signer.to_suiprivkey().map_err(|err| err.to_string())?;
            let pk_bytes = signer.public_key().as_bytes().len();
            let mut out = format!(
                "address: {}\nscheme: ed25519\npublic_key_bytes: {pk_bytes}\npost_quantum_safe: false\n",
                signer.address()
            );
            if let Some(path) = output_path.as_deref() {
                write_secret_file(path, &format!("{secret}\n"))?;
                out.push_str(&format!("key_file: {} (mode 0600)\n", path.display()));
            } else {
                out.push_str(&format!("suiprivkey: {secret}\n"));
            }
            Ok(out)
        }
        KeyScheme::Hybrid => {
            let hybrid = HybridPqMultisigSigner::generate().map_err(|err| err.to_string())?;
            let ed_secret = hybrid
                .ed25519()
                .to_suiprivkey()
                .map_err(|err| err.to_string())?;
            let pq_secret = hybrid
                .mldsa65()
                .to_suiprivkey()
                .map_err(|err| err.to_string())?;
            let ed_pk_bytes = hybrid.ed25519().public_key().as_bytes().len();
            let pq_pk_bytes = hybrid.mldsa65().public_key().as_bytes().len();
            let payload = format!(
                "{{\n  \"scheme\": \"hybrid_ed25519_mldsa65_2of2\",\n  \"threshold\": 2,\n  \"multisig_address\": \"{}\",\n  \"ed25519_address\": \"{}\",\n  \"mldsa65_address\": \"{}\",\n  \"ed25519_suiprivkey\": \"{ed_secret}\",\n  \"mldsa65_suiprivkey\": \"{pq_secret}\"\n}}\n",
                hybrid.address(),
                hybrid.ed25519().address(),
                hybrid.mldsa65().address(),
            );
            let mut out = format!(
                "address: {}\nscheme: hybrid (ed25519+mldsa65 2-of-2 multisig)\npublic_key_bytes: {} (ed25519={ed_pk_bytes}, mldsa65={pq_pk_bytes})\npost_quantum_safe: true\ned25519_address: {}\nmldsa65_address: {}\n",
                hybrid.address(),
                ed_pk_bytes + pq_pk_bytes,
                hybrid.ed25519().address(),
                hybrid.mldsa65().address(),
            );
            if let Some(path) = output_path.as_deref() {
                write_secret_file(path, &payload)?;
                out.push_str(&format!("key_file: {} (mode 0600)\n", path.display()));
            } else {
                out.push_str(&payload);
            }
            Ok(out)
        }
    }
}

fn run_inspect(args: &[String]) -> Result<String, String> {
    let mut key_file: Option<PathBuf> = None;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "-h" | "--help" => return Ok(USAGE.to_owned()),
            "--key-file" => {
                i += 1;
                let value = args
                    .get(i)
                    .ok_or_else(|| "missing path after --key-file".to_owned())?;
                key_file = Some(PathBuf::from(value));
            }
            other => {
                return Err(format!(
                    "unexpected argument `{other}` for `inspect`\n\n{USAGE}"
                ));
            }
        }
        i += 1;
    }

    let path = key_file.ok_or_else(|| "missing required `--key-file <PATH>`".to_owned())?;
    let raw = fs::read_to_string(&path)
        .map_err(|err| format!("cannot read key file {}: {err}", path.display()))?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(format!("key file {} is empty", path.display()));
    }

    if trimmed.starts_with('{') {
        let hybrid = parse_hybrid_json(trimmed)?;
        let ed_pk_bytes = hybrid.ed25519().public_key().as_bytes().len();
        let pq_pk_bytes = hybrid.mldsa65().public_key().as_bytes().len();
        return Ok(format!(
            "address: {}\nscheme: hybrid (ed25519+mldsa65 2-of-2 multisig)\npublic_key_bytes: {} (ed25519={ed_pk_bytes}, mldsa65={pq_pk_bytes})\npost_quantum_safe: true\ned25519_address: {}\nmldsa65_address: {}\n",
            hybrid.address(),
            ed_pk_bytes + pq_pk_bytes,
            hybrid.ed25519().address(),
            hybrid.mldsa65().address(),
        ));
    }

    let signer = if trimmed.starts_with("suiprivkey") {
        SuiAccountSigner::from_suiprivkey(trimmed)
    } else {
        SuiAccountSigner::from_base64(trimmed)
    }
    .map_err(|err| format!("invalid key in {}: {err}", path.display()))?;

    let (scheme_name, pk_bytes) = match &signer {
        SuiAccountSigner::MlDsa65(pq) => ("mldsa65", pq.public_key().as_bytes().len()),
        SuiAccountSigner::Ed25519(ed) => ("ed25519", ed.public_key().as_bytes().len()),
        SuiAccountSigner::HybridMultisig(h) => (
            "hybrid",
            h.ed25519().public_key().as_bytes().len() + h.mldsa65().public_key().as_bytes().len(),
        ),
    };

    Ok(format!(
        "address: {}\nscheme: {scheme_name}\npublic_key_bytes: {pk_bytes}\npost_quantum_safe: {}\n",
        signer.address(),
        signer.is_post_quantum()
    ))
}

fn write_secret_file(path: &Path, content: &str) -> Result<(), String> {
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    opts.mode(0o600);

    let mut file = opts
        .open(path)
        .map_err(|err| format!("cannot create key file {}: {err}", path.display()))?;
    file.write_all(content.as_bytes())
        .map_err(|err| format!("cannot write key file {}: {err}", path.display()))?;
    file.sync_all()
        .map_err(|err| format!("cannot flush key file {}: {err}", path.display()))?;
    Ok(())
}

fn parse_hybrid_json(json: &str) -> Result<HybridPqMultisigSigner, String> {
    let ed_key = extract_json_string(json, "ed25519_suiprivkey")
        .ok_or_else(|| "hybrid key JSON is missing `ed25519_suiprivkey`".to_owned())?;
    let pq_key = extract_json_string(json, "mldsa65_suiprivkey")
        .ok_or_else(|| "hybrid key JSON is missing `mldsa65_suiprivkey`".to_owned())?;

    let ed = Ed25519Signer::from_suiprivkey(&ed_key)
        .map_err(|err| format!("invalid `ed25519_suiprivkey` in hybrid key file: {err}"))?;
    let pq = MlDsa65Signer::from_suiprivkey(&pq_key)
        .map_err(|err| format!("invalid `mldsa65_suiprivkey` in hybrid key file: {err}"))?;
    let hybrid = HybridPqMultisigSigner::new(ed, pq);

    if let Some(expected) = extract_json_string(json, "multisig_address") {
        if expected != hybrid.address().to_string() {
            return Err(format!(
                "hybrid key file `multisig_address` ({expected}) does not match derived address ({})",
                hybrid.address()
            ));
        }
    }

    Ok(hybrid)
}

fn extract_json_string(json: &str, field: &str) -> Option<String> {
    let needle = format!("\"{field}\"");
    let start = json.find(&needle)?;
    let rest = &json[start + needle.len()..];
    let colon = rest.find(':')?;
    let after_colon = rest[colon + 1..].trim_start();
    let after_quote = after_colon.strip_prefix('"')?;
    let end_quote = after_quote.find('"')?;
    Some(after_quote[..end_quote].to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_path(name: &str) -> PathBuf {
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "monte-sui-account-test-{}-{id}-{name}",
            std::process::id()
        ))
    }

    fn s(items: &[&str]) -> Vec<String> {
        items.iter().map(|item| (*item).to_owned()).collect()
    }

    #[test]
    fn new_requires_output_or_stdout() {
        let err = run(&s(&["new"])).unwrap_err();
        assert!(err.contains("--output"), "{err}");
        assert!(err.contains("--stdout"), "{err}");
    }

    #[test]
    fn new_defaults_to_mldsa65_creates_0600_file_refuses_overwrite_and_inspects_cleanly() {
        let path = temp_path("mldsa65.key");
        let _ = fs::remove_file(&path);
        let path_str = path.to_string_lossy().into_owned();

        let created = run(&s(&["new", "--output", &path_str])).unwrap();
        assert!(created.contains("scheme: mldsa65"), "{created}");
        assert!(created.contains("public_key_bytes: 1952"), "{created}");
        assert!(created.contains("post_quantum_safe: true"), "{created}");
        assert!(!created.contains("suiprivkey1"), "{created}");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "key file must be mode 0600, got {mode:o}");
        }

        // Refuses to overwrite an existing key file.
        let overwrite_err = run(&s(&["new", "--output", &path_str])).unwrap_err();
        assert!(
            overwrite_err.contains("cannot create key file"),
            "{overwrite_err}"
        );

        // Secret written to file parses as ML-DSA-65 and matches inspected output.
        let secret = fs::read_to_string(&path).unwrap();
        let trimmed = secret.trim();
        assert!(trimmed.starts_with("suiprivkey1"));
        let signer = MlDsa65Signer::from_suiprivkey(trimmed).unwrap();

        let inspected = run(&s(&["inspect", "--key-file", &path_str])).unwrap();
        assert!(inspected.contains(&signer.address().to_string()), "{inspected}");
        assert!(inspected.contains("scheme: mldsa65"), "{inspected}");
        assert!(inspected.contains("public_key_bytes: 1952"), "{inspected}");
        assert!(inspected.contains("post_quantum_safe: true"), "{inspected}");
        assert!(
            !inspected.contains(trimmed),
            "inspect must NEVER print the secret key: {inspected}"
        );

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn new_ed25519_stdout_and_base64_inspect() {
        let out = run(&s(&["new", "--scheme", "ed25519", "--stdout"])).unwrap();
        assert!(out.contains("scheme: ed25519"), "{out}");
        assert!(out.contains("public_key_bytes: 32"), "{out}");
        assert!(out.contains("post_quantum_safe: false"), "{out}");
        let key_line = out
            .lines()
            .find_map(|l| l.strip_prefix("suiprivkey: "))
            .expect("stdout must include suiprivkey");
        let signer = Ed25519Signer::from_suiprivkey(key_line).unwrap();

        // Also test inspect on legacy Base64 keystore entry.
        let path = temp_path("ed25519.b64");
        let _ = fs::remove_file(&path);
        let b64 = signer.to_base64();
        write_secret_file(&path, &format!("{b64}\n")).unwrap();
        let inspected = run(&s(&["inspect", "--key-file", &path.to_string_lossy()])).unwrap();
        assert!(inspected.contains(&signer.address().to_string()), "{inspected}");
        assert!(inspected.contains("scheme: ed25519"), "{inspected}");
        assert!(inspected.contains("public_key_bytes: 32"), "{inspected}");
        assert!(inspected.contains("post_quantum_safe: false"), "{inspected}");
        assert!(!inspected.contains(&b64), "{inspected}");

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn new_hybrid_writes_json_keyfile_and_inspects_without_leaking_secrets() {
        let path = temp_path("hybrid.json");
        let _ = fs::remove_file(&path);
        let path_str = path.to_string_lossy().into_owned();

        let created = run(&s(&["new", "--scheme", "hybrid", "--output", &path_str])).unwrap();
        assert!(created.contains("scheme: hybrid"), "{created}");
        assert!(created.contains("post_quantum_safe: true"), "{created}");
        assert!(!created.contains("suiprivkey1"), "{created}");

        let content = fs::read_to_string(&path).unwrap();
        assert!(content.contains("\"ed25519_suiprivkey\""), "{content}");
        assert!(content.contains("\"mldsa65_suiprivkey\""), "{content}");
        assert!(content.contains("\"multisig_address\""), "{content}");

        let inspected = run(&s(&["inspect", "--key-file", &path_str])).unwrap();
        assert!(inspected.contains("scheme: hybrid"), "{inspected}");
        assert!(inspected.contains("post_quantum_safe: true"), "{inspected}");
        assert!(!inspected.contains("suiprivkey1"), "{inspected}");

        let _ = fs::remove_file(&path);
    }
}
