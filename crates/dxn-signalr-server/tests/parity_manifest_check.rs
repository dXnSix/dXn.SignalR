//! Validates `tests/parity/test-parity-manifest.json` against every Wave 1 parity invariant:
//! - Exactly 797 upstream test entries matching upstream ASP.NET Core SignalR commit
//!   `d9f12370740b5a2a09b9f878d7ce77bf9c02dbb3`.
//! - Zero duplicate `(upstream_file, upstream_test)` pairs.
//! - Zero duplicate `(rust_crate, rust_test)` pairs among `"ported"` entries.
//! - Every `"ported"` entry has non-empty `rust_crate`, non-empty `rust_test`, `exclusion_reason: null`,
//!   and a matching `fn <test_name>(` present in `crates/<rust_crate>/tests/<binary>.rs`.
//! - Every `"excluded"` entry has `rust_crate: null`, `rust_test: null`, and a non-empty
//!   `.NET`-runtime-only `exclusion_reason`.

use std::{
    collections::{HashMap, HashSet},
    fs,
    path::PathBuf,
};

use serde::Deserialize;

#[derive(Debug, Deserialize)]
struct ParityManifest {
    upstream_repo: String,
    upstream_commit: String,
    upstream_total_tests: usize,
    entries: Vec<ParityEntry>,
}

#[derive(Debug, Deserialize)]
struct ParityEntry {
    upstream_project: String,
    upstream_file: String,
    upstream_test: String,
    kind: String,
    status: String,
    rust_crate: Option<String>,
    rust_test: Option<String>,
    exclusion_reason: Option<String>,
}

fn repo_root() -> PathBuf {
    // CARGO_MANIFEST_DIR is `<repo>/crates/dxn-signalr-server`.
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates dir")
        .parent()
        .expect("repo root")
        .to_path_buf()
}

#[test]
fn parity_manifest_covers_all_797_upstream_tests_without_duplicates_or_missing_rust_tests() {
    let root = repo_root();
    let manifest_path = root
        .join("tests")
        .join("parity")
        .join("test-parity-manifest.json");
    let raw = fs::read_to_string(&manifest_path)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", manifest_path.display()));
    let manifest: ParityManifest =
        serde_json::from_str(&raw).expect("test-parity-manifest.json must be valid JSON");

    assert_eq!(
        manifest.upstream_repo,
        "https://github.com/dotnet/aspnetcore"
    );
    assert_eq!(
        manifest.upstream_commit,
        "d9f12370740b5a2a09b9f878d7ce77bf9c02dbb3"
    );
    assert_eq!(manifest.upstream_total_tests, 797);
    assert_eq!(
        manifest.entries.len(),
        797,
        "manifest must contain exactly 797 upstream test entries"
    );

    let mut seen_upstream: HashSet<(String, String)> = HashSet::new();
    let mut seen_rust: HashSet<(String, String)> = HashSet::new();
    let mut file_cache: HashMap<PathBuf, String> = HashMap::new();
    let mut ported_count = 0usize;
    let mut excluded_count = 0usize;

    for entry in &manifest.entries {
        assert!(
            !entry.upstream_project.trim().is_empty(),
            "upstream_project must not be empty"
        );
        assert!(
            !entry.upstream_file.trim().is_empty(),
            "upstream_file must not be empty"
        );
        assert!(
            !entry.upstream_test.trim().is_empty(),
            "upstream_test must not be empty"
        );
        assert!(
            matches!(entry.kind.as_str(), "fact" | "theory"),
            "unexpected kind '{}' for {}",
            entry.kind,
            entry.upstream_test
        );

        let upstream_key = (entry.upstream_file.clone(), entry.upstream_test.clone());
        assert!(
            seen_upstream.insert(upstream_key.clone()),
            "duplicate (upstream_file, upstream_test) entry: {upstream_key:?}"
        );

        match entry.status.as_str() {
            "ported" => {
                ported_count += 1;
                let crate_name = entry
                    .rust_crate
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| {
                        panic!("ported entry '{}' missing rust_crate", entry.upstream_test)
                    });
                let rust_test = entry
                    .rust_test
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| {
                        panic!("ported entry '{}' missing rust_test", entry.upstream_test)
                    });
                assert!(
                    entry.exclusion_reason.is_none(),
                    "ported entry '{}' must have exclusion_reason = null",
                    entry.upstream_test
                );
                let rust_key = (crate_name.to_string(), rust_test.to_string());
                assert!(
                    seen_rust.insert(rust_key.clone()),
                    "duplicate (rust_crate, rust_test) mapping: {rust_key:?}"
                );

                // Verify the target Rust test file exists and declares the exact test function.
                let mut parts = rust_test.split("::");
                let test_bin = parts.next().expect("test binary prefix");
                let fn_name = rust_test.rsplit("::").next().expect("test function name");
                let test_file = root
                    .join("crates")
                    .join(crate_name)
                    .join("tests")
                    .join(format!("{test_bin}.rs"));
                let contents = file_cache.entry(test_file.clone()).or_insert_with(|| {
                    fs::read_to_string(&test_file).unwrap_or_else(|e| {
                        panic!(
                            "missing Rust test file {} referenced by '{}': {e}",
                            test_file.display(),
                            entry.upstream_test
                        )
                    })
                });
                let sync_sig = format!("fn {fn_name}(");
                let async_sig = format!("async fn {fn_name}(");
                assert!(
                    contents.contains(&sync_sig) || contents.contains(&async_sig),
                    "test function `{fn_name}` (for upstream '{}') not found in {}",
                    entry.upstream_test,
                    test_file.display()
                );
            }
            "excluded" => {
                excluded_count += 1;
                assert!(
                    entry.rust_crate.is_none(),
                    "excluded entry '{}' must have rust_crate = null",
                    entry.upstream_test
                );
                assert!(
                    entry.rust_test.is_none(),
                    "excluded entry '{}' must have rust_test = null",
                    entry.upstream_test
                );
                let reason = entry
                    .exclusion_reason
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| {
                        panic!(
                            "excluded entry '{}' must include a non-empty exclusion_reason",
                            entry.upstream_test
                        )
                    });
                assert!(
                    reason.len() >= 10,
                    "exclusion_reason too terse for '{}': {reason}",
                    entry.upstream_test
                );
            }
            other => panic!(
                "invalid status '{other}' for '{}'; expected 'ported' or 'excluded'",
                entry.upstream_test
            ),
        }
    }

    assert_eq!(ported_count + excluded_count, 797);
    assert_eq!(ported_count, 738);
    assert_eq!(excluded_count, 59);
}
