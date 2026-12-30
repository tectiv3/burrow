//! The provider-subagent golden payloads live in this repo, byte-identical to
//! the copies in paseo-native and paseo, and their checksums are checked here.

use std::path::PathBuf;

use sha2::{Digest, Sha256};

fn fixture_dir() -> PathBuf {
    fixtures().join("provider-subagents")
}

fn fixtures() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
}

#[test]
fn provider_subagent_goldens_match_their_checksum_manifest() {
    let dir = fixture_dir();
    let manifest = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    let mut entries = Vec::new();
    for line in manifest.lines().filter(|line| !line.trim().is_empty()) {
        let (hash, name) = line.split_once("  ").expect("sha256sum line");
        let bytes = std::fs::read(dir.join(name)).expect(name);
        let actual = Sha256::digest(&bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        assert_eq!(actual, hash, "{name}");
        entries.push(name.to_string());
    }
    entries.sort();
    assert_eq!(
        entries,
        [
            "provider-subagent-control-refusal-coded.json",
            "provider-subagent-control-refusal.json",
            "provider-subagent-control-success.json",
            "provider-subagent-list.json",
            "provider-subagent-statuses.json",
        ]
    );
}

#[test]
fn provider_subagent_list_golden_keeps_its_shape() {
    let value: serde_json::Value = serde_json::from_slice(
        &std::fs::read(fixture_dir().join("provider-subagent-list.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(value["type"], "agent.provider_subagents.list.response");
    let rows = value["payload"]["subagents"].as_array().unwrap();
    assert_eq!(rows.len(), 10);
    assert!(rows.iter().all(|row| row["provider"] == "pi"));
    assert_eq!(
        rows.iter().filter(|row| row["status"] == "running").count(),
        1
    );
    for row in rows {
        assert_eq!(row["toolCallId"], row["id"]);
        assert_eq!(row["cwd"], serde_json::Value::Null);
        if row["status"] != "running" {
            assert_eq!(row["capabilities"], serde_json::json!([]));
        }
    }
}
