//! `daemon.get_status` payload fields added for the fork: the build commit
//! and the sandbox the daemon runs under.

use serde::{Deserialize, Serialize};

pub const GET_STATUS_REQUEST: &str = "daemon.get_status.request";
pub const GET_STATUS_RESPONSE: &str = "daemon.get_status.response";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SandboxMode {
    Seatbelt,
    Off,
}

/// `sandbox.json` as reported on `daemon.get_status`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SandboxConfig {
    pub enabled: bool,
    pub write: Vec<String>,
    pub read: Vec<String>,
    pub deny: Vec<String>,
    pub allow_keychain: bool,
}

/// `daemon.get_status.response.payload.sandbox`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SandboxStatus {
    pub mode: SandboxMode,
    pub hash: Option<String>,
    pub config_file: String,
    pub config: Option<SandboxConfig>,
    pub config_error: Option<String>,
    pub restart_required: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn sandbox_status_serializes_nullable_fields_as_null() {
        let status = SandboxStatus {
            mode: SandboxMode::Seatbelt,
            hash: Some("abc123".into()),
            config_file: "/cfg/sandbox.json".into(),
            config: Some(SandboxConfig {
                enabled: true,
                write: vec!["~/code".into()],
                read: vec![],
                deny: vec![],
                allow_keychain: true,
            }),
            config_error: None,
            restart_required: false,
        };
        let wire = serde_json::to_value(&status).unwrap();
        assert_eq!(
            wire,
            json!({
                "mode": "seatbelt", "hash": "abc123",
                "configFile": "/cfg/sandbox.json",
                "config": {"enabled": true, "write": ["~/code"], "read": [],
                           "deny": [], "allowKeychain": true},
                "configError": null, "restartRequired": false,
            })
        );
        assert_eq!(
            serde_json::from_value::<SandboxStatus>(wire).unwrap(),
            status
        );

        let unknown = SandboxStatus {
            mode: SandboxMode::Off,
            hash: None,
            config_file: "/cfg/sandbox.json".into(),
            config: None,
            config_error: Some("invalid JSON".into()),
            restart_required: false,
        };
        let wire = serde_json::to_value(&unknown).unwrap();
        assert!(wire["hash"].is_null());
        assert!(wire["config"].is_null());
        assert_eq!(wire["configError"], "invalid JSON");
        assert_eq!(wire["mode"], "off");
        assert_eq!(
            serde_json::from_value::<SandboxStatus>(wire).unwrap(),
            unknown
        );
    }
}
