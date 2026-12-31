//! The welcome frame: a `status` session message with `status: "server_info"`.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::PROTOCOL_VERSION;

pub use crate::daemon_status::{SandboxConfig, SandboxMode, SandboxStatus};

/// Every permission a session can hold. An owner (no password, or the right
/// one) holds all of them.
pub const OWNER_PERMISSIONS: &[&str] = &[
    "daemon.read",
    "daemon.manage",
    "tunnel.manage",
    "access.manage",
    "workspace.read",
    "workspace.write",
    "workspace.manage",
    "automation.manage",
    "hub.execute",
];

/// `server_info.features` names. Clients gate a feature on its flag and tell
/// the user to update the host when it is missing, so a daemon must only
/// advertise what it implements. Paseo 0.11 advertises about 85 flags; these
/// are the ones Burrow implements, or will, with the phase that brings them.
pub mod feature {
    // P0
    pub const OWNED_SUBSCRIPTIONS: &str = "ownedSubscriptions";
    pub const DIRECTORY_SYNC: &str = "directorySync";
    pub const SELECTIVE_AGENT_TIMELINE: &str = "selectiveAgentTimeline";
    pub const EXPLICIT_EVENT_SUBSCRIPTIONS: &str = "explicitEventSubscriptions";
    pub const PROJECT_LIST: &str = "projectList";
    pub const WORKSPACE_LABELS: &str = "workspaceLabels";
    /// Paseo 0.12: background workspaces stay out of directory reads and
    /// pushes unless a client sends `includeBackground`.
    pub const BACKGROUND_WORKSPACES: &str = "backgroundWorkspaces";
    /// `project.add.request`. Paseo's app adds projects only when the daemon
    /// also advertises `stableProjectIdentity`.
    pub const PROJECT_ADD: &str = "projectAdd";
    /// Project keys are Paseo's (`remote:<host>/<path>`, else
    /// `host:<serverId>:<path>`), so one repository joins across hosts.
    pub const STABLE_PROJECT_IDENTITY: &str = "stableProjectIdentity";
    /// `project.create_directory.request`.
    pub const PROJECT_CREATE_DIRECTORY: &str = "projectCreateDirectory";
    /// `project.remove.request` (Paseo since 0.1.97).
    pub const PROJECT_REMOVE: &str = "projectRemove";
    /// `0x31` chunked framing in both directions, negotiated by hello
    /// capability `binary_chunking_v1`.
    pub const BINARY_CHUNKING_V1: &str = "binaryChunkingV1";
    /// `fs.entry.create.request` (exclusive file create and directory mkdir).
    pub const FS_ENTRY_OPS: &str = "fsEntryOps";
    /// `fs.file.write.request`: atomic edits with revision/timestamp guards.
    pub const WORKSPACE_FILE_EDITING: &str = "workspaceFileEditing";
    /// `fs.file.write.request` accepts `contentEncoding: "base64"`.
    pub const FILE_BYTE_WRITES: &str = "fileByteWrites";
    /// Workspaces are identified by id, several to a directory:
    /// `workspace.create.request` always makes a new one.
    pub const WORKSPACE_MULTIPLICITY: &str = "workspaceMultiplicity";
    /// Paseo 0.12: `send_agent_message_request` takes `sourceAgentId`, the
    /// agent sending it. Paseo's CLI refuses to send from inside an agent
    /// without it ("Update the Paseo host to send messages with agent
    /// provenance").
    pub const AGENT_MESSAGE_PROVENANCE: &str = "agentMessageProvenance";
    /// Paseo 0.13: workspaces carry `createdAt` and `lastUserMessageAt`.
    /// The app sorts by them only when every host advertises this.
    pub const WORKSPACE_SORT_TIMES: &str = "workspaceSortTimes";
    /// `workspace.setup.subscribe.request` and workspaces' `setupStatus`:
    /// Paseo 0.13's setup panel needs it ("Update the host to view
    /// workspace setup details").
    pub const WORKSPACE_SETUP_OBSERVATION: &str = "workspaceSetupObservation";
    /// Timeline pages keep turns whole on request (`wholeTurns`), which
    /// Paseo 0.14's app needs to fold finished turns.
    pub const WHOLE_TURN_TIMELINE: &str = "wholeTurnTimeline";
    /// `daemon.get_status.request`, which `paseo status` and `paseo daemon
    /// status` need ("Update the host to read daemon status" without it).
    /// Paseo's CLI then also asks for `daemon.get_pairing_offer`.
    pub const DAEMON_STATUS_RPC: &str = "daemonStatusRpc";
    /// `push.unregister.request`: Paseo's app drops its push token from a
    /// host when notifications are turned off, on a host that says so.
    pub const PUSH_TOKEN_REVOCATION: &str = "pushTokenRevocation";
    /// `project.suggestions.request`: Paseo 0.15's first-run setup suggests
    /// the folders agents already ran in, from a host that says so.
    pub const PROJECT_SUGGESTIONS: &str = "projectSuggestions";
    /// `fetch_recent_provider_sessions_request` and `import_agent_request`
    /// take a workspace: Paseo's import sheet, opened from a workspace, lists
    /// the sessions that ran in its folder and imports them into it. From a
    /// host without the flag it says to update the host.
    pub const IMPORT_SESSION_WORKSPACE_TARGET: &str = "importSessionWorkspaceTarget";
    /// `fetch_recent_provider_sessions_request` takes a `query`: the import
    /// sheet shows its search box only for a host that says so.
    pub const IMPORT_SESSION_SEARCH: &str = "importSessionSearch";
    /// Burrow's own: it takes a Reef as its router to the rest of the fleet
    /// (`burrow.fleet.*` messages), so its agents can message agents on
    /// other hosts when that Reef allows it. Paseo's apps ignore it.
    pub const FLEET_ROUTING: &str = "burrowFleetRouting";
    /// Burrow's own: `send_agent_message_request` takes `sourceName`, a
    /// sender outside Burrow (`burrow send --from`). A daemon without it
    /// takes such a prompt as its user's, so `--from` is refused there.
    pub const MESSAGE_SOURCE_NAME: &str = "burrowMessageSourceName";
    /// Paseo 0.17.2: an agent's `send_agent_message_request` takes
    /// `activeTurnBehavior` `steer`, `queue` or `interrupt`, and an agent's
    /// unset behaviour steers (queues where the provider cannot steer).
    /// Paseo's CLI refuses `--behavior steer` from inside an agent on a host
    /// without it (`websocket-server.ts:2518-2519` at v0.19.1).
    pub const AGENT_ACTIVE_TURN_BEHAVIORS: &str = "agentActiveTurnBehaviors";
    /// Paseo 0.18.2: a person's prompt takes `activeTurnBehavior: "queue"`,
    /// and waits in the host's queue for the running turn to end
    /// (`websocket-server.ts:2520-2521`).
    pub const NON_AGENT_MESSAGE_QUEUE: &str = "nonAgentMessageQueue";
    /// Paseo 0.18.2: the host queues agents' messages, saved, and serves
    /// the queue (`agent.queue.sync`, `agent.queue.update`,
    /// `agent.queue.withdraw`, `agent.queue.promote`), and a send's reply
    /// carries its receipt (`websocket-server.ts:2522-2523`).
    pub const AGENT_MESSAGE_QUEUE: &str = "agentMessageQueue";
    /// Paseo 0.19: `agent.provider.switch.request` moves a chat to another
    /// provider, keeping its conversation (`websocket-server.ts:2422-2423`
    /// at v0.19.1, which always sets it).
    pub const PROVIDER_SWITCHING: &str = "providerSwitching";
    // P1
    pub const PROVIDERS_SNAPSHOT: &str = "providersSnapshot";
    pub const CREATION_LIFECYCLE: &str = "creationLifecycle";
    pub const AGENT_THINKING_UPDATE: &str = "agentThinkingUpdate";
    pub const CANONICAL_SUBMITTED_PROMPTS: &str = "canonicalSubmittedPrompts";
    /// Workspace terminals: Paseo's app shows a workspace's terminals and
    /// makes new ones with its `workspaceId`.
    pub const WORKSPACE_TERMINALS: &str = "workspaceTerminals";
    /// `subscribe_terminal_request` takes `restore` (live, the visible
    /// screen with some history, or all of it). crusteo sends it only to a
    /// host that says so.
    pub const TERMINAL_RESTORE_MODES: &str = "terminal-restore-modes";
    /// A resize says whether it claims the terminal's size or only updates
    /// it from the client that holds it.
    pub const TERMINAL_SIZE_OWNERSHIP: &str = "terminal-size-ownership";
    /// Review's "All changes": `subscribe_checkout_diff_request` with
    /// `compare.mode` `"all"`. Without it the app says to update the host
    /// and does not ask. Paseo 0.12.
    pub const CHECKOUT_DIFF_ALL: &str = "checkoutDiffAll";
    /// `fetch_agent_history_request` takes `archivedOnly`,
    /// `excludeSubagents` and the `archived_at` sort: Paseo 0.21's app lists
    /// a workspace's archived agents only from a host that says so.
    pub const ARCHIVED_AGENTS_FILTER: &str = "archivedAgentsFilter";
    /// `workspace.archive.list.request`: Paseo 0.21's app finds archived
    /// workspaces with it. Its rows offer to unarchive without looking at
    /// `workspaceRecovery`, so a host has both or neither.
    pub const WORKSPACE_ARCHIVE_LIST: &str = "workspaceArchiveList";
    /// The latest archives as synced collections, which Paseo 0.21.3's app
    /// holds so its archive opens at once.
    pub const ARCHIVE_HEADS: &str = "archiveHeads";
    /// Provider subagents: `agent.provider_subagents.list.request`.
    pub const PROVIDER_SUBAGENTS: &str = "providerSubagents";
    /// Rows carry `parentSubagentId` for nested subagents.
    pub const PROVIDER_SUBAGENT_NESTING: &str = "providerSubagentNesting";
    /// `agent.provider_subagents.clear.request`: clears terminal rows.
    pub const PROVIDER_SUBAGENT_CLEAR: &str = "providerSubagentClear";
    /// `agent.provider_subagents.archive.request` and `archivedAt` on rows.
    pub const PROVIDER_SUBAGENT_ARCHIVE: &str = "providerSubagentArchive";
    /// `agent.provider_subagents.timeline.get.request` serves projected rows.
    pub const PROJECTED_SUBAGENT_TIMELINE: &str = "projectedSubagentTimeline";
    /// `workspace.recovery.inspect.request` and `.restore.request`: an
    /// archived workspace opened in Paseo's app says what unarchiving it
    /// takes, and does it.
    pub const WORKSPACE_RECOVERY: &str = "workspaceRecovery";

    /// `agent.provider_subagents.control.request`.
    pub const PROVIDER_SUBAGENT_CONTROL: &str = "providerSubagentControl";
    /// `agent.steer.withdraw.request` and `waitingSteers`.
    pub const STEER_TRACKING: &str = "steerTracking";
    /// `checkout.commits.graph.request` (Paseo 0.21.6's commit explorer).
    pub const COMMIT_GRAPH: &str = "commitGraph";
    /// `daemon.get_status.response.sandbox` (Paseo 0.15.3 host settings).
    pub const SANDBOX_STATUS: &str = "sandboxStatus";
    /// Host-level usage reports from the built-in sources.
    pub const USAGE_SOURCES: &str = "usageSources";
    /// Legacy `provider.usage.list.request`, over the same registry.
    pub const PROVIDER_USAGE_LIST: &str = "providerUsageList";
    /// `status.usage_report_changed` live observations.
    pub const USAGE_REPORT_UPDATES: &str = "usageReportUpdates";
    /// Agent profiles in daemon config (`agentProfiles`) and the config RPCs.
    pub const AGENT_PROFILES: &str = "agentProfiles";
    /// `agent.config.apply.request`: a whole agent config bundle in one call.
    pub const AGENT_CONFIG_APPLY: &str = "agentConfigApply";
    /// The daemon has accounts and access RPCs (`access.*`).
    pub const DAEMON_ACCOUNTS: &str = "daemonAccounts";
    /// Host password and invite policy are independent: protected mode can be
    /// turned on or off while a password is configured.
    pub const INDEPENDENT_HOST_PASSWORD: &str = "independentHostPassword";
    /// `uploaded_file` attachments with `role: "image"` are read as vision
    /// input rather than rendered as plain file text.
    pub const UPLOADED_IMAGE_ATTACHMENTS: &str = "uploadedImageAttachments";
}

/// The P0 feature set, Paseo 0.12's background workspaces, adding and
/// removing projects, and adding workspaces.
pub const P0_FEATURES: &[&str] = &[
    feature::OWNED_SUBSCRIPTIONS,
    feature::DIRECTORY_SYNC,
    feature::SELECTIVE_AGENT_TIMELINE,
    feature::EXPLICIT_EVENT_SUBSCRIPTIONS,
    feature::PROJECT_LIST,
    feature::WORKSPACE_LABELS,
    feature::BACKGROUND_WORKSPACES,
    feature::PROJECT_ADD,
    feature::STABLE_PROJECT_IDENTITY,
    feature::PROJECT_CREATE_DIRECTORY,
    feature::PROJECT_REMOVE,
    feature::BINARY_CHUNKING_V1,
    feature::FS_ENTRY_OPS,
    feature::WORKSPACE_FILE_EDITING,
    feature::FILE_BYTE_WRITES,
    feature::WORKSPACE_MULTIPLICITY,
    feature::AGENT_MESSAGE_PROVENANCE,
    feature::WORKSPACE_SORT_TIMES,
    feature::WORKSPACE_SETUP_OBSERVATION,
    // Paseo's app reads tools and models only from a host that says so: its
    // pickers stayed on "Loading..." without it.
    feature::PROVIDERS_SNAPSHOT,
    feature::WHOLE_TURN_TIMELINE,
    feature::DAEMON_STATUS_RPC,
    // `set_agent_thinking_request`; `paseo agent update --thinking` refuses
    // without the flag.
    feature::AGENT_THINKING_UPDATE,
    feature::PUSH_TOKEN_REVOCATION,
    feature::PROJECT_SUGGESTIONS,
    feature::IMPORT_SESSION_WORKSPACE_TARGET,
    feature::IMPORT_SESSION_SEARCH,
    feature::WORKSPACE_TERMINALS,
    feature::TERMINAL_RESTORE_MODES,
    feature::TERMINAL_SIZE_OWNERSHIP,
    feature::CHECKOUT_DIFF_ALL,
    feature::FLEET_ROUTING,
    feature::MESSAGE_SOURCE_NAME,
    // Paseo 0.19.1's host queue (crusteo 0.3.0, M4).
    feature::AGENT_ACTIVE_TURN_BEHAVIORS,
    feature::NON_AGENT_MESSAGE_QUEUE,
    feature::AGENT_MESSAGE_QUEUE,
    // Paseo 0.19.1's provider switching (crusteo 0.3.0, M7).
    feature::PROVIDER_SWITCHING,
    // Paseo 0.21's archive (crusteo 0.3.1).
    feature::ARCHIVED_AGENTS_FILTER,
    feature::WORKSPACE_ARCHIVE_LIST,
    feature::ARCHIVE_HEADS,
    feature::WORKSPACE_RECOVERY,
    // Fork-delta: sandbox status, commit graph, provider subagents,
    // tracked steers, Pi bridge control and usage reports.
    feature::SANDBOX_STATUS,
    feature::COMMIT_GRAPH,
    feature::PROVIDER_SUBAGENTS,
    feature::PROVIDER_SUBAGENT_NESTING,
    feature::PROVIDER_SUBAGENT_CLEAR,
    feature::PROVIDER_SUBAGENT_ARCHIVE,
    feature::PROJECTED_SUBAGENT_TIMELINE,
    feature::PROVIDER_SUBAGENT_CONTROL,
    feature::STEER_TRACKING,
    feature::USAGE_SOURCES,
    feature::PROVIDER_USAGE_LIST,
    feature::USAGE_REPORT_UPDATES,
    // Agent profiles and config RPCs.
    feature::AGENT_PROFILES,
    feature::AGENT_CONFIG_APPLY,
    // Invite access control, including independent host passwords.
    feature::DAEMON_ACCOUNTS,
    feature::INDEPENDENT_HOST_PASSWORD,
    feature::UPLOADED_IMAGE_ATTACHMENTS,
];

/// `server_info.currentAccount`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CurrentAccount {
    pub id: String,
    pub label: String,
    /// Serialized as `null` when the account has no avatar revision.
    pub avatar_revision: Option<String>,
}

impl CurrentAccount {
    pub fn new(
        id: impl Into<String>,
        label: impl Into<String>,
        avatar_revision: Option<String>,
    ) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            avatar_revision,
        }
    }
}

/// `ServerInfoStatusPayloadSchema`.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerInfo {
    pub status: &'static str,
    pub protocol_version: u32,
    pub server_id: String,
    pub hostname: Option<String>,
    pub version: Option<String>,
    /// Build commit reported by the daemon, absent on a daemon from before
    /// the fork's `commit` field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<String>,
    pub permissions: Vec<String>,
    pub desktop_managed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password_configured: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password_managed_by_env: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_credential_auth: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_account: Option<CurrentAccount>,
    /// Always on the wire: `null` when the connection was admitted without a
    /// device credential.
    #[serde(default)]
    pub current_credential_id: Option<String>,
    pub features: Map<String, Value>,
}

impl ServerInfo {
    pub fn new(server_id: impl Into<String>, hostname: Option<String>, version: &str) -> Self {
        Self {
            status: "server_info",
            protocol_version: PROTOCOL_VERSION,
            server_id: server_id.into(),
            hostname,
            version: Some(version.to_string()),
            commit: None,
            permissions: OWNER_PERMISSIONS.iter().map(|p| p.to_string()).collect(),
            desktop_managed: false,
            password_configured: None,
            password_managed_by_env: None,
            local_credential_auth: None,
            current_account: None,
            current_credential_id: None,
            features: P0_FEATURES
                .iter()
                .map(|name| (name.to_string(), Value::Bool(true)))
                .collect(),
        }
    }

    /// Reports the build commit; blank or missing commits are `"unknown"`.
    pub fn with_commit(mut self, commit: impl AsRef<str>) -> Self {
        let commit = commit.as_ref().trim();
        self.commit = Some(if commit.is_empty() {
            "unknown".to_string()
        } else {
            commit.to_string()
        });
        self
    }

    pub fn with_password_configured(mut self, value: bool) -> Self {
        self.password_configured = Some(value);
        self
    }

    pub fn with_password_managed_by_env(mut self, value: bool) -> Self {
        self.password_managed_by_env = Some(value);
        self
    }

    pub fn with_local_credential_auth(mut self, value: bool) -> Self {
        self.local_credential_auth = Some(value);
        self
    }

    pub fn with_current_account(mut self, account: CurrentAccount) -> Self {
        self.current_account = Some(account);
        self
    }

    pub fn with_current_credential_id(mut self, id: Option<String>) -> Self {
        self.current_credential_id = id;
        self
    }

    /// The whole frame, ready to send.
    pub fn frame(&self) -> Value {
        crate::envelope::session("status", self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_has_the_shape_clients_wait_for() {
        let frame = ServerInfo::new("srv_test", Some("example-host".into()), "0.1.0").frame();
        let payload = &frame["message"]["payload"];
        assert_eq!(frame["message"]["type"], "status");
        assert_eq!(payload["status"], "server_info");
        assert_eq!(payload["protocolVersion"], 1);
        assert_eq!(payload["serverId"], "srv_test");
        assert_eq!(payload["features"]["directorySync"], true);
        assert_eq!(payload["features"]["backgroundWorkspaces"], true);
        assert_eq!(payload["features"]["projectAdd"], true);
        assert_eq!(payload["features"]["stableProjectIdentity"], true);
        assert_eq!(payload["features"]["projectRemove"], true);
        assert_eq!(payload["features"]["binaryChunkingV1"], true);
        assert_eq!(payload["features"]["fsEntryOps"], true);
        assert_eq!(payload["features"]["workspaceFileEditing"], true);
        assert_eq!(payload["features"]["fileByteWrites"], true);
        assert_eq!(payload["features"]["agentMessageProvenance"], true);
        assert_eq!(payload["features"]["daemonStatusRpc"], true);
        assert_eq!(payload["features"]["agentThinkingUpdate"], true);
        assert_eq!(payload["features"]["pushTokenRevocation"], true);
        assert_eq!(payload["features"]["importSessionWorkspaceTarget"], true);
        assert_eq!(payload["features"]["importSessionSearch"], true);
        assert_eq!(payload["features"]["checkoutDiffAll"], true);
        assert_eq!(payload["features"]["sandboxStatus"], true);
        assert_eq!(payload["features"]["commitGraph"], true);
        assert_eq!(payload["features"]["providerSubagentControl"], true);
        for queue in [
            "agentActiveTurnBehaviors",
            "nonAgentMessageQueue",
            "agentMessageQueue",
        ] {
            assert_eq!(payload["features"][queue], true, "{queue}");
        }
        assert_eq!(payload["features"]["providerSwitching"], true);
        for archive in [
            "archivedAgentsFilter",
            "workspaceArchiveList",
            "archiveHeads",
            "workspaceRecovery",
        ] {
            assert_eq!(payload["features"][archive], true, "{archive}");
        }
        for usage in [
            "usageSources",
            "providerUsageList",
            "usageReportUpdates",
            "sandboxStatus",
        ] {
            assert_eq!(payload["features"][usage], true, "{usage}");
        }
        for flag in [
            "providerSubagents",
            "providerSubagentNesting",
            "providerSubagentClear",
            "providerSubagentArchive",
            "projectedSubagentTimeline",
        ] {
            assert_eq!(payload["features"][flag], true, "{flag}");
        }
        assert_eq!(payload["features"]["providerSubagentControl"], true);
        assert_eq!(payload["features"]["steerTracking"], true);
        assert_eq!(payload["permissions"].as_array().unwrap().len(), 9);
        assert!(payload.as_object().unwrap().get("commit").is_none());
    }

    #[test]
    fn commit_serializes_when_present_and_unknown_when_blank() {
        let frame = ServerInfo::new("srv", None, "0.1.0")
            .with_commit("abc123")
            .frame();
        assert_eq!(frame["message"]["payload"]["commit"], "abc123");
        let frame = ServerInfo::new("srv", None, "0.1.0")
            .with_commit("  ")
            .frame();
        assert_eq!(frame["message"]["payload"]["commit"], "unknown");
    }

    #[test]
    fn access_fields_are_optional_and_credential_id_is_always_present() {
        let payload = ServerInfo::new("srv", None, "0.1.0").frame();
        let payload = &payload["message"]["payload"];
        for field in [
            "passwordConfigured",
            "passwordManagedByEnv",
            "localCredentialAuth",
            "currentAccount",
        ] {
            assert!(payload.get(field).is_none(), "{field} must be omitted");
        }
        assert_eq!(payload.get("currentCredentialId"), Some(&Value::Null));
        assert_eq!(payload["features"]["agentProfiles"], true);
        assert_eq!(payload["features"]["agentConfigApply"], true);
        assert_eq!(payload["features"]["daemonAccounts"], true);
        assert_eq!(payload["features"]["independentHostPassword"], true);
        assert_eq!(payload["features"]["uploadedImageAttachments"], true);
    }

    #[test]
    fn access_fields_serialize_when_set() {
        let frame = ServerInfo::new("srv", None, "0.1.0")
            .with_password_configured(true)
            .with_password_managed_by_env(false)
            .with_local_credential_auth(true)
            .with_current_account(CurrentAccount::new("owner", "Owner", None))
            .with_current_credential_id(Some("cred_1".into()))
            .frame();
        let payload = &frame["message"]["payload"];
        assert_eq!(payload["passwordConfigured"], true);
        assert_eq!(payload["passwordManagedByEnv"], false);
        assert_eq!(payload["localCredentialAuth"], true);
        assert_eq!(
            payload["currentAccount"],
            serde_json::json!({"id": "owner", "label": "Owner", "avatarRevision": null})
        );
        assert_eq!(payload["currentCredentialId"], "cred_1");

        let with_avatar = ServerInfo::new("srv", None, "0.1.0")
            .with_current_account(CurrentAccount::new("acc_2", "Laptop", Some("rev_1".into())))
            .frame();
        assert_eq!(
            with_avatar["message"]["payload"]["currentAccount"]["avatarRevision"],
            "rev_1"
        );
    }
}
