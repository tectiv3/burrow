//! Invite access control RPCs, matching `packages/protocol/src/access.ts`
//! in `@getpaseo/protocol` 0.23.0.
//!
//! Request and response structs model the session message payloads: the
//! request structs include `requestId` and ignore the outer `type`, while the
//! response structs are the `payload` objects of the matching responses.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// A credential's key algorithm; the protocol has only Ed25519.
pub use crate::hello::DeviceAlg as CredentialAlg;

pub const STATUS_GET_REQUEST: &str = "access.status.get.request";
pub const STATUS_GET_RESPONSE: &str = "access.status.get.response";
pub const POLICY_SET_REQUEST: &str = "access.policy.set.request";
pub const POLICY_SET_RESPONSE: &str = "access.policy.set.response";
pub const ACCOUNTS_LIST_REQUEST: &str = "access.accounts.list.request";
pub const ACCOUNTS_LIST_RESPONSE: &str = "access.accounts.list.response";
pub const ACCOUNTS_CHANGED: &str = "access.accounts.changed";
pub const ACCOUNT_UPDATE_REQUEST: &str = "access.account.update.request";
pub const ACCOUNT_UPDATE_RESPONSE: &str = "access.account.update.response";
pub const ACCOUNT_AVATAR_SET_REQUEST: &str = "access.account.avatar.set.request";
pub const ACCOUNT_AVATAR_SET_RESPONSE: &str = "access.account.avatar.set.response";
pub const ACCOUNT_AVATAR_GET_REQUEST: &str = "access.account.avatar.get.request";
pub const ACCOUNT_AVATAR_GET_RESPONSE: &str = "access.account.avatar.get.response";
pub const ACCOUNT_REVOKE_REQUEST: &str = "access.account.revoke.request";
pub const ACCOUNT_REVOKE_RESPONSE: &str = "access.account.revoke.response";
pub const ACCOUNT_UPSERT_EXTERNAL_REQUEST: &str = "access.account.upsert_external.request";
pub const ACCOUNT_UPSERT_EXTERNAL_RESPONSE: &str = "access.account.upsert_external.response";
pub const CREDENTIAL_REVOKE_REQUEST: &str = "access.credential.revoke.request";
pub const CREDENTIAL_REVOKE_RESPONSE: &str = "access.credential.revoke.response";
pub const INVITATION_CREATE_REQUEST: &str = "access.invitation.create.request";
pub const INVITATION_CREATE_RESPONSE: &str = "access.invitation.create.response";
pub const INVITATION_LIST_REQUEST: &str = "access.invitation.list.request";
pub const INVITATION_LIST_RESPONSE: &str = "access.invitation.list.response";
pub const INVITATION_REVOKE_REQUEST: &str = "access.invitation.revoke.request";
pub const INVITATION_REVOKE_RESPONSE: &str = "access.invitation.revoke.response";
pub const SESSION_EVICT_REQUEST: &str = "access.session.evict.request";
pub const SESSION_EVICT_RESPONSE: &str = "access.session.evict.response";
pub const SESSION_SET_SCOPE_REQUEST: &str = "access.session.set_scope.request";
pub const SESSION_SET_SCOPE_RESPONSE: &str = "access.session.set_scope.response";

/// Every inbound request kind this module models.
pub const REQUEST_KINDS: &[&str] = &[
    STATUS_GET_REQUEST,
    POLICY_SET_REQUEST,
    ACCOUNTS_LIST_REQUEST,
    ACCOUNT_UPDATE_REQUEST,
    ACCOUNT_AVATAR_SET_REQUEST,
    ACCOUNT_AVATAR_GET_REQUEST,
    ACCOUNT_REVOKE_REQUEST,
    ACCOUNT_UPSERT_EXTERNAL_REQUEST,
    CREDENTIAL_REVOKE_REQUEST,
    INVITATION_CREATE_REQUEST,
    INVITATION_LIST_REQUEST,
    INVITATION_REVOKE_REQUEST,
    SESSION_EVICT_REQUEST,
    SESSION_SET_SCOPE_REQUEST,
];

/// The four requests the daemon answers with a structured "not supported"
/// error rather than implementing.
pub const DEFERRED_REQUEST_KINDS: &[&str] = &[
    ACCOUNT_AVATAR_SET_REQUEST,
    ACCOUNT_AVATAR_GET_REQUEST,
    ACCOUNT_UPSERT_EXTERNAL_REQUEST,
    SESSION_SET_SCOPE_REQUEST,
];

/// The built-in owner account every host starts with.
pub const BUILT_IN_OWNER_ACCOUNT_ID: &str = "owner";

/// `EntityMetadataSchema`: plugin-owned JSON data on an account.
pub type EntityMetadata = Map<String, Value>;

/// `DaemonPermissionSchema`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Permission {
    #[serde(rename = "daemon.read")]
    DaemonRead,
    #[serde(rename = "daemon.manage")]
    DaemonManage,
    #[serde(rename = "tunnel.manage")]
    TunnelManage,
    #[serde(rename = "access.manage")]
    AccessManage,
    #[serde(rename = "workspace.read")]
    WorkspaceRead,
    #[serde(rename = "workspace.write")]
    WorkspaceWrite,
    #[serde(rename = "workspace.manage")]
    WorkspaceManage,
    #[serde(rename = "automation.manage")]
    AutomationManage,
    #[serde(rename = "hub.execute")]
    HubExecute,
}

impl Permission {
    pub const ALL: [Permission; 9] = [
        Permission::DaemonRead,
        Permission::DaemonManage,
        Permission::TunnelManage,
        Permission::AccessManage,
        Permission::WorkspaceRead,
        Permission::WorkspaceWrite,
        Permission::WorkspaceManage,
        Permission::AutomationManage,
        Permission::HubExecute,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Permission::DaemonRead => "daemon.read",
            Permission::DaemonManage => "daemon.manage",
            Permission::TunnelManage => "tunnel.manage",
            Permission::AccessManage => "access.manage",
            Permission::WorkspaceRead => "workspace.read",
            Permission::WorkspaceWrite => "workspace.write",
            Permission::WorkspaceManage => "workspace.manage",
            Permission::AutomationManage => "automation.manage",
            Permission::HubExecute => "hub.execute",
        }
    }
}

/// Compatibility alias for Paseo's permission type name.
pub type DaemonPermission = Permission;

/// `AccessModeSchema`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AccessMode {
    Open,
    Protected,
}

/// `AccessPolicySchema`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessPolicy {
    pub mode: AccessMode,
    pub relay_requires_auth: bool,
    pub updated_at: String,
}

/// `AccessAccountSummarySchema`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountSummary {
    pub id: String,
    pub service: bool,
    pub label: String,
    pub avatar_revision: Option<String>,
}

/// `AccessCredentialSummarySchema`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CredentialEntry {
    pub id: String,
    pub account_id: String,
    pub alg: CredentialAlg,
    pub public_key_b64: String,
    pub label: String,
    pub client_type: String,
    pub created_at: String,
    pub last_used_at: String,
    pub revoked_at: Option<String>,
}

/// `AccessAccountEntrySchema`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountEntry {
    pub id: String,
    pub service: bool,
    pub label: String,
    pub avatar_revision: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permissions: Option<Vec<Permission>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<EntityMetadata>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credentials: Option<Vec<CredentialEntry>>,
}

/// `AccessInvitationTargetKindSchema`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InvitationTargetKind {
    ExistingAccount,
    NewAccount,
}

/// `AccessInvitationSummarySchema`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InvitationSummary {
    pub id: String,
    pub target_kind: InvitationTargetKind,
    pub target_account_id: Option<String>,
    pub target_label: Option<String>,
    pub target_permissions: Option<Vec<Permission>>,
    pub expires_at: String,
    pub created_by_account_id: String,
    pub created_at: String,
}

/// The invitation plus its one-time token returned by creation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InvitationCreated {
    pub invitation: InvitationSummary,
    pub token: String,
}

/// `AccessAvatarSourceSchema`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum AvatarSource {
    Default,
    Upload { data: String },
}

/// `AccessAvatarPayloadSchema`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AvatarPayload {
    pub data: String,
    pub mime_type: String,
}

/// `SessionScopeSchema`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionScope {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_ids: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_ids: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path_prefixes: Option<Vec<String>>,
}

/// Paseo's alias for the account summary.
pub type AccessAccountSummary = AccountSummary;
/// Paseo's alias for the account entry.
pub type AccessAccountEntry = AccountEntry;
/// Paseo's alias for the credential summary.
pub type AccessCredentialSummary = CredentialEntry;
/// Paseo's alias for the invitation summary.
pub type AccessInvitationSummary = InvitationSummary;

// Requests

/// `access.status.get.request`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessStatusGetRequest {
    pub request_id: String,
}

/// `access.policy.set.request`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessPolicySetRequest {
    pub request_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<AccessMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay_requires_auth: Option<bool>,
}

/// `access.accounts.list.request`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessAccountsListRequest {
    pub request_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observe: Option<bool>,
}

/// `access.account.update.request`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessAccountUpdateRequest {
    pub request_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permissions: Option<Vec<Permission>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<EntityMetadata>,
}

/// `access.account.avatar.set.request`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessAccountAvatarSetRequest {
    pub request_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_id: Option<String>,
    pub source: AvatarSource,
}

/// `access.account.avatar.get.request`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessAccountAvatarGetRequest {
    pub request_id: String,
    pub account_id: String,
}

/// `access.account.revoke.request`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessAccountRevokeRequest {
    pub request_id: String,
    pub account_id: String,
}

/// `access.account.upsert_external.request`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessAccountUpsertExternalRequest {
    pub request_id: String,
    pub provider: String,
    pub subject: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service: Option<bool>,
    pub permissions: Vec<Permission>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<EntityMetadata>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_reactivate: Option<bool>,
}

/// `access.credential.revoke.request`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessCredentialRevokeRequest {
    pub request_id: String,
    pub credential_id: String,
}

/// `access.invitation.create.request`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessInvitationCreateRequest {
    pub request_id: String,
    pub target_kind: InvitationTargetKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_account_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_permissions: Option<Vec<Permission>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_in_ms: Option<u64>,
}

/// `access.invitation.list.request`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessInvitationListRequest {
    pub request_id: String,
}

/// `access.invitation.revoke.request`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessInvitationRevokeRequest {
    pub request_id: String,
    pub invitation_id: String,
}

/// `access.session.evict.request`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessSessionEvictRequest {
    pub request_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_id: Option<String>,
}

/// `access.session.set_scope.request`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessSessionSetScopeRequest {
    pub request_id: String,
    pub session_id: String,
    #[serde(default)]
    pub scope: Option<SessionScope>,
}

// Responses (the `payload` of each response message)

/// `access.status.get.response` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessStatusGetResponse {
    pub request_id: String,
    pub policy: AccessPolicy,
    pub current_account: AccessStatusCurrentAccount,
}

/// `access.status.get.response.payload.currentAccount`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessStatusCurrentAccount {
    pub id: String,
    pub service: bool,
    pub label: String,
    pub avatar_revision: Option<String>,
    pub permissions: Vec<Permission>,
}

/// `access.policy.set.response` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessPolicySetResponse {
    pub request_id: String,
    pub policy: AccessPolicy,
    /// `null` when no credential was enrolled.
    #[serde(default)]
    pub enrolled_credential_id: Option<String>,
    pub disconnected_session_count: u64,
}

/// `access.accounts.list.response` payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessAccountsListResponse {
    pub request_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subscription_id: Option<String>,
    pub accounts: Vec<AccountEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invitations: Option<Vec<InvitationSummary>>,
}

/// `access.accounts.changed` payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessAccountsChanged {
    pub subscription_id: String,
    pub accounts: Vec<AccountEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invitations: Option<Vec<InvitationSummary>>,
}

/// Compatibility alias for the changed event payload.
pub type AccessAccountsChangedPayload = AccessAccountsChanged;

/// `access.account.update.response` payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessAccountUpdateResponse {
    pub request_id: String,
    pub account: AccountEntry,
}

/// `access.account.avatar.set.response` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessAccountAvatarSetResponse {
    pub request_id: String,
    pub account_id: String,
    pub avatar_revision: Option<String>,
}

/// `access.account.avatar.get.response` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessAccountAvatarGetResponse {
    pub request_id: String,
    pub account_id: String,
    pub avatar_revision: Option<String>,
    pub avatar: Option<AvatarPayload>,
}

/// `access.account.revoke.response` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessAccountRevokeResponse {
    pub request_id: String,
    pub account_id: String,
    pub revoked: bool,
}

/// `access.account.upsert_external.response` payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessAccountUpsertExternalResponse {
    pub request_id: String,
    pub account: AccountEntry,
}

/// `access.credential.revoke.response` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessCredentialRevokeResponse {
    pub request_id: String,
    pub credential_id: String,
    pub revoked: bool,
}

/// `access.invitation.create.response` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessInvitationCreateResponse {
    pub request_id: String,
    pub invitation: InvitationSummary,
    pub token: String,
}

/// `access.invitation.list.response` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessInvitationListResponse {
    pub request_id: String,
    pub invitations: Vec<InvitationSummary>,
}

/// `access.invitation.revoke.response` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessInvitationRevokeResponse {
    pub request_id: String,
    pub invitation_id: String,
    pub revoked: bool,
}

/// `access.session.evict.response` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessSessionEvictResponse {
    pub request_id: String,
    pub evicted: u64,
}

/// `access.session.set_scope.response` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessSessionSetScopeResponse {
    pub request_id: String,
    pub session_id: String,
    pub updated: bool,
    #[serde(default)]
    pub scope: Option<SessionScope>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn invitation() -> InvitationSummary {
        InvitationSummary {
            id: "inv_0123456789abcdef".into(),
            target_kind: InvitationTargetKind::NewAccount,
            target_account_id: None,
            target_label: Some("Phone".into()),
            target_permissions: Some(Permission::ALL.to_vec()),
            expires_at: "2026-01-02T00:00:00.000Z".into(),
            created_by_account_id: "owner".into(),
            created_at: "2026-01-01T00:00:00.000Z".into(),
        }
    }

    #[test]
    fn permissions_match_the_wire_enum() {
        for permission in Permission::ALL {
            let wire = serde_json::to_value(permission).unwrap();
            assert_eq!(wire, Value::String(permission.as_str().into()));
            assert_eq!(
                serde_json::from_value::<Permission>(wire).unwrap(),
                permission
            );
        }
        assert_eq!(Permission::ALL.len(), 9);
        assert!(serde_json::from_value::<Permission>(json!("root")).is_err());
    }

    #[test]
    fn every_request_parses_with_optional_and_unknown_fields() {
        let status: AccessStatusGetRequest = serde_json::from_value(
            json!({"type": STATUS_GET_REQUEST, "requestId": "r1", "extra": true}),
        )
        .unwrap();
        assert_eq!(status.request_id, "r1");

        let policy: AccessPolicySetRequest = serde_json::from_value(json!({
            "type": POLICY_SET_REQUEST, "requestId": "r2", "future": 1,
        }))
        .unwrap();
        assert_eq!((policy.mode, policy.relay_requires_auth), (None, None));
        let policy: AccessPolicySetRequest = serde_json::from_value(json!({
            "type": POLICY_SET_REQUEST, "requestId": "r2",
            "mode": "protected", "relayRequiresAuth": true,
        }))
        .unwrap();
        assert_eq!(policy.mode, Some(AccessMode::Protected));
        assert_eq!(policy.relay_requires_auth, Some(true));

        let list: AccessAccountsListRequest = serde_json::from_value(json!({
            "type": ACCOUNTS_LIST_REQUEST, "requestId": "r3", "observe": true,
        }))
        .unwrap();
        assert_eq!(list.observe, Some(true));

        let update: AccessAccountUpdateRequest = serde_json::from_value(json!({
            "type": ACCOUNT_UPDATE_REQUEST, "requestId": "r4",
            "accountId": "owner", "label": "Owner", "permissions": ["daemon.read"],
            "metadata": {"plugin": {"x": 1}, "gone": null},
        }))
        .unwrap();
        assert_eq!(update.account_id.as_deref(), Some("owner"));
        assert_eq!(update.permissions, Some(vec![Permission::DaemonRead]));
        assert_eq!(update.metadata.unwrap().get("gone"), Some(&Value::Null));

        let avatar_set: AccessAccountAvatarSetRequest = serde_json::from_value(json!({
            "type": ACCOUNT_AVATAR_SET_REQUEST, "requestId": "r5",
            "source": {"type": "upload", "data": "AAAA"},
        }))
        .unwrap();
        assert_eq!(
            avatar_set.source,
            AvatarSource::Upload {
                data: "AAAA".into()
            }
        );
        assert_eq!(
            serde_json::to_value(AvatarSource::Default).unwrap(),
            json!({"type": "default"})
        );
        let avatar_get: AccessAccountAvatarGetRequest = serde_json::from_value(json!({
            "type": ACCOUNT_AVATAR_GET_REQUEST, "requestId": "r6", "accountId": "owner",
        }))
        .unwrap();
        assert_eq!(avatar_get.account_id, "owner");

        let revoke: AccessAccountRevokeRequest = serde_json::from_value(json!({
            "type": ACCOUNT_REVOKE_REQUEST, "requestId": "r7", "accountId": "acc_1",
        }))
        .unwrap();
        assert_eq!(revoke.account_id, "acc_1");

        let upsert: AccessAccountUpsertExternalRequest = serde_json::from_value(json!({
            "type": ACCOUNT_UPSERT_EXTERNAL_REQUEST, "requestId": "r8",
            "provider": "github", "subject": "42", "label": "alice",
            "permissions": ["daemon.read", "workspace.read"], "service": false,
        }))
        .unwrap();
        assert_eq!(upsert.provider, "github");
        assert_eq!(upsert.permissions.len(), 2);

        let cred: AccessCredentialRevokeRequest = serde_json::from_value(json!({
            "type": CREDENTIAL_REVOKE_REQUEST, "requestId": "r9", "credentialId": "cred_1",
        }))
        .unwrap();
        assert_eq!(cred.credential_id, "cred_1");

        let invite: AccessInvitationCreateRequest = serde_json::from_value(json!({
            "type": INVITATION_CREATE_REQUEST, "requestId": "r10",
            "targetKind": "new_account", "targetLabel": "Phone",
            "targetPermissions": ["daemon.read"], "expiresInMs": 86400000,
        }))
        .unwrap();
        assert_eq!(invite.target_kind, InvitationTargetKind::NewAccount);
        assert_eq!(invite.expires_in_ms, Some(86_400_000));

        let invite_list: AccessInvitationListRequest = serde_json::from_value(json!({
            "type": INVITATION_LIST_REQUEST, "requestId": "r11",
        }))
        .unwrap();
        assert_eq!(invite_list.request_id, "r11");

        let invite_revoke: AccessInvitationRevokeRequest = serde_json::from_value(json!({
            "type": INVITATION_REVOKE_REQUEST, "requestId": "r12", "invitationId": "inv_1",
        }))
        .unwrap();
        assert_eq!(invite_revoke.invitation_id, "inv_1");

        let evict: AccessSessionEvictRequest = serde_json::from_value(json!({
            "type": SESSION_EVICT_REQUEST, "requestId": "r13", "accountId": "acc_1",
        }))
        .unwrap();
        assert_eq!(evict.account_id.as_deref(), Some("acc_1"));
        assert_eq!(evict.session_id, None);

        let scope: AccessSessionSetScopeRequest = serde_json::from_value(json!({
            "type": SESSION_SET_SCOPE_REQUEST, "requestId": "r14", "sessionId": "s1",
            "scope": {"projectIds": ["p1"]},
        }))
        .unwrap();
        assert_eq!(scope.scope.unwrap().project_ids.unwrap(), vec!["p1"]);
        let cleared: AccessSessionSetScopeRequest = serde_json::from_value(json!({
            "type": SESSION_SET_SCOPE_REQUEST, "requestId": "r15", "sessionId": "s1",
            "scope": null,
        }))
        .unwrap();
        assert_eq!(cleared.scope, None);
        assert_eq!(REQUEST_KINDS.len(), 14);
        assert_eq!(DEFERRED_REQUEST_KINDS.len(), 4);
    }

    #[test]
    fn responses_use_camel_case_and_nullable_fields_serialize_null() {
        let status = AccessStatusGetResponse {
            request_id: "r1".into(),
            policy: AccessPolicy {
                mode: AccessMode::Open,
                relay_requires_auth: false,
                updated_at: "2026-01-01T00:00:00.000Z".into(),
            },
            current_account: AccessStatusCurrentAccount {
                id: "owner".into(),
                service: false,
                label: "Owner".into(),
                avatar_revision: None,
                permissions: Permission::ALL.to_vec(),
            },
        };
        assert_eq!(
            serde_json::to_value(&status).unwrap(),
            json!({
                "requestId": "r1",
                "policy": {
                    "mode": "open",
                    "relayRequiresAuth": false,
                    "updatedAt": "2026-01-01T00:00:00.000Z",
                },
                "currentAccount": {
                    "id": "owner", "service": false, "label": "Owner",
                    "avatarRevision": null,
                    "permissions": Permission::ALL.iter().map(|p| p.as_str()).collect::<Vec<_>>(),
                },
            })
        );

        let policy = AccessPolicySetResponse {
            request_id: "r2".into(),
            policy: status.policy.clone(),
            enrolled_credential_id: None,
            disconnected_session_count: 2,
        };
        let wire = serde_json::to_value(&policy).unwrap();
        assert_eq!(wire["enrolledCredentialId"], Value::Null);
        assert_eq!(wire["disconnectedSessionCount"], 2);

        let account = AccountEntry {
            id: "owner".into(),
            service: false,
            label: "Owner".into(),
            avatar_revision: None,
            permissions: None,
            metadata: None,
            created_at: None,
            credentials: Some(vec![CredentialEntry {
                id: "cred_1".into(),
                account_id: "owner".into(),
                alg: CredentialAlg::Ed25519,
                public_key_b64: "AAAA".into(),
                label: "Laptop".into(),
                client_type: "cli".into(),
                created_at: "2026-01-01T00:00:00.000Z".into(),
                last_used_at: "2026-01-01T00:00:00.000Z".into(),
                revoked_at: None,
            }]),
        };
        let wire = serde_json::to_value(&account).unwrap();
        assert_eq!(
            wire,
            json!({
                "id": "owner", "service": false, "label": "Owner",
                "avatarRevision": null,
                "credentials": [{
                    "id": "cred_1", "accountId": "owner", "alg": "ed25519",
                    "publicKeyB64": "AAAA", "label": "Laptop", "clientType": "cli",
                    "createdAt": "2026-01-01T00:00:00.000Z",
                    "lastUsedAt": "2026-01-01T00:00:00.000Z",
                    "revokedAt": null,
                }],
            })
        );

        let invitations = AccessInvitationListResponse {
            request_id: "r3".into(),
            invitations: vec![invitation()],
        };
        let wire = serde_json::to_value(&invitations).unwrap();
        assert_eq!(wire["invitations"][0]["targetAccountId"], Value::Null);
        assert_eq!(wire["invitations"][0]["targetKind"], "new_account");

        let created = AccessInvitationCreateResponse {
            request_id: "r4".into(),
            invitation: invitation(),
            token: "paseo_inv_token".into(),
        };
        let wire = serde_json::to_value(&created).unwrap();
        assert_eq!(wire["token"], "paseo_inv_token");
        let summary: InvitationSummary =
            serde_json::from_value(wire["invitation"].clone()).unwrap();
        assert_eq!(summary.target_permissions, Some(Permission::ALL.to_vec()));
        let created_payload = InvitationCreated {
            invitation: summary,
            token: "paseo_inv_token".into(),
        };
        assert_eq!(
            serde_json::from_value::<InvitationCreated>(
                serde_json::to_value(&created_payload).unwrap()
            )
            .unwrap(),
            created_payload
        );

        let avatar_get = AccessAccountAvatarGetResponse {
            request_id: "r5".into(),
            account_id: "owner".into(),
            avatar_revision: None,
            avatar: None,
        };
        let wire = serde_json::to_value(&avatar_get).unwrap();
        assert_eq!(wire["avatarRevision"], Value::Null);
        assert_eq!(wire["avatar"], Value::Null);

        let scope = AccessSessionSetScopeResponse {
            request_id: "r6".into(),
            session_id: "s1".into(),
            updated: true,
            scope: None,
        };
        assert_eq!(serde_json::to_value(scope).unwrap()["scope"], Value::Null);

        let changed = AccessAccountsChanged {
            subscription_id: "sub_1".into(),
            accounts: vec![account],
            invitations: None,
        };
        let wire = serde_json::to_value(&changed).unwrap();
        assert_eq!(wire["subscriptionId"], "sub_1");
        assert!(wire.get("invitations").is_none());
        assert_eq!(
            serde_json::from_value::<AccessAccountsChanged>(json!({
                "subscriptionId": "sub_1", "accounts": [], "extra": true,
            }))
            .unwrap()
            .accounts,
            vec![]
        );
    }

    #[test]
    fn every_response_round_trips() {
        let account = AccountEntry {
            id: "owner".into(),
            service: false,
            label: "Owner".into(),
            avatar_revision: None,
            permissions: Some(Permission::ALL.to_vec()),
            metadata: Some(EntityMetadata::from_iter([("k".into(), json!(1))])),
            created_at: Some("2026-01-01T00:00:00.000Z".into()),
            credentials: None,
        };
        let list = AccessAccountsListResponse {
            request_id: "r".into(),
            subscription_id: Some("sub".into()),
            accounts: vec![account.clone()],
            invitations: Some(vec![]),
        };
        assert_eq!(
            serde_json::from_value::<AccessAccountsListResponse>(
                serde_json::to_value(&list).unwrap()
            )
            .unwrap(),
            list
        );
        let update = AccessAccountUpdateResponse {
            request_id: "r".into(),
            account,
        };
        let wire = serde_json::to_value(&update).unwrap();
        assert_eq!(wire["account"]["createdAt"], "2026-01-01T00:00:00.000Z");
        assert_eq!(
            serde_json::from_value::<AccessAccountUpdateResponse>(wire).unwrap(),
            update
        );

        let upsert = AccessAccountUpsertExternalResponse {
            request_id: "r".into(),
            account: update.account,
        };
        assert_eq!(
            serde_json::from_value::<AccessAccountUpsertExternalResponse>(
                serde_json::to_value(&upsert).unwrap()
            )
            .unwrap(),
            upsert
        );

        let revoke = AccessAccountRevokeResponse {
            request_id: "r".into(),
            account_id: "acc".into(),
            revoked: false,
        };
        assert_eq!(
            serde_json::from_value::<AccessAccountRevokeResponse>(
                serde_json::to_value(&revoke).unwrap()
            )
            .unwrap(),
            revoke
        );
        let cred = AccessCredentialRevokeResponse {
            request_id: "r".into(),
            credential_id: "cred".into(),
            revoked: true,
        };
        assert_eq!(
            serde_json::from_value::<AccessCredentialRevokeResponse>(
                serde_json::to_value(&cred).unwrap()
            )
            .unwrap(),
            cred
        );
        let invite_revoke = AccessInvitationRevokeResponse {
            request_id: "r".into(),
            invitation_id: "inv".into(),
            revoked: true,
        };
        assert_eq!(
            serde_json::from_value::<AccessInvitationRevokeResponse>(
                serde_json::to_value(&invite_revoke).unwrap()
            )
            .unwrap(),
            invite_revoke
        );
        let evict = AccessSessionEvictResponse {
            request_id: "r".into(),
            evicted: 3,
        };
        assert_eq!(
            serde_json::from_value::<AccessSessionEvictResponse>(
                serde_json::to_value(&evict).unwrap()
            )
            .unwrap(),
            evict
        );
        let avatar_set = AccessAccountAvatarSetResponse {
            request_id: "r".into(),
            account_id: "owner".into(),
            avatar_revision: None,
        };
        assert_eq!(
            serde_json::from_value::<AccessAccountAvatarSetResponse>(
                serde_json::to_value(&avatar_set).unwrap()
            )
            .unwrap(),
            avatar_set
        );
        let avatar_get = AccessAccountAvatarGetResponse {
            request_id: "r".into(),
            account_id: "owner".into(),
            avatar_revision: Some("rev".into()),
            avatar: Some(AvatarPayload {
                data: "AAAA".into(),
                mime_type: "image/png".into(),
            }),
        };
        assert_eq!(
            serde_json::from_value::<AccessAccountAvatarGetResponse>(
                serde_json::to_value(&avatar_get).unwrap()
            )
            .unwrap(),
            avatar_get
        );
        let scope = AccessSessionSetScopeResponse {
            request_id: "r".into(),
            session_id: "s".into(),
            updated: true,
            scope: Some(SessionScope {
                project_ids: Some(vec!["p".into()]),
                workspace_ids: None,
                path_prefixes: Some(vec!["/tmp".into()]),
            }),
        };
        assert_eq!(
            serde_json::from_value::<AccessSessionSetScopeResponse>(
                serde_json::to_value(&scope).unwrap()
            )
            .unwrap(),
            scope
        );
    }
}
