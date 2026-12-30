//! Durable invite-access state under `<BURROW_HOME>/access/state.json`.
//!
//! All access state lives in one JSON document so an invitation redemption,
//! account/credential cascade, or policy change commits atomically with one
//! write. Every mutation clones the current state, builds the next state,
//! writes and fsyncs a private temp file in the same directory, renames it
//! over `state.json`, fsyncs the directory, and only then swaps the in-memory
//! state. A failed write leaves the in-memory state unchanged.
//!
//! Semantics and error codes mirror Paseo's `access/internal/store.ts` and
//! `access/index.ts`, with the owner-equivalent account policy from
//! `docs/plans/invite-access-control.md` (new accounts always hold the owner
//! permission set).

use std::collections::HashSet;
use std::fs;
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use burrow_protocol::access::{
    AccessAccountsChanged, AccessMode, AccessPolicy, AccessStatusCurrentAccount, AccountEntry,
    AccountSummary, CredentialAlg, CredentialEntry, EntityMetadata, InvitationCreated,
    InvitationSummary, InvitationTargetKind, Permission,
};
use burrow_protocol::envelope::rpc_error;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use crate::clock;
use crate::device_auth::is_valid_ed25519_public_key_b64;

pub const ACCESS_DIR_NAME: &str = "access";
pub const ACCESS_STATE_FILE: &str = "state.json";
pub const OWNER_ACCOUNT_ID: &str = "owner";
pub const OWNER_ACCOUNT_LABEL: &str = "Owner";
pub const DEFAULT_INVITATION_TTL_MS: u64 = 24 * 60 * 60 * 1000;
pub const MAX_INVITATION_TTL_MS: u64 = 30 * 24 * 60 * 60 * 1000;

/// The owner permission set; matches `burrow_protocol::server_info::OWNER_PERMISSIONS`.
pub const OWNER_PERMISSIONS: [Permission; 9] = Permission::ALL;

/// `rpc_error` codes and hello-rejection reasons for access operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AccessError {
    PermissionDenied(String),
    PolicyDenied(String),
    InvalidInput(String),
    AccountNotFound(String),
    CredentialNotFound(String),
    InvitationNotFound(String),
    CannotRevokeOwner(String),
    AccountRevoked(String),
    DeviceKeyConflict(String),
    NotSaved(String),
    InvalidCredential(String),
    InvalidInvite(String),
    InviteExpired(String),
    InviteUsed(String),
}

impl AccessError {
    pub fn code(&self) -> &'static str {
        match self {
            AccessError::PermissionDenied(_) => "permission_denied",
            AccessError::PolicyDenied(_) => "policy_denied",
            AccessError::InvalidInput(_) => "invalid_input",
            AccessError::AccountNotFound(_) => "account_not_found",
            AccessError::CredentialNotFound(_) => "credential_not_found",
            AccessError::InvitationNotFound(_) => "invitation_not_found",
            AccessError::CannotRevokeOwner(_) => "cannot_revoke_owner",
            AccessError::AccountRevoked(_) => "account_revoked",
            AccessError::DeviceKeyConflict(_) => "device_key_conflict",
            AccessError::NotSaved(_) => "not_saved",
            AccessError::InvalidCredential(_) => "invalid_credential",
            AccessError::InvalidInvite(_) => "invalid_invite",
            AccessError::InviteExpired(_) => "invite_expired",
            AccessError::InviteUsed(_) => "invite_used",
        }
    }

    pub fn message(&self) -> &str {
        match self {
            AccessError::PermissionDenied(message)
            | AccessError::PolicyDenied(message)
            | AccessError::InvalidInput(message)
            | AccessError::AccountNotFound(message)
            | AccessError::CredentialNotFound(message)
            | AccessError::InvitationNotFound(message)
            | AccessError::CannotRevokeOwner(message)
            | AccessError::AccountRevoked(message)
            | AccessError::DeviceKeyConflict(message)
            | AccessError::NotSaved(message)
            | AccessError::InvalidCredential(message)
            | AccessError::InvalidInvite(message)
            | AccessError::InviteExpired(message)
            | AccessError::InviteUsed(message) => message,
        }
    }

    /// The `hello.rejected.reason` this error maps to when returned by admission.
    pub fn hello_rejected_reason(&self) -> Option<&'static str> {
        match self {
            AccessError::DeviceKeyConflict(_) | AccessError::InvalidCredential(_) => {
                Some("invalid_credential")
            }
            AccessError::InvalidInvite(_) => Some("invalid_invite"),
            AccessError::InviteExpired(_) => Some("invite_expired"),
            AccessError::InviteUsed(_) => Some("invite_used"),
            AccessError::AccountRevoked(_) => Some("account_revoked"),
            _ => None,
        }
    }

    pub fn to_rpc_error(&self, request_id: &str, request_type: Option<&str>) -> Value {
        rpc_error(request_id, request_type, self.message(), self.code())
    }
}

impl std::fmt::Display for AccessError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code(), self.message())
    }
}

impl std::error::Error for AccessError {}

/// Failure opening or validating the state file. Corrupt state is never reset.
#[derive(Debug)]
pub enum AccessStoreOpenError {
    Io(io::Error),
    Corrupt(String),
}

impl std::fmt::Display for AccessStoreOpenError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AccessStoreOpenError::Io(error) => write!(f, "access state I/O error: {error}"),
            AccessStoreOpenError::Corrupt(message) => {
                write!(f, "access state is corrupt: {message}")
            }
        }
    }
}

impl std::error::Error for AccessStoreOpenError {}

impl From<io::Error> for AccessStoreOpenError {
    fn from(error: io::Error) -> Self {
        AccessStoreOpenError::Io(error)
    }
}

/// `owner/access/state.json` under a daemon home.
pub fn access_state_path(home: &Path) -> PathBuf {
    home.join(ACCESS_DIR_NAME).join(ACCESS_STATE_FILE)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessRoute {
    Local,
    Direct,
}

/// A device whose Ed25519 challenge proof the daemon has verified.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProvenDevice {
    pub public_key_b64: String,
    pub label: String,
    pub client_type: String,
}

/// The caller facts `set_policy` needs for authorization and enrollment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyCaller {
    pub account_id: String,
    pub permissions: Vec<Permission>,
    pub route: AccessRoute,
    pub password_configured: bool,
    pub proven_device: Option<ProvenDevice>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplacedCredential {
    pub credential_id: String,
    pub account_id: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PolicyChange {
    pub previous_policy: AccessPolicy,
    pub policy: AccessPolicy,
    pub enrolled_credential_id: Option<String>,
    pub replaced: Option<ReplacedCredential>,
    /// True when the resulting policy requires invites on direct connections, so
    /// the daemon should evict live/pending `unprotected` admissions (exempting
    /// the origin session and preserved password/device/local sessions). The
    /// store does not know connection counts; the RPC layer fills
    /// `disconnectedSessionCount` from its connection registry.
    pub evicts_unprotected: bool,
    pub evicted_auth_methods: Vec<&'static str>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ResolvedDeviceCredential {
    pub credential: CredentialEntry,
    pub account: AccountEntry,
}

/// What admission learns from a proven device key already in the store.
#[derive(Debug, Clone, PartialEq)]
pub enum SavedDeviceCredential {
    /// A live credential and its live account; `lastUsedAt` was recorded.
    Live(ResolvedDeviceCredential),
    /// The key's credential was revoked.
    CredentialRevoked,
    /// The key's credential belongs to a revoked or missing account.
    AccountRevoked,
    /// No saved credential for this key, or only an expired one.
    None,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PasswordEnrollment {
    pub account: AccountEntry,
    pub credential: CredentialEntry,
    pub created: bool,
    pub replaced: Option<ReplacedCredential>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountRevocation {
    pub account_id: String,
    pub revoked: bool,
    pub revoked_credential_ids: Vec<String>,
    pub consumed_invitation_ids: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CredentialRevocation {
    pub credential_id: String,
    pub revoked: bool,
    pub account_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvitationRevocation {
    pub invitation_id: String,
    pub revoked: bool,
    pub target_account_id: Option<String>,
    /// Whether the invitation was still unconsumed and unexpired at call time.
    pub was_pending: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct InvitationRedemption {
    pub invitation_id: String,
    pub created_account: bool,
    pub account: AccountEntry,
    pub credential: CredentialEntry,
    pub replaced: Option<ReplacedCredential>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct StatusSnapshot {
    pub policy: AccessPolicy,
    pub current_account: AccessStatusCurrentAccount,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AccountsSnapshot {
    pub accounts: Vec<AccountEntry>,
    pub invitations: Vec<InvitationSummary>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AccountUpdate {
    pub account: AccountEntry,
    pub label_changed: bool,
    pub permissions_changed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct StoredState {
    policy: AccessPolicy,
    accounts: Vec<StoredAccount>,
    credentials: Vec<StoredCredential>,
    invitations: Vec<StoredInvitation>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct StoredAccount {
    id: String,
    #[serde(default)]
    service: bool,
    label: String,
    #[serde(default)]
    avatar_revision: Option<String>,
    permissions: Vec<Permission>,
    #[serde(default)]
    metadata: EntityMetadata,
    created_at: String,
    #[serde(default)]
    revoked_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct StoredCredential {
    id: String,
    account_id: String,
    alg: CredentialAlg,
    public_key_b64: String,
    label: String,
    client_type: String,
    created_at: String,
    last_used_at: String,
    #[serde(default)]
    expires_at: Option<String>,
    #[serde(default)]
    revoked_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct StoredInvitation {
    id: String,
    token_hash: String,
    target_kind: InvitationTargetKind,
    #[serde(default)]
    target_account_id: Option<String>,
    #[serde(default)]
    target_label: Option<String>,
    #[serde(default)]
    target_permissions: Option<Vec<Permission>>,
    expires_at: String,
    created_by_account_id: String,
    created_at: String,
    #[serde(default)]
    consumed_at: Option<String>,
}

impl StoredState {
    fn seeded(now_iso: &str) -> Self {
        Self {
            policy: AccessPolicy {
                mode: AccessMode::Open,
                relay_requires_auth: false,
                updated_at: now_iso.to_string(),
            },
            accounts: vec![StoredAccount {
                id: OWNER_ACCOUNT_ID.to_string(),
                service: false,
                label: OWNER_ACCOUNT_LABEL.to_string(),
                avatar_revision: None,
                permissions: OWNER_PERMISSIONS.to_vec(),
                metadata: Map::new(),
                created_at: now_iso.to_string(),
                revoked_at: None,
            }],
            credentials: Vec::new(),
            invitations: Vec::new(),
        }
    }
}

impl StoredAccount {
    fn summary(&self) -> AccountSummary {
        AccountSummary {
            id: self.id.clone(),
            service: self.service,
            label: self.label.clone(),
            avatar_revision: self.avatar_revision.clone(),
        }
    }
}

impl StoredCredential {
    fn entry(&self) -> CredentialEntry {
        CredentialEntry {
            id: self.id.clone(),
            account_id: self.account_id.clone(),
            alg: self.alg,
            public_key_b64: self.public_key_b64.clone(),
            label: self.label.clone(),
            client_type: self.client_type.clone(),
            created_at: self.created_at.clone(),
            last_used_at: self.last_used_at.clone(),
            revoked_at: self.revoked_at.clone(),
        }
    }
}

impl StoredInvitation {
    fn summary(&self) -> InvitationSummary {
        InvitationSummary {
            id: self.id.clone(),
            target_kind: self.target_kind,
            target_account_id: self.target_account_id.clone(),
            target_label: self.target_label.clone(),
            target_permissions: self.target_permissions.clone(),
            expires_at: self.expires_at.clone(),
            created_by_account_id: self.created_by_account_id.clone(),
            created_at: self.created_at.clone(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExpiryOnEnroll {
    Clear,
    KeepLive,
    Keep,
}

struct UpsertedCredential {
    credential: StoredCredential,
    created: bool,
    replaced: Option<ReplacedCredential>,
}

/// The durable access store. All mutations run under one mutex and commit with
/// one atomic file write before the in-memory state is replaced.
#[derive(Debug)]
pub struct AccessStore {
    path: PathBuf,
    durable: bool,
    state: Mutex<StoredState>,
}

impl AccessStore {
    /// Loads `home/access/state.json`, or creates the open owner state when it
    /// is missing. Corrupt or unreadable existing state is an error and is left
    /// untouched.
    pub fn open(home: &Path, now: SystemTime) -> Result<Self, AccessStoreOpenError> {
        let path = access_state_path(home);
        let dir = path
            .parent()
            .ok_or_else(|| AccessStoreOpenError::Corrupt("state path has no directory".into()))?;
        match fs::read(&path) {
            Ok(bytes) => {
                let state: StoredState = serde_json::from_slice(&bytes)
                    .map_err(|error| AccessStoreOpenError::Corrupt(error.to_string()))?;
                validate_state(&state).map_err(AccessStoreOpenError::Corrupt)?;
                let _ = ensure_private_dir(dir);
                let _ = set_private_file_permissions(&path);
                Ok(Self {
                    path,
                    durable: true,
                    state: Mutex::new(state),
                })
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let state = StoredState::seeded(&iso_from_system_time(now));
                write_state_atomic(&path, &state)?;
                Ok(Self {
                    path,
                    durable: true,
                    state: Mutex::new(state),
                })
            }
            Err(error) => Err(AccessStoreOpenError::Io(error)),
        }
    }

    /// The open owner state without a file, for a daemon with no home.
    pub fn in_memory(now: SystemTime) -> Self {
        Self {
            path: PathBuf::new(),
            durable: false,
            state: Mutex::new(StoredState::seeded(&iso_from_system_time(now))),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    fn lock_state(&self) -> MutexGuard<'_, StoredState> {
        self.state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    fn commit_locked(&self, guard: &mut StoredState, next: StoredState) -> Result<(), AccessError> {
        if self.durable {
            write_state_atomic(&self.path, &next).map_err(|error| {
                AccessError::NotSaved(format!("Failed to save access state: {error}"))
            })?;
        }
        *guard = next;
        Ok(())
    }

    pub fn policy(&self) -> AccessPolicy {
        let state = self.lock_state();
        effective_policy(&state.policy)
    }

    pub fn set_policy(
        &self,
        caller: &PolicyCaller,
        mode: Option<AccessMode>,
        relay_requires_auth: Option<bool>,
        now: SystemTime,
    ) -> Result<PolicyChange, AccessError> {
        require_manage(&caller.permissions)?;
        let mut guard = self.lock_state();
        let current = effective_policy(&guard.policy);

        if relay_requires_auth == Some(false) && current.relay_requires_auth {
            return Err(AccessError::InvalidInput(
                "Invite-only relay cannot be turned off".into(),
            ));
        }
        require_way_back_in(caller, &current, mode, relay_requires_auth)?;

        if mode == Some(AccessMode::Open) && current.mode == AccessMode::Protected {
            require_owner_authority(&caller.permissions)?;
        }

        let (next_mode, next_relay) = resolve_next_policy(
            current.mode,
            current.relay_requires_auth,
            mode,
            relay_requires_auth,
        );
        let now_iso = iso_from_system_time(now);
        let now_ms = system_time_ms(now);

        let mut next = guard.clone();
        next.policy = AccessPolicy {
            mode: next_mode,
            relay_requires_auth: next_relay || next_mode == AccessMode::Protected,
            updated_at: now_iso.clone(),
        };

        let current_relay_mandatory =
            current.mode == AccessMode::Protected || current.relay_requires_auth;
        let turns_on_relay = relay_requires_auth == Some(true) && !current_relay_mandatory;
        let enrolls_device = next_mode == AccessMode::Protected || turns_on_relay;

        let mut enrolled_credential_id = None;
        let mut replaced = None;
        if enrolls_device
            && caller.route != AccessRoute::Local
            && !caller.account_id.is_empty()
            && let Some(device) = &caller.proven_device
        {
            validate_device_public_key(&device.public_key_b64)?;
            let account = find_active_account(&next, &caller.account_id).ok_or_else(|| {
                AccessError::AccountRevoked("Account is revoked or missing".into())
            })?;
            if account.id.is_empty() {
                return Err(AccessError::AccountRevoked(
                    "Account is revoked or missing".into(),
                ));
            }
            let upserted = upsert_device_credential(
                &mut next,
                &caller.account_id,
                &device.public_key_b64,
                &device.label,
                &device.client_type,
                &now_iso,
                now_ms,
                false,
                ExpiryOnEnroll::KeepLive,
            )?;
            enrolled_credential_id = Some(upserted.credential.id);
            replaced = upserted.replaced;
        }

        self.commit_locked(&mut guard, next)?;
        let policy = effective_policy(&guard.policy);
        let evicts_unprotected = policy.mode == AccessMode::Protected;
        Ok(PolicyChange {
            previous_policy: current,
            policy,
            enrolled_credential_id,
            replaced,
            evicts_unprotected,
            evicted_auth_methods: if evicts_unprotected {
                vec!["unprotected"]
            } else {
                Vec::new()
            },
        })
    }

    pub fn create_invitation(
        &self,
        caller_account_id: &str,
        caller_permissions: &[Permission],
        target_kind: InvitationTargetKind,
        target_account_id: Option<&str>,
        target_label: Option<&str>,
        target_permissions: Option<&[Permission]>,
        expires_in_ms: Option<u64>,
        now: SystemTime,
    ) -> Result<InvitationCreated, AccessError> {
        require_manage(caller_permissions)?;
        let ttl = expires_in_ms.unwrap_or(DEFAULT_INVITATION_TTL_MS);
        if ttl == 0 || ttl > MAX_INVITATION_TTL_MS {
            return Err(AccessError::InvalidInput(format!(
                "expiresInMs must be between 1 and {MAX_INVITATION_TTL_MS}"
            )));
        }

        let mut guard = self.lock_state();
        if find_active_account(&guard, caller_account_id).is_none() {
            return Err(AccessError::AccountRevoked(
                "Caller account is revoked or missing".into(),
            ));
        }

        let mut next = guard.clone();
        let target_account_id_value;
        let target_label_value;
        let target_permissions_value;

        match target_kind {
            InvitationTargetKind::ExistingAccount => {
                let Some(target_id) = target_account_id.filter(|id| !id.is_empty()) else {
                    return Err(AccessError::InvalidInput(
                        "targetAccountId is required for existing_account invites".into(),
                    ));
                };
                let target = next
                    .accounts
                    .iter()
                    .find(|account| account.id == target_id)
                    .cloned()
                    .ok_or_else(|| {
                        AccessError::AccountNotFound("Target account not found".into())
                    })?;
                if target.revoked_at.is_some() {
                    return Err(AccessError::AccountRevoked(
                        "Target account is revoked".into(),
                    ));
                }
                require_owner_to_touch_owner(caller_account_id, &target.id)?;
                let target_perms = resolve_account_permissions(&target);
                enforce_permission_ceiling(caller_permissions, &target_perms)?;
                target_account_id_value = Some(target.id.clone());
                target_label_value = Some(
                    target_label
                        .map(str::trim)
                        .filter(|label| !label.is_empty())
                        .map(str::to_string)
                        .unwrap_or(target.label),
                );
                target_permissions_value = None;
            }
            InvitationTargetKind::NewAccount => {
                let requested = target_permissions.unwrap_or(&[]);
                if requested.is_empty() {
                    return Err(AccessError::InvalidInput(
                        "targetPermissions is required for new_account invites".into(),
                    ));
                }
                if !is_owner_permission_set(requested) {
                    return Err(AccessError::PermissionDenied(
                        "New account invites must grant all owner permissions".into(),
                    ));
                }
                enforce_permission_ceiling(caller_permissions, &OWNER_PERMISSIONS)?;
                let label = target_label.map(str::trim).unwrap_or("");
                if label.is_empty() {
                    return Err(AccessError::InvalidInput(
                        "targetLabel is required for new_account invites".into(),
                    ));
                }
                target_account_id_value = None;
                target_label_value = Some(label.to_string());
                target_permissions_value = Some(OWNER_PERMISSIONS.to_vec());
            }
        }

        let now_ms = system_time_ms(now);
        let expires_at_ms = now_ms
            .checked_add(ttl as i64)
            .ok_or_else(|| AccessError::InvalidInput("expiresInMs is out of range".into()))?;
        let now_iso = clock::iso_from_ms(now_ms);
        let expires_at = clock::iso_from_ms(expires_at_ms);

        let token = generate_invitation_token()?;
        let token_hash = sha256_hex(&token);
        let id = generate_unique_id("inv_", 8, |candidate| {
            next.invitations.iter().any(|invite| invite.id == candidate)
        })?;

        let invitation = StoredInvitation {
            id,
            token_hash,
            target_kind,
            target_account_id: target_account_id_value,
            target_label: target_label_value,
            target_permissions: target_permissions_value,
            expires_at,
            created_by_account_id: caller_account_id.to_string(),
            created_at: now_iso,
            consumed_at: None,
        };
        let summary = invitation.summary();
        next.invitations.push(invitation);
        self.commit_locked(&mut guard, next)?;
        Ok(InvitationCreated {
            invitation: summary,
            token,
        })
    }

    pub fn list_invitations(
        &self,
        caller_permissions: &[Permission],
        now: SystemTime,
    ) -> Result<Vec<InvitationSummary>, AccessError> {
        require_manage(caller_permissions)?;
        let state = self.lock_state();
        Ok(pending_invitations(&state, system_time_ms(now)))
    }

    pub fn revoke_invitation(
        &self,
        caller_account_id: &str,
        caller_permissions: &[Permission],
        invitation_id: &str,
        now: SystemTime,
    ) -> Result<InvitationRevocation, AccessError> {
        require_manage(caller_permissions)?;
        let mut guard = self.lock_state();
        let now_ms = system_time_ms(now);
        let Some(existing) = guard
            .invitations
            .iter()
            .find(|invite| invite.id == invitation_id && invite.consumed_at.is_none())
            .cloned()
        else {
            return Ok(InvitationRevocation {
                invitation_id: invitation_id.to_string(),
                revoked: false,
                target_account_id: None,
                was_pending: false,
            });
        };
        if existing.target_kind == InvitationTargetKind::ExistingAccount
            && let Some(target_id) = &existing.target_account_id
        {
            require_owner_to_touch_owner(caller_account_id, target_id)?;
        }
        let was_pending = !has_expired(&existing.expires_at, now_ms);
        let mut next = guard.clone();
        let invitation = next
            .invitations
            .iter_mut()
            .find(|invite| invite.id == invitation_id)
            .expect("invitation was just found");
        invitation.consumed_at = Some(clock::iso_from_ms(now_ms));
        let target_account_id = invitation.target_account_id.clone();
        self.commit_locked(&mut guard, next)?;
        Ok(InvitationRevocation {
            invitation_id: invitation_id.to_string(),
            revoked: true,
            target_account_id,
            was_pending,
        })
    }

    pub fn redeem_invitation(
        &self,
        token: &str,
        device_public_key_b64: &str,
        device_label: &str,
        client_type: &str,
        now: SystemTime,
    ) -> Result<InvitationRedemption, AccessError> {
        let token_hash = sha256_hex(token);
        let now_ms = system_time_ms(now);
        let now_iso = clock::iso_from_ms(now_ms);

        let mut guard = self.lock_state();
        let invitation = guard
            .invitations
            .iter()
            .find(|invite| invite.token_hash == token_hash)
            .cloned()
            .ok_or_else(|| AccessError::InvalidInvite("Invite is invalid".into()))?;
        if invitation.consumed_at.is_some() {
            return Err(AccessError::InviteUsed(
                "Invite was already used or cancelled".into(),
            ));
        }
        if has_expired(&invitation.expires_at, now_ms) {
            return Err(AccessError::InviteExpired("Invite has expired".into()));
        }
        validate_device_public_key(device_public_key_b64)?;

        let mut next = guard.clone();
        let invitation_index = next
            .invitations
            .iter()
            .position(|item| item.id == invitation.id)
            .expect("invitation exists in cloned state");
        next.invitations[invitation_index].consumed_at = Some(now_iso.clone());

        let issuer = next
            .accounts
            .iter()
            .find(|account| account.id == invitation.created_by_account_id)
            .cloned();

        let (target_account_id, created_account) = match invitation.target_kind {
            InvitationTargetKind::ExistingAccount => {
                let Some(target_id) = invitation.target_account_id.clone() else {
                    return Err(AccessError::InvalidInvite(
                        "Invite target account is missing".into(),
                    ));
                };
                let Some(target) = next.accounts.iter().find(|a| a.id == target_id).cloned() else {
                    return Err(AccessError::InvalidInvite(
                        "Target account no longer exists".into(),
                    ));
                };
                if target.revoked_at.is_some() {
                    return Err(AccessError::AccountRevoked(
                        "Target account has been revoked".into(),
                    ));
                }
                let target_permissions = resolve_account_permissions(&target);
                require_issuer_may_grant(issuer.as_ref(), &target_permissions)?;
                (target.id, false)
            }
            InvitationTargetKind::NewAccount => {
                let label = invitation
                    .target_label
                    .as_deref()
                    .map(str::trim)
                    .filter(|label| !label.is_empty())
                    .unwrap_or("Collaborator")
                    .to_string();
                let permissions = invitation.target_permissions.clone().unwrap_or_default();
                if permissions.is_empty() {
                    return Err(AccessError::InvalidInvite(
                        "Invite has no valid permissions".into(),
                    ));
                }
                if !is_owner_permission_set(&permissions) {
                    return Err(AccessError::InvalidInvite(
                        "Invite does not grant owner permissions".into(),
                    ));
                }
                require_issuer_may_grant(issuer.as_ref(), &OWNER_PERMISSIONS)?;
                let account_id = generate_unique_id("acc_", 8, |candidate| {
                    next.accounts.iter().any(|account| account.id == candidate)
                })?;
                next.accounts.push(StoredAccount {
                    id: account_id.clone(),
                    service: false,
                    label,
                    avatar_revision: None,
                    permissions: OWNER_PERMISSIONS.to_vec(),
                    metadata: Map::new(),
                    created_at: now_iso.clone(),
                    revoked_at: None,
                });
                (account_id, true)
            }
        };

        let upserted = upsert_device_credential(
            &mut next,
            &target_account_id,
            device_public_key_b64,
            device_label,
            client_type,
            &now_iso,
            now_ms,
            false,
            ExpiryOnEnroll::Clear,
        )?;

        let account_entry = account_entry_from_state(&next, &target_account_id, now_ms, true)
            .ok_or_else(|| AccessError::AccountRevoked("Target account is missing".into()))?;
        let credential_entry = upserted.credential.entry();
        self.commit_locked(&mut guard, next)?;
        Ok(InvitationRedemption {
            invitation_id: invitation.id,
            created_account,
            account: account_entry,
            credential: credential_entry,
            replaced: upserted.replaced,
        })
    }

    /// Looks up a live saved credential without writing `lastUsedAt`.
    pub fn credential_for_device(
        &self,
        public_key_b64: &str,
        now: SystemTime,
    ) -> Option<ResolvedDeviceCredential> {
        let state = self.lock_state();
        find_live_device_credential(&state, public_key_b64, system_time_ms(now))
    }

    /// Resolves a proven device key for admission, recording `lastUsedAt` on a
    /// live credential and distinguishing a revoked credential from a revoked
    /// account. Expired credentials are dead and look absent, as in Paseo.
    pub fn admit_device_credential(
        &self,
        public_key_b64: &str,
        now: SystemTime,
    ) -> Result<SavedDeviceCredential, AccessError> {
        let now_ms = system_time_ms(now);
        let now_iso = clock::iso_from_ms(now_ms);
        let mut guard = self.lock_state();
        let Some(existing) = guard
            .credentials
            .iter()
            .find(|credential| credential.public_key_b64 == public_key_b64)
            .cloned()
        else {
            return Ok(SavedDeviceCredential::None);
        };
        if find_active_account(&guard, &existing.account_id).is_none() {
            return Ok(SavedDeviceCredential::AccountRevoked);
        }
        if existing.revoked_at.is_some() {
            return Ok(SavedDeviceCredential::CredentialRevoked);
        }
        if !is_live_credential(&existing, now_ms) {
            return Ok(SavedDeviceCredential::None);
        }
        let mut next = guard.clone();
        let credential = next
            .credentials
            .iter_mut()
            .find(|credential| credential.id == existing.id)
            .expect("saved credential exists");
        credential.last_used_at = now_iso;
        let account = account_entry_from_state(&next, &existing.account_id, now_ms, true)
            .expect("active account has an entry");
        let credential = next
            .credentials
            .iter()
            .find(|credential| credential.id == existing.id)
            .expect("saved credential exists")
            .entry();
        self.commit_locked(&mut guard, next)?;
        Ok(SavedDeviceCredential::Live(ResolvedDeviceCredential {
            credential,
            account,
        }))
    }

    /// Updates `lastUsedAt` for a live saved credential and commits atomically.
    pub fn record_credential_use(
        &self,
        public_key_b64: &str,
        now: SystemTime,
    ) -> Result<Option<ResolvedDeviceCredential>, AccessError> {
        let now_ms = system_time_ms(now);
        let now_iso = clock::iso_from_ms(now_ms);
        let mut guard = self.lock_state();
        let Some(credential_id) = find_live_device_credential(&guard, public_key_b64, now_ms)
            .map(|found| found.credential.id)
        else {
            return Ok(None);
        };
        let mut next = guard.clone();
        let credential = next
            .credentials
            .iter_mut()
            .find(|credential| credential.id == credential_id)
            .expect("live credential exists");
        credential.last_used_at = now_iso;
        let result = find_live_device_credential(&next, public_key_b64, now_ms);
        self.commit_locked(&mut guard, next)?;
        Ok(result)
    }

    pub fn enroll_password_device(
        &self,
        public_key_b64: &str,
        device_label: &str,
        client_type: &str,
        allow_reassign: bool,
        clear_expiry: bool,
        now: SystemTime,
    ) -> Result<PasswordEnrollment, AccessError> {
        validate_device_public_key(public_key_b64)?;
        let now_ms = system_time_ms(now);
        let now_iso = clock::iso_from_ms(now_ms);
        let mut guard = self.lock_state();
        if guard
            .accounts
            .iter()
            .find(|account| account.id == OWNER_ACCOUNT_ID)
            .is_none_or(|account| account.revoked_at.is_some())
        {
            return Err(AccessError::AccountRevoked(
                "Owner account is unavailable".into(),
            ));
        }
        let mut next = guard.clone();
        let upserted = upsert_device_credential(
            &mut next,
            OWNER_ACCOUNT_ID,
            public_key_b64,
            device_label,
            client_type,
            &now_iso,
            now_ms,
            allow_reassign,
            if clear_expiry {
                ExpiryOnEnroll::Clear
            } else {
                ExpiryOnEnroll::KeepLive
            },
        )?;
        let account = account_entry_from_state(&next, OWNER_ACCOUNT_ID, now_ms, true)
            .ok_or_else(|| AccessError::AccountRevoked("Owner account is unavailable".into()))?;
        let credential = upserted.credential.entry();
        self.commit_locked(&mut guard, next)?;
        Ok(PasswordEnrollment {
            account,
            credential,
            created: upserted.created,
            replaced: upserted.replaced,
        })
    }

    pub fn is_credential_active(&self, credential_id: &str, now: SystemTime) -> bool {
        let state = self.lock_state();
        let now_ms = system_time_ms(now);
        let Some(credential) = state
            .credentials
            .iter()
            .find(|credential| credential.id == credential_id)
        else {
            return false;
        };
        is_live_credential(credential, now_ms)
            && find_active_account(&state, &credential.account_id).is_some()
    }

    pub fn revoke_account(
        &self,
        account_id: &str,
        caller_account_id: &str,
        now: SystemTime,
    ) -> Result<AccountRevocation, AccessError> {
        let now_ms = system_time_ms(now);
        let now_iso = clock::iso_from_ms(now_ms);
        let mut guard = self.lock_state();
        require_caller_account_manage(&guard, caller_account_id)?;
        if account_id == OWNER_ACCOUNT_ID {
            return Err(AccessError::CannotRevokeOwner(
                "Built-in owner account cannot be revoked".into(),
            ));
        }
        let Some(existing) = guard
            .accounts
            .iter()
            .find(|account| account.id == account_id)
            .cloned()
        else {
            return Ok(AccountRevocation {
                account_id: account_id.to_string(),
                revoked: false,
                revoked_credential_ids: Vec::new(),
                consumed_invitation_ids: Vec::new(),
            });
        };
        if existing.revoked_at.is_some() {
            return Ok(AccountRevocation {
                account_id: account_id.to_string(),
                revoked: false,
                revoked_credential_ids: Vec::new(),
                consumed_invitation_ids: Vec::new(),
            });
        }

        let mut next = guard.clone();
        let account = next
            .accounts
            .iter_mut()
            .find(|account| account.id == account_id)
            .expect("account exists");
        account.revoked_at = Some(now_iso.clone());

        let mut revoked_credential_ids = Vec::new();
        for credential in &mut next.credentials {
            if credential.account_id == account_id && credential.revoked_at.is_none() {
                credential.revoked_at = Some(now_iso.clone());
                revoked_credential_ids.push(credential.id.clone());
            }
        }
        let mut consumed_invitation_ids = Vec::new();
        for invitation in &mut next.invitations {
            let targets_account = invitation.target_account_id.as_deref() == Some(account_id);
            let issued_by_account = invitation.created_by_account_id == account_id;
            if invitation.consumed_at.is_none() && (targets_account || issued_by_account) {
                invitation.consumed_at = Some(now_iso.clone());
                consumed_invitation_ids.push(invitation.id.clone());
            }
        }
        self.commit_locked(&mut guard, next)?;
        Ok(AccountRevocation {
            account_id: account_id.to_string(),
            revoked: true,
            revoked_credential_ids,
            consumed_invitation_ids,
        })
    }

    pub fn revoke_credential(
        &self,
        credential_id: &str,
        caller_account_id: Option<&str>,
        caller_permissions: &[Permission],
        now: SystemTime,
    ) -> Result<CredentialRevocation, AccessError> {
        let now_ms = system_time_ms(now);
        let now_iso = clock::iso_from_ms(now_ms);
        let mut guard = self.lock_state();
        let existing = guard
            .credentials
            .iter()
            .find(|credential| credential.id == credential_id)
            .cloned();
        let credential_account_id = existing.as_ref().map(|c| c.account_id.clone());

        if caller_permissions.contains(&Permission::AccessManage) {
            if credential_account_id.as_deref() == Some(OWNER_ACCOUNT_ID)
                && caller_account_id != Some(OWNER_ACCOUNT_ID)
            {
                return Err(AccessError::PermissionDenied(
                    "Only the owner can modify the owner account".into(),
                ));
            }
        } else if caller_account_id.is_none()
            || credential_account_id.as_deref() != caller_account_id
        {
            return Err(AccessError::PermissionDenied(
                "You can only revoke your own devices".into(),
            ));
        }

        let Some(credential) = existing.filter(|credential| credential.revoked_at.is_none()) else {
            return Ok(CredentialRevocation {
                credential_id: credential_id.to_string(),
                revoked: false,
                account_id: credential_account_id,
            });
        };

        let mut next = guard.clone();
        let stored = next
            .credentials
            .iter_mut()
            .find(|item| item.id == credential.id)
            .expect("credential exists");
        stored.revoked_at = Some(now_iso);
        self.commit_locked(&mut guard, next)?;
        Ok(CredentialRevocation {
            credential_id: credential_id.to_string(),
            revoked: true,
            account_id: credential_account_id,
        })
    }

    pub fn status_for(&self, account_id: &str) -> Result<StatusSnapshot, AccessError> {
        let state = self.lock_state();
        let account = state
            .accounts
            .iter()
            .find(|account| account.id == account_id && account.revoked_at.is_none())
            .ok_or_else(|| {
                AccessError::AccountRevoked("Account is revoked or unavailable".into())
            })?;
        Ok(StatusSnapshot {
            policy: effective_policy(&state.policy),
            current_account: AccessStatusCurrentAccount {
                id: account.id.clone(),
                service: account.service,
                label: account.label.clone(),
                avatar_revision: account.avatar_revision.clone(),
                permissions: resolve_account_permissions(account),
            },
        })
    }

    pub fn account_summary(&self, account_id: &str) -> Option<AccountSummary> {
        let state = self.lock_state();
        state
            .accounts
            .iter()
            .find(|account| account.id == account_id)
            .map(StoredAccount::summary)
    }

    pub fn account_entry(&self, account_id: &str, now: SystemTime) -> Option<AccountEntry> {
        let state = self.lock_state();
        account_entry_from_state(&state, account_id, system_time_ms(now), true)
    }

    pub fn credential_entry(&self, credential_id: &str) -> Option<CredentialEntry> {
        let state = self.lock_state();
        state
            .credentials
            .iter()
            .find(|credential| credential.id == credential_id)
            .map(StoredCredential::entry)
    }

    pub fn invitation_summary(&self, invitation_id: &str) -> Option<InvitationSummary> {
        let state = self.lock_state();
        state
            .invitations
            .iter()
            .find(|invitation| invitation.id == invitation_id)
            .map(StoredInvitation::summary)
    }

    pub fn all_accounts(&self, now: SystemTime) -> Vec<AccountEntry> {
        let state = self.lock_state();
        accounts_from_state(&state, system_time_ms(now))
    }

    pub fn invitations(&self, now: SystemTime) -> Vec<InvitationSummary> {
        let state = self.lock_state();
        pending_invitations(&state, system_time_ms(now))
    }

    pub fn accounts_snapshot(&self, now: SystemTime) -> AccountsSnapshot {
        let state = self.lock_state();
        let now_ms = system_time_ms(now);
        AccountsSnapshot {
            accounts: accounts_from_state(&state, now_ms),
            invitations: pending_invitations(&state, now_ms),
        }
    }

    pub fn changed_payload(&self, subscription_id: &str, now: SystemTime) -> AccessAccountsChanged {
        let state = self.lock_state();
        let now_ms = system_time_ms(now);
        AccessAccountsChanged {
            subscription_id: subscription_id.to_string(),
            accounts: accounts_from_state(&state, now_ms),
            invitations: Some(pending_invitations(&state, now_ms)),
        }
    }

    pub fn update_account(
        &self,
        caller_account_id: &str,
        caller_permissions: &[Permission],
        account_id: Option<&str>,
        label: Option<&str>,
        permissions: Option<&[Permission]>,
        metadata: Option<&EntityMetadata>,
        now: SystemTime,
    ) -> Result<AccountUpdate, AccessError> {
        let target_id = account_id.unwrap_or(caller_account_id);
        if target_id.is_empty() {
            return Err(AccessError::InvalidInput(
                "Target accountId is required".into(),
            ));
        }
        if caller_account_id != target_id {
            require_manage(caller_permissions)?;
            require_owner_to_touch_owner(caller_account_id, target_id)?;
        }
        if permissions.is_some() || metadata.is_some() {
            require_manage(caller_permissions)?;
        }
        if let Some(requested) = permissions {
            enforce_permission_ceiling(caller_permissions, requested)?;
        }

        let mut guard = self.lock_state();
        let existing = guard
            .accounts
            .iter()
            .find(|account| account.id == target_id)
            .cloned()
            .ok_or_else(|| AccessError::AccountNotFound("Account not found".into()))?;
        if existing.revoked_at.is_some() {
            return Err(AccessError::AccountRevoked("Account is revoked".into()));
        }
        if existing.id == OWNER_ACCOUNT_ID && permissions.is_some() {
            return Err(AccessError::InvalidInput(
                "Built-in owner account permissions cannot be changed".into(),
            ));
        }
        let next_label = label.map(str::trim).unwrap_or(&existing.label).to_string();
        if next_label.is_empty() {
            return Err(AccessError::InvalidInput(
                "Account label cannot be empty".into(),
            ));
        }
        let next_permissions = if existing.id == OWNER_ACCOUNT_ID {
            OWNER_PERMISSIONS.to_vec()
        } else if let Some(requested) = permissions {
            dedupe_permissions(requested)
        } else {
            resolve_account_permissions(&existing)
        };
        if existing.id != OWNER_ACCOUNT_ID && !is_owner_permission_set(&next_permissions) {
            return Err(AccessError::PermissionDenied(
                "Accounts must have all owner permissions".into(),
            ));
        }
        let previous_permissions = resolve_account_permissions(&existing);
        let label_changed = existing.label != next_label;
        let permissions_changed = !same_permission_set(&previous_permissions, &next_permissions);

        let mut next = guard.clone();
        let account = next
            .accounts
            .iter_mut()
            .find(|account| account.id == target_id)
            .expect("account exists");
        account.label = next_label;
        account.permissions = next_permissions;
        if let Some(patch) = metadata {
            for (key, value) in patch {
                if value.is_null() {
                    account.metadata.remove(key);
                } else {
                    account.metadata.insert(key.clone(), value.clone());
                }
            }
        }
        let now_ms = system_time_ms(now);
        let entry =
            account_entry_from_state(&next, target_id, now_ms, true).expect("account exists");
        self.commit_locked(&mut guard, next)?;
        Ok(AccountUpdate {
            account: entry,
            label_changed,
            permissions_changed,
        })
    }
}

pub fn resolve_next_access_policy(
    previous: &AccessPolicy,
    mode: Option<AccessMode>,
    relay_requires_auth: Option<bool>,
) -> (AccessMode, bool) {
    resolve_next_policy(
        previous.mode,
        previous.relay_requires_auth || previous.mode == AccessMode::Protected,
        mode,
        relay_requires_auth,
    )
}

fn resolve_next_policy(
    previous_mode: AccessMode,
    previous_relay_requires_auth: bool,
    mode: Option<AccessMode>,
    relay_requires_auth: Option<bool>,
) -> (AccessMode, bool) {
    let next_mode = mode.unwrap_or(previous_mode);
    // One-way latch: once invites are mandatory on relay, nothing lifts that.
    let next_relay = previous_relay_requires_auth
        || next_mode == AccessMode::Protected
        || relay_requires_auth == Some(true);
    (next_mode, next_relay)
}

fn effective_policy(policy: &AccessPolicy) -> AccessPolicy {
    AccessPolicy {
        mode: policy.mode,
        relay_requires_auth: policy.relay_requires_auth || policy.mode == AccessMode::Protected,
        updated_at: policy.updated_at.clone(),
    }
}

fn require_manage(permissions: &[Permission]) -> Result<(), AccessError> {
    if permissions.contains(&Permission::AccessManage) {
        Ok(())
    } else {
        Err(AccessError::PermissionDenied(
            "Operation requires access.manage permission".into(),
        ))
    }
}

fn require_owner_authority(permissions: &[Permission]) -> Result<(), AccessError> {
    if OWNER_PERMISSIONS
        .iter()
        .all(|permission| permissions.contains(permission))
    {
        Ok(())
    } else {
        Err(AccessError::PermissionDenied(
            "Turning off access control requires every owner permission".into(),
        ))
    }
}

fn require_way_back_in(
    caller: &PolicyCaller,
    current: &AccessPolicy,
    mode: Option<AccessMode>,
    relay_requires_auth: Option<bool>,
) -> Result<(), AccessError> {
    if caller.password_configured
        || caller.route == AccessRoute::Local
        || current.mode == AccessMode::Protected
    {
        return Ok(());
    }
    let (next_mode, next_relay) = resolve_next_policy(
        current.mode,
        current.relay_requires_auth,
        mode,
        relay_requires_auth,
    );
    // Local callers already returned, so the caller's route is direct. Turning
    // on relay-only authentication does not change direct admissions.
    let evicts_caller = next_mode == AccessMode::Protected;
    let _ = next_relay;
    if !evicts_caller || caller.proven_device.is_some() {
        Ok(())
    } else {
        Err(AccessError::PermissionDenied(
            "Turning on access control from a remote connection requires a verified device".into(),
        ))
    }
}

fn require_caller_account_manage(
    state: &StoredState,
    caller_account_id: &str,
) -> Result<(), AccessError> {
    let Some(caller) = find_active_account(state, caller_account_id) else {
        return Err(AccessError::PermissionDenied(
            "Operation requires access.manage permission".into(),
        ));
    };
    require_manage(&resolve_account_permissions(caller))
}

fn require_owner_to_touch_owner(
    caller_account_id: &str,
    target_account_id: &str,
) -> Result<(), AccessError> {
    if target_account_id == OWNER_ACCOUNT_ID && caller_account_id != OWNER_ACCOUNT_ID {
        Err(AccessError::PermissionDenied(
            "Only the owner can modify the owner account".into(),
        ))
    } else {
        Ok(())
    }
}

fn enforce_permission_ceiling(
    caller_permissions: &[Permission],
    requested: &[Permission],
) -> Result<(), AccessError> {
    let mut missing = Vec::new();
    for permission in requested {
        if !caller_permissions.contains(permission) && !missing.contains(permission) {
            missing.push(*permission);
        }
    }
    if missing.is_empty() {
        Ok(())
    } else {
        let names = missing
            .iter()
            .map(|permission| permission.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        Err(AccessError::PermissionDenied(format!(
            "Caller lacks permission to grant: {names}"
        )))
    }
}

fn require_issuer_may_grant(
    issuer: Option<&StoredAccount>,
    granted: &[Permission],
) -> Result<(), AccessError> {
    let held = issuer
        .filter(|account| account.revoked_at.is_none())
        .map(resolve_account_permissions)
        .unwrap_or_default();
    if !held.contains(&Permission::AccessManage)
        || !granted.iter().all(|permission| held.contains(permission))
    {
        return Err(AccessError::InvalidInvite(
            "Invite issuer is no longer authorized to grant this access".into(),
        ));
    }
    Ok(())
}

fn resolve_account_permissions(account: &StoredAccount) -> Vec<Permission> {
    if account.id == OWNER_ACCOUNT_ID {
        OWNER_PERMISSIONS.to_vec()
    } else {
        dedupe_permissions(&account.permissions)
    }
}

fn dedupe_permissions(permissions: &[Permission]) -> Vec<Permission> {
    let mut seen = HashSet::new();
    permissions
        .iter()
        .copied()
        .filter(|permission| seen.insert(*permission))
        .collect()
}

fn is_owner_permission_set(permissions: &[Permission]) -> bool {
    let unique = dedupe_permissions(permissions);
    unique.len() == OWNER_PERMISSIONS.len()
        && OWNER_PERMISSIONS
            .iter()
            .all(|permission| unique.contains(permission))
}

fn same_permission_set(a: &[Permission], b: &[Permission]) -> bool {
    dedupe_permissions(a).len() == dedupe_permissions(b).len()
        && a.iter().all(|permission| b.contains(permission))
        && b.iter().all(|permission| a.contains(permission))
}

fn find_active_account<'a>(state: &'a StoredState, account_id: &str) -> Option<&'a StoredAccount> {
    state
        .accounts
        .iter()
        .find(|account| account.id == account_id && account.revoked_at.is_none())
}

fn is_live_credential(credential: &StoredCredential, now_ms: i64) -> bool {
    if credential.revoked_at.is_some() {
        return false;
    }
    credential
        .expires_at
        .as_deref()
        .is_none_or(|expires_at| !has_expired(expires_at, now_ms))
}

fn has_expired(expires_at: &str, now_ms: i64) -> bool {
    clock::parse_iso_ms(expires_at).is_none_or(|expires_ms| expires_ms <= now_ms)
}

fn find_live_device_credential(
    state: &StoredState,
    public_key_b64: &str,
    now_ms: i64,
) -> Option<ResolvedDeviceCredential> {
    let credential = state
        .credentials
        .iter()
        .find(|credential| credential.public_key_b64 == public_key_b64)?;
    if !is_live_credential(credential, now_ms) {
        return None;
    }
    let account = find_active_account(state, &credential.account_id)?;
    let account_entry = account_entry_from_stored(state, account, now_ms, true);
    Some(ResolvedDeviceCredential {
        credential: credential.entry(),
        account: account_entry,
    })
}

fn account_entry_from_state(
    state: &StoredState,
    account_id: &str,
    now_ms: i64,
    include_credentials: bool,
) -> Option<AccountEntry> {
    let account = state
        .accounts
        .iter()
        .find(|account| account.id == account_id)?;
    Some(account_entry_from_stored(
        state,
        account,
        now_ms,
        include_credentials,
    ))
}

fn account_entry_from_stored(
    state: &StoredState,
    account: &StoredAccount,
    now_ms: i64,
    include_credentials: bool,
) -> AccountEntry {
    let credentials = include_credentials.then(|| {
        let mut rows: Vec<&StoredCredential> = state
            .credentials
            .iter()
            .filter(|credential| {
                credential.account_id == account.id && is_live_credential(credential, now_ms)
            })
            .collect();
        rows.sort_by(|a, b| a.created_at.cmp(&b.created_at));
        rows.into_iter()
            .map(StoredCredential::entry)
            .collect::<Vec<_>>()
    });
    AccountEntry {
        id: account.id.clone(),
        service: account.service,
        label: account.label.clone(),
        avatar_revision: account.avatar_revision.clone(),
        permissions: Some(resolve_account_permissions(account)),
        metadata: Some(account.metadata.clone()),
        created_at: Some(account.created_at.clone()),
        credentials,
    }
}

fn accounts_from_state(state: &StoredState, now_ms: i64) -> Vec<AccountEntry> {
    let mut accounts: Vec<&StoredAccount> = state
        .accounts
        .iter()
        .filter(|account| account.revoked_at.is_none())
        .collect();
    accounts.sort_by(|a, b| {
        let rank = |id: &str| if id == OWNER_ACCOUNT_ID { 0 } else { 1 };
        rank(&a.id)
            .cmp(&rank(&b.id))
            .then_with(|| a.created_at.cmp(&b.created_at))
    });
    accounts
        .into_iter()
        .map(|account| account_entry_from_stored(state, account, now_ms, true))
        .collect()
}

fn pending_invitations(state: &StoredState, now_ms: i64) -> Vec<InvitationSummary> {
    let mut pending: Vec<&StoredInvitation> = state
        .invitations
        .iter()
        .filter(|invitation| {
            invitation.consumed_at.is_none() && !has_expired(&invitation.expires_at, now_ms)
        })
        .collect();
    pending.sort_by(|a, b| a.created_at.cmp(&b.created_at));
    pending.into_iter().map(StoredInvitation::summary).collect()
}

fn upsert_device_credential(
    state: &mut StoredState,
    account_id: &str,
    public_key_b64: &str,
    label: &str,
    client_type: &str,
    now_iso: &str,
    now_ms: i64,
    allow_reassign_account: bool,
    expiry: ExpiryOnEnroll,
) -> Result<UpsertedCredential, AccessError> {
    let existing = state
        .credentials
        .iter()
        .find(|credential| credential.public_key_b64 == public_key_b64)
        .cloned();

    let mut replaced = None;
    if let Some(existing) = existing {
        let is_live = is_live_credential(&existing, now_ms);
        if existing.revoked_at.is_none() && existing.account_id == account_id {
            if !is_live && expiry == ExpiryOnEnroll::Keep {
                return Ok(UpsertedCredential {
                    credential: existing,
                    created: false,
                    replaced: None,
                });
            }
            let keeps_expiry = is_live && expiry != ExpiryOnEnroll::Clear;
            let updated = state
                .credentials
                .iter_mut()
                .find(|credential| credential.id == existing.id)
                .expect("credential exists");
            updated.label = label.to_string();
            updated.client_type = client_type.to_string();
            updated.last_used_at = now_iso.to_string();
            if !keeps_expiry {
                updated.expires_at = None;
            }
            return Ok(UpsertedCredential {
                credential: updated.clone(),
                created: !is_live,
                replaced: None,
            });
        }
        if is_live && !allow_reassign_account {
            return Err(AccessError::DeviceKeyConflict(
                "This device is already signed in to another account".into(),
            ));
        }
        if existing.revoked_at.is_none() {
            replaced = Some(ReplacedCredential {
                credential_id: existing.id.clone(),
                account_id: existing.account_id.clone(),
            });
        }
        state
            .credentials
            .retain(|credential| credential.id != existing.id);
    }

    let id = generate_unique_id("cred_", 8, |candidate| {
        state
            .credentials
            .iter()
            .any(|credential| credential.id == candidate)
    })?;
    let credential = StoredCredential {
        id: id.clone(),
        account_id: account_id.to_string(),
        alg: CredentialAlg::Ed25519,
        public_key_b64: public_key_b64.to_string(),
        label: label.to_string(),
        client_type: client_type.to_string(),
        created_at: now_iso.to_string(),
        last_used_at: now_iso.to_string(),
        expires_at: None,
        revoked_at: None,
    };
    state.credentials.push(credential.clone());
    Ok(UpsertedCredential {
        credential,
        created: true,
        replaced,
    })
}

fn validate_device_public_key(public_key_b64: &str) -> Result<(), AccessError> {
    if is_valid_ed25519_public_key_b64(public_key_b64) {
        Ok(())
    } else {
        Err(AccessError::InvalidCredential(
            "Invalid device public key".into(),
        ))
    }
}

fn validate_state(state: &StoredState) -> Result<(), String> {
    let owner = state
        .accounts
        .iter()
        .find(|account| account.id == OWNER_ACCOUNT_ID)
        .ok_or_else(|| "built-in owner account is missing".to_string())?;
    if owner.revoked_at.is_some() {
        return Err("built-in owner account is revoked".into());
    }
    if !is_owner_permission_set(&owner.permissions) {
        return Err("built-in owner account lacks owner permissions".into());
    }
    if owner.label.trim().is_empty() {
        return Err("built-in owner account has an empty label".into());
    }

    let mut account_ids = HashSet::new();
    for account in &state.accounts {
        if account.id.is_empty() || !account_ids.insert(account.id.as_str()) {
            return Err("account ids must be non-empty and unique".into());
        }
        if account.label.trim().is_empty() {
            return Err(format!("account {} has an empty label", account.id));
        }
        if account.revoked_at.is_some() && account.id == OWNER_ACCOUNT_ID {
            return Err("built-in owner account is revoked".into());
        }
    }

    let mut credential_ids = HashSet::new();
    let mut public_keys = HashSet::new();
    for credential in &state.credentials {
        if credential.id.is_empty() || !credential_ids.insert(credential.id.as_str()) {
            return Err("credential ids must be non-empty and unique".into());
        }
        if !public_keys.insert(credential.public_key_b64.as_str()) {
            return Err(format!(
                "duplicate device public key on credential {}",
                credential.id
            ));
        }
        if !is_valid_ed25519_public_key_b64(&credential.public_key_b64) {
            return Err(format!(
                "credential {} has an invalid device public key",
                credential.id
            ));
        }
        if !account_ids.contains(credential.account_id.as_str()) {
            return Err(format!(
                "credential {} references a missing account",
                credential.id
            ));
        }
    }

    let mut invitation_ids = HashSet::new();
    let mut token_hashes = HashSet::new();
    for invitation in &state.invitations {
        if invitation.id.is_empty() || !invitation_ids.insert(invitation.id.as_str()) {
            return Err("invitation ids must be non-empty and unique".into());
        }
        if invitation.token_hash.is_empty() || !token_hashes.insert(invitation.token_hash.as_str())
        {
            return Err("invitation token hashes must be non-empty and unique".into());
        }
        if !account_ids.contains(invitation.created_by_account_id.as_str()) {
            return Err(format!(
                "invitation {} references a missing issuer",
                invitation.id
            ));
        }
        if let Some(target_id) = &invitation.target_account_id
            && !account_ids.contains(target_id.as_str())
        {
            return Err(format!(
                "invitation {} references a missing target account",
                invitation.id
            ));
        }
        if invitation.target_kind == InvitationTargetKind::NewAccount
            && invitation
                .target_label
                .as_deref()
                .map(str::trim)
                .unwrap_or("")
                .is_empty()
        {
            return Err(format!("invitation {} is missing a label", invitation.id));
        }
        if let Some(permissions) = &invitation.target_permissions
            && !is_owner_permission_set(permissions)
        {
            return Err(format!(
                "invitation {} does not grant owner permissions",
                invitation.id
            ));
        }
    }
    Ok(())
}

fn system_time_ms(now: SystemTime) -> i64 {
    match now.duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_millis() as i64,
        Err(error) => -(error.duration().as_millis() as i64),
    }
}

fn iso_from_system_time(now: SystemTime) -> String {
    clock::iso_from_ms(system_time_ms(now))
}

fn sha256_hex(text: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(text.as_bytes());
    format!("{:x}", hasher.finalize())
}

fn random_bytes(length: usize) -> Result<Vec<u8>, AccessError> {
    let mut bytes = vec![0u8; length];
    getrandom::fill(&mut bytes)
        .map_err(|_| AccessError::InvalidInput("Random source unavailable".into()))?;
    Ok(bytes)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn generate_unique_id(
    prefix: &str,
    byte_length: usize,
    is_taken: impl Fn(&str) -> bool,
) -> Result<String, AccessError> {
    for _ in 0..16 {
        let candidate = format!("{prefix}{}", hex(&random_bytes(byte_length)?));
        if !is_taken(&candidate) {
            return Ok(candidate);
        }
    }
    Err(AccessError::InvalidInput(
        "Failed to allocate a unique id".into(),
    ))
}

fn generate_invitation_token() -> Result<String, AccessError> {
    let bytes = random_bytes(24)?;
    Ok(format!("paseo_inv_{}", URL_SAFE_NO_PAD.encode(bytes)))
}

fn ensure_private_dir(dir: &Path) -> io::Result<()> {
    match fs::metadata(dir) {
        Ok(metadata) if !metadata.is_dir() => {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("{} is not a directory", dir.display()),
            ));
        }
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            crate::paseo_lock::private_dir(dir)?;
        }
        Err(error) => return Err(error),
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
    }
    let _ = dir;
    Ok(())
}

fn set_private_file_permissions(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    }
    let _ = path;
    Ok(())
}

fn sync_directory(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        let handle = fs::File::open(dir)?;
        handle.sync_all()?;
    }
    let _ = dir;
    Ok(())
}

fn write_state_atomic(path: &Path, state: &StoredState) -> io::Result<()> {
    let dir = path
        .parent()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "state path has no parent"))?;
    ensure_private_dir(dir)?;
    let mut bytes = serde_json::to_vec_pretty(state).map_err(io::Error::other)?;
    bytes.push(b'\n');
    let temp = dir.join(format!(
        ".{ACCESS_STATE_FILE}.{}.tmp",
        uuid::Uuid::new_v4().simple()
    ));
    let result = (|| {
        let mut file = crate::paseo_lock::private_file(&temp)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temp, path)?;
        set_private_file_permissions(path)?;
        sync_directory(dir)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temp);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use burrow_protocol::server_info;
    use std::time::Duration;

    const BASE_MS: i64 = 1_800_000_000_000;

    struct TempHome(PathBuf);

    impl TempHome {
        fn new(name: &str) -> Self {
            let path = std::env::temp_dir().join(format!(
                "burrow-access-store-{name}-{}",
                uuid::Uuid::new_v4().simple()
            ));
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempHome {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn t(ms: i64) -> SystemTime {
        UNIX_EPOCH + Duration::from_millis(ms.max(0) as u64)
    }

    fn device() -> ProvenDevice {
        let keypair = crate::device_auth::DeviceKeypair::generate().unwrap();
        ProvenDevice {
            public_key_b64: keypair.public_key_b64().to_string(),
            label: "Laptop".into(),
            client_type: "browser".into(),
        }
    }

    fn owner_policy_caller(route: AccessRoute) -> PolicyCaller {
        PolicyCaller {
            account_id: OWNER_ACCOUNT_ID.into(),
            permissions: OWNER_PERMISSIONS.to_vec(),
            route,
            password_configured: false,
            proven_device: None,
        }
    }

    fn all_perms() -> Vec<Permission> {
        OWNER_PERMISSIONS.to_vec()
    }

    fn create_new_account_invite(
        store: &AccessStore,
        label: &str,
        now: SystemTime,
    ) -> InvitationCreated {
        store
            .create_invitation(
                OWNER_ACCOUNT_ID,
                &all_perms(),
                InvitationTargetKind::NewAccount,
                None,
                Some(label),
                Some(&all_perms()),
                None,
                now,
            )
            .unwrap()
    }

    fn redeem_new_account(
        store: &AccessStore,
        label: &str,
        now: SystemTime,
    ) -> (InvitationRedemption, ProvenDevice) {
        let created = create_new_account_invite(store, label, now);
        let device = device();
        let redemption = store
            .redeem_invitation(
                &created.token,
                &device.public_key_b64,
                &device.label,
                &device.client_type,
                now,
            )
            .unwrap();
        (redemption, device)
    }

    fn set_credential_expiry(store: &AccessStore, credential_id: &str, expiry_ms: Option<i64>) {
        let mut guard = store.lock_state();
        let mut next = guard.clone();
        let credential = next
            .credentials
            .iter_mut()
            .find(|credential| credential.id == credential_id)
            .unwrap();
        credential.expires_at = expiry_ms.map(clock::iso_from_ms);
        store.commit_locked(&mut guard, next).unwrap();
    }

    #[test]
    fn owner_permissions_match_protocol_server_info() {
        let ours = OWNER_PERMISSIONS
            .iter()
            .map(|permission| permission.as_str())
            .collect::<Vec<_>>();
        assert_eq!(ours, server_info::OWNER_PERMISSIONS.to_vec());
    }

    #[test]
    fn seeds_owner_and_open_policy_on_missing_file() {
        let home = TempHome::new("seed");
        let now = t(BASE_MS);
        let store = AccessStore::open(home.path(), now).unwrap();
        let policy = store.policy();
        assert_eq!(policy.mode, AccessMode::Open);
        assert!(!policy.relay_requires_auth);
        assert_eq!(policy.updated_at, clock::iso_from_ms(BASE_MS));

        let status = store.status_for(OWNER_ACCOUNT_ID).unwrap();
        assert_eq!(status.current_account.id, OWNER_ACCOUNT_ID);
        assert_eq!(status.current_account.label, "Owner");
        assert_eq!(status.current_account.service, false);
        assert_eq!(
            status.current_account.permissions,
            OWNER_PERMISSIONS.to_vec()
        );
        assert!(!store.path().exists() || store.path().is_file());
        let state = store.lock_state();
        assert_eq!(state.accounts.len(), 1);
        assert!(state.credentials.is_empty());
        assert!(state.invitations.is_empty());
        assert_eq!(state.accounts[0].created_at, clock::iso_from_ms(BASE_MS));
    }

    #[cfg(unix)]
    #[test]
    fn state_file_and_directory_are_private() {
        use std::os::unix::fs::PermissionsExt;
        let home = TempHome::new("perms");
        let store = AccessStore::open(home.path(), t(BASE_MS)).unwrap();
        let access_dir = home.path().join(ACCESS_DIR_NAME);
        assert_eq!(
            fs::metadata(&access_dir).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            fs::metadata(store.path()).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let entries = fs::read_dir(&access_dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        assert_eq!(entries, vec![ACCESS_STATE_FILE.to_string()]);
    }

    #[test]
    fn corrupt_or_unreadable_state_is_an_error_and_not_reset() {
        let home = TempHome::new("corrupt");
        let path = access_state_path(home.path());
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, b"{ not json").unwrap();
        let error = AccessStore::open(home.path(), t(BASE_MS)).unwrap_err();
        assert!(matches!(error, AccessStoreOpenError::Corrupt(_)));
        assert_eq!(fs::read(&path).unwrap(), b"{ not json");

        let home2 = TempHome::new("missing-owner");
        let path2 = access_state_path(home2.path());
        fs::create_dir_all(path2.parent().unwrap()).unwrap();
        let state = StoredState::seeded(&clock::iso_from_ms(BASE_MS));
        let mut json = serde_json::to_value(&state).unwrap();
        json["accounts"] = serde_json::json!([]);
        fs::write(&path2, serde_json::to_vec(&json).unwrap()).unwrap();
        let error2 = AccessStore::open(home2.path(), t(BASE_MS)).unwrap_err();
        assert!(matches!(error2, AccessStoreOpenError::Corrupt(_)));
        assert!(serde_json::from_slice::<Value>(&fs::read(&path2).unwrap()).is_ok());

        let home3 = TempHome::new("unreadable");
        let path3 = access_state_path(home3.path());
        fs::create_dir_all(&path3).unwrap();
        let error3 = AccessStore::open(home3.path(), t(BASE_MS)).unwrap_err();
        assert!(matches!(error3, AccessStoreOpenError::Io(_)));
    }

    #[test]
    fn failed_write_leaves_old_in_memory_and_disk_state() {
        let home = TempHome::new("write-fail");
        let store = AccessStore::open(home.path(), t(BASE_MS)).unwrap();
        let old_policy = store.policy();
        let access_dir = home.path().join(ACCESS_DIR_NAME);
        fs::rename(&access_dir, home.path().join("access-backup")).unwrap();
        fs::write(&access_dir, b"blocked").unwrap();

        let error = store
            .set_policy(
                &owner_policy_caller(AccessRoute::Local),
                Some(AccessMode::Protected),
                None,
                t(BASE_MS + 1000),
            )
            .unwrap_err();
        assert_eq!(error.code(), "not_saved");
        assert_eq!(store.policy(), old_policy);
        assert_eq!(store.all_accounts(t(BASE_MS)).len(), 1);
    }

    #[test]
    fn create_invitation_formats_hash_only_and_ttl_boundaries() {
        let home = TempHome::new("invite-create");
        let now = t(BASE_MS);
        let store = AccessStore::open(home.path(), now).unwrap();
        let created = store
            .create_invitation(
                OWNER_ACCOUNT_ID,
                &all_perms(),
                InvitationTargetKind::NewAccount,
                None,
                Some("  Phone  "),
                Some(&all_perms()),
                None,
                now,
            )
            .unwrap();
        assert!(created.token.starts_with("paseo_inv_"));
        let token_body = created.token.strip_prefix("paseo_inv_").unwrap();
        assert_eq!(token_body.len(), 32);
        let token_bytes = URL_SAFE_NO_PAD.decode(token_body).unwrap();
        assert_eq!(token_bytes.len(), 24);

        let inv = &created.invitation;
        assert!(inv.id.starts_with("inv_"));
        assert_eq!(inv.id.len(), 4 + 16);
        assert!(inv.id[4..].bytes().all(|b| b.is_ascii_hexdigit()));
        assert_eq!(inv.target_kind, InvitationTargetKind::NewAccount);
        assert_eq!(inv.target_label.as_deref(), Some("Phone"));
        assert_eq!(inv.target_permissions, Some(OWNER_PERMISSIONS.to_vec()));
        assert_eq!(inv.created_by_account_id, OWNER_ACCOUNT_ID);
        assert_eq!(inv.created_at, clock::iso_from_ms(BASE_MS));
        assert_eq!(
            inv.expires_at,
            clock::iso_from_ms(BASE_MS + DEFAULT_INVITATION_TTL_MS as i64)
        );

        let raw = fs::read_to_string(store.path()).unwrap();
        assert!(!raw.contains(&created.token));
        assert!(!raw.contains(token_body));
        assert!(raw.contains(&sha256_hex(&created.token)));

        for bad in [Some(0), Some(MAX_INVITATION_TTL_MS + 1)] {
            let error = store
                .create_invitation(
                    OWNER_ACCOUNT_ID,
                    &all_perms(),
                    InvitationTargetKind::NewAccount,
                    None,
                    Some("Bad"),
                    Some(&all_perms()),
                    bad,
                    now,
                )
                .unwrap_err();
            assert_eq!(error.code(), "invalid_input");
        }
        let max = store
            .create_invitation(
                OWNER_ACCOUNT_ID,
                &all_perms(),
                InvitationTargetKind::NewAccount,
                None,
                Some("Max"),
                Some(&all_perms()),
                Some(MAX_INVITATION_TTL_MS),
                now,
            )
            .unwrap();
        assert_eq!(
            max.invitation.expires_at,
            clock::iso_from_ms(BASE_MS + MAX_INVITATION_TTL_MS as i64)
        );

        let denied = store
            .create_invitation(
                OWNER_ACCOUNT_ID,
                &[Permission::DaemonRead],
                InvitationTargetKind::NewAccount,
                None,
                Some("No"),
                Some(&all_perms()),
                None,
                now,
            )
            .unwrap_err();
        assert_eq!(denied.code(), "permission_denied");
    }

    #[test]
    fn new_account_validation_and_existing_account_targets() {
        let home = TempHome::new("invite-targets");
        let now = t(BASE_MS);
        let store = AccessStore::open(home.path(), now).unwrap();
        let restricted = store
            .create_invitation(
                OWNER_ACCOUNT_ID,
                &all_perms(),
                InvitationTargetKind::NewAccount,
                None,
                Some("Restricted"),
                Some(&[Permission::DaemonRead]),
                None,
                now,
            )
            .unwrap_err();
        assert_eq!(restricted.code(), "permission_denied");
        let empty_label = store
            .create_invitation(
                OWNER_ACCOUNT_ID,
                &all_perms(),
                InvitationTargetKind::NewAccount,
                None,
                Some("   "),
                Some(&all_perms()),
                None,
                now,
            )
            .unwrap_err();
        assert_eq!(empty_label.code(), "invalid_input");
        let empty_perms = store
            .create_invitation(
                OWNER_ACCOUNT_ID,
                &all_perms(),
                InvitationTargetKind::NewAccount,
                None,
                Some("Empty"),
                None,
                None,
                now,
            )
            .unwrap_err();
        assert_eq!(empty_perms.code(), "invalid_input");

        let (bob, _) = redeem_new_account(&store, "Bob", now);
        let bob_id = bob.account.id.clone();
        let existing = store
            .create_invitation(
                OWNER_ACCOUNT_ID,
                &all_perms(),
                InvitationTargetKind::ExistingAccount,
                Some(&bob_id),
                None,
                None,
                None,
                now,
            )
            .unwrap();
        assert_eq!(
            existing.invitation.target_account_id.as_deref(),
            Some(bob_id.as_str())
        );
        assert_eq!(existing.invitation.target_label.as_deref(), Some("Bob"));
        assert_eq!(existing.invitation.target_permissions, None);

        let owner_target = store
            .create_invitation(
                OWNER_ACCOUNT_ID,
                &all_perms(),
                InvitationTargetKind::ExistingAccount,
                Some(OWNER_ACCOUNT_ID),
                Some("Owner extra device"),
                None,
                None,
                now,
            )
            .unwrap();
        assert_eq!(
            owner_target.invitation.target_account_id.as_deref(),
            Some(OWNER_ACCOUNT_ID)
        );

        let missing_target = store
            .create_invitation(
                OWNER_ACCOUNT_ID,
                &all_perms(),
                InvitationTargetKind::ExistingAccount,
                None,
                None,
                None,
                None,
                now,
            )
            .unwrap_err();
        assert_eq!(missing_target.code(), "invalid_input");
        let unknown_target = store
            .create_invitation(
                OWNER_ACCOUNT_ID,
                &all_perms(),
                InvitationTargetKind::ExistingAccount,
                Some("acc_missing"),
                None,
                None,
                None,
                now,
            )
            .unwrap_err();
        assert_eq!(unknown_target.code(), "account_not_found");

        let delegate_denied = store
            .create_invitation(
                &bob_id,
                &all_perms(),
                InvitationTargetKind::ExistingAccount,
                Some(OWNER_ACCOUNT_ID),
                None,
                None,
                None,
                now,
            )
            .unwrap_err();
        assert_eq!(delegate_denied.code(), "permission_denied");
    }

    #[test]
    fn redeem_new_and_existing_account_commits_atomically_and_reloads() {
        let home = TempHome::new("redeem");
        let now = t(BASE_MS);
        let store = AccessStore::open(home.path(), now).unwrap();
        let created = create_new_account_invite(&store, "Bob", now);
        let bob_device = device();
        let redeem_at = t(BASE_MS + 1234);
        let redemption = store
            .redeem_invitation(
                &created.token,
                &bob_device.public_key_b64,
                "Bob Laptop",
                "browser",
                redeem_at,
            )
            .unwrap();
        assert_eq!(redemption.invitation_id, created.invitation.id);
        assert!(redemption.created_account);
        assert!(redemption.account.id.starts_with("acc_"));
        assert_eq!(redemption.account.id.len(), 4 + 16);
        assert_eq!(redemption.account.label, "Bob");
        assert_eq!(
            redemption.account.permissions,
            Some(OWNER_PERMISSIONS.to_vec())
        );
        assert!(redemption.credential.id.starts_with("cred_"));
        assert_eq!(redemption.credential.id.len(), 5 + 16);
        assert_eq!(redemption.credential.account_id, redemption.account.id);
        assert_eq!(redemption.credential.alg, CredentialAlg::Ed25519);
        assert_eq!(
            redemption.credential.public_key_b64,
            bob_device.public_key_b64
        );
        assert_eq!(redemption.credential.label, "Bob Laptop");
        assert_eq!(redemption.credential.client_type, "browser");
        assert_eq!(
            redemption.credential.created_at,
            clock::iso_from_ms(BASE_MS + 1234)
        );
        assert_eq!(
            redemption.credential.last_used_at,
            clock::iso_from_ms(BASE_MS + 1234)
        );
        assert_eq!(redemption.credential.revoked_at, None);
        assert!(
            store
                .list_invitations(&all_perms(), redeem_at)
                .unwrap()
                .is_empty()
        );

        let state = store.lock_state();
        let invitation = state
            .invitations
            .iter()
            .find(|invite| invite.id == created.invitation.id)
            .unwrap();
        assert_eq!(
            invitation.consumed_at.as_deref(),
            Some(clock::iso_from_ms(BASE_MS + 1234).as_str())
        );
        assert_eq!(state.accounts.len(), 2);
        assert_eq!(state.credentials.len(), 1);
        drop(state);

        let existing = store
            .create_invitation(
                OWNER_ACCOUNT_ID,
                &all_perms(),
                InvitationTargetKind::ExistingAccount,
                Some(&redemption.account.id),
                None,
                None,
                None,
                redeem_at,
            )
            .unwrap();
        let second_device = device();
        let second = store
            .redeem_invitation(
                &existing.token,
                &second_device.public_key_b64,
                "Bob Phone",
                "mobile",
                t(BASE_MS + 5000),
            )
            .unwrap();
        assert!(!second.created_account);
        assert_eq!(second.account.id, redemption.account.id);
        assert_ne!(second.credential.id, redemption.credential.id);
        let bob_entry = store
            .account_entry(&redemption.account.id, t(BASE_MS + 5000))
            .unwrap();
        assert_eq!(bob_entry.credentials.as_ref().unwrap().len(), 2);

        let before_reload = {
            let state = store.lock_state();
            state.clone()
        };
        drop(store);
        let reloaded = AccessStore::open(home.path(), t(BASE_MS + 10_000)).unwrap();
        assert_eq!(reloaded.policy().mode, AccessMode::Open);
        assert_eq!(reloaded.all_accounts(t(BASE_MS + 5000)).len(), 2);
        assert_eq!(
            reloaded
                .account_entry(&redemption.account.id, t(BASE_MS + 5000))
                .unwrap()
                .label,
            "Bob"
        );
        assert_eq!(
            *reloaded.lock_state(),
            before_reload,
            "reload should preserve the exact durable state"
        );
    }

    #[test]
    fn redeem_rejections_and_device_conflict_rollback() {
        let home = TempHome::new("redeem-rejects");
        let now = t(BASE_MS);
        let store = AccessStore::open(home.path(), now).unwrap();
        let unknown = store
            .redeem_invitation(
                "paseo_inv_unknown",
                &device().public_key_b64,
                "L",
                "cli",
                now,
            )
            .unwrap_err();
        assert_eq!(unknown.code(), "invalid_invite");

        let created = create_new_account_invite(&store, "Expired", now);
        let malformed = store
            .redeem_invitation(&created.token, "not-a-key", "L", "cli", now)
            .unwrap_err();
        assert_eq!(malformed.code(), "invalid_credential");
        assert_eq!(store.list_invitations(&all_perms(), now).unwrap().len(), 1);

        let expired = store
            .redeem_invitation(
                &created.token,
                &device().public_key_b64,
                "L",
                "cli",
                t(BASE_MS + DEFAULT_INVITATION_TTL_MS as i64 + 1),
            )
            .unwrap_err();
        assert_eq!(expired.code(), "invite_expired");

        let (alice, alice_device) = redeem_new_account(&store, "Alice", now);
        let alice_credential = alice.credential.id.clone();
        let conflict_invite = create_new_account_invite(&store, "Bob", now);
        let conflict = store
            .redeem_invitation(
                &conflict_invite.token,
                &alice_device.public_key_b64,
                "Duplicate",
                "browser",
                t(BASE_MS + 1000),
            )
            .unwrap_err();
        assert_eq!(conflict.code(), "device_key_conflict");
        assert_eq!(conflict.hello_rejected_reason(), Some("invalid_credential"));
        let pending = store.list_invitations(&all_perms(), now).unwrap();
        assert!(
            pending
                .iter()
                .any(|invite| invite.id == conflict_invite.invitation.id)
        );
        assert!(
            pending
                .iter()
                .any(|invite| invite.id == created.invitation.id)
        );
        let accounts = store.all_accounts(now);
        assert_eq!(accounts.len(), 2);
        assert!(accounts.iter().all(|account| account.label != "Bob"));
        assert_eq!(alice_credential, alice.credential.id);
        assert!(
            store
                .credential_for_device(&alice_device.public_key_b64, now)
                .is_some()
        );

        let bob_device = device();
        let bob = store
            .redeem_invitation(
                &conflict_invite.token,
                &bob_device.public_key_b64,
                "Bob",
                "cli",
                t(BASE_MS + 2000),
            )
            .unwrap();
        assert_eq!(bob.account.label, "Bob");
        let replay = store
            .redeem_invitation(
                &conflict_invite.token,
                &device().public_key_b64,
                "Replay",
                "cli",
                t(BASE_MS + 3000),
            )
            .unwrap_err();
        assert_eq!(replay.code(), "invite_used");
    }

    #[test]
    fn list_pending_only_and_revoke_invitation() {
        let home = TempHome::new("invite-revoke");
        let now = t(BASE_MS);
        let store = AccessStore::open(home.path(), now).unwrap();
        let first = store
            .create_invitation(
                OWNER_ACCOUNT_ID,
                &all_perms(),
                InvitationTargetKind::NewAccount,
                None,
                Some("A"),
                Some(&all_perms()),
                Some(1000),
                now,
            )
            .unwrap();
        let second = create_new_account_invite(&store, "B", now);
        assert_eq!(store.list_invitations(&all_perms(), now).unwrap().len(), 2);
        assert!(
            store
                .list_invitations(&[Permission::DaemonRead], now)
                .unwrap_err()
                .code()
                == "permission_denied"
        );

        let before_expiry = t(BASE_MS + 999);
        assert_eq!(
            store
                .list_invitations(&all_perms(), before_expiry)
                .unwrap()
                .len(),
            2
        );
        let after_expiry = t(BASE_MS + 1000);
        let pending = store.list_invitations(&all_perms(), after_expiry).unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id, second.invitation.id);

        let revoked = store
            .revoke_invitation(
                OWNER_ACCOUNT_ID,
                &all_perms(),
                &second.invitation.id,
                after_expiry,
            )
            .unwrap();
        assert!(revoked.revoked);
        assert!(revoked.was_pending);
        assert_eq!(revoked.target_account_id, None);
        let again = store
            .revoke_invitation(
                OWNER_ACCOUNT_ID,
                &all_perms(),
                &second.invitation.id,
                after_expiry,
            )
            .unwrap();
        assert!(!again.revoked);
        let unknown = store
            .revoke_invitation(OWNER_ACCOUNT_ID, &all_perms(), "inv_unknown", after_expiry)
            .unwrap();
        assert!(!unknown.revoked);
        let expired_but_unconsumed = store
            .revoke_invitation(
                OWNER_ACCOUNT_ID,
                &all_perms(),
                &first.invitation.id,
                after_expiry,
            )
            .unwrap();
        assert!(expired_but_unconsumed.revoked);
        assert!(!expired_but_unconsumed.was_pending);

        let (bob, _) = redeem_new_account(&store, "Bob", now);
        let owner_invite = store
            .create_invitation(
                OWNER_ACCOUNT_ID,
                &all_perms(),
                InvitationTargetKind::ExistingAccount,
                Some(OWNER_ACCOUNT_ID),
                None,
                None,
                Some(1000),
                now,
            )
            .unwrap();
        let denied = store
            .revoke_invitation(
                &bob.account.id,
                &all_perms(),
                &owner_invite.invitation.id,
                t(BASE_MS + 10_000),
            )
            .unwrap_err();
        assert_eq!(denied.code(), "permission_denied");
        assert_eq!(store.list_invitations(&all_perms(), now).unwrap().len(), 1);
    }

    #[test]
    fn revoke_account_cascades_credentials_and_invitations_and_blocks_owner() {
        let home = TempHome::new("account-revoke");
        let now = t(BASE_MS);
        let store = AccessStore::open(home.path(), now).unwrap();
        let (bob, bob_device) = redeem_new_account(&store, "Bob", now);
        let bob_id = bob.account.id.clone();
        let add_device = store
            .create_invitation(
                OWNER_ACCOUNT_ID,
                &all_perms(),
                InvitationTargetKind::ExistingAccount,
                Some(&bob_id),
                None,
                None,
                None,
                now,
            )
            .unwrap();
        let bob_device2 = device();
        let second = store
            .redeem_invitation(
                &add_device.token,
                &bob_device2.public_key_b64,
                "Bob 2",
                "mobile",
                t(BASE_MS + 1000),
            )
            .unwrap();
        let issued_by_bob = store
            .create_invitation(
                &bob_id,
                &all_perms(),
                InvitationTargetKind::NewAccount,
                None,
                Some("Guest"),
                Some(&all_perms()),
                None,
                t(BASE_MS + 2000),
            )
            .unwrap();
        let targeting_bob = store
            .create_invitation(
                OWNER_ACCOUNT_ID,
                &all_perms(),
                InvitationTargetKind::ExistingAccount,
                Some(&bob_id),
                None,
                None,
                None,
                t(BASE_MS + 3000),
            )
            .unwrap();

        let owner_error = store
            .revoke_account(OWNER_ACCOUNT_ID, OWNER_ACCOUNT_ID, now)
            .unwrap_err();
        assert_eq!(owner_error.code(), "cannot_revoke_owner");

        let revoked = store
            .revoke_account(&bob_id, OWNER_ACCOUNT_ID, t(BASE_MS + 4000))
            .unwrap();
        assert!(revoked.revoked);
        let mut expected_credentials =
            vec![bob.credential.id.clone(), second.credential.id.clone()];
        expected_credentials.sort();
        let mut actual_credentials = revoked.revoked_credential_ids.clone();
        actual_credentials.sort();
        assert_eq!(actual_credentials, expected_credentials);
        let mut expected_invites = vec![
            issued_by_bob.invitation.id.clone(),
            targeting_bob.invitation.id.clone(),
        ];
        expected_invites.sort();
        let mut actual_invites = revoked.consumed_invitation_ids.clone();
        actual_invites.sort();
        assert_eq!(actual_invites, expected_invites);

        assert_eq!(store.all_accounts(t(BASE_MS + 4000)).len(), 1);
        assert!(
            store
                .credential_for_device(&bob_device.public_key_b64, t(BASE_MS + 4000))
                .is_none()
        );
        assert!(
            store
                .credential_for_device(&bob_device2.public_key_b64, t(BASE_MS + 4000))
                .is_none()
        );
        assert!(
            store
                .list_invitations(&all_perms(), t(BASE_MS + 4000))
                .unwrap()
                .is_empty()
        );
        let redeem_consumed = store
            .redeem_invitation(
                &issued_by_bob.token,
                &device().public_key_b64,
                "Guest",
                "cli",
                t(BASE_MS + 5000),
            )
            .unwrap_err();
        assert_eq!(redeem_consumed.code(), "invite_used");

        let again = store
            .revoke_account(&bob_id, OWNER_ACCOUNT_ID, t(BASE_MS + 6000))
            .unwrap();
        assert!(!again.revoked);
        assert!(again.revoked_credential_ids.is_empty());
        let unknown = store
            .revoke_account("acc_missing", OWNER_ACCOUNT_ID, t(BASE_MS + 6000))
            .unwrap();
        assert!(!unknown.revoked);
    }

    #[test]
    fn credential_lookup_respects_revocation_account_expiry_and_use_recording() {
        let home = TempHome::new("credential-lookup");
        let now = t(BASE_MS);
        let store = AccessStore::open(home.path(), now).unwrap();
        let device = device();
        let enrolled = store
            .enroll_password_device(&device.public_key_b64, "Phone", "mobile", true, true, now)
            .unwrap();
        let credential_id = enrolled.credential.id.clone();

        let found = store
            .credential_for_device(&device.public_key_b64, t(BASE_MS + 1000))
            .unwrap();
        assert_eq!(found.credential.id, credential_id);
        assert_eq!(found.credential.last_used_at, clock::iso_from_ms(BASE_MS));
        assert_eq!(found.account.id, OWNER_ACCOUNT_ID);

        let touched = store
            .record_credential_use(&device.public_key_b64, t(BASE_MS + 2000))
            .unwrap()
            .unwrap();
        assert_eq!(
            touched.credential.last_used_at,
            clock::iso_from_ms(BASE_MS + 2000)
        );
        assert_eq!(
            store.credential_entry(&credential_id).unwrap().last_used_at,
            clock::iso_from_ms(BASE_MS + 2000)
        );

        set_credential_expiry(&store, &credential_id, Some(BASE_MS + 5000));
        assert!(
            store
                .credential_for_device(&device.public_key_b64, t(BASE_MS + 4999))
                .is_some()
        );
        assert!(
            store
                .credential_for_device(&device.public_key_b64, t(BASE_MS + 5000))
                .is_none()
        );
        assert!(
            store
                .record_credential_use(&device.public_key_b64, t(BASE_MS + 5000))
                .unwrap()
                .is_none()
        );
        assert!(
            store.all_accounts(t(BASE_MS + 5000))[0]
                .credentials
                .as_ref()
                .unwrap()
                .is_empty()
        );
        assert!(
            store.all_accounts(t(BASE_MS + 4999))[0]
                .credentials
                .as_ref()
                .unwrap()
                .iter()
                .any(|credential| credential.id == credential_id)
        );

        let revoked = store
            .revoke_credential(
                &credential_id,
                Some(OWNER_ACCOUNT_ID),
                &all_perms(),
                t(BASE_MS + 6000),
            )
            .unwrap();
        assert!(revoked.revoked);
        assert_eq!(revoked.account_id.as_deref(), Some(OWNER_ACCOUNT_ID));
        let again = store
            .revoke_credential(
                &credential_id,
                Some(OWNER_ACCOUNT_ID),
                &all_perms(),
                t(BASE_MS + 7000),
            )
            .unwrap();
        assert!(!again.revoked);
        assert!(
            store
                .credential_for_device(&device.public_key_b64, t(BASE_MS + 1000))
                .is_none()
        );
        let unknown = store
            .revoke_credential(
                "cred_missing",
                Some(OWNER_ACCOUNT_ID),
                &all_perms(),
                t(BASE_MS),
            )
            .unwrap();
        assert!(!unknown.revoked);
        assert_eq!(unknown.account_id, None);
    }

    #[test]
    fn password_enrollment_upserts_reassigns_and_revoked_rows_get_new_ids() {
        let home = TempHome::new("password-enroll");
        let now = t(BASE_MS);
        let store = AccessStore::open(home.path(), now).unwrap();
        let owner_device = device();
        let first = store
            .enroll_password_device(
                &owner_device.public_key_b64,
                "Phone",
                "mobile",
                true,
                true,
                now,
            )
            .unwrap();
        assert!(first.created);
        assert!(first.replaced.is_none());
        assert_eq!(first.account.id, OWNER_ACCOUNT_ID);
        let credential_id = first.credential.id.clone();

        let updated = store
            .enroll_password_device(
                &owner_device.public_key_b64,
                "Work",
                "browser",
                true,
                true,
                t(BASE_MS + 1000),
            )
            .unwrap();
        assert!(!updated.created);
        assert!(updated.replaced.is_none());
        assert_eq!(updated.credential.id, credential_id);
        assert_eq!(updated.credential.label, "Work");
        assert_eq!(updated.credential.client_type, "browser");
        assert_eq!(
            updated.credential.last_used_at,
            clock::iso_from_ms(BASE_MS + 1000)
        );

        set_credential_expiry(&store, &credential_id, Some(BASE_MS + 100_000));
        let kept = store
            .enroll_password_device(
                &owner_device.public_key_b64,
                "Kept",
                "browser",
                true,
                false,
                t(BASE_MS + 2000),
            )
            .unwrap();
        assert_eq!(kept.credential.id, credential_id);
        let state = store.lock_state();
        assert_eq!(
            state
                .credentials
                .iter()
                .find(|credential| credential.id == credential_id)
                .unwrap()
                .expires_at
                .as_deref(),
            Some(clock::iso_from_ms(BASE_MS + 100_000).as_str())
        );
        drop(state);

        let cleared = store
            .enroll_password_device(
                &owner_device.public_key_b64,
                "Cleared",
                "browser",
                true,
                true,
                t(BASE_MS + 3000),
            )
            .unwrap();
        assert_eq!(cleared.credential.id, credential_id);
        let state = store.lock_state();
        assert_eq!(
            state
                .credentials
                .iter()
                .find(|credential| credential.id == credential_id)
                .unwrap()
                .expires_at,
            None
        );
        drop(state);

        let (alice, alice_device) = redeem_new_account(&store, "Alice", t(BASE_MS + 4000));
        let replaced = store
            .enroll_password_device(
                &alice_device.public_key_b64,
                "Owner takeover",
                "browser",
                true,
                true,
                t(BASE_MS + 5000),
            )
            .unwrap();
        assert!(replaced.created);
        assert_eq!(replaced.credential.account_id, OWNER_ACCOUNT_ID);
        assert_eq!(
            replaced.replaced,
            Some(ReplacedCredential {
                credential_id: alice.credential.id.clone(),
                account_id: alice.account.id.clone(),
            })
        );
        assert_ne!(replaced.credential.id, alice.credential.id);
        assert!(
            store
                .all_accounts(t(BASE_MS + 5000))
                .iter()
                .find(|account| account.id == alice.account.id)
                .unwrap()
                .credentials
                .as_ref()
                .unwrap()
                .is_empty()
        );

        let (carol, carol_device) = redeem_new_account(&store, "Carol", t(BASE_MS + 6000));
        let conflict = store
            .enroll_password_device(
                &carol_device.public_key_b64,
                "Conflict",
                "browser",
                false,
                true,
                t(BASE_MS + 7000),
            )
            .unwrap_err();
        assert_eq!(conflict.code(), "device_key_conflict");
        assert!(
            store
                .credential_for_device(&carol_device.public_key_b64, t(BASE_MS + 7000))
                .is_some()
        );

        store
            .revoke_credential(
                &carol.credential.id,
                Some(OWNER_ACCOUNT_ID),
                &all_perms(),
                t(BASE_MS + 8000),
            )
            .unwrap();
        let resurrected = store
            .enroll_password_device(
                &carol_device.public_key_b64,
                "Owner again",
                "browser",
                true,
                true,
                t(BASE_MS + 9000),
            )
            .unwrap();
        assert!(resurrected.created);
        assert!(resurrected.replaced.is_none());
        assert_ne!(resurrected.credential.id, carol.credential.id);
        let state = store.lock_state();
        assert!(
            state
                .credentials
                .iter()
                .all(|credential| credential.id != carol.credential.id)
        );
    }

    #[test]
    fn policy_latch_way_back_in_owner_gate_and_auto_enroll() {
        let home = TempHome::new("policy");
        let now = t(BASE_MS);
        let store = AccessStore::open(home.path(), now).unwrap();

        let denied = store
            .set_policy(
                &owner_policy_caller(AccessRoute::Direct),
                Some(AccessMode::Protected),
                None,
                now,
            )
            .unwrap_err();
        assert_eq!(denied.code(), "permission_denied");
        assert_eq!(store.policy().mode, AccessMode::Open);

        let owner_device = device();
        let mut caller = owner_policy_caller(AccessRoute::Direct);
        caller.proven_device = Some(owner_device.clone());
        let applied = store
            .set_policy(
                &caller,
                Some(AccessMode::Protected),
                None,
                t(BASE_MS + 1000),
            )
            .unwrap();
        assert_eq!(applied.previous_policy.mode, AccessMode::Open);
        assert_eq!(applied.policy.mode, AccessMode::Protected);
        assert!(applied.policy.relay_requires_auth);
        assert_eq!(
            applied.policy.updated_at,
            clock::iso_from_ms(BASE_MS + 1000)
        );
        assert!(applied.enrolled_credential_id.is_some());
        assert!(applied.evicts_unprotected);
        assert_eq!(applied.evicted_auth_methods, vec!["unprotected"]);
        assert!(
            store
                .credential_for_device(&owner_device.public_key_b64, t(BASE_MS + 1000))
                .is_some()
        );

        let latch = store
            .set_policy(
                &owner_policy_caller(AccessRoute::Local),
                None,
                Some(false),
                t(BASE_MS + 2000),
            )
            .unwrap_err();
        assert_eq!(latch.code(), "invalid_input");

        let mut limited = owner_policy_caller(AccessRoute::Local);
        limited.permissions = vec![Permission::AccessManage, Permission::DaemonRead];
        let denied_open = store
            .set_policy(&limited, Some(AccessMode::Open), None, t(BASE_MS + 2000))
            .unwrap_err();
        assert_eq!(denied_open.code(), "permission_denied");
        assert_eq!(store.policy().mode, AccessMode::Protected);

        let opened = store
            .set_policy(
                &owner_policy_caller(AccessRoute::Local),
                Some(AccessMode::Open),
                None,
                t(BASE_MS + 3000),
            )
            .unwrap();
        assert_eq!(opened.policy.mode, AccessMode::Open);
        assert!(opened.policy.relay_requires_auth);
        assert!(!opened.evicts_unprotected);
        assert!(opened.evicted_auth_methods.is_empty());
        assert!(opened.enrolled_credential_id.is_none());

        let local_home = TempHome::new("policy-local");
        let local = AccessStore::open(local_home.path(), now).unwrap();
        let mut local_caller = owner_policy_caller(AccessRoute::Local);
        local_caller.proven_device = Some(device());
        let local_applied = local
            .set_policy(
                &local_caller,
                Some(AccessMode::Protected),
                None,
                t(BASE_MS + 1000),
            )
            .unwrap();
        assert!(local_applied.enrolled_credential_id.is_none());
        assert!(
            local.all_accounts(t(BASE_MS + 1000))[0]
                .credentials
                .as_ref()
                .unwrap()
                .is_empty()
        );

        let password_home = TempHome::new("policy-password");
        let password = AccessStore::open(password_home.path(), now).unwrap();
        let mut pw_caller = owner_policy_caller(AccessRoute::Direct);
        pw_caller.password_configured = true;
        let pw_applied = password
            .set_policy(
                &pw_caller,
                Some(AccessMode::Protected),
                None,
                t(BASE_MS + 1000),
            )
            .unwrap();
        assert_eq!(pw_applied.policy.mode, AccessMode::Protected);
        assert!(pw_applied.enrolled_credential_id.is_none());
    }

    #[test]
    fn policy_enrollment_conflict_rolls_back_policy_change() {
        let home = TempHome::new("policy-conflict");
        let now = t(BASE_MS);
        let store = AccessStore::open(home.path(), now).unwrap();
        let (alice, alice_device) = redeem_new_account(&store, "Alice", now);
        let mut caller = owner_policy_caller(AccessRoute::Direct);
        caller.proven_device = Some(ProvenDevice {
            public_key_b64: alice_device.public_key_b64.clone(),
            label: "Alice key".into(),
            client_type: "browser".into(),
        });
        let error = store
            .set_policy(
                &caller,
                Some(AccessMode::Protected),
                None,
                t(BASE_MS + 1000),
            )
            .unwrap_err();
        assert_eq!(error.code(), "device_key_conflict");
        assert_eq!(store.policy().mode, AccessMode::Open);
        assert!(!store.policy().relay_requires_auth);
        assert_eq!(store.all_accounts(t(BASE_MS + 1000)).len(), 2);
        assert_eq!(
            store
                .account_entry(&alice.account.id, t(BASE_MS + 1000))
                .unwrap()
                .credentials
                .as_ref()
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn snapshots_and_changed_payload_expose_owner_equivalent_data() {
        let home = TempHome::new("snapshots");
        let now = t(BASE_MS);
        let store = AccessStore::open(home.path(), now).unwrap();
        let (bob, _) = redeem_new_account(&store, "Bob", now);
        let snapshot = store.accounts_snapshot(t(BASE_MS + 1000));
        assert_eq!(snapshot.accounts.len(), 2);
        assert_eq!(snapshot.accounts[0].id, OWNER_ACCOUNT_ID);
        assert_eq!(snapshot.accounts[1].id, bob.account.id);
        assert_eq!(
            snapshot.accounts[1].permissions,
            Some(OWNER_PERMISSIONS.to_vec())
        );
        assert_eq!(
            snapshot.accounts[1].created_at.as_deref(),
            Some(clock::iso_from_ms(BASE_MS).as_str())
        );
        assert_eq!(snapshot.invitations.len(), 0);

        let invite = create_new_account_invite(&store, "Pending", now);
        let changed = store.changed_payload("sub_1", t(BASE_MS + 1000));
        assert_eq!(changed.subscription_id, "sub_1");
        assert_eq!(changed.accounts.len(), 2);
        assert_eq!(
            changed
                .invitations
                .as_ref()
                .unwrap()
                .iter()
                .map(|i| i.id.clone())
                .collect::<Vec<_>>(),
            vec![invite.invitation.id.clone()]
        );
        assert_eq!(
            store.invitation_summary(&invite.invitation.id).unwrap(),
            invite.invitation.clone()
        );
        assert_eq!(store.account_summary(&bob.account.id).unwrap().label, "Bob");
    }

    #[test]
    fn update_account_enforces_owner_rules_and_metadata_patch() {
        let home = TempHome::new("update-account");
        let now = t(BASE_MS);
        let store = AccessStore::open(home.path(), now).unwrap();
        let (bob, _) = redeem_new_account(&store, "Bob", now);

        let owner_perms_change = store
            .update_account(
                OWNER_ACCOUNT_ID,
                &all_perms(),
                Some(OWNER_ACCOUNT_ID),
                None,
                Some(&[Permission::DaemonRead]),
                None,
                now,
            )
            .unwrap_err();
        assert_eq!(owner_perms_change.code(), "invalid_input");

        let renamed = store
            .update_account(
                OWNER_ACCOUNT_ID,
                &all_perms(),
                Some(OWNER_ACCOUNT_ID),
                Some("Mo"),
                None,
                None,
                now,
            )
            .unwrap();
        assert!(renamed.label_changed);
        assert_eq!(renamed.account.label, "Mo");

        let patch: EntityMetadata =
            serde_json::from_value(serde_json::json!({"unixUser": "bob", "temp": true})).unwrap();
        store
            .update_account(
                OWNER_ACCOUNT_ID,
                &all_perms(),
                Some(&bob.account.id),
                None,
                None,
                Some(&patch),
                now,
            )
            .unwrap();
        let patch2: EntityMetadata =
            serde_json::from_value(serde_json::json!({"temp": null, "groups": ["eng"]})).unwrap();
        let updated = store
            .update_account(
                OWNER_ACCOUNT_ID,
                &all_perms(),
                Some(&bob.account.id),
                None,
                None,
                Some(&patch2),
                now,
            )
            .unwrap();
        let metadata = updated.account.metadata.unwrap();
        assert_eq!(metadata.get("unixUser"), Some(&Value::String("bob".into())));
        assert_eq!(
            metadata.get("groups"),
            Some(&Value::Array(vec![Value::String("eng".into())]))
        );
        assert!(!metadata.contains_key("temp"));

        let denied = store
            .update_account(
                &bob.account.id,
                &all_perms(),
                Some(OWNER_ACCOUNT_ID),
                Some("Pwned"),
                None,
                None,
                now,
            )
            .unwrap_err();
        assert_eq!(denied.code(), "permission_denied");
    }
}
