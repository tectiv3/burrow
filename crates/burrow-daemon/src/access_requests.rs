//! Access control RPC handlers (the ten core requests) and the structured
//! "not supported" errors for the four deferred requests.

use std::sync::Arc;
use std::time::SystemTime;

use burrow_protocol::access::{
    self, AccessAccountRevokeRequest, AccessAccountRevokeResponse, AccessAccountUpdateRequest,
    AccessAccountUpdateResponse, AccessAccountsListRequest, AccessAccountsListResponse,
    AccessCredentialRevokeRequest, AccessCredentialRevokeResponse, AccessInvitationCreateRequest,
    AccessInvitationCreateResponse, AccessInvitationListRequest, AccessInvitationListResponse,
    AccessInvitationRevokeRequest, AccessInvitationRevokeResponse, AccessPolicySetRequest,
    AccessPolicySetResponse, AccessSessionEvictRequest, AccessSessionEvictResponse,
    AccessStatusGetRequest, AccessStatusGetResponse, Permission,
};
use burrow_protocol::codes::rpc;
use burrow_protocol::envelope::{rpc_error, session};
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::access_store::{AccessError, AccessRoute, PolicyCaller, ProvenDevice};
use crate::auth::AuthMethod;
use crate::connections::ConnectionId;
use crate::daemon::Daemon;
use crate::handlers::{Failure, Outcome};
use crate::subscriptions::{Subscription, Subscriptions};

/// The admitted caller context an access RPC runs under.
#[derive(Debug, Clone)]
pub struct AccessCaller {
    pub connection_id: ConnectionId,
    pub account_id: String,
    pub permissions: Vec<Permission>,
    pub credential_id: Option<String>,
    pub device_key: Option<String>,
    pub proven_device: Option<ProvenDevice>,
    pub route: AccessRoute,
    pub auth_method: AuthMethod,
    pub session_id: Option<String>,
}

pub(crate) fn handle(
    daemon: &Arc<Daemon>,
    subs: &mut Subscriptions,
    caller: &AccessCaller,
    kind: &str,
    message: &Value,
) -> Outcome {
    if access::DEFERRED_REQUEST_KINDS.contains(&kind) {
        let Some(request_id) = message.get("requestId").and_then(Value::as_str) else {
            return Err(Failure::Schema);
        };
        return Ok(vec![rpc_error(
            request_id,
            Some(kind),
            &format!("{kind} is not supported by this daemon"),
            rpc::INVALID_INPUT,
        )]);
    }
    match kind {
        access::STATUS_GET_REQUEST => {
            let request: AccessStatusGetRequest = parse(message)?;
            let snapshot = daemon
                .access
                .status_for(&caller.account_id)
                .map_err(access_failure)?;
            let response = AccessStatusGetResponse {
                request_id: request.request_id,
                policy: snapshot.policy,
                current_account: snapshot.current_account,
            };
            Ok(vec![session(
                access::STATUS_GET_RESPONSE,
                serde_json::to_value(response).expect("status response serializes"),
            )])
        }
        access::POLICY_SET_REQUEST => {
            let request: AccessPolicySetRequest = parse(message)?;
            let policy_caller = PolicyCaller {
                account_id: caller.account_id.clone(),
                permissions: caller.permissions.clone(),
                route: caller.route,
                password_configured: daemon.config.password.is_some(),
                proven_device: caller.proven_device.clone(),
            };
            let change = daemon
                .access
                .set_policy(
                    &policy_caller,
                    request.mode,
                    request.relay_requires_auth,
                    SystemTime::now(),
                )
                .map_err(access_failure)?;
            if let Some(credential_id) = &change.enrolled_credential_id {
                daemon
                    .connections
                    .adopt_credential(caller.connection_id, credential_id);
                if let Some(replaced) = &change.replaced {
                    daemon
                        .connections
                        .close_credential(&replaced.credential_id, "Credential revoked");
                }
                daemon.notify_access_changed();
            }
            let disconnected_session_count = if change.evicts_unprotected {
                daemon
                    .connections
                    .evict_unprotected(Some(caller.connection_id), "Authentication required")
                    as u64
            } else {
                0
            };
            let response = AccessPolicySetResponse {
                request_id: request.request_id,
                policy: change.policy,
                enrolled_credential_id: change.enrolled_credential_id,
                disconnected_session_count,
            };
            Ok(vec![session(
                access::POLICY_SET_RESPONSE,
                serde_json::to_value(response).expect("policy response serializes"),
            )])
        }
        access::ACCOUNTS_LIST_REQUEST => {
            let request: AccessAccountsListRequest = parse(message)?;
            let snapshot = daemon.access.accounts_snapshot(SystemTime::now());
            let subscription_id =
                (request.observe == Some(true)).then(|| subs.open(Subscription::AccessAccounts));
            let response = AccessAccountsListResponse {
                request_id: request.request_id,
                subscription_id,
                accounts: snapshot.accounts,
                invitations: Some(snapshot.invitations),
            };
            Ok(vec![session(
                access::ACCOUNTS_LIST_RESPONSE,
                serde_json::to_value(response).expect("accounts list serializes"),
            )])
        }
        access::ACCOUNT_UPDATE_REQUEST => {
            let request: AccessAccountUpdateRequest = parse(message)?;
            if let Some(requested) = request.permissions.as_deref() {
                require_manage(caller)?;
                if !is_owner_permission_set(requested) {
                    return Err(access_failure(AccessError::PermissionDenied(
                        "Accounts must have all owner permissions".into(),
                    )));
                }
            }
            // The owner set is accepted unchanged rather than refused, including
            // on the built-in owner account where the store rejects any change.
            let permissions = None;
            let update = daemon
                .access
                .update_account(
                    &caller.account_id,
                    &caller.permissions,
                    request.account_id.as_deref(),
                    request.label.as_deref(),
                    permissions,
                    request.metadata.as_ref(),
                    SystemTime::now(),
                )
                .map_err(access_failure)?;
            daemon.notify_access_changed();
            let response = AccessAccountUpdateResponse {
                request_id: request.request_id,
                account: update.account,
            };
            Ok(vec![session(
                access::ACCOUNT_UPDATE_RESPONSE,
                serde_json::to_value(response).expect("account update serializes"),
            )])
        }
        access::ACCOUNT_REVOKE_REQUEST => {
            let request: AccessAccountRevokeRequest = parse(message)?;
            require_manage(caller)?;
            let revocation = daemon
                .access
                .revoke_account(&request.account_id, &caller.account_id, SystemTime::now())
                .map_err(access_failure)?;
            if revocation.revoked {
                for credential_id in &revocation.revoked_credential_ids {
                    daemon
                        .connections
                        .close_credential(credential_id, "Account revoked");
                }
                daemon
                    .connections
                    .close_account(&revocation.account_id, "Account revoked");
                daemon.notify_access_changed();
            }
            let response = AccessAccountRevokeResponse {
                request_id: request.request_id,
                account_id: revocation.account_id,
                revoked: revocation.revoked,
            };
            Ok(vec![session(
                access::ACCOUNT_REVOKE_RESPONSE,
                serde_json::to_value(response).expect("account revoke serializes"),
            )])
        }
        access::CREDENTIAL_REVOKE_REQUEST => {
            let request: AccessCredentialRevokeRequest = parse(message)?;
            let revocation = daemon
                .access
                .revoke_credential(
                    &request.credential_id,
                    Some(&caller.account_id),
                    &caller.permissions,
                    SystemTime::now(),
                )
                .map_err(access_failure)?;
            if revocation.revoked {
                // The close signal is queued for this connection's next loop
                // turn, after the reply frame this handler returns is enqueued.
                daemon
                    .connections
                    .close_credential(&revocation.credential_id, "Credential revoked");
                daemon.notify_access_changed();
            }
            let response = AccessCredentialRevokeResponse {
                request_id: request.request_id,
                credential_id: revocation.credential_id,
                revoked: revocation.revoked,
            };
            Ok(vec![session(
                access::CREDENTIAL_REVOKE_RESPONSE,
                serde_json::to_value(response).expect("credential revoke serializes"),
            )])
        }
        access::INVITATION_CREATE_REQUEST => {
            let request: AccessInvitationCreateRequest = parse(message)?;
            let created = daemon
                .access
                .create_invitation(
                    &caller.account_id,
                    &caller.permissions,
                    request.target_kind,
                    request.target_account_id.as_deref(),
                    request.target_label.as_deref(),
                    request.target_permissions.as_deref(),
                    request.expires_in_ms,
                    SystemTime::now(),
                )
                .map_err(access_failure)?;
            daemon.notify_access_changed();
            let response = AccessInvitationCreateResponse {
                request_id: request.request_id,
                invitation: created.invitation,
                token: created.token,
            };
            Ok(vec![session(
                access::INVITATION_CREATE_RESPONSE,
                serde_json::to_value(response).expect("invitation create serializes"),
            )])
        }
        access::INVITATION_LIST_REQUEST => {
            let request: AccessInvitationListRequest = parse(message)?;
            let invitations = daemon
                .access
                .list_invitations(&caller.permissions, SystemTime::now())
                .map_err(access_failure)?;
            let response = AccessInvitationListResponse {
                request_id: request.request_id,
                invitations,
            };
            Ok(vec![session(
                access::INVITATION_LIST_RESPONSE,
                serde_json::to_value(response).expect("invitation list serializes"),
            )])
        }
        access::INVITATION_REVOKE_REQUEST => {
            let request: AccessInvitationRevokeRequest = parse(message)?;
            let revocation = daemon
                .access
                .revoke_invitation(
                    &caller.account_id,
                    &caller.permissions,
                    &request.invitation_id,
                    SystemTime::now(),
                )
                .map_err(access_failure)?;
            if revocation.revoked {
                daemon.notify_access_changed();
            }
            let response = AccessInvitationRevokeResponse {
                request_id: request.request_id,
                invitation_id: revocation.invitation_id,
                revoked: revocation.revoked,
            };
            Ok(vec![session(
                access::INVITATION_REVOKE_RESPONSE,
                serde_json::to_value(response).expect("invitation revoke serializes"),
            )])
        }
        access::SESSION_EVICT_REQUEST => {
            let request: AccessSessionEvictRequest = parse(message)?;
            let target = parse_session_evict_target(
                request.session_id.as_deref(),
                request.account_id.as_deref(),
            )?;
            require_manage(caller)?;
            let evicted = match target {
                EvictTarget::Account(account_id) => {
                    authorize_owner_target(caller, &account_id)?;
                    daemon
                        .connections
                        .close_account(&account_id, "Session evicted")
                }
                EvictTarget::Session(session_id) => {
                    let accounts: Vec<String> = daemon
                        .connections
                        .snapshot()
                        .into_iter()
                        .filter(|(_, view)| view.session_id.as_deref() == Some(session_id.as_str()))
                        .map(|(_, view)| view.account_id)
                        .collect();
                    for account_id in &accounts {
                        authorize_owner_target(caller, account_id)?;
                    }
                    daemon
                        .connections
                        .close_session(&session_id, "Session evicted")
                }
            };
            let response = AccessSessionEvictResponse {
                request_id: request.request_id,
                evicted: evicted as u64,
            };
            Ok(vec![session(
                access::SESSION_EVICT_RESPONSE,
                serde_json::to_value(response).expect("session evict serializes"),
            )])
        }
        other => Err(Failure::Rpc(
            rpc::INVALID_REQUEST,
            format!("Unknown access request: {other}"),
        )),
    }
}

enum EvictTarget {
    Session(String),
    Account(String),
}

fn parse_session_evict_target(
    session_id: Option<&str>,
    account_id: Option<&str>,
) -> Result<EvictTarget, Failure> {
    let session_id = session_id.map(str::trim).unwrap_or_default();
    let account_id = account_id.map(str::trim).unwrap_or_default();
    if session_id.is_empty() == account_id.is_empty() {
        return Err(access_failure(AccessError::InvalidInput(
            "Specify exactly one of sessionId or accountId".into(),
        )));
    }
    if account_id.is_empty() {
        Ok(EvictTarget::Session(session_id.to_string()))
    } else {
        Ok(EvictTarget::Account(account_id.to_string()))
    }
}

fn authorize_owner_target(caller: &AccessCaller, target_account_id: &str) -> Result<(), Failure> {
    if target_account_id == "owner" && caller.account_id != "owner" {
        return Err(access_failure(AccessError::PermissionDenied(
            "Only the owner can modify the owner account".into(),
        )));
    }
    Ok(())
}

fn is_owner_permission_set(permissions: &[Permission]) -> bool {
    Permission::ALL
        .iter()
        .all(|permission| permissions.contains(permission))
}

fn require_manage(caller: &AccessCaller) -> Result<(), Failure> {
    if caller.permissions.contains(&Permission::AccessManage) {
        Ok(())
    } else {
        Err(access_failure(AccessError::PermissionDenied(
            "Operation requires access.manage permission".into(),
        )))
    }
}

fn parse<T: DeserializeOwned>(message: &Value) -> Result<T, Failure> {
    T::deserialize(message).map_err(|_| Failure::Schema)
}

fn access_failure(error: AccessError) -> Failure {
    Failure::Rpc(error.code(), error.message().to_string())
}
