//! `burrow access`: access policy, invitations, accounts and devices over the
//! running daemon's access RPCs.

use std::net::Ipv6Addr;
use std::time::Duration;

use burrow_protocol::access::{
    self, AccessAccountRevokeRequest, AccessAccountRevokeResponse, AccessAccountsListRequest,
    AccessAccountsListResponse, AccessCredentialRevokeRequest, AccessCredentialRevokeResponse,
    AccessInvitationCreateRequest, AccessInvitationCreateResponse, AccessInvitationListRequest,
    AccessInvitationListResponse, AccessInvitationRevokeRequest, AccessInvitationRevokeResponse,
    AccessMode, AccessPolicySetRequest, AccessPolicySetResponse, AccessStatusGetRequest,
    AccessStatusGetResponse, AccountEntry, InvitationSummary, InvitationTargetKind, Permission,
};
use burrow_protocol::envelope::RpcFailure;
use paseo_client::{ssh, tls};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::access_store::{DEFAULT_INVITATION_TTL_MS, MAX_INVITATION_TTL_MS};
use crate::client::{Client, DEFAULT_PORT, WAIT};
use crate::commands::{Failed, Outcome};

/// A parsed `burrow access` operation, independent of clap so the library
/// and tests can call it directly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AccessOp {
    Status {
        json: bool,
    },
    Enable {
        json: bool,
    },
    Disable {
        json: bool,
    },
    Invite {
        account: Option<String>,
        add_device: Option<String>,
        expires: Option<String>,
        link_address: Option<String>,
        json: bool,
    },
    Ls {
        json: bool,
    },
    Revoke {
        id: String,
        json: bool,
    },
}

/// The address and TLS choice for an invite's direct `tcp://` link.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkTarget {
    pub host: String,
    pub port: u16,
    pub ssl: bool,
}

impl LinkTarget {
    pub fn link(&self, token: &str) -> String {
        format_invitation_link(&self.host, self.port, token, self.ssl)
    }
}

/// Runs one access operation against an already connected client. `endpoint`
/// is the resolved daemon address, used to build invite links; `require_tls`
/// is the caller's transport TLS hint.
pub async fn run(client: &mut Client, op: AccessOp, endpoint: &str, require_tls: bool) -> Outcome {
    match op {
        AccessOp::Status { json } => status(client, json).await,
        AccessOp::Enable { json } => set_policy(client, AccessMode::Protected, json).await,
        AccessOp::Disable { json } => set_policy(client, AccessMode::Open, json).await,
        AccessOp::Invite {
            account,
            add_device,
            expires,
            link_address,
            json,
        } => {
            invite(
                client,
                account,
                add_device,
                expires,
                link_address,
                json,
                endpoint,
                require_tls,
            )
            .await
        }
        AccessOp::Ls { json } => ls(client, json).await,
        AccessOp::Revoke { id, json } => revoke(client, &id, json).await,
    }
}

/// Parses a Paseo CLI duration such as `10m`, `2h` or `1d`. A bare number is
/// seconds, matching the other Burrow CLI durations.
pub fn parse_invite_duration(given: &str) -> Result<Duration, String> {
    let given = given.trim();
    if given.is_empty() {
        return Err("give a duration like 10m, 2h or 1d".into());
    }
    let (number, unit) = match given.char_indices().last() {
        Some((at, unit)) if unit.is_ascii_alphabetic() => (&given[..at], unit.to_ascii_lowercase()),
        _ => (given, 's'),
    };
    let number: f64 = number
        .trim()
        .parse()
        .map_err(|_| format!("not a duration: {given} (try 10m, 2h or 1d)"))?;
    if !number.is_finite() || number <= 0.0 {
        return Err(format!("a duration must be more than nothing: {given}"));
    }
    let seconds = number
        * match unit {
            's' => 1.0,
            'm' => 60.0,
            'h' => 3600.0,
            'd' => 86400.0,
            'w' => 7.0 * 86400.0,
            _ => return Err(format!("not a duration: {given} (try 10m, 2h or 1d)")),
        };
    Duration::try_from_secs_f64(seconds).map_err(|_| format!("not a duration: {given}"))
}

/// The invitation TTL in milliseconds: `--expires`, or 24h by default. Zero
/// and anything over 30d are refused before asking the daemon.
pub fn invite_expires_in_ms(given: Option<&str>) -> Result<u64, String> {
    let duration = match given {
        Some(given) => parse_invite_duration(given)?,
        None => Duration::from_millis(DEFAULT_INVITATION_TTL_MS),
    };
    let ms = duration.as_millis();
    if ms == 0 {
        return Err("an invitation must last at least 1ms".into());
    }
    if ms > u128::from(MAX_INVITATION_TTL_MS) {
        return Err(format!(
            "an invitation may last at most 30d (got {})",
            given.unwrap_or("more than 30d")
        ));
    }
    Ok(ms as u64)
}

/// One query value, percent-encoded so any token (or test value) is URL-safe.
fn query_escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        let safe = byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~');
        if safe {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

fn format_link_host(host: &str) -> String {
    let host = host.trim();
    if host.starts_with('[') && host.ends_with(']') {
        host.to_string()
    } else if host.contains(':') {
        format!("[{host}]")
    } else {
        host.to_string()
    }
}

/// The ready-to-paste direct link for an invitation token.
pub fn format_invitation_link(host: &str, port: u16, token: &str, ssl: bool) -> String {
    let mut link = format!(
        "tcp://{}:{}?invite={}",
        format_link_host(host),
        port,
        query_escape(token)
    );
    if ssl {
        link.push_str("&ssl=true");
    }
    link
}

fn is_wildcard_host(host: &str) -> bool {
    let host = host.trim().trim_start_matches('[').trim_end_matches(']');
    if host.is_empty() {
        return true;
    }
    if let Ok(ip) = host.parse::<std::net::IpAddr>() {
        return ip.is_unspecified();
    }
    host.eq_ignore_ascii_case("0.0.0.0") || host == "::"
}

fn valid_link_host(host: &str) -> Result<(), String> {
    if host.is_empty() {
        return Err("the link host is empty".into());
    }
    if host.chars().any(|c| {
        c.is_whitespace() || c.is_control() || matches!(c, '/' | '?' | '#' | '@' | '[' | ']')
    }) {
        return Err(format!("invalid host for an invite link: {host:?}"));
    }
    Ok(())
}

fn parse_port(text: &str) -> Result<u16, String> {
    match text.parse::<u16>() {
        Ok(port) if port > 0 => Ok(port),
        _ => Err(format!("invalid port {text:?} (expected 1..=65535)")),
    }
}

fn split_host_port(address: &str, default_port: Option<u16>) -> Result<(String, u16), String> {
    let address = address.trim();
    if address.is_empty() {
        return Err("empty address".into());
    }
    if let Some(rest) = address.strip_prefix('[') {
        let (host, after) = rest
            .split_once(']')
            .ok_or_else(|| format!("missing ] in address {address:?}"))?;
        if host.parse::<Ipv6Addr>().is_err() {
            return Err(format!("not an IPv6 address: {host:?}"));
        }
        let port = match after {
            "" => default_port
                .ok_or_else(|| "an address needs a port, like [::1]:6797".to_string())?,
            after => {
                let port = after
                    .strip_prefix(':')
                    .ok_or_else(|| format!("expected :port after ] in {address:?}"))?;
                parse_port(port)?
            }
        };
        return Ok((host.to_string(), port));
    }
    match address.rsplit_once(':') {
        Some((host, port)) => {
            if host.contains(':') {
                return Err(format!(
                    "IPv6 addresses must be bracketed, like [::1]:6797: {address:?}"
                ));
            }
            if host.trim().is_empty() {
                return Err(format!("the host is empty in address {address:?}"));
            }
            valid_link_host(host.trim())?;
            Ok((host.trim().to_string(), parse_port(port)?))
        }
        None => {
            valid_link_host(address)?;
            let port = default_port
                .ok_or_else(|| "an address needs a port, like 10.0.0.5:6797".to_string())?;
            Ok((address.to_string(), port))
        }
    }
}

fn parse_link_address(address: &str) -> Result<(String, u16), String> {
    let (host, port) = split_host_port(address, None)?;
    valid_link_host(&host)?;
    if is_wildcard_host(&host) {
        return Err(format!(
            "invite links cannot use the wildcard host {host:?}; pass a reachable host:port to --link-address"
        ));
    }
    Ok((host, port))
}

fn endpoint_uses_tls(endpoint: &str) -> bool {
    crate::client::requests_paseo_tls(endpoint)
        || matches!(tls::Target::parse(endpoint), Some(Ok(_)))
        || endpoint
            .trim()
            .get(..6)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("wss://"))
}

fn parse_endpoint_target(endpoint: &str) -> Result<(String, u16, bool), String> {
    let endpoint = endpoint.trim();
    if let Some(parsed) = tls::Target::parse(endpoint) {
        let target = parsed?;
        return Ok((target.host, target.port, true));
    }
    if let Some(parsed) = ssh::Target::parse(endpoint) {
        let target = parsed?;
        let host = target
            .host
            .rsplit_once('@')
            .map(|(_, host)| host)
            .unwrap_or(&target.host)
            .to_string();
        return Ok((host, target.daemon_port, false));
    }
    let ssl = endpoint_uses_tls(endpoint);
    let raw = endpoint
        .strip_prefix("tcp://")
        .or_else(|| endpoint.strip_prefix("ws://"))
        .unwrap_or(endpoint);
    let authority = raw.split(['/', '?', '#']).next().unwrap_or("");
    let (host, port) = split_host_port(authority, Some(DEFAULT_PORT))?;
    Ok((host, port, ssl))
}

/// Resolves the host, port and TLS flag to put in an invite link. An explicit
/// `--link-address` always wins; otherwise the endpoint supplies them and a
/// wildcard host is refused.
pub fn endpoint_link_target(
    endpoint: &str,
    link_address: Option<&str>,
    require_tls: bool,
) -> Result<LinkTarget, String> {
    let (derived_host, derived_port, endpoint_ssl) = parse_endpoint_target(endpoint)?;
    let ssl = require_tls || endpoint_ssl;
    if let Some(address) = link_address {
        let (host, port) = parse_link_address(address)?;
        return Ok(LinkTarget { host, port, ssl });
    }
    if is_wildcard_host(&derived_host) {
        return Err(format!(
            "cannot derive an invite link host from {endpoint}: it is wildcard {derived_host:?}; \
             pass --link-address <host:port>"
        ));
    }
    valid_link_host(&derived_host)?;
    Ok(LinkTarget {
        host: derived_host,
        port: derived_port,
        ssl,
    })
}

fn rpc_failure(err: RpcFailure) -> Failed {
    let message = match err.code.as_deref() {
        Some(code) => format!("{code}: {}", err.message),
        None => err.message,
    };
    Failed::from(message)
}

fn pretty(value: &Value) -> Result<String, Failed> {
    Ok(serde_json::to_string_pretty(value).map_err(|err| Failed::from(err.to_string()))? + "\n")
}

/// Sends one typed access request and parses its typed response, keeping the
/// raw payload for `--json`.
async fn call_access<Req, Resp>(
    client: &mut Client,
    kind: &str,
    request: Req,
) -> Result<(Value, Resp), Failed>
where
    Req: Serialize,
    Resp: DeserializeOwned,
{
    let mut message =
        serde_json::to_value(request).map_err(|err| Failed::from(format!("{kind}: {err}")))?;
    let object = message
        .as_object_mut()
        .ok_or_else(|| Failed::from(format!("{kind}: request did not serialize")))?;
    object.insert("type".into(), kind.into());
    // Client::call assigns the correlated requestId.
    object.remove("requestId");
    let raw = client
        .call(message, Some(WAIT))
        .await
        .map_err(rpc_failure)?;
    let response = serde_json::from_value(raw.clone())
        .map_err(|err| Failed::from(format!("{kind}: unexpected response: {err}")))?;
    Ok((raw, response))
}

fn is_owner_permissions(permissions: &[Permission]) -> bool {
    Permission::ALL
        .iter()
        .all(|permission| permissions.contains(permission))
}

fn render_policy(response: &AccessStatusGetResponse) -> String {
    let mode = match response.policy.mode {
        AccessMode::Open => "open",
        AccessMode::Protected => "protected",
    };
    let account = &response.current_account;
    let role = if is_owner_permissions(&account.permissions) {
        "owner"
    } else {
        "custom"
    };
    let permissions = account
        .permissions
        .iter()
        .map(|permission| permission.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "Policy: {mode}\nRelay requires auth: {}\nCurrent account: {} ({})\nRole: {role}\nPermissions: {permissions}\n",
        response.policy.relay_requires_auth, account.label, account.id
    )
}

async fn status(client: &mut Client, json: bool) -> Outcome {
    let (raw, response): (Value, AccessStatusGetResponse) = call_access(
        client,
        access::STATUS_GET_REQUEST,
        AccessStatusGetRequest {
            request_id: String::new(),
        },
    )
    .await?;
    if json {
        pretty(&raw)
    } else {
        Ok(render_policy(&response))
    }
}

async fn set_policy(client: &mut Client, mode: AccessMode, json: bool) -> Outcome {
    let (raw, response): (Value, AccessPolicySetResponse) = call_access(
        client,
        access::POLICY_SET_REQUEST,
        AccessPolicySetRequest {
            request_id: String::new(),
            mode: Some(mode),
            relay_requires_auth: None,
        },
    )
    .await?;
    if json {
        return pretty(&raw);
    }
    let mode = match response.policy.mode {
        AccessMode::Open => "open",
        AccessMode::Protected => "protected",
    };
    let enrolled = response.enrolled_credential_id.as_deref().unwrap_or("none");
    Ok(format!(
        "Policy: {mode}\nRelay requires auth: {}\nEnrolled credential: {enrolled}\nDisconnected sessions: {}\n",
        response.policy.relay_requires_auth, response.disconnected_session_count
    ))
}

fn invitation_target(invitation: &InvitationSummary) -> String {
    match invitation.target_kind {
        InvitationTargetKind::NewAccount => format!(
            "new account \"{}\"",
            invitation.target_label.as_deref().unwrap_or("")
        ),
        InvitationTargetKind::ExistingAccount => format!(
            "account {}",
            invitation
                .target_account_id
                .as_deref()
                .unwrap_or("(unknown)")
        ),
    }
}

#[allow(clippy::too_many_arguments)]
async fn invite(
    client: &mut Client,
    account: Option<String>,
    add_device: Option<String>,
    expires: Option<String>,
    link_address: Option<String>,
    json: bool,
    endpoint: &str,
    require_tls: bool,
) -> Outcome {
    let (target_kind, target_account_id, target_label, target_permissions) =
        match (account, add_device) {
            (Some(label), None) => {
                let label = label.trim();
                if label.is_empty() {
                    return Err("--account needs a non-empty account name"
                        .to_string()
                        .into());
                }
                (
                    InvitationTargetKind::NewAccount,
                    None,
                    Some(label.to_string()),
                    Some(Permission::ALL.to_vec()),
                )
            }
            (None, Some(account_id)) => {
                let account_id = account_id.trim();
                if account_id.is_empty() {
                    return Err("--add-device needs an account id".to_string().into());
                }
                (
                    InvitationTargetKind::ExistingAccount,
                    Some(account_id.to_string()),
                    None,
                    None,
                )
            }
            (Some(_), Some(_)) => {
                return Err(
                    "give either --account NAME or --add-device ACCOUNT_ID, not both"
                        .to_string()
                        .into(),
                );
            }
            (None, None) => {
                return Err(
                "give --account NAME (new account) or --add-device ACCOUNT_ID (existing account)"
                    .to_string()
                    .into(),
            );
            }
        };
    let expires_in_ms = invite_expires_in_ms(expires.as_deref())?;
    let link_target = endpoint_link_target(endpoint, link_address.as_deref(), require_tls)?;
    let (raw, response): (Value, AccessInvitationCreateResponse) = call_access(
        client,
        access::INVITATION_CREATE_REQUEST,
        AccessInvitationCreateRequest {
            request_id: String::new(),
            target_kind,
            target_account_id,
            target_label,
            target_permissions,
            expires_in_ms: Some(expires_in_ms),
        },
    )
    .await?;
    let link = link_target.link(&response.token);
    if json {
        let _ = raw;
        return pretty(&json!({
            "invitation": response.invitation,
            "token": response.token,
            "link": link,
        }));
    }
    Ok(format!(
        "Invitation: {}\nTarget: {}\nExpires: {}\nToken: {}\nLink: {}\n",
        response.invitation.id,
        invitation_target(&response.invitation),
        response.invitation.expires_at,
        response.token,
        link
    ))
}

fn render_account(account: &AccountEntry) -> String {
    let role = account
        .permissions
        .as_deref()
        .filter(|permissions| is_owner_permissions(permissions))
        .map_or("custom", |_| "owner");
    let mut out = format!("  {} ({}) [{role}]\n", account.label, account.id);
    let credentials = account.credentials.as_deref().unwrap_or(&[]);
    if credentials.is_empty() {
        out.push_str("    devices: none\n");
    } else {
        out.push_str("    devices:\n");
        for credential in credentials {
            out.push_str(&format!(
                "      {}  {} ({}) last used {}\n",
                credential.id, credential.label, credential.client_type, credential.last_used_at
            ));
        }
    }
    out
}

fn render_accounts(accounts: &[AccountEntry], invitations: &[InvitationSummary]) -> String {
    let mut out = format!("Accounts: {}\n", accounts.len());
    for account in accounts {
        out.push_str(&render_account(account));
    }
    if invitations.is_empty() {
        out.push_str("Pending invitations: none\n");
    } else {
        out.push_str(&format!("Pending invitations: {}\n", invitations.len()));
        for invitation in invitations {
            out.push_str(&format!(
                "  {}  {}  expires {}\n",
                invitation.id,
                invitation_target(invitation),
                invitation.expires_at
            ));
        }
    }
    out
}

async fn ls(client: &mut Client, json: bool) -> Outcome {
    let (mut raw, mut response): (Value, AccessAccountsListResponse) = call_access(
        client,
        access::ACCOUNTS_LIST_REQUEST,
        AccessAccountsListRequest {
            request_id: String::new(),
            observe: Some(false),
        },
    )
    .await?;
    if response.invitations.is_none() {
        let (_, listed): (Value, AccessInvitationListResponse) = call_access(
            client,
            access::INVITATION_LIST_REQUEST,
            AccessInvitationListRequest {
                request_id: String::new(),
            },
        )
        .await?;
        if let Some(object) = raw.as_object_mut() {
            object.insert(
                "invitations".into(),
                serde_json::to_value(&listed.invitations)
                    .map_err(|err| Failed::from(err.to_string()))?,
            );
        }
        response.invitations = Some(listed.invitations);
    }
    if json {
        pretty(&raw)
    } else {
        let invitations = response.invitations.as_deref().unwrap_or(&[]);
        Ok(render_accounts(&response.accounts, invitations))
    }
}

fn render_revoke(kind: &str, id: &str, revoked: bool) -> String {
    if revoked {
        format!("{kind} {id}: revoked = true\n")
    } else {
        format!("{kind} {id}: revoked = false (unknown or already revoked)\n")
    }
}

async fn revoke(client: &mut Client, id: &str, json: bool) -> Outcome {
    let id = id.trim();
    if id.is_empty() {
        return Err("give an account, credential or invitation id"
            .to_string()
            .into());
    }
    if id == "owner" || id.starts_with("acc_") {
        let (raw, response): (Value, AccessAccountRevokeResponse) = call_access(
            client,
            access::ACCOUNT_REVOKE_REQUEST,
            AccessAccountRevokeRequest {
                request_id: String::new(),
                account_id: id.to_string(),
            },
        )
        .await?;
        if json {
            pretty(&raw)
        } else {
            Ok(render_revoke(
                "Account",
                &response.account_id,
                response.revoked,
            ))
        }
    } else if id.starts_with("cred_") {
        let (raw, response): (Value, AccessCredentialRevokeResponse) = call_access(
            client,
            access::CREDENTIAL_REVOKE_REQUEST,
            AccessCredentialRevokeRequest {
                request_id: String::new(),
                credential_id: id.to_string(),
            },
        )
        .await?;
        if json {
            pretty(&raw)
        } else {
            Ok(render_revoke(
                "Credential",
                &response.credential_id,
                response.revoked,
            ))
        }
    } else if id.starts_with("inv_") {
        let (raw, response): (Value, AccessInvitationRevokeResponse) = call_access(
            client,
            access::INVITATION_REVOKE_REQUEST,
            AccessInvitationRevokeRequest {
                request_id: String::new(),
                invitation_id: id.to_string(),
            },
        )
        .await?;
        if json {
            pretty(&raw)
        } else {
            Ok(render_revoke(
                "Invitation",
                &response.invitation_id,
                response.revoked,
            ))
        }
    } else {
        Err(format!("not an access id: {id:?} (expected acc_…, cred_…, inv_… or owner)").into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invite_durations_accept_paseo_units_and_reject_bad_ttls() {
        assert_eq!(
            parse_invite_duration("10m").unwrap(),
            Duration::from_secs(600)
        );
        assert_eq!(
            parse_invite_duration("2h").unwrap(),
            Duration::from_secs(7200)
        );
        assert_eq!(
            parse_invite_duration("1d").unwrap(),
            Duration::from_secs(86400)
        );
        assert_eq!(
            parse_invite_duration("90").unwrap(),
            Duration::from_secs(90)
        );
        assert_eq!(
            parse_invite_duration("1.5h").unwrap(),
            Duration::from_secs(5400)
        );
        assert_eq!(
            invite_expires_in_ms(None).unwrap(),
            DEFAULT_INVITATION_TTL_MS
        );
        assert_eq!(
            invite_expires_in_ms(Some("30d")).unwrap(),
            MAX_INVITATION_TTL_MS
        );
        for bad in [
            "", "0", "0m", "0s", "-1h", "soon", "1x", "31d", "721h", "inf",
        ] {
            assert!(
                invite_expires_in_ms(Some(bad)).is_err(),
                "{bad:?} must be refused"
            );
        }
    }

    #[test]
    fn invitation_links_format_ipv6_query_and_ssl() {
        assert_eq!(
            format_invitation_link("192.168.1.10", 6797, "paseo_inv_abc", false),
            "tcp://192.168.1.10:6797?invite=paseo_inv_abc"
        );
        assert_eq!(
            format_invitation_link("box.example", 6767, "paseo_inv_abc", true),
            "tcp://box.example:6767?invite=paseo_inv_abc&ssl=true"
        );
        assert_eq!(
            format_invitation_link("2001:db8::1", 6797, "paseo_inv_abc", true),
            "tcp://[2001:db8::1]:6797?invite=paseo_inv_abc&ssl=true"
        );
        assert_eq!(
            format_invitation_link("box.example", 6767, "a b&c?d", false),
            "tcp://box.example:6767?invite=a%20b%26c%3Fd"
        );
    }

    #[test]
    fn link_targets_derive_endpoints_handle_wildcards_ipv6_and_ssl() {
        let plain = endpoint_link_target("192.0.2.5:6797", None, false).unwrap();
        assert_eq!(
            plain,
            LinkTarget {
                host: "192.0.2.5".into(),
                port: 6797,
                ssl: false
            }
        );
        let overridden =
            endpoint_link_target("127.0.0.1:6797", Some("10.0.0.2:7000"), false).unwrap();
        assert_eq!(
            (overridden.host.as_str(), overridden.port),
            ("10.0.0.2", 7000)
        );
        assert!(!overridden.ssl);

        let pin = format!("sha256-{}", "ab".repeat(32));
        let tls = endpoint_link_target(&format!("wss://box.example:6797?pin={pin}"), None, false)
            .unwrap();
        assert_eq!(
            (tls.host.as_str(), tls.port, tls.ssl),
            ("box.example", 6797, true)
        );

        let required = endpoint_link_target("127.0.0.1:6797", None, true).unwrap();
        assert!(required.ssl);

        let v6 = endpoint_link_target("[2001:db8::1]:6797", None, false).unwrap();
        assert_eq!(v6.link("tok"), "tcp://[2001:db8::1]:6797?invite=tok");
        let v6_override =
            endpoint_link_target("127.0.0.1:6797", Some("[2001:db8::1]:7000"), false).unwrap();
        assert_eq!(
            v6_override.link("tok"),
            "tcp://[2001:db8::1]:7000?invite=tok"
        );

        let ssh = endpoint_link_target("ssh://user@box:2222?daemonPort=6797", None, false).unwrap();
        assert_eq!((ssh.host.as_str(), ssh.port, ssh.ssl), ("box", 6797, false));

        let wildcard = endpoint_link_target("0.0.0.0:6797", None, false).unwrap_err();
        assert!(wildcard.contains("--link-address"), "{wildcard}");
        let wildcard_v6 = endpoint_link_target("[::]:6797", None, false).unwrap_err();
        assert!(wildcard_v6.contains("--link-address"), "{wildcard_v6}");
        let fixed = endpoint_link_target("0.0.0.0:6797", Some("192.168.1.20:6797"), false).unwrap();
        assert_eq!((fixed.host.as_str(), fixed.port), ("192.168.1.20", 6797));
        assert!(endpoint_link_target("127.0.0.1:6797", Some("0.0.0.0:6797"), false).is_err());
    }
}
