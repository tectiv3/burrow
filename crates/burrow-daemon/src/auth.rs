//! The daemon password, as Paseo 0.19.1 has it (`daemon.auth.password`;
//! `server/src/server/auth.ts`, `session-admission-auth.ts`,
//! `local-credential.ts`). It is opt-in: with none, every client is let in,
//! as before. With one, a client is let in when
//! - its hello carries it, `auth: {kind: "password", password}`;
//! - its hello carries this run's local credential,
//!   `auth: {kind: "localCredential", token}`, which Burrow writes where only
//!   its owner can read it ([`CredentialFile`]), so commands on this host need
//!   no password: Paseo's CLI reads it from Paseo's home when Burrow holds
//!   Paseo's lock, `burrow` from Burrow's home;
//! - or its upgrade carries the password as a bearer token
//!   (`Authorization: Bearer <password>`, or the `paseo.bearer.<password>`
//!   subprotocol; Paseo's `COMPAT(headerAuth)`), in which case its hello is
//!   not asked for one.
//!
//! Paseo keeps a bcrypt hash; Burrow keeps the password's SHA-256 and
//! compares in constant time. Paseo's own hash in its `config.json` is not
//! read: there is no bcrypt here, so a password set with `paseo daemon
//! set-password` is given to Burrow again (`PASEO_PASSWORD` or
//! `--password-file`).

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use base64::Engine as _;
use burrow_protocol::envelope::RejectReason;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::access_store::AccessRoute;

/// The local credential's file, in Paseo's home and in Burrow's.
pub const CREDENTIAL_FILE: &str = "local-credential";

/// A daemon password. Only its digest is kept.
#[derive(Clone, PartialEq, Eq)]
pub struct Password {
    digest: [u8; 32],
}

impl std::fmt::Debug for Password {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Password(..)")
    }
}

impl Password {
    /// `plain`, trimmed as Paseo trims `PASEO_PASSWORD` (`config.ts`
    /// `resolveAuthConfig`); none when that leaves nothing.
    pub fn new(plain: &str) -> Option<Self> {
        let plain = plain.trim();
        (!plain.is_empty()).then(|| Self {
            digest: digest(plain),
        })
    }

    /// Whether `candidate`, as a client sent it, is this password.
    pub fn matches(&self, candidate: &str) -> bool {
        same(&digest(candidate), &self.digest)
    }
}

fn digest(text: &str) -> [u8; 32] {
    Sha256::digest(text.as_bytes()).into()
}

/// Equal bytes, compared without stopping at the first difference.
fn same(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b) {
        diff |= std::hint::black_box(x ^ y);
    }
    std::hint::black_box(diff) == 0
}

/// Whether `candidate` is the local credential `expected`, compared in
/// constant time.
pub fn credential_matches(expected: &str, candidate: &str) -> bool {
    !expected.is_empty() && same(&digest(expected), &digest(candidate))
}

/// A fresh local credential: 32 random bytes, base64url without padding, as
/// Paseo's `writeLocalCredential` (43 characters, which Paseo's CLI checks).
pub fn new_credential() -> String {
    let mut bytes = [0u8; 32];
    bytes[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    bytes[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

/// Whether a hello's `auth`, when it has one, has the shape Paseo's hello
/// schema allows; a hello whose `auth` does not is not a hello there.
pub fn auth_well_formed(auth: Option<&Value>) -> bool {
    let Some(auth) = auth else {
        return true;
    };
    match auth["kind"].as_str() {
        Some("password") => auth["password"].is_string(),
        Some("localCredential") => auth["token"].is_string(),
        _ => false,
    }
}

/// How a connection was admitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AuthMethod {
    Unprotected,
    Password,
    Credential,
    Invite,
    LocalCredential,
}

impl AuthMethod {
    pub fn as_str(self) -> &'static str {
        match self {
            AuthMethod::Unprotected => "unprotected",
            AuthMethod::Password => "password",
            AuthMethod::Credential => "credential",
            AuthMethod::Invite => "invite",
            AuthMethod::LocalCredential => "local_credential",
        }
    }
}

/// Who a connection is, settled at admission and carried by its live
/// connection record and its `server_info`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Admission {
    pub account_id: String,
    pub account_label: String,
    pub avatar_revision: Option<String>,
    pub credential_id: Option<String>,
    pub device_key: Option<String>,
    pub auth_method: AuthMethod,
    pub route: AccessRoute,
    /// A live credential this admission replaced; its sockets close once this
    /// connection is admitted.
    pub replaced_credential_id: Option<String>,
}

/// `resolveSessionAdmission`: whether a hello with `auth` is let in by a
/// daemon with `password` whose local credential is `local`.
pub fn admit(
    password: Option<&Password>,
    local: &str,
    auth: Option<&Value>,
) -> Result<(), RejectReason> {
    let Some(password) = password else {
        return Ok(());
    };
    let Some(auth) = auth else {
        return Err(RejectReason::PasswordRequired);
    };
    let admitted = if auth["kind"] == "localCredential" {
        credential_matches(local, auth["token"].as_str().unwrap_or_default())
    } else {
        password.matches(auth["password"].as_str().unwrap_or_default())
    };
    if admitted {
        Ok(())
    } else {
        Err(RejectReason::IncorrectPassword)
    }
}

/// The password attempt outcome, after the per-source limiter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PasswordAttemptResult {
    Correct,
    Incorrect,
    Throttled,
}

const MAX_PASSWORD_BUCKETS: usize = 1024;
const FREE_PASSWORD_FAILURES: u32 = 3;
const PASSWORD_BACKOFF_BASE: Duration = Duration::from_millis(500);
const PASSWORD_BACKOFF_MAX: Duration = Duration::from_millis(5000);
const PASSWORD_RESET_WINDOW: Duration = Duration::from_secs(60);

#[derive(Debug, Clone)]
struct PasswordBucket {
    consecutive_failures: u32,
    last_failure_at: Instant,
    next_slot_at: Instant,
    waiting: bool,
}

/// Per-source password attempt backoff, ported from Paseo's
/// `PasswordAttemptLimiter`: the first three failures are free, later ones
/// impose an exponential delay of 500 ms up to 5 s (reset after 60 s without
/// a failure) and only one attempt per source waits at a time; another
/// attempt for that source while it waits is throttled. The bucket map is
/// bounded and evicts stale entries.
#[derive(Debug, Default)]
pub struct PasswordAttemptLimiter {
    buckets: Mutex<HashMap<String, PasswordBucket>>,
}

enum BackoffGate {
    Proceed,
    Wait(Duration),
    Throttled,
}

impl PasswordAttemptLimiter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Verifies one password attempt for `source_key`, sleeping out a pending
    /// backoff gate before checking. A concurrent attempt for the same source
    /// while one is sleeping is throttled.
    pub async fn attempt<F>(&self, source_key: &str, verify: F) -> PasswordAttemptResult
    where
        F: FnOnce() -> bool,
    {
        match self.enter_gate(source_key) {
            BackoffGate::Throttled => return PasswordAttemptResult::Throttled,
            BackoffGate::Wait(delay) => {
                tokio::time::sleep(delay).await;
                self.finish_wait(source_key);
            }
            BackoffGate::Proceed => {}
        }
        let ok = verify();
        self.record_outcome(source_key, ok);
        if ok {
            PasswordAttemptResult::Correct
        } else {
            PasswordAttemptResult::Incorrect
        }
    }

    /// Synchronous gate for an HTTP bearer check, where a pending backoff is
    /// throttled rather than waited out.
    pub fn attempt_sync<F>(&self, source_key: &str, verify: F) -> PasswordAttemptResult
    where
        F: FnOnce() -> bool,
    {
        let throttled = {
            let mut buckets = self.lock();
            let now = Instant::now();
            expire_stale(&mut buckets, source_key, now);
            buckets
                .get(source_key)
                .is_some_and(|bucket| bucket.waiting || bucket.next_slot_at > now)
        };
        if throttled {
            return PasswordAttemptResult::Throttled;
        }
        let ok = verify();
        self.record_outcome(source_key, ok);
        if ok {
            PasswordAttemptResult::Correct
        } else {
            PasswordAttemptResult::Incorrect
        }
    }

    /// Forgets a source's failure streak after a correct password admitted it
    /// by another path (an upgrade bearer).
    pub fn reset(&self, source_key: &str) {
        self.lock().remove(source_key);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, PasswordBucket>> {
        self.buckets
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    fn enter_gate(&self, source_key: &str) -> BackoffGate {
        let mut buckets = self.lock();
        let now = Instant::now();
        expire_stale(&mut buckets, source_key, now);
        let Some(bucket) = buckets.get_mut(source_key) else {
            return BackoffGate::Proceed;
        };
        if bucket.waiting {
            return BackoffGate::Throttled;
        }
        if bucket.next_slot_at > now {
            bucket.waiting = true;
            return BackoffGate::Wait(bucket.next_slot_at - now);
        }
        BackoffGate::Proceed
    }

    fn finish_wait(&self, source_key: &str) {
        let mut buckets = self.lock();
        if let Some(bucket) = buckets.get_mut(source_key) {
            bucket.waiting = false;
        }
    }

    fn record_outcome(&self, source_key: &str, ok: bool) {
        let mut buckets = self.lock();
        if ok {
            buckets.remove(source_key);
            return;
        }
        let now = Instant::now();
        if !buckets.contains_key(source_key) && buckets.len() >= MAX_PASSWORD_BUCKETS {
            evict_for_insert(&mut buckets, now);
        }
        let bucket = buckets
            .entry(source_key.to_string())
            .or_insert_with(|| PasswordBucket {
                consecutive_failures: 0,
                last_failure_at: now,
                next_slot_at: now,
                waiting: false,
            });
        if bucket.consecutive_failures > 0
            && now.saturating_duration_since(bucket.last_failure_at) >= PASSWORD_RESET_WINDOW
        {
            bucket.consecutive_failures = 0;
            bucket.next_slot_at = now;
        }
        bucket.consecutive_failures = bucket.consecutive_failures.saturating_add(1);
        bucket.last_failure_at = now;
        let backoff = password_backoff(bucket.consecutive_failures);
        if !backoff.is_zero() {
            let next = now + backoff;
            if next > bucket.next_slot_at {
                bucket.next_slot_at = next;
            }
        }
    }
}

fn password_backoff(failures: u32) -> Duration {
    if failures <= FREE_PASSWORD_FAILURES {
        return Duration::ZERO;
    }
    let exponent = failures - FREE_PASSWORD_FAILURES - 1;
    let factor = 1u32.checked_shl(exponent).unwrap_or(u32::MAX);
    PASSWORD_BACKOFF_BASE
        .saturating_mul(factor)
        .min(PASSWORD_BACKOFF_MAX)
}

fn expire_stale(buckets: &mut HashMap<String, PasswordBucket>, source_key: &str, now: Instant) {
    if buckets.get(source_key).is_some_and(|bucket| {
        bucket.consecutive_failures > 0
            && !bucket.waiting
            && now.saturating_duration_since(bucket.last_failure_at) >= PASSWORD_RESET_WINDOW
    }) {
        buckets.remove(source_key);
    }
}

fn evict_for_insert(buckets: &mut HashMap<String, PasswordBucket>, now: Instant) {
    buckets.retain(|_, bucket| {
        bucket.consecutive_failures == 0
            || bucket.waiting
            || now.saturating_duration_since(bucket.last_failure_at) < PASSWORD_RESET_WINDOW
    });
    while buckets.len() >= MAX_PASSWORD_BUCKETS {
        let candidate = buckets
            .iter()
            .find(|(_, bucket)| !bucket.waiting)
            .map(|(key, _)| key.clone())
            .or_else(|| buckets.keys().next().cloned());
        let Some(key) = candidate else {
            break;
        };
        buckets.remove(&key);
    }
}

/// The route a peer gets: loopback is local, everything else direct. IPv4
/// addresses mapped into IPv6 normalise to IPv4 first.
pub fn route_for(peer: SocketAddr) -> AccessRoute {
    if canonical_ip(peer.ip()).is_loopback() {
        AccessRoute::Local
    } else {
        AccessRoute::Direct
    }
}

/// The password-attempt source key for a peer: its canonical IP.
pub fn password_source_key(peer: SocketAddr) -> String {
    format!("ip:{}", canonical_ip(peer.ip()))
}

pub fn canonical_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => IpAddr::V6(v6),
        },
        IpAddr::V4(v4) => IpAddr::V4(v4),
    }
}

/// The bearer token an upgrade carries: `Authorization: Bearer <token>`,
/// else a `paseo.bearer.<token>` subprotocol (`extractHttpBearerToken`,
/// `extractWsBearerToken`).
pub fn header_token(authorization: Option<&str>, protocols: Option<&str>) -> Option<String> {
    let from_header = authorization.and_then(|value| {
        let mut parts = value.split_whitespace();
        match (parts.next(), parts.next(), parts.next()) {
            (Some("Bearer"), Some(token), None) => Some(token.to_string()),
            _ => None,
        }
    });
    from_header.or_else(|| {
        let protocol = bearer_protocol(protocols?)?;
        Some(protocol.splitn(3, '.').nth(2)?.to_string())
    })
}

/// The first `paseo.bearer.<token>` among the offered subprotocols
/// (`extractWsBearerProtocol`).
pub fn bearer_protocol(protocols: &str) -> Option<&str> {
    protocols.split(',').map(str::trim).find(|protocol| {
        let mut segments = protocol.split('.');
        segments.next() == Some("paseo")
            && segments.next() == Some("bearer")
            && segments.next().is_some()
    })
}

/// The subprotocol the upgrade answers with (`selectWebSocketProtocol`):
/// without a password, the first offered; with one, the bearer protocol,
/// else none.
pub fn chosen_protocol(protocols: Option<&str>, password: bool) -> Option<String> {
    let protocols = protocols?;
    if password {
        return bearer_protocol(protocols).map(str::to_string);
    }
    (protocols.split(',').map(str::trim))
        .find(|protocol| !protocol.is_empty())
        .map(str::to_string)
}

/// The local credential, written in a home for as long as this is kept:
/// dropping it removes the file when it still holds this run's token.
pub struct CredentialFile {
    path: PathBuf,
    token: String,
}

impl std::fmt::Debug for CredentialFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CredentialFile")
            .field("path", &self.path)
            .field("token", &"..")
            .finish()
    }
}

impl CredentialFile {
    /// Writes `token` to `<home>/local-credential`, readable by its owner
    /// only, through a temporary file renamed into place, as Paseo does.
    pub fn write(home: &Path, token: &str) -> std::io::Result<Self> {
        crate::paseo_lock::private_dir(home)?;
        let path = home.join(CREDENTIAL_FILE);
        let temp = home.join(format!(
            "{CREDENTIAL_FILE}.{}.tmp",
            uuid::Uuid::new_v4().simple()
        ));
        let written = (|| {
            use std::io::Write as _;
            let mut file = crate::paseo_lock::private_file(&temp)?;
            file.write_all(format!("{token}\n").as_bytes())?;
            file.sync_all()?;
            drop(file);
            std::fs::rename(&temp, &path)
        })();
        let _ = std::fs::remove_file(&temp);
        written?;
        Ok(Self {
            path,
            token: token.to_string(),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for CredentialFile {
    fn drop(&mut self) {
        if read_credential(&self.path).as_deref() == Some(self.token.as_str()) {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// The token in a local-credential file, when it holds one in Paseo's
/// form (`readLocalCredential`).
pub fn read_credential(path: &Path) -> Option<String> {
    let text = std::fs::read_to_string(path).ok()?;
    let token = text.trim();
    let valid = token.len() == 43
        && (token.bytes()).all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    valid.then(|| token.to_string())
}

/// Whether two `host:port` addresses name the same daemon on this host,
/// keeping IPv4 and IPv6 loopback sockets distinct.
pub fn same_listen(a: &str, b: &str) -> bool {
    let normal = |address: &str| {
        let address = address.trim();
        let (host, port) = address.rsplit_once(':')?;
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let host = match host {
            "127.0.0.1" | "0.0.0.0" | "localhost" => "127.0.0.1",
            "::1" | "::" => "::1",
            other => other,
        };
        Some(format!("{}:{port}", host.to_ascii_lowercase()))
    };
    matches!((normal(a), normal(b)), (Some(a), Some(b)) if a == b)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn without_a_password_everyone_is_let_in() {
        assert_eq!(admit(None, "", None), Ok(()));
        let wrong = json!({"kind": "password", "password": "nope"});
        assert_eq!(admit(None, "", Some(&wrong)), Ok(()));
    }

    #[test]
    fn with_one_the_hello_must_carry_it_or_the_local_credential() {
        let password = Password::new(" hunter2\n").expect("a password");
        let local = new_credential();
        let ok = |auth: Value| admit(Some(&password), &local, Some(&auth));
        assert_eq!(
            admit(Some(&password), &local, None),
            Err(RejectReason::PasswordRequired)
        );
        assert_eq!(
            ok(json!({"kind": "password", "password": "hunter2"})),
            Ok(())
        );
        assert_eq!(
            ok(json!({"kind": "password", "password": "hunter3"})),
            Err(RejectReason::IncorrectPassword)
        );
        // As sent, not trimmed: Paseo compares the hello's password as it is.
        assert_eq!(
            ok(json!({"kind": "password", "password": " hunter2"})),
            Err(RejectReason::IncorrectPassword)
        );
        assert_eq!(
            ok(json!({"kind": "localCredential", "token": local})),
            Ok(())
        );
        assert_eq!(
            ok(json!({"kind": "localCredential", "token": new_credential()})),
            Err(RejectReason::IncorrectPassword)
        );
        // The password is not a local credential.
        assert_eq!(
            ok(json!({"kind": "localCredential", "token": "hunter2"})),
            Err(RejectReason::IncorrectPassword)
        );
    }

    #[test]
    fn an_empty_password_is_none() {
        assert_eq!(Password::new(""), None);
        assert_eq!(Password::new("  \n"), None);
        assert_eq!(format!("{:?}", Password::new("x")), "Some(Password(..))");
    }

    #[test]
    fn a_hello_auth_must_have_paseos_shape() {
        assert!(auth_well_formed(None));
        assert!(auth_well_formed(Some(
            &json!({"kind": "password", "password": "x"})
        )));
        assert!(auth_well_formed(Some(
            &json!({"kind": "localCredential", "token": "x"})
        )));
        assert!(!auth_well_formed(Some(&json!({"kind": "password"}))));
        assert!(!auth_well_formed(Some(
            &json!({"kind": "token", "token": "x"})
        )));
        assert!(!auth_well_formed(Some(&json!("hunter2"))));
    }

    #[test]
    fn bearer_tokens_come_from_the_header_or_the_subprotocol() {
        assert_eq!(
            header_token(Some("Bearer abc"), None).as_deref(),
            Some("abc")
        );
        assert_eq!(header_token(Some("bearer abc"), None), None);
        assert_eq!(header_token(Some("Bearer a b"), None), None);
        assert_eq!(
            header_token(None, Some("other, paseo.bearer.a.b")).as_deref(),
            Some("a.b")
        );
        assert_eq!(header_token(None, Some("paseo.bearer")), None);
        assert_eq!(
            header_token(Some("Bearer one"), Some("paseo.bearer.two")).as_deref(),
            Some("one")
        );
        assert_eq!(header_token(None, None), None);
    }

    #[test]
    fn the_subprotocol_answered_is_paseos() {
        let offered = Some("chat, paseo.bearer.pw");
        assert_eq!(chosen_protocol(offered, false).as_deref(), Some("chat"));
        assert_eq!(
            chosen_protocol(offered, true).as_deref(),
            Some("paseo.bearer.pw")
        );
        assert_eq!(chosen_protocol(Some("chat"), true), None);
        assert_eq!(chosen_protocol(None, false), None);
    }

    #[test]
    fn a_credential_is_43_url_safe_characters() {
        let token = new_credential();
        assert_eq!(token.len(), 43, "{token}");
        assert_ne!(token, new_credential());
    }

    #[test]
    fn the_credential_file_is_the_owners_and_goes_with_the_run() {
        let home = std::env::temp_dir().join(format!("burrow-auth-{}", uuid::Uuid::new_v4()));
        let token = new_credential();
        let file = CredentialFile::write(&home, &token).expect("written");
        assert_eq!(
            read_credential(file.path()).as_deref(),
            Some(token.as_str())
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(file.path()).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        let path = file.path().to_path_buf();
        drop(file);
        assert!(!path.exists(), "removed at stop");
        // One another run wrote since is left alone.
        let file = CredentialFile::write(&home, &token).expect("written");
        let later = new_credential();
        std::fs::write(&path, format!("{later}\n")).unwrap();
        drop(file);
        assert_eq!(read_credential(&path).as_deref(), Some(later.as_str()));
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn routes_and_source_keys_normalize_mapped_addresses() {
        let local: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let local6: SocketAddr = "[::1]:1".parse().unwrap();
        let mapped: SocketAddr = "[::ffff:127.0.0.1]:1".parse().unwrap();
        let direct: SocketAddr = "10.0.0.5:1".parse().unwrap();
        let mapped_direct: SocketAddr = "[::ffff:10.0.0.5]:1".parse().unwrap();
        assert_eq!(route_for(local), AccessRoute::Local);
        assert_eq!(route_for(local6), AccessRoute::Local);
        assert_eq!(route_for(mapped), AccessRoute::Local);
        assert_eq!(route_for(direct), AccessRoute::Direct);
        assert_eq!(route_for(mapped_direct), AccessRoute::Direct);
        assert_eq!(password_source_key(mapped), "ip:127.0.0.1");
        assert_eq!(password_source_key(mapped_direct), "ip:10.0.0.5");
        assert_eq!(
            password_source_key("[2001:DB8::1]:1".parse().unwrap()),
            "ip:2001:db8::1"
        );
    }

    #[test]
    fn the_limiter_backs_off_per_source_and_stays_bounded() {
        let limiter = PasswordAttemptLimiter::new();
        let fail = |source: &str| limiter.attempt_sync(source, || false);
        for _ in 0..3 {
            assert_eq!(fail("ip:a"), PasswordAttemptResult::Incorrect);
        }
        // Success clears the source's streak, so another four failures are
        // free again before the gate trips on the next attempt.
        assert_eq!(
            limiter.attempt_sync("ip:a", || true),
            PasswordAttemptResult::Correct
        );
        for _ in 0..4 {
            assert_eq!(fail("ip:a"), PasswordAttemptResult::Incorrect);
        }
        assert_eq!(fail("ip:a"), PasswordAttemptResult::Throttled);
        assert_eq!(fail("ip:b"), PasswordAttemptResult::Incorrect);
        // The bucket map never grows past its bound.
        for i in 0..(MAX_PASSWORD_BUCKETS + 64) {
            fail(&format!("ip:{i}"));
        }
        assert!(limiter.lock().len() <= MAX_PASSWORD_BUCKETS);
        assert_eq!(password_backoff(4), Duration::from_millis(500), "failure 4");
        assert_eq!(password_backoff(5), Duration::from_millis(1000));
        assert_eq!(password_backoff(9), Duration::from_millis(5000));
    }

    #[tokio::test]
    async fn the_limiter_waits_its_backoff_and_throttles_concurrent_attempts() {
        let limiter = std::sync::Arc::new(PasswordAttemptLimiter::new());
        for _ in 0..4 {
            assert_eq!(
                limiter.attempt("ip:x", || false).await,
                PasswordAttemptResult::Incorrect
            );
        }
        let waiting = {
            let limiter = limiter.clone();
            tokio::spawn(async move { limiter.attempt("ip:x", || false).await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            limiter.attempt("ip:x", || true).await,
            PasswordAttemptResult::Throttled
        );
        assert_eq!(waiting.await.unwrap(), PasswordAttemptResult::Incorrect);
    }

    #[test]
    fn listen_addresses_compare_with_loopback_spelled_any_way() {
        assert!(same_listen("127.0.0.1:6767", "localhost:6767"));
        assert!(!same_listen("[::1]:6767", "127.0.0.1:6767"));
        assert!(same_listen("[::1]:6767", "[::]:6767"));
        assert!(same_listen("0.0.0.0:6767", "localhost:6767"));
        assert!(!same_listen("127.0.0.1:6767", "127.0.0.1:6797"));
        assert!(!same_listen("10.0.0.5:6767", "127.0.0.1:6767"));
        assert!(same_listen("Buildbox:6767", "buildbox:6767"));
    }
}
