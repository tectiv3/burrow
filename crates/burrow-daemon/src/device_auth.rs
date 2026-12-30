//! Device-auth cryptography and the daemon challenge identity.
//!
//! The daemon's `$BURROW_HOME/daemon-keypair.json` holds an Ed25519 keypair
//! used only as the stable 32-byte `daemonPublicKeyB64` challenge identity.
//! It is not Paseo's X25519 relay-E2EE key despite matching field names, and
//! the daemon never signs the device-auth transcript: the client device signs
//! it and the daemon verifies it.
//!
//! Formats and strictness match Paseo `access/internal/crypto.ts` and
//! `device-auth-transcript.ts`: canonical standard Base64, non-ZIP-215
//! Ed25519 verification, and the NUL-separated UTF-8 transcript.

use std::fs;
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use ed25519_dalek::{Signature, Signer as _, SigningKey, VerifyingKey};
use serde::{Deserialize, Serialize};

/// File name inside Burrow's home for the daemon's challenge identity.
pub const DAEMON_KEYPAIR_FILE: &str = "daemon-keypair.json";
pub const DEVICE_AUTH_TRANSCRIPT_PREFIX: &str = "paseo-device-auth/1";
pub const ED25519_PUBLIC_KEY_BYTES: usize = 32;
pub const ED25519_PRIVATE_KEY_BYTES: usize = 32;
pub const ED25519_SECRET_KEY_BYTES: usize = 64;
pub const ED25519_SIGNATURE_BYTES: usize = 64;
pub const DAEMON_NONCE_BYTES: usize = 32;

/// Standard Base64 with padding, canonical alphabet.
pub fn encode_standard_base64(bytes: &[u8]) -> String {
    STANDARD.encode(bytes)
}

/// Decodes standard canonical Base64 to an exact byte length.
///
/// Rejects whitespace, URL-safe characters, non-canonical padding or trailing
/// bits, empty input, and wrong lengths. The re-encode roundtrip is what
/// enforces canonical padding/bits, as Paseo's `decodeCanonicalBase64` does.
pub fn decode_canonical_base64(b64: &str, expected_length: usize) -> Option<Vec<u8>> {
    if b64.is_empty() || b64.len() % 4 != 0 {
        return None;
    }
    let bytes = STANDARD.decode(b64).ok()?;
    if bytes.len() != expected_length || STANDARD.encode(&bytes) != b64 {
        return None;
    }
    Some(bytes)
}

fn array_from_slice<const N: usize>(bytes: &[u8]) -> Option<[u8; N]> {
    bytes.try_into().ok()
}

/// Validates a canonical 32-byte Ed25519 public key, accepting only canonical
/// compressed point encodings that reconcile to the same bytes.
pub fn validate_ed25519_public_key_bytes(
    bytes: &[u8; ED25519_PUBLIC_KEY_BYTES],
) -> Option<VerifyingKey> {
    let key = VerifyingKey::from_bytes(bytes).ok()?;
    // dalek's decompression accepts non-canonical y encodings that noble's
    // zip215=false Point.fromBytes rejects; recompressing restores that check.
    let canonical = VerifyingKey::from(key.to_edwards());
    (canonical.as_bytes() == bytes).then_some(key)
}

/// Whether `public_key_b64` is canonical Base64 for a valid Ed25519 key.
pub fn is_valid_ed25519_public_key_b64(public_key_b64: &str) -> bool {
    let Some(bytes) = decode_canonical_base64(public_key_b64, ED25519_PUBLIC_KEY_BYTES) else {
        return false;
    };
    let Some(bytes) = array_from_slice::<ED25519_PUBLIC_KEY_BYTES>(&bytes) else {
        return false;
    };
    validate_ed25519_public_key_bytes(&bytes).is_some()
}

/// The exact bytes a device signs to answer `hello.challenge`.
pub fn device_auth_transcript(
    server_id: &str,
    daemon_public_key_b64: &str,
    nonce: &str,
) -> Vec<u8> {
    format!("{DEVICE_AUTH_TRANSCRIPT_PREFIX}\0{server_id}\0{daemon_public_key_b64}\0{nonce}")
        .into_bytes()
}

/// Ed25519 signature over `transcript` as canonical standard Base64.
pub fn sign_transcript(device: &DeviceKeypair, transcript: &[u8]) -> String {
    STANDARD.encode(device.signing_key.sign(transcript).to_bytes())
}

/// Signs the device-auth challenge transcript for `device`.
pub fn sign_device_auth_challenge(
    device: &DeviceKeypair,
    server_id: &str,
    daemon_public_key_b64: &str,
    nonce: &str,
) -> String {
    let transcript = device_auth_transcript(server_id, daemon_public_key_b64, nonce);
    sign_transcript(device, &transcript)
}

/// Verifies a non-ZIP-215 Ed25519 signature over `transcript`. Any malformed
/// key, signature, or base64 input returns false.
pub fn verify_device_auth(public_key_b64: &str, signature_b64: &str, transcript: &[u8]) -> bool {
    let Some(public_bytes) = decode_canonical_base64(public_key_b64, ED25519_PUBLIC_KEY_BYTES)
    else {
        return false;
    };
    let Some(public_bytes) = array_from_slice::<ED25519_PUBLIC_KEY_BYTES>(&public_bytes) else {
        return false;
    };
    let Some(key) = validate_ed25519_public_key_bytes(&public_bytes) else {
        return false;
    };
    let Some(signature_bytes) = decode_canonical_base64(signature_b64, ED25519_SIGNATURE_BYTES)
    else {
        return false;
    };
    let Ok(signature_bytes) =
        <&[u8; ED25519_SIGNATURE_BYTES]>::try_from(signature_bytes.as_slice())
    else {
        return false;
    };
    let signature = Signature::from_bytes(signature_bytes);
    key.verify_strict(transcript, &signature).is_ok()
}

/// Verifies a device's signature for the challenge transcript.
pub fn verify_device_auth_challenge(
    public_key_b64: &str,
    signature_b64: &str,
    server_id: &str,
    daemon_public_key_b64: &str,
    nonce: &str,
) -> bool {
    let transcript = device_auth_transcript(server_id, daemon_public_key_b64, nonce);
    verify_device_auth(public_key_b64, signature_b64, &transcript)
}

/// A fresh 32-byte challenge nonce in standard Base64.
pub fn generate_nonce() -> Result<String, getrandom::Error> {
    let mut bytes = [0u8; DAEMON_NONCE_BYTES];
    getrandom::fill(&mut bytes)?;
    Ok(STANDARD.encode(bytes))
}

/// A client device Ed25519 identity: a 32-byte seed and its derived public key.
#[derive(Clone)]
pub struct DeviceKeypair {
    signing_key: SigningKey,
    public_key_b64: String,
}

impl std::fmt::Debug for DeviceKeypair {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeviceKeypair")
            .field("public_key_b64", &self.public_key_b64)
            .field("private_key", &"..")
            .finish()
    }
}

impl DeviceKeypair {
    pub fn generate() -> Result<Self, getrandom::Error> {
        let mut seed = [0u8; ED25519_PRIVATE_KEY_BYTES];
        getrandom::fill(&mut seed)?;
        Ok(Self::from_private_key_bytes(seed))
    }

    pub fn from_private_key_bytes(seed: [u8; ED25519_PRIVATE_KEY_BYTES]) -> Self {
        let signing_key = SigningKey::from_bytes(&seed);
        let public_key_b64 = STANDARD.encode(signing_key.verifying_key().to_bytes());
        Self {
            signing_key,
            public_key_b64,
        }
    }

    pub fn from_private_key_b64(private_key_b64: &str) -> Option<Self> {
        let bytes = decode_canonical_base64(private_key_b64, ED25519_PRIVATE_KEY_BYTES)?;
        let seed = array_from_slice::<ED25519_PRIVATE_KEY_BYTES>(&bytes)?;
        let device = Self::from_private_key_bytes(seed);
        (STANDARD.encode(seed) == private_key_b64).then_some(device)
    }

    pub fn public_key_b64(&self) -> &str {
        &self.public_key_b64
    }

    pub fn private_key_bytes(&self) -> [u8; ED25519_PRIVATE_KEY_BYTES] {
        self.signing_key.to_bytes()
    }

    pub fn private_key_b64(&self) -> String {
        STANDARD.encode(self.signing_key.to_bytes())
    }

    pub fn sign_transcript(&self, transcript: &[u8]) -> String {
        sign_transcript(self, transcript)
    }

    pub fn sign_challenge(
        &self,
        server_id: &str,
        daemon_public_key_b64: &str,
        nonce: &str,
    ) -> String {
        sign_device_auth_challenge(self, server_id, daemon_public_key_b64, nonce)
    }
}

#[derive(Serialize, Deserialize)]
struct StoredDaemonKeypair {
    v: u32,
    #[serde(rename = "publicKeyB64")]
    public_key_b64: String,
    #[serde(rename = "secretKeyB64")]
    secret_key_b64: String,
}

/// The daemon's Ed25519 challenge identity. The secret half is kept only to
/// validate persistence; the daemon never signs the device-auth transcript.
#[derive(Clone)]
pub struct DaemonKeypair {
    public_key_b64: String,
    secret_key_b64: [u8; ED25519_SECRET_KEY_BYTES],
}

impl std::fmt::Debug for DaemonKeypair {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DaemonKeypair")
            .field("public_key_b64", &self.public_key_b64)
            .field("secret_key_b64", &"..")
            .finish()
    }
}

impl DaemonKeypair {
    pub fn generate() -> Result<Self, getrandom::Error> {
        let mut seed = [0u8; ED25519_PRIVATE_KEY_BYTES];
        getrandom::fill(&mut seed)?;
        let signing_key = SigningKey::from_bytes(&seed);
        Ok(Self::from_signing_key(&signing_key))
    }

    fn from_signing_key(signing_key: &SigningKey) -> Self {
        Self {
            public_key_b64: STANDARD.encode(signing_key.verifying_key().to_bytes()),
            secret_key_b64: signing_key.to_keypair_bytes(),
        }
    }

    pub fn from_keypair_bytes(bytes: [u8; ED25519_SECRET_KEY_BYTES]) -> Option<Self> {
        let signing_key = SigningKey::from_keypair_bytes(&bytes).ok()?;
        let public_bytes = signing_key.verifying_key().to_bytes();
        validate_ed25519_public_key_bytes(&public_bytes)?;
        let keypair = Self::from_signing_key(&signing_key);
        (keypair.secret_key_b64 == bytes).then_some(keypair)
    }

    pub fn public_key_b64(&self) -> &str {
        &self.public_key_b64
    }

    fn secret_key_b64(&self) -> String {
        STANDARD.encode(self.secret_key_b64)
    }

    pub fn to_json(&self) -> String {
        let stored = StoredDaemonKeypair {
            v: 2,
            public_key_b64: self.public_key_b64.clone(),
            secret_key_b64: self.secret_key_b64(),
        };
        let mut json = serde_json::to_string_pretty(&stored)
            .expect("daemon keypair serialization cannot fail");
        json.push('\n');
        json
    }

    pub fn from_json(raw: &str) -> Option<Self> {
        let stored: StoredDaemonKeypair = serde_json::from_str(raw).ok()?;
        if stored.v != 2 {
            return None;
        }
        let public = decode_canonical_base64(&stored.public_key_b64, ED25519_PUBLIC_KEY_BYTES)?;
        let public = array_from_slice::<ED25519_PUBLIC_KEY_BYTES>(&public)?;
        let secret = decode_canonical_base64(&stored.secret_key_b64, ED25519_SECRET_KEY_BYTES)?;
        let secret = array_from_slice::<ED25519_SECRET_KEY_BYTES>(&secret)?;
        let keypair = Self::from_keypair_bytes(secret)?;
        (keypair.public_key_b64 == stored.public_key_b64
            && validate_ed25519_public_key_bytes(&public).is_some())
        .then_some(keypair)
    }

    pub fn load_or_create(home: &Path) -> io::Result<Self> {
        load_or_create_daemon_keypair(home)
    }
}

/// Path of the daemon keypair file under `home`.
pub fn daemon_keypair_path(home: &Path) -> PathBuf {
    home.join(DAEMON_KEYPAIR_FILE)
}

/// Loads `home/daemon-keypair.json`, creating or regenerating it when missing,
/// unreadable, corrupt, or invalid. A valid file gets its permissions repaired
/// to 0600.
pub fn load_or_create_daemon_keypair(home: &Path) -> io::Result<DaemonKeypair> {
    let path = daemon_keypair_path(home);
    if let Ok(raw) = fs::read_to_string(&path) {
        if let Some(keypair) = DaemonKeypair::from_json(&raw) {
            repair_private_permissions(&path);
            return Ok(keypair);
        }
    }

    let keypair = DaemonKeypair::generate().map_err(io::Error::other)?;
    write_private_atomic(home, &path, keypair.to_json().as_bytes())?;
    Ok(keypair)
}

fn write_private_atomic(home: &Path, path: &Path, bytes: &[u8]) -> io::Result<()> {
    crate::paseo_lock::private_dir(home)?;
    let temp = home.join(format!(
        ".{DAEMON_KEYPAIR_FILE}.{}.tmp",
        uuid::Uuid::new_v4().simple()
    ));
    let written = (|| {
        let mut file = crate::paseo_lock::private_file(&temp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temp, path)?;
        repair_private_permissions(path);
        crate::persist::sync_dir(path)
    })();
    if written.is_err() {
        let _ = fs::remove_file(&temp);
    }
    written
}

fn repair_private_permissions(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
    }
    let _ = path;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    fn unhex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn canonical_base64_accepts_exact_standard_encodings() {
        assert_eq!(
            decode_canonical_base64("a2V5", 3).as_deref(),
            Some(b"key".as_slice())
        );
        let zero32 = [0u8; 32];
        assert_eq!(
            decode_canonical_base64(&encode_standard_base64(&zero32), 32).as_deref(),
            Some(zero32.as_slice())
        );
        assert_eq!(
            decode_canonical_base64("AQID", 3).as_deref(),
            Some([1, 2, 3].as_slice())
        );
    }

    #[test]
    fn canonical_base64_rejects_whitespace_bad_padding_bits_and_alphabet() {
        assert_eq!(decode_canonical_base64("", 0), None);
        assert_eq!(decode_canonical_base64("a2V5\n", 3), None);
        assert_eq!(decode_canonical_base64(" a2V5", 3), None);
        assert_eq!(decode_canonical_base64("a2V5 ", 3), None);
        assert_eq!(decode_canonical_base64("a2 V5", 3), None);
        // Missing padding / wrong length.
        assert_eq!(decode_canonical_base64("a2V5", 4), None);
        assert_eq!(decode_canonical_base64("AQ", 1), None);
        assert_eq!(
            decode_canonical_base64("AA==", 1).as_deref(),
            Some(&[0u8][..])
        );
        assert_eq!(decode_canonical_base64("AB==", 1), None);
        assert_eq!(
            decode_canonical_base64("AAA=", 2).as_deref(),
            Some(&[0u8, 0][..])
        );
        assert_eq!(decode_canonical_base64("AAB=", 2), None);
        assert_eq!(decode_canonical_base64("====", 0), None);
        assert_eq!(decode_canonical_base64("AQ==\n", 1), None);
        // URL-safe alphabet.
        assert_eq!(decode_canonical_base64("____", 3), None);
        assert_eq!(decode_canonical_base64("----", 3), None);
        // Extra padding.
        assert_eq!(decode_canonical_base64("AA===", 1), None);
    }

    #[test]
    fn transcript_matches_paseo_protocol_bytes() {
        let transcript = device_auth_transcript("srv_1", "a2V5", "bm9uY2U=");
        assert_eq!(
            transcript,
            b"paseo-device-auth/1\0srv_1\0a2V5\0bm9uY2U=".to_vec()
        );
    }

    #[test]
    fn rfc8032_vector_signs_and_verifies_strictly() {
        let seed = unhex("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60");
        let expected_public =
            unhex("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a");
        let expected_signature = "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e065224901555fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b";
        let device = DeviceKeypair::from_private_key_bytes(seed.try_into().unwrap());
        assert_eq!(
            decode_canonical_base64(device.public_key_b64(), 32).unwrap(),
            expected_public
        );
        let signature = device.sign_transcript(&[]);
        assert_eq!(
            hex(&decode_canonical_base64(&signature, 64).unwrap()),
            expected_signature
        );
        assert!(verify_device_auth(device.public_key_b64(), &signature, &[]));
    }

    #[test]
    fn device_sign_and_verify_challenge_and_reject_tampering() {
        let device = DeviceKeypair::generate().expect("device key");
        let attacker = DeviceKeypair::generate().expect("attacker key");
        let server_id = "srv_test";
        let daemon_key = DeviceKeypair::generate().expect("daemon test key");
        let nonce = generate_nonce().expect("nonce");

        assert!(is_valid_ed25519_public_key_b64(device.public_key_b64()));
        let signature = device.sign_challenge(server_id, daemon_key.public_key_b64(), &nonce);
        assert!(verify_device_auth_challenge(
            device.public_key_b64(),
            &signature,
            server_id,
            daemon_key.public_key_b64(),
            &nonce
        ));

        assert!(!verify_device_auth_challenge(
            attacker.public_key_b64(),
            &signature,
            server_id,
            daemon_key.public_key_b64(),
            &nonce
        ));
        assert!(!verify_device_auth_challenge(
            device.public_key_b64(),
            &signature,
            "srv_other",
            daemon_key.public_key_b64(),
            &nonce
        ));
        assert!(!verify_device_auth_challenge(
            device.public_key_b64(),
            &signature,
            server_id,
            attacker.public_key_b64(),
            &nonce
        ));
        assert!(!verify_device_auth_challenge(
            device.public_key_b64(),
            &signature,
            server_id,
            daemon_key.public_key_b64(),
            "dGFtcGVyZWQ="
        ));
    }

    #[test]
    fn malformed_keys_and_signatures_are_rejected() {
        let device = DeviceKeypair::generate().expect("device key");
        let transcript = device_auth_transcript("srv_1", device.public_key_b64(), "bm9uY2U=");
        let signature = device.sign_transcript(&transcript);

        assert!(!is_valid_ed25519_public_key_b64(&format!(
            " {}",
            device.public_key_b64()
        )));
        assert!(!is_valid_ed25519_public_key_b64("not base64"));
        assert!(!is_valid_ed25519_public_key_b64(&encode_standard_base64(
            &[0u8; 31]
        )));
        // All-ones is non-canonical / off-curve.
        assert!(!is_valid_ed25519_public_key_b64(&encode_standard_base64(
            &[0xff; 32]
        )));
        // y = p is the canonical point y=0 encoded non-canonically.
        let mut y_eq_p = [0xffu8; 32];
        y_eq_p[0] = 0xed;
        y_eq_p[31] = 0x7f;
        assert!(!is_valid_ed25519_public_key_b64(&encode_standard_base64(
            &y_eq_p
        )));
        assert!(!is_valid_ed25519_public_key_b64(&encode_standard_base64(
            &[0u8; 33]
        )));

        assert!(!verify_device_auth(
            device.public_key_b64(),
            &format!("{signature} "),
            &transcript
        ));
        assert!(!verify_device_auth(
            device.public_key_b64(),
            &encode_standard_base64(&[0u8; 63]),
            &transcript
        ));
        let mut bad = decode_canonical_base64(&signature, 64).unwrap();
        bad[0] ^= 1;
        assert!(!verify_device_auth(
            device.public_key_b64(),
            &encode_standard_base64(&bad),
            &transcript
        ));
        assert!(!verify_device_auth(
            &format!("{}", device.public_key_b64()),
            &encode_standard_base64(&[0u8; 64]),
            &transcript
        ));
    }

    #[test]
    fn nonce_is_32_random_bytes_in_standard_base64() {
        let first = generate_nonce().unwrap();
        let second = generate_nonce().unwrap();
        assert_eq!(first.len(), 44);
        assert_eq!(decode_canonical_base64(&first, 32).unwrap().len(), 32);
        assert_ne!(first, second);
    }

    #[test]
    fn daemon_keypair_loads_creates_persists_and_repairs_permissions() {
        let home =
            std::env::temp_dir().join(format!("burrow-device-auth-{}", uuid::Uuid::new_v4()));
        let first = load_or_create_daemon_keypair(&home).expect("created");
        let path = daemon_keypair_path(&home);
        let json: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(json["v"], 2);
        let public = json["publicKeyB64"].as_str().unwrap();
        let secret = json["secretKeyB64"].as_str().unwrap();
        assert_eq!(public, first.public_key_b64());
        assert_eq!(decode_canonical_base64(public, 32).unwrap().len(), 32);
        assert_eq!(decode_canonical_base64(secret, 64).unwrap().len(), 64);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
            fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        }

        let second = load_or_create_daemon_keypair(&home).expect("loaded");
        assert_eq!(second.public_key_b64(), first.public_key_b64());
        assert_eq!(second.secret_key_b64, first.secret_key_b64);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }

        // Corrupt and invalid files regenerate rather than failing or keeping a bad key.
        fs::write(&path, b"not json").unwrap();
        let third = load_or_create_daemon_keypair(&home).expect("regenerated");
        assert_ne!(third.public_key_b64(), first.public_key_b64());
        assert!(DaemonKeypair::from_json(&fs::read_to_string(&path).unwrap()).is_some());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }

        let mut wrong_version =
            serde_json::from_str::<serde_json::Value>(&fs::read_to_string(&path).unwrap()).unwrap();
        wrong_version["v"] = serde_json::json!(1);
        fs::write(&path, wrong_version.to_string()).unwrap();
        let fourth = load_or_create_daemon_keypair(&home).expect("regenerated wrong version");
        assert_ne!(fourth.public_key_b64(), third.public_key_b64());

        fs::write(&path, [0xff, 0xfe, 0xfd]).unwrap();
        let fifth = load_or_create_daemon_keypair(&home).expect("regenerated invalid utf8");
        assert_ne!(fifth.public_key_b64(), fourth.public_key_b64());

        let _ = fs::remove_dir_all(&home);
    }

    #[test]
    fn debug_output_does_not_leak_secret_material() {
        let daemon = DaemonKeypair::generate().expect("daemon key");
        let daemon_secret = daemon.secret_key_b64();
        let daemon_debug = format!("{daemon:?}");
        assert!(!daemon_debug.contains(&daemon_secret));
        assert!(daemon_debug.contains(daemon.public_key_b64()));

        let device = DeviceKeypair::generate().expect("device key");
        let device_secret = device.private_key_b64();
        let device_debug = format!("{device:?}");
        assert!(!device_debug.contains(&device_secret));
        assert!(device_debug.contains(device.public_key_b64()));
    }
}
