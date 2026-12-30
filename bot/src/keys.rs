//! The client's secrets (our API key, exchange keys), encrypted at rest in
//! data_dir/secrets.enc by envelope encryption:
//!
//! - the secrets are sealed with a random data key (ChaCha20-Poly1305);
//! - the data key is kept wrapped, never in the clear: once under the
//!   panel password, and in the auto mode once more under the master
//!   file (AUTOARB_MASTER_FILE, a Docker secret, or AUTOARB_MASTER). Each
//!   wrap's key comes from its password by Argon2id (64 MiB, 3 passes).
//!
//! Auto mode: the bot unlocks itself at start with the master file, so it
//! comes back after a reboot and keeps watching its positions. Manual
//! mode: no master wrap; after each start a person types the password in
//! the panel and the data key lives only in the process's memory.
//!
//! The data dir alone (a backup, a copied disk) opens nothing. Changing the
//! password or the mode rewraps the data key; the secrets stay sealed as
//! they were. Secrets are wiped from memory when dropped and never reach
//! the log: Debug prints them redacted.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail};
use argon2::{Algorithm, Argon2, Params, Version};
use base64::Engine as _;
use ring::aead::{Aad, CHACHA20_POLY1305, LessSafeKey, Nonce, UnboundKey};
use ring::rand::{SecureRandom, SystemRandom};
use serde::{Deserialize, Serialize};
use zeroize::{Zeroize, Zeroizing};

const VERSION: u32 = 2;
const DATA_AAD: &[u8] = b"autoarb-secrets-v2";
/// Argon2id cost of a wrap: about a quarter of a second, once per unlock.
const M_KIB: u32 = 64 * 1024;
const T: u32 = 3;
const P: u32 = 1;
/// The shortest panel password taken.
pub const MIN_PASSWORD: usize = 10;

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct KeyPair {
    pub key: String,
    pub secret: String,
    /// OKX and KuCoin only.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub passphrase: String,
}

impl KeyPair {
    /// What the panel may show of the key: its first characters.
    pub fn hint(&self) -> String {
        let head: String = self.key.chars().take(4).collect();
        format!("{head}…")
    }
}

impl Drop for KeyPair {
    fn drop(&mut self) {
        self.key.zeroize();
        self.secret.zeroize();
        self.passphrase.zeroize();
    }
}

impl std::fmt::Debug for KeyPair {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "KeyPair({}, secret redacted)", self.hint())
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Secrets {
    /// Our API key.
    #[serde(default)]
    pub api_key: String,
    #[serde(default)]
    pub exchanges: BTreeMap<String, KeyPair>,
}

impl Drop for Secrets {
    fn drop(&mut self) {
        self.api_key.zeroize();
    }
}

impl std::fmt::Debug for Secrets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Secrets")
            .field("api_key", &if self.api_key.is_empty() { "unset" } else { "set" })
            .field("exchanges", &self.exchanges.keys().collect::<Vec<_>>())
            .finish()
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Sealed {
    nonce: String,
    data: String,
}

#[derive(Clone, Serialize, Deserialize)]
struct Wrap {
    kdf: String,
    m_kib: u32,
    t: u32,
    p: u32,
    salt: String,
    #[serde(flatten)]
    key: Sealed,
}

#[derive(Clone, Serialize, Deserialize)]
struct File {
    v: u32,
    /// The data key under each password ("password", "master").
    wraps: BTreeMap<String, Wrap>,
    secrets: Sealed,
}

/// The master password of the auto mode, from AUTOARB_MASTER or the file
/// AUTOARB_MASTER_FILE names; None when neither is set.
pub fn master() -> Result<Option<Zeroizing<String>>> {
    if let Ok(p) = std::env::var("AUTOARB_MASTER")
        && !p.is_empty()
    {
        return Ok(Some(Zeroizing::new(p)));
    }
    match std::env::var("AUTOARB_MASTER_FILE") {
        Ok(path) if !path.is_empty() => {
            let p = Zeroizing::new(std::fs::read_to_string(&path).with_context(|| format!("read AUTOARB_MASTER_FILE {path}"))?);
            let p = p.trim_end_matches(['\n', '\r']);
            if p.is_empty() {
                bail!("AUTOARB_MASTER_FILE {path} is empty");
            }
            Ok(Some(Zeroizing::new(p.to_string())))
        }
        _ => Ok(None),
    }
}

fn b64() -> base64::engine::GeneralPurpose {
    base64::engine::general_purpose::STANDARD
}

fn random<const N: usize>() -> Result<[u8; N]> {
    let mut b = [0u8; N];
    SystemRandom::new().fill(&mut b).map_err(|_| anyhow!("rng"))?;
    Ok(b)
}

fn aead(key: &[u8; 32]) -> LessSafeKey {
    LessSafeKey::new(UnboundKey::new(&CHACHA20_POLY1305, key).expect("32-byte key"))
}

fn seal(key: &[u8; 32], aad: &[u8], plain: &[u8]) -> Result<Sealed> {
    let nonce = random::<12>()?;
    let mut data = plain.to_vec();
    aead(key).seal_in_place_append_tag(Nonce::assume_unique_for_key(nonce), Aad::from(aad), &mut data).map_err(|_| anyhow!("encrypt"))?;
    Ok(Sealed { nonce: b64().encode(nonce), data: b64().encode(data) })
}

fn open(key: &[u8; 32], aad: &[u8], s: &Sealed) -> Option<Zeroizing<Vec<u8>>> {
    let nonce: [u8; 12] = b64().decode(&s.nonce).ok()?.try_into().ok()?;
    let mut data = Zeroizing::new(b64().decode(&s.data).ok()?);
    let n = aead(key).open_in_place(Nonce::assume_unique_for_key(nonce), Aad::from(aad), &mut data).ok()?.len();
    data.truncate(n);
    Some(data)
}

fn kek(password: &str, salt: &[u8], m_kib: u32, t: u32, p: u32) -> Result<Zeroizing<[u8; 32]>> {
    let params = Params::new(m_kib, t, p, Some(32)).map_err(|e| anyhow!("argon2: {e}"))?;
    let mut k = Zeroizing::new([0u8; 32]);
    Argon2::new(Algorithm::Argon2id, Version::V0x13, params)
        .hash_password_into(password.as_bytes(), salt, &mut *k)
        .map_err(|e| anyhow!("argon2: {e}"))?;
    Ok(k)
}

fn wrap(name: &str, password: &str, dek: &[u8; 32]) -> Result<Wrap> {
    let salt = random::<16>()?;
    let k = kek(password, &salt, M_KIB, T, P)?;
    Ok(Wrap { kdf: "argon2id".into(), m_kib: M_KIB, t: T, p: P, salt: b64().encode(salt), key: seal(&k, name.as_bytes(), dek)? })
}

fn unwrap(name: &str, w: &Wrap, password: &str) -> Result<Option<Zeroizing<[u8; 32]>>> {
    if w.kdf != "argon2id" {
        bail!("secrets file: unknown kdf {}", w.kdf);
    }
    // A file is the client's, but bound the cost anyway.
    if w.m_kib > 1024 * 1024 || w.t > 16 || w.p > 8 {
        bail!("secrets file: kdf parameters out of range");
    }
    let salt = b64().decode(&w.salt)?;
    let k = kek(password, &salt, w.m_kib, w.t, w.p)?;
    Ok(open(&k, name.as_bytes(), &w.key).and_then(|d| <[u8; 32]>::try_from(d.as_slice()).ok()).map(Zeroizing::new))
}

/// The unlocked secrets and the means to change them.
pub struct Vault {
    path: PathBuf,
    file: File,
    dek: Zeroizing<[u8; 32]>,
    secrets: Secrets,
}

impl std::fmt::Debug for Vault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Vault({}, {:?}, auto {})", self.path.display(), self.secrets, self.auto())
    }
}

/// Why an unlock failed.
#[derive(Debug, PartialEq, Eq)]
pub enum Refused {
    WrongPassword,
    /// The file has no wrap for that password (manual mode and a master).
    NoSuchWrap,
}

impl Vault {
    pub fn exists(path: &Path) -> bool {
        path.exists()
    }

    fn read(path: &Path) -> Result<File> {
        let b = std::fs::read(path).with_context(|| format!("read {}", path.display()))?;
        let f: File = serde_json::from_slice(&b).with_context(|| format!("{}: not a secrets file", path.display()))?;
        if f.v != VERSION {
            bail!("{}: secrets file version {}, this bot reads {VERSION}; set the keys again", path.display(), f.v);
        }
        Ok(f)
    }

    /// A new, empty vault under `password`, and under `master` too (the
    /// auto mode) when given.
    pub fn create(path: &Path, password: &str, master: Option<&str>) -> Result<Vault> {
        if password.chars().count() < MIN_PASSWORD {
            bail!("the password needs at least {MIN_PASSWORD} characters");
        }
        if path.exists() {
            bail!("{} exists already", path.display());
        }
        let dek = Zeroizing::new(random::<32>()?);
        let mut wraps = BTreeMap::new();
        wraps.insert("password".to_string(), wrap("password", password, &dek)?);
        if let Some(m) = master {
            wraps.insert("master".to_string(), wrap("master", m, &dek)?);
        }
        let secrets = Secrets::default();
        let sealed = seal(&dek, DATA_AAD, &Zeroizing::new(serde_json::to_vec(&secrets)?))?;
        let v = Vault { path: path.to_path_buf(), file: File { v: VERSION, wraps, secrets: sealed }, dek, secrets };
        v.write()?;
        Ok(v)
    }

    /// Opens with the panel password ("password") or the master ("master").
    pub fn unlock(path: &Path, which: &str, password: &str) -> Result<std::result::Result<Vault, Refused>> {
        let file = Vault::read(path)?;
        let Some(w) = file.wraps.get(which) else { return Ok(Err(Refused::NoSuchWrap)) };
        let Some(dek) = unwrap(which, w, password)? else { return Ok(Err(Refused::WrongPassword)) };
        let plain = open(&dek, DATA_AAD, &file.secrets).context("the secrets do not open with their key: the file is damaged")?;
        let secrets: Secrets = serde_json::from_slice(&plain)?;
        Ok(Ok(Vault { path: path.to_path_buf(), file, dek, secrets }))
    }

    /// Whether the file can be opened by the master (the auto mode).
    pub fn file_auto(path: &Path) -> Result<bool> {
        Ok(Vault::read(path)?.wraps.contains_key("master"))
    }

    pub fn secrets(&self) -> &Secrets {
        &self.secrets
    }

    pub fn auto(&self) -> bool {
        self.file.wraps.contains_key("master")
    }

    /// Whether `password` is the panel password.
    pub fn check_password(&self, password: &str) -> bool {
        self.file.wraps.get("password").is_some_and(|w| unwrap("password", w, password).ok().flatten().is_some_and(|k| *k == *self.dek))
    }

    /// Changes the secrets and seals them again.
    pub fn update(&mut self, f: impl FnOnce(&mut Secrets)) -> Result<()> {
        let mut s = self.secrets.clone();
        f(&mut s);
        self.file.secrets = seal(&self.dek, DATA_AAD, &Zeroizing::new(serde_json::to_vec(&s)?))?;
        self.secrets = s;
        self.write()
    }

    pub fn set_password(&mut self, new: &str) -> Result<()> {
        if new.chars().count() < MIN_PASSWORD {
            bail!("the password needs at least {MIN_PASSWORD} characters");
        }
        self.file.wraps.insert("password".into(), wrap("password", new, &self.dek)?);
        self.write()
    }

    /// The auto mode with this master, or (None) the manual mode.
    pub fn set_master(&mut self, master: Option<&str>) -> Result<()> {
        match master {
            Some(m) => {
                self.file.wraps.insert("master".into(), wrap("master", m, &self.dek)?);
            }
            None => {
                self.file.wraps.remove("master");
            }
        }
        self.write()
    }

    fn write(&self) -> Result<()> {
        let tmp = self.path.with_extension("tmp");
        {
            use std::io::Write;
            let mut opts = std::fs::OpenOptions::new();
            opts.write(true).create(true).truncate(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }
            let mut f = opts.open(&tmp).with_context(|| format!("write {}", tmp.display()))?;
            f.write_all(&serde_json::to_vec_pretty(&self.file)?)?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp, &self.path).with_context(|| format!("write {}", self.path.display()))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("autoarb-keys-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn the_vault_opens_with_either_password_and_nothing_else() {
        let d = dir("open");
        let path = d.join("secrets.enc");
        let mut v = Vault::create(&path, "panel password", Some("master-from-file")).unwrap();
        v.update(|s| {
            s.api_key = "arb_x".into();
            s.exchanges.insert("okx".into(), KeyPair { key: "k123456".into(), secret: "very-secret".into(), passphrase: "p".into() });
        })
        .unwrap();
        let raw = std::fs::read_to_string(&path).unwrap();
        assert!(!raw.contains("very-secret") && !raw.contains("k123456"));
        for (which, pw) in [("password", "panel password"), ("master", "master-from-file")] {
            let v = Vault::unlock(&path, which, pw).unwrap().unwrap();
            assert_eq!(v.secrets().exchanges["okx"].secret, "very-secret");
            assert!(v.auto());
        }
        assert_eq!(Vault::unlock(&path, "password", "wrong password").unwrap().err(), Some(Refused::WrongPassword));
        assert_eq!(Vault::unlock(&path, "master", "panel password").unwrap().err(), Some(Refused::WrongPassword));
        assert!(!format!("{:?}", v.secrets()).contains("very-secret"));
        assert!(!format!("{:?}", v.secrets().exchanges["okx"]).contains("very-secret"));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(std::fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
        }
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn the_manual_mode_drops_the_master_and_a_new_password_replaces_the_old() {
        let d = dir("mode");
        let path = d.join("secrets.enc");
        let mut v = Vault::create(&path, "first password", Some("master")).unwrap();
        v.update(|s| s.api_key = "arb_y".into()).unwrap();
        v.set_master(None).unwrap();
        assert!(!Vault::file_auto(&path).unwrap());
        assert_eq!(Vault::unlock(&path, "master", "master").unwrap().err(), Some(Refused::NoSuchWrap));
        v.set_password("second password").unwrap();
        assert!(v.check_password("second password") && !v.check_password("first password"));
        assert_eq!(Vault::unlock(&path, "password", "first password").unwrap().err(), Some(Refused::WrongPassword));
        let v = Vault::unlock(&path, "password", "second password").unwrap().unwrap();
        assert_eq!(v.secrets().api_key, "arb_y");
        assert!(Vault::create(&d.join("short.enc"), "short", None).is_err());
        let _ = std::fs::remove_dir_all(&d);
    }
}
