//! Daemon config (`<BURROW_HOME>/config.json`): Paseo's persisted shape
//! (`{version: 1, daemon: {...}, agents: {...}, ...}`) and its wire snapshot
//! (`MutableDaemonConfig`), with `agentProfiles` and the other mutable
//! daemon settings.
//!
//! When Burrow's own config does not exist yet, Paseo's config
//! (`$PASEO_HOME/config.json`, default `~/.paseo/config.json`) is read as a
//! read-only fallback so profiles already configured for Paseo work
//! immediately. The first successful `set_daemon_config_request` writes a
//! complete Burrow config seeded from that effective config; Paseo's file is
//! never written.
//!
//! Startup tolerates a missing, unreadable or malformed config (logging a
//! warning and starting with defaults) so a hand-edited file cannot stop the
//! daemon from starting. `daemon.config.reload.request` is strict like
//! Paseo's: invalid JSON or schema applies nothing and returns an error.

use std::collections::{BTreeSet, HashSet};
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

use serde_json::{Map, Value, json};
use tracing::warn;

pub const FILE: &str = "config.json";

/// A config mutation failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    /// The patch did not validate against Paseo's schema.
    Invalid(String),
    /// A reload could not read or parse the file; nothing was applied.
    Reload(String),
    /// Persisting a valid patch failed; memory is unchanged.
    Save(String),
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(message) | Self::Reload(message) | Self::Save(message) => {
                f.write_str(message)
            }
        }
    }
}

impl std::error::Error for ConfigError {}

/// The result of `daemon.config.reload.request`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReloadResult {
    pub applied_paths: Vec<String>,
    pub restart_required_paths: Vec<String>,
    pub override_controlled_paths: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Source {
    Stored,
    ClientWrite,
}

#[derive(Debug, Clone)]
struct State {
    /// The effective persisted document (`{version: 1, daemon: {...}, ...}`).
    persisted: Map<String, Value>,
    /// The wire `MutableDaemonConfig` derived from `persisted`.
    wire: Map<String, Value>,
    /// What startup loaded, for `restartRequiredPaths`.
    startup: Map<String, Value>,
}

/// The daemon config store: one effective document under a mutex.
#[derive(Debug)]
pub struct Store {
    path: Option<PathBuf>,
    paseo_path: Option<PathBuf>,
    state: Mutex<State>,
}

impl Store {
    /// Opens the store for `home` (Burrow's state directory), falling back to
    /// `paseo_home`'s config read-only when Burrow's does not exist.
    pub fn open(home: Option<&Path>, paseo_home: Option<&Path>) -> Self {
        let path = home.map(|home| home.join(FILE));
        let paseo_path = paseo_home.map(|home| home.join(FILE));
        let persisted = load_effective(path.as_deref(), paseo_path.as_deref());
        let wire = wire_from_persisted(&persisted);
        Self {
            path,
            paseo_path,
            state: Mutex::new(State {
                startup: persisted.clone(),
                persisted,
                wire,
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// The wire `MutableDaemonConfig` clients read.
    pub fn wire(&self) -> Value {
        Value::Object(self.lock().wire.clone())
    }

    /// Stored `agentProfiles` (with `options`, without legacy `featureValues`),
    /// as Paseo's `list_profiles` reports them.
    pub fn agent_profiles(&self) -> Vec<Value> {
        let state = self.lock();
        stored_profiles(&state.persisted)
            .into_iter()
            .map(Value::Object)
            .collect()
    }

    /// Applies a `set_daemon_config_request` patch, persists it atomically and
    /// returns the resulting wire config plus whether anything changed.
    pub fn set(&self, patch: &Value) -> Result<(Value, bool), ConfigError> {
        let patch = patch
            .as_object()
            .ok_or_else(|| ConfigError::Invalid("config must be an object".into()))?;
        let mut state = self.lock();
        let held = stored_profiles(&state.persisted);
        let providers_before = state
            .persisted
            .get("agents")
            .and_then(Value::as_object)
            .and_then(|agents| agents.get("providers"))
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        let providers_for_fold = providers_with_patch(&providers_before, patch.get("providers"));

        let mut next = state.persisted.clone();
        apply_patch_fields(&mut next, patch, &held, Some(&providers_for_fold))?;
        ensure_config_shape(&mut next);
        let new_wire = wire_from_persisted(&next);

        if let Some(path) = &self.path {
            write_config_atomic(path, &Value::Object(next.clone())).map_err(|error| {
                ConfigError::Save(format!("Failed to save {}: {error}", path.display()))
            })?;
        }
        let changed = Value::Object(state.wire.clone()) != Value::Object(new_wire.clone())
            || Value::Object(state.persisted.clone()) != Value::Object(next.clone());
        state.persisted = next;
        state.wire = new_wire.clone();
        Ok((Value::Object(new_wire), changed))
    }

    /// Re-reads the effective config file, applying it only if valid.
    pub fn reload(&self) -> Result<(Value, ReloadResult, bool), ConfigError> {
        let mut state = self.lock();
        let new_persisted = self.read_strict()?;
        let new_wire = wire_from_persisted(&new_persisted);
        let applied_paths = applied_paths(&state.persisted, &new_persisted);
        let restart_required_paths = restart_paths(&state.startup, &new_persisted);
        let changed = state.wire != new_wire;
        state.persisted = new_persisted;
        state.wire = new_wire.clone();
        Ok((
            Value::Object(new_wire),
            ReloadResult {
                applied_paths,
                restart_required_paths,
                override_controlled_paths: Vec::new(),
            },
            changed,
        ))
    }

    fn read_strict(&self) -> Result<Map<String, Value>, ConfigError> {
        let path = match &self.path {
            Some(path) if path.exists() => Some(path),
            _ => self.paseo_path.as_ref().filter(|path| path.exists()),
        };
        let Some(path) = path else {
            return Ok(Map::new());
        };
        let label = path.display().to_string();
        let text = fs::read_to_string(path)
            .map_err(|error| ConfigError::Reload(format!("Failed to read {label}: {error}")))?;
        let value = parse_config_text(&text)
            .map_err(|error| ConfigError::Reload(format!("Invalid JSON in {label}: {error}")))?;
        let Value::Object(root) = value else {
            return Err(ConfigError::Reload(format!(
                "Invalid config in {label}: expected an object"
            )));
        };
        normalize_config(root, true, &label).map_err(|error| ConfigError::Reload(error.to_string()))
    }
}

fn parse_config_text(text: &str) -> Result<Value, String> {
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    serde_json::from_str(text).map_err(|error| error.to_string())
}

fn load_effective(burrow_path: Option<&Path>, paseo_path: Option<&Path>) -> Map<String, Value> {
    let chosen = match burrow_path {
        Some(path) if path.exists() => Some(path),
        _ => paseo_path.filter(|path| path.exists()),
    };
    let Some(path) = chosen else {
        return Map::new();
    };
    let text = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(error) => {
            warn!(path = %path.display(), %error, "could not read daemon config; using defaults");
            return Map::new();
        }
    };
    let value = match parse_config_text(&text) {
        Ok(value) => value,
        Err(error) => {
            warn!(path = %path.display(), %error, "invalid daemon config JSON; using defaults");
            return Map::new();
        }
    };
    let Value::Object(root) = value else {
        warn!(path = %path.display(), "daemon config is not an object; using defaults");
        return Map::new();
    };
    match normalize_config(root, false, &path.display().to_string()) {
        Ok(root) => root,
        Err(error) => {
            warn!(path = %path.display(), %error, "invalid daemon config; using defaults");
            Map::new()
        }
    }
}

fn normalize_config(
    mut root: Map<String, Value>,
    strict: bool,
    label: &str,
) -> Result<Map<String, Value>, ConfigError> {
    if let Some(daemon) = root.get("daemon") {
        if !daemon.is_object() {
            if strict {
                return Err(ConfigError::Reload(format!(
                    "Invalid config in {label}: daemon must be an object"
                )));
            }
            warn!(
                path = label,
                "daemon config daemon is not an object; ignoring it"
            );
            root.remove("daemon");
        }
    }
    let providers = root
        .get("agents")
        .and_then(Value::as_object)
        .and_then(|agents| agents.get("providers"))
        .and_then(Value::as_object)
        .cloned();
    if let Some(daemon) = root.get_mut("daemon").and_then(Value::as_object_mut) {
        if let Some(profiles) = daemon.get("agentProfiles").cloned() {
            let Some(array) = profiles.as_array() else {
                if strict {
                    return Err(ConfigError::Reload(format!(
                        "Invalid config in {label}: agentProfiles must be an array"
                    )));
                }
                warn!(
                    path = label,
                    "daemon.agentProfiles is not an array; ignoring it"
                );
                daemon.remove("agentProfiles");
                return normalize_terminal_profiles(&mut root, strict, label).map(|()| root);
            };
            let mut normalized = Vec::with_capacity(array.len());
            for (index, item) in array.iter().enumerate() {
                let profile = match validate_profile(item) {
                    Ok(profile) => profile,
                    Err(error) => {
                        if strict {
                            return Err(ConfigError::Reload(format!(
                                "Invalid config in {label}: agentProfiles[{index}]: {error}"
                            )));
                        }
                        warn!(path = label, index, %error, "ignoring invalid agent profile");
                        continue;
                    }
                };
                let folded = fold_profile(&profile, None, Source::Stored, providers.as_ref(), true)
                    .or_else(|_| {
                        fold_profile(&profile, None, Source::Stored, providers.as_ref(), false)
                    })
                    .unwrap_or(profile);
                normalized.push(Value::Object(folded));
            }
            daemon.insert("agentProfiles".into(), Value::Array(normalized));
        }
    }
    normalize_terminal_profiles(&mut root, strict, label)?;
    Ok(root)
}

fn normalize_terminal_profiles(
    root: &mut Map<String, Value>,
    strict: bool,
    label: &str,
) -> Result<(), ConfigError> {
    let Some(daemon) = root.get_mut("daemon").and_then(Value::as_object_mut) else {
        return Ok(());
    };
    let Some(profiles) = daemon.get("terminalProfiles").cloned() else {
        return Ok(());
    };
    let Some(array) = profiles.as_array() else {
        if strict {
            return Err(ConfigError::Reload(format!(
                "Invalid config in {label}: terminalProfiles must be an array"
            )));
        }
        warn!(
            path = label,
            "daemon.terminalProfiles is not an array; ignoring it"
        );
        daemon.remove("terminalProfiles");
        return Ok(());
    };
    let mut normalized = Vec::with_capacity(array.len());
    for (index, item) in array.iter().enumerate() {
        match validate_terminal_profile(item) {
            Ok(profile) => normalized.push(Value::Object(profile)),
            Err(error) => {
                if strict {
                    return Err(ConfigError::Reload(format!(
                        "Invalid config in {label}: terminalProfiles[{index}]: {error}"
                    )));
                }
                warn!(path = label, index, %error, "ignoring invalid terminal profile");
            }
        }
    }
    daemon.insert("terminalProfiles".into(), Value::Array(normalized));
    Ok(())
}

fn validate_profile(value: &Value) -> Result<Map<String, Value>, String> {
    let Some(profile) = value.as_object() else {
        return Err("profile must be an object".into());
    };
    for key in ["id", "name", "provider"] {
        if !profile.get(key).is_some_and(Value::is_string) {
            return Err(format!("{key} must be a string"));
        }
    }
    for key in [
        "icon",
        "color",
        "model",
        "modeId",
        "thinkingOptionId",
        "systemPrompt",
        "notes",
    ] {
        if let Some(value) = profile.get(key)
            && !value.is_string()
        {
            return Err(format!("{key} must be a string"));
        }
    }
    for key in ["featureValues", "options"] {
        if let Some(value) = profile.get(key)
            && !value.is_object()
        {
            return Err(format!("{key} must be an object"));
        }
    }
    Ok(profile.clone())
}

fn validate_terminal_profile(value: &Value) -> Result<Map<String, Value>, String> {
    let Some(profile) = value.as_object() else {
        return Err("profile must be an object".into());
    };
    for key in ["id", "name", "command"] {
        if !profile.get(key).is_some_and(Value::is_string) {
            return Err(format!("{key} must be a string"));
        }
    }
    if let Some(icon) = profile.get("icon")
        && !icon.is_string()
    {
        return Err("icon must be a string".into());
    }
    if let Some(args) = profile.get("args")
        && !args
            .as_array()
            .is_some_and(|args| args.iter().all(Value::is_string))
    {
        return Err("args must be an array of strings".into());
    }
    Ok(profile.clone())
}

fn provider_adapter(provider: &str, providers: Option<&Map<String, Value>>) -> String {
    let mut current = provider.to_string();
    let mut seen = HashSet::new();
    while seen.insert(current.clone()) {
        let parent = providers
            .and_then(|providers| providers.get(&current))
            .and_then(Value::as_object)
            .and_then(|entry| entry.get("extends"))
            .and_then(Value::as_str)
            .filter(|parent| !parent.is_empty());
        match parent {
            Some(parent) => current = parent.to_string(),
            None => break,
        }
    }
    current
}

fn convert_options(
    adapter: &str,
    options: &Map<String, Value>,
    convert_legacy: bool,
) -> Result<Map<String, Value>, String> {
    let mut out = options.clone();
    if convert_legacy && adapter == "codex" && out.contains_key("fast_mode") {
        let legacy = out.remove("fast_mode").unwrap_or(Value::Null);
        if out.contains_key("service_tier") {
            return Ok(out);
        }
        match legacy {
            Value::Null => {
                out.insert("service_tier".into(), Value::Null);
            }
            Value::Bool(fast) => {
                out.insert(
                    "service_tier".into(),
                    Value::String(if fast { "fast" } else { "default" }.into()),
                );
            }
            _ => return Err("Codex fast_mode must be true, false or null".into()),
        }
    }
    Ok(out)
}

fn fold_profile(
    profile: &Map<String, Value>,
    stored: Option<&Map<String, Value>>,
    source: Source,
    providers: Option<&Map<String, Value>>,
    convert_legacy: bool,
) -> Result<Map<String, Value>, String> {
    let provider = profile
        .get("provider")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let adapter = provider_adapter(&provider, providers);
    let convert = |value: Option<&Value>| -> Result<Option<Map<String, Value>>, String> {
        let Some(value) = value else {
            return Ok(None);
        };
        let map = value
            .as_object()
            .ok_or_else(|| "expected an object".to_string())?;
        convert_options(&adapter, map, convert_legacy).map(Some)
    };
    let legacy = convert(profile.get("featureValues"))?;
    let own = convert(profile.get("options"))?;
    let mut options = match source {
        Source::Stored => {
            let mut merged = legacy.unwrap_or_default();
            if let Some(own) = own {
                merged.extend(own);
            }
            merged
        }
        Source::ClientWrite => {
            let stored_options = stored
                .filter(|stored| {
                    stored.get("provider").and_then(Value::as_str) == Some(provider.as_str())
                })
                .map(|stored| convert(stored.get("options")))
                .transpose()?
                .flatten()
                .unwrap_or_default();
            let mut base = if profile.get("options").is_some() {
                own.unwrap_or_default()
            } else {
                stored_options
            };
            if let Some(legacy) = legacy {
                for (key, value) in legacy {
                    if value.is_null() {
                        base.remove(&key);
                    } else {
                        base.insert(key, value);
                    }
                }
            }
            base
        }
    };

    let mut out = profile.clone();
    out.remove("featureValues");
    out.remove("options");

    if adapter == "claude"
        && out.get("thinkingOptionId").and_then(Value::as_str) == Some("ultracode")
    {
        out.insert("thinkingOptionId".into(), Value::String("xhigh".into()));
        options
            .entry("ultracode".to_string())
            .or_insert(Value::Bool(true));
    }
    if !options.is_empty() {
        out.insert("options".into(), Value::Object(options));
    }

    match out
        .get("systemPrompt")
        .and_then(Value::as_str)
        .map(str::trim)
    {
        Some(prompt) if prompt.is_empty() => {
            out.remove("systemPrompt");
        }
        Some(prompt) => {
            out.insert("systemPrompt".into(), Value::String(prompt.to_string()));
        }
        None => {
            if source == Source::ClientWrite
                && let Some(prompt) = stored
                    .and_then(|stored| stored.get("systemPrompt"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|prompt| !prompt.is_empty())
            {
                out.insert("systemPrompt".into(), Value::String(prompt.to_string()));
            } else if out.contains_key("systemPrompt") {
                out.remove("systemPrompt");
            }
        }
    }
    Ok(out)
}

fn stored_profiles(root: &Map<String, Value>) -> Vec<Map<String, Value>> {
    root.get("daemon")
        .and_then(Value::as_object)
        .and_then(|daemon| daemon.get("agentProfiles"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_object)
        .cloned()
        .collect()
}

fn providers_with_patch(
    providers: &Map<String, Value>,
    patch: Option<&Value>,
) -> Map<String, Value> {
    let mut out = providers.clone();
    let Some(patch) = patch.and_then(Value::as_object) else {
        return out;
    };
    for (id, value) in patch {
        if let (Some(existing), Some(incoming)) =
            (out.get(id).and_then(Value::as_object), value.as_object())
        {
            let mut merged = existing.clone();
            merge_objects(&mut merged, incoming);
            out.insert(id.clone(), Value::Object(merged));
        } else {
            out.insert(id.clone(), value.clone());
        }
    }
    out
}

fn merge_objects(target: &mut Map<String, Value>, patch: &Map<String, Value>) {
    for (key, value) in patch {
        if let (Some(Value::Object(existing)), Some(Value::Object(incoming))) =
            (target.get_mut(key), Some(value))
        {
            merge_objects(existing, incoming);
        } else {
            target.insert(key.clone(), value.clone());
        }
    }
}

fn merge_nested(root: &mut Map<String, Value>, keys: &[&str], patch: &Value) {
    let mut target = root;
    for key in &keys[..keys.len().saturating_sub(1)] {
        if !target.get(*key).is_some_and(Value::is_object) {
            target.insert((*key).to_string(), json!({}));
        }
        target = target
            .get_mut(*key)
            .and_then(Value::as_object_mut)
            .expect("ensured object above");
    }
    let leaf = *keys.last().expect("non-empty key path");
    match (target.get_mut(leaf), patch) {
        (Some(Value::Object(existing)), Value::Object(incoming)) => {
            merge_objects(existing, incoming);
        }
        _ => {
            target.insert(leaf.to_string(), patch.clone());
        }
    }
}

fn set_nested(root: &mut Map<String, Value>, keys: &[&str], value: Value) {
    let mut target = root;
    for key in &keys[..keys.len().saturating_sub(1)] {
        if !target.get(*key).is_some_and(Value::is_object) {
            target.insert((*key).to_string(), json!({}));
        }
        target = target
            .get_mut(*key)
            .and_then(Value::as_object_mut)
            .expect("ensured object above");
    }
    let leaf = *keys.last().expect("non-empty key path");
    target.insert(leaf.to_string(), value);
}

fn apply_patch_fields(
    root: &mut Map<String, Value>,
    patch: &Map<String, Value>,
    held_profiles: &[Map<String, Value>],
    providers_for_fold: Option<&Map<String, Value>>,
) -> Result<(), ConfigError> {
    for (key, value) in patch {
        match key.as_str() {
            "relay" => merge_nested(root, &["daemon", "relay"], value),
            "mcp" => merge_nested(root, &["daemon", "mcp"], value),
            "tools" => merge_nested(root, &["daemon", "tools"], value),
            "usage" => merge_nested(root, &["daemon", "usage"], value),
            "browserTools" => merge_nested(root, &["daemon", "browserTools"], value),
            "providers" => {
                if let Value::Object(incoming) = value {
                    if !root.get("agents").is_some_and(Value::is_object) {
                        root.insert("agents".into(), json!({}));
                    }
                    let agents = root
                        .get_mut("agents")
                        .and_then(Value::as_object_mut)
                        .expect("inserted agents above");
                    if !agents.get("providers").is_some_and(Value::is_object) {
                        agents.insert("providers".into(), json!({}));
                    }
                    let providers = agents
                        .get_mut("providers")
                        .and_then(Value::as_object_mut)
                        .expect("inserted providers above");
                    merge_objects(providers, incoming);
                }
            }
            "removeProviders" => {
                let removed: Vec<String> = value
                    .as_array()
                    .map(|items| {
                        items
                            .iter()
                            .filter_map(Value::as_str)
                            .filter(|id| !id.is_empty())
                            .map(str::to_string)
                            .collect()
                    })
                    .unwrap_or_default();
                if let Some(agents) = root.get_mut("agents").and_then(Value::as_object_mut) {
                    if let Some(provider_map) =
                        agents.get_mut("providers").and_then(Value::as_object_mut)
                    {
                        for id in &removed {
                            provider_map.remove(id);
                        }
                    }
                    if let Some(metadata) = agents
                        .get_mut("metadataGeneration")
                        .and_then(Value::as_object_mut)
                        && let Some(entries) =
                            metadata.get_mut("providers").and_then(Value::as_array_mut)
                    {
                        entries.retain(|entry| {
                            entry
                                .get("provider")
                                .and_then(Value::as_str)
                                .is_none_or(|id| !removed.iter().any(|removed| removed == id))
                        });
                    }
                }
            }
            "metadataGeneration" => merge_nested(root, &["agents", "metadataGeneration"], value),
            "autoArchiveAfterMerge"
            | "enableTerminalAgentHooks"
            | "appendSystemPrompt"
            | "defaultSystemPrompt"
            | "hostnames"
            | "cors"
            | "trustedProxies"
            | "git" => set_nested(root, &["daemon", key], value.clone()),
            "idleRuntimeCleanup"
            | "resumeOnStartup"
            | "resumePrompt"
            | "catalogRefreshTimeoutMs"
            | "skills" => set_nested(root, &["agents", key], value.clone()),
            "terminalProfiles" => {
                let array = value.as_array().ok_or_else(|| {
                    ConfigError::Invalid("terminalProfiles must be an array".into())
                })?;
                let mut normalized = Vec::with_capacity(array.len());
                for (index, item) in array.iter().enumerate() {
                    let profile = validate_terminal_profile(item).map_err(|error| {
                        ConfigError::Invalid(format!("terminalProfiles[{index}]: {error}"))
                    })?;
                    normalized.push(Value::Object(profile));
                }
                set_nested(
                    root,
                    &["daemon", "terminalProfiles"],
                    Value::Array(normalized),
                );
            }
            "agentProfiles" => {}
            "app" => merge_nested(root, &["app"], value),
            "pluginsEnabled" => {
                root.insert(key.clone(), value.clone());
            }
            "plugins" => {
                root.insert(key.clone(), value.clone());
            }
            "features" => merge_nested(root, &["features"], value),
            "envOverrides" => {}
            _ => {}
        }
    }

    if let Some(value) = patch.get("agentProfiles") {
        let array = value
            .as_array()
            .ok_or_else(|| ConfigError::Invalid("agentProfiles must be an array".into()))?;
        let mut normalized = Vec::with_capacity(array.len());
        for (index, item) in array.iter().enumerate() {
            let profile = validate_profile(item).map_err(|error| {
                ConfigError::Invalid(format!("agentProfiles[{index}]: {error}"))
            })?;
            let stored = held_profiles.iter().find(|candidate| {
                candidate.get("id").and_then(Value::as_str)
                    == profile.get("id").and_then(Value::as_str)
            });
            let folded = fold_profile(
                &profile,
                stored,
                Source::ClientWrite,
                providers_for_fold,
                true,
            )
            .map_err(|error| ConfigError::Invalid(format!("agentProfiles[{index}]: {error}")))?;
            normalized.push(Value::Object(folded));
        }
        set_nested(root, &["daemon", "agentProfiles"], Value::Array(normalized));
    }
    Ok(())
}

fn ensure_config_shape(root: &mut Map<String, Value>) {
    root.entry("version").or_insert(json!(1));
    if !root.get("daemon").is_some_and(Value::is_object) {
        root.insert("daemon".into(), json!({}));
    }
}

fn wire_profiles(profiles: &[Value]) -> Vec<Value> {
    profiles
        .iter()
        .map(|profile| {
            let Some(map) = profile.as_object() else {
                return profile.clone();
            };
            let mut wire = map.clone();
            wire.remove("featureValues");
            if let Some(options) = map.get("options").filter(|value| value.is_object()) {
                wire.insert("featureValues".into(), options.clone());
            }
            Value::Object(wire)
        })
        .collect()
}

fn wire_from_persisted(root: &Map<String, Value>) -> Map<String, Value> {
    let empty = Map::new();
    let daemon = root
        .get("daemon")
        .and_then(Value::as_object)
        .unwrap_or(&empty);
    let agents = root
        .get("agents")
        .and_then(Value::as_object)
        .unwrap_or(&empty);
    let mut wire = Map::new();

    let mut relay = daemon
        .get("relay")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    relay.entry("enabled").or_insert(Value::Bool(false));
    relay
        .entry("requireProtectedSecurity")
        .or_insert(Value::Bool(true));
    wire.insert("relay".into(), Value::Object(relay));

    let tools_enabled = daemon
        .get("tools")
        .and_then(Value::as_object)
        .and_then(|tools| tools.get("enabled"))
        .and_then(Value::as_bool);
    let mut mcp = daemon
        .get("mcp")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let mcp_enabled = mcp.get("enabled").and_then(Value::as_bool).unwrap_or(true);
    let inject = mcp
        .get("injectIntoAgents")
        .and_then(Value::as_bool)
        .or(tools_enabled)
        .unwrap_or(true);
    mcp.insert("enabled".into(), Value::Bool(mcp_enabled));
    mcp.insert("injectIntoAgents".into(), Value::Bool(inject));
    wire.insert("mcp".into(), Value::Object(mcp));

    let browser_enabled = daemon
        .get("browserTools")
        .and_then(Value::as_object)
        .and_then(|browser| browser.get("enabled"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let mut tools = daemon
        .get("tools")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    tools
        .entry("enabled".to_string())
        .or_insert(Value::Bool(inject));
    let mut groups = tools
        .get("groups")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    for (key, default) in [
        ("orchestration", true),
        ("schedules", true),
        ("changeRequests", true),
        ("browser", browser_enabled),
    ] {
        groups
            .entry(key.to_string())
            .or_insert(Value::Bool(default));
    }
    tools.insert("groups".into(), Value::Object(groups));
    wire.insert("tools".into(), Value::Object(tools));

    let mut browser_tools = daemon
        .get("browserTools")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    browser_tools
        .entry("enabled".to_string())
        .or_insert(Value::Bool(browser_enabled));
    wire.insert("browserTools".into(), Value::Object(browser_tools));

    let mut usage = daemon
        .get("usage")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    usage
        .entry("enabled".to_string())
        .or_insert(Value::Bool(true));
    wire.insert("usage".into(), Value::Object(usage));

    let providers = agents
        .get("providers")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    wire.insert("providers".into(), Value::Object(providers));

    let mut metadata_generation = agents
        .get("metadataGeneration")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    metadata_generation
        .entry("providers".to_string())
        .or_insert_with(|| json!([]));
    wire.insert(
        "metadataGeneration".into(),
        Value::Object(metadata_generation),
    );

    let bool_at = |object: &Map<String, Value>, key: &str, default: bool| {
        object.get(key).and_then(Value::as_bool).unwrap_or(default)
    };
    wire.insert(
        "autoArchiveAfterMerge".into(),
        Value::Bool(bool_at(daemon, "autoArchiveAfterMerge", false)),
    );
    wire.insert(
        "enableTerminalAgentHooks".into(),
        Value::Bool(bool_at(daemon, "enableTerminalAgentHooks", false)),
    );
    wire.insert(
        "idleRuntimeCleanup".into(),
        Value::Bool(bool_at(agents, "idleRuntimeCleanup", true)),
    );
    wire.insert(
        "resumeOnStartup".into(),
        Value::Bool(bool_at(agents, "resumeOnStartup", false)),
    );
    wire.insert(
        "resumePrompt".into(),
        Value::String(
            agents
                .get("resumePrompt")
                .and_then(Value::as_str)
                .unwrap_or("Resume working.")
                .to_string(),
        ),
    );
    wire.insert(
        "appendSystemPrompt".into(),
        Value::String(
            daemon
                .get("appendSystemPrompt")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
        ),
    );
    wire.insert(
        "defaultSystemPrompt".into(),
        Value::Bool(bool_at(daemon, "defaultSystemPrompt", false)),
    );

    for (key, value) in daemon {
        match key.as_str() {
            "relay"
            | "mcp"
            | "tools"
            | "usage"
            | "browserTools"
            | "autoArchiveAfterMerge"
            | "enableTerminalAgentHooks"
            | "appendSystemPrompt"
            | "defaultSystemPrompt"
            | "hostnames"
            | "cors"
            | "trustedProxies"
            | "git" => continue,
            "terminalProfiles" => {
                if let Some(array) = value.as_array() {
                    wire.insert(key.clone(), Value::Array(array.clone()));
                }
            }
            "agentProfiles" => {
                if let Some(array) = value.as_array() {
                    wire.insert(key.clone(), Value::Array(wire_profiles(array)));
                }
            }
            _ => {
                if !wire.contains_key(key) {
                    wire.insert(key.clone(), value.clone());
                }
            }
        }
    }
    for key in ["hostnames", "cors", "trustedProxies", "git"] {
        if let Some(value) = daemon.get(key) {
            wire.insert(key.to_string(), value.clone());
        }
    }
    for key in ["catalogRefreshTimeoutMs", "skills"] {
        if let Some(value) = agents.get(key) {
            wire.insert(key.to_string(), value.clone());
        }
    }
    for key in ["app", "features"] {
        if let Some(value) = root.get(key) {
            wire.insert(key.to_string(), value.clone());
        }
    }
    wire.insert(
        "pluginsEnabled".into(),
        Value::Bool(bool_at(root, "pluginsEnabled", false)),
    );
    wire.insert(
        "plugins".into(),
        root.get("plugins").cloned().unwrap_or_else(|| json!({})),
    );
    for (key, value) in root {
        if matches!(
            key.as_str(),
            "version"
                | "$schema"
                | "daemon"
                | "agents"
                | "app"
                | "pluginsEnabled"
                | "plugins"
                | "features"
        ) {
            continue;
        }
        if !wire.contains_key(key) {
            wire.insert(key.clone(), value.clone());
        }
    }
    wire
}

const RELOADABLE_PATHS: &[&str] = &[
    "daemon.relay.enabled",
    "daemon.relay.requireProtectedSecurity",
    "daemon.relay.endpoint",
    "daemon.relay.publicEndpoint",
    "daemon.relay.useTls",
    "daemon.relay.publicUseTls",
    "daemon.mcp.enabled",
    "daemon.mcp.injectIntoAgents",
    "daemon.tools.enabled",
    "daemon.tools.groups.orchestration",
    "daemon.tools.groups.schedules",
    "daemon.tools.groups.changeRequests",
    "daemon.tools.groups.browser",
    "daemon.usage.enabled",
    "daemon.browserTools.enabled",
    "daemon.hostnames",
    "daemon.cors.allowedOrigins",
    "daemon.trustedProxies",
    "daemon.git.maxProcessesPerSecond",
    "daemon.git.maxProcessConcurrency",
    "daemon.autoArchiveAfterMerge",
    "daemon.enableTerminalAgentHooks",
    "daemon.appendSystemPrompt",
    "daemon.defaultSystemPrompt",
    "daemon.terminalProfiles",
    "daemon.agentProfiles",
    "app.baseUrl",
    "agents.idleRuntimeCleanup",
    "agents.resumeOnStartup",
    "agents.resumePrompt",
    "agents.providers",
    "agents.catalogRefreshTimeoutMs",
    "agents.metadataGeneration",
    "agents.skills.selection",
    "pluginsEnabled",
];

fn value_at<'a>(root: &'a Map<String, Value>, path: &str) -> Option<&'a Value> {
    let mut value: Option<&Value> = None;
    for (index, part) in path.split('.').enumerate() {
        if index == 0 {
            value = root.get(part);
        } else {
            value = value
                .and_then(Value::as_object)
                .and_then(|object| object.get(part));
        }
        value?;
    }
    value
}

fn applied_paths(previous: &Map<String, Value>, next: &Map<String, Value>) -> Vec<String> {
    let mut applied: Vec<String> = RELOADABLE_PATHS
        .iter()
        .filter(|path| value_at(previous, path) != value_at(next, path))
        .map(|path| (*path).to_string())
        .collect();
    applied.sort();
    applied.dedup();
    applied
}

fn path_belongs_to(path: &str, owner: &str) -> bool {
    path == owner
        || path
            .strip_prefix(owner)
            .is_some_and(|rest| rest.starts_with('.'))
}

fn leaf_paths(value: &Value, prefix: &str) -> Vec<String> {
    match value {
        Value::Object(object) => object
            .iter()
            .flat_map(|(key, value)| {
                let path = if prefix.is_empty() {
                    key.clone()
                } else {
                    format!("{prefix}.{key}")
                };
                leaf_paths(value, &path)
            })
            .collect(),
        _ => {
            if prefix.is_empty() {
                Vec::new()
            } else {
                vec![prefix.to_string()]
            }
        }
    }
}

fn diff_values(
    previous: Option<&Value>,
    next: Option<&Value>,
    prefix: &str,
    out: &mut Vec<String>,
) {
    if previous == next {
        return;
    }
    match (previous, next) {
        (Some(Value::Object(a)), Some(Value::Object(b))) => {
            let keys: BTreeSet<&String> = a.keys().chain(b.keys()).collect();
            for key in keys {
                let path = if prefix.is_empty() {
                    key.clone()
                } else {
                    format!("{prefix}.{key}")
                };
                diff_values(a.get(key), b.get(key), &path, out);
            }
        }
        (Some(value @ Value::Object(_)), None) => out.extend(leaf_paths(value, prefix)),
        (None, Some(value @ Value::Object(_))) => out.extend(leaf_paths(value, prefix)),
        (Some(Value::Object(_)), Some(other)) => out.extend(leaf_paths(other, prefix)),
        (Some(other), Some(Value::Object(_))) => out.extend(leaf_paths(other, prefix)),
        _ => {
            if !prefix.is_empty() {
                out.push(prefix.to_string());
            }
        }
    }
}

fn restart_paths(startup: &Map<String, Value>, next: &Map<String, Value>) -> Vec<String> {
    let mut leaves = Vec::new();
    diff_values(
        Some(&Value::Object(startup.clone())),
        Some(&Value::Object(next.clone())),
        "",
        &mut leaves,
    );
    let mut paths: Vec<String> = leaves
        .into_iter()
        .filter(|path| {
            path != "$schema"
                && path != "version"
                && !path_belongs_to(path, "daemon.auth.password")
                && !RELOADABLE_PATHS
                    .iter()
                    .any(|owner| path_belongs_to(path, owner))
        })
        .collect();
    paths.sort();
    paths.dedup();
    paths
}

fn write_config_atomic(path: &Path, document: &Value) -> io::Result<()> {
    let dir = path
        .parent()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "config path has no parent"))?;
    crate::paseo_lock::private_dir(dir)?;
    let mut bytes = serde_json::to_vec_pretty(document).map_err(io::Error::other)?;
    bytes.push(b'\n');
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or(FILE);
    let temp = dir.join(format!(".{name}.{}.tmp", uuid::Uuid::new_v4().simple()));
    let result = (|| {
        let mut file = crate::paseo_lock::private_file(&temp)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temp, path)?;
        sync_directory(dir)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temp);
    }
    result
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

#[cfg(test)]
mod tests {
    use super::*;

    fn home(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "burrow-daemon-config-{name}-{}",
            uuid::Uuid::new_v4().simple()
        ));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn profiles_fold_feature_values_preserve_unknowns_and_write_privately() {
        let dir = home("fold");
        let store = Store::open(Some(&dir), Some(&dir.join("no-paseo")));
        assert!(!dir.join("config.json").exists());
        let (wire, changed) = store
            .set(&json!({
                "agentProfiles": [{
                    "id": "a",
                    "name": "A",
                    "provider": "codex",
                    "featureValues": {"fast_mode": true, "x": null},
                    "options": {"x": 1, "keep": true},
                    "unknown": {"k": 1}
                }],
                "unknownTop": "kept"
            }))
            .unwrap();
        assert!(changed);
        let profile = &wire["agentProfiles"][0];
        // `featureValues` patches `options`: fast_mode converts to service_tier
        // and null removes x.
        assert_eq!(
            profile["options"],
            json!({"keep": true, "service_tier": "fast"})
        );
        assert_eq!(
            profile["featureValues"],
            json!({"keep": true, "service_tier": "fast"})
        );
        assert_eq!(profile["unknown"], json!({"k": 1}));

        let saved: Value =
            serde_json::from_slice(&fs::read(dir.join("config.json")).unwrap()).unwrap();
        assert_eq!(
            saved["daemon"]["agentProfiles"][0]["options"],
            json!({"keep": true, "service_tier": "fast"})
        );
        assert!(
            saved["daemon"]["agentProfiles"][0]
                .get("featureValues")
                .is_none()
        );
        let leftovers: Vec<_> = (fs::read_dir(&dir).unwrap())
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|name| name != "config.json")
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(dir.join("config.json"))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
        }
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn failed_save_leaves_memory_unchanged() {
        let dir = home("failure");
        let store = Store::open(Some(&dir), Some(&dir.join("no-paseo")));
        let before = store.wire();
        fs::remove_dir_all(&dir).unwrap();
        fs::write(&dir, b"blocked").unwrap();
        let error = store
            .set(&json!({"agentProfiles": [{"id": "a", "name": "A", "provider": "pi"}]}))
            .unwrap_err();
        assert!(matches!(error, ConfigError::Save(_)));
        assert_eq!(store.wire(), before);
        fs::remove_file(&dir).unwrap();
    }
}
