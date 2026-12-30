//! The pi provider: runs the user's own `pi` coding agent (found on PATH, as
//! Paseo does) in its JSONL RPC mode (`pi --mode rpc`).
//!
//! Paseo also loads an extension of its own into pi, for its system prompt,
//! MCP servers and rewind. Burrow's system prompt goes in with
//! `--append-system-prompt` and it offers no rewind, so its extensions are
//! the MCP servers one ([`MCP_EXTENSION`]) and a per-session control-only
//! bridge extension ([`bridge`]) serving the loopback control channel.
//! Dialogs of the user's own extensions become questions.
//!
//! Set `BURROW_PI_TRACE=<dir>` to record every frame each session
//! exchanges with pi as JSONL (`{"dir":"in"|"out","frame":...}`), the format
//! the replay tests use.

#![forbid(unsafe_code)]

pub mod bridge;
pub mod catalog;
pub mod control;
pub mod history;
pub mod process;
pub mod session;
pub mod subagents;
pub mod tools;

use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use burrow_provider::{
    Capabilities, McpServer, Model, Provider, ProviderError, ProviderEvent, ProviderInfo,
    Session as ProviderSession, SessionSpec,
};
use serde_json::{Map, Value, json};
use tokio::sync::mpsc;

use crate::control::{BridgeEvent, PiControlClient};
use crate::session::{Bridge, Launcher, Session, Settings, Transport};

/// How long reading pi's model catalog may take.
const CATALOG_TIMEOUT: Duration = Duration::from_secs(60);

/// Carries a session's MCP servers, as `mcp.json` entries, to
/// [`MCP_EXTENSION`].
pub const MCP_SERVERS_ENV: &str = "BURROW_PI_MCP_SERVERS";

/// The extension that gives a session its MCP servers. pi's own MCP support
/// connects what it registers, for that session only, so the user's
/// `mcp.json` is left alone. The servers come in [`MCP_SERVERS_ENV`], so the
/// file holds no token, and it removes the variable so pi's commands do
/// not inherit it.
pub const MCP_EXTENSION: &str = r#"export default function burrowMcpServers(pi) {
  const servers = JSON.parse(process.env.BURROW_PI_MCP_SERVERS || "{}");
  delete process.env.BURROW_PI_MCP_SERVERS;
  if (typeof pi.registerMcpServer !== "function") return;
  for (const [name, config] of Object.entries(servers)) pi.registerMcpServer(name, config);
}
"#;

/// pi, found, with the models it offers once read.
#[derive(Debug, Clone)]
pub struct PiProvider {
    binary: PathBuf,
    version: Option<String>,
    trace_dir: Option<PathBuf>,
    models: Arc<RwLock<Vec<Model>>>,
    /// Where [`MCP_EXTENSION`] is written; without one, sessions get no
    /// MCP servers.
    extension_dir: Option<PathBuf>,
    /// Where per-session bridge folders are created; tests isolate them.
    bridge_root: Option<PathBuf>,
}

impl PiProvider {
    /// Finds `pi` (or `binary`) and reads its version. `None` when it
    /// cannot be run.
    pub fn detect(binary: Option<&Path>) -> Option<Self> {
        bridge::cleanup_stale_bridge_dirs();
        let binary = binary.map_or_else(|| PathBuf::from("pi"), Path::to_path_buf);
        let output = burrow_provider::withhold_password(&mut std::process::Command::new(&binary))
            .arg("--version")
            .output()
            .ok()?;
        let text = String::from_utf8_lossy(&output.stdout);
        let version = text
            .split_whitespace()
            .find(|word| word.split('.').count() == 3 && word.split('.').all(is_number))
            .map(str::to_string);
        Some(Self {
            binary,
            version,
            trace_dir: std::env::var_os("BURROW_PI_TRACE").map(PathBuf::from),
            models: Arc::default(),
            extension_dir: None,
            bridge_root: None,
        })
    }

    /// Writes [`MCP_EXTENSION`] into `dir` when a session first needs it.
    pub fn with_extension_dir(mut self, dir: PathBuf) -> Self {
        self.extension_dir = Some(dir);
        self
    }

    pub fn version(&self) -> Option<String> {
        self.version.clone()
    }

    /// The extension's path, written if it is missing or out of date.
    fn mcp_extension(&self) -> std::io::Result<Option<PathBuf>> {
        let Some(dir) = &self.extension_dir else {
            return Ok(None);
        };
        let path = dir.join("burrow-mcp-servers.mjs");
        if std::fs::read_to_string(&path).ok().as_deref() != Some(MCP_EXTENSION) {
            std::fs::create_dir_all(dir)?;
            std::fs::write(&path, MCP_EXTENSION)?;
        }
        Ok(Some(path))
    }

    /// Reads the models pi is configured with from a throwaway pi process
    /// (`--no-session`, in the home folder, as Paseo's catalog does).
    /// Returns how many there are.
    pub async fn refresh_catalog(&self) -> Result<usize, String> {
        let home = std::env::var_os("HOME")
            .or_else(|| std::env::var_os("USERPROFILE"))
            .map(PathBuf::from)
            .filter(|p| p.is_dir())
            .unwrap_or_else(std::env::temp_dir);
        let mut command = tokio::process::Command::new(&self.binary);
        command
            .args(["--mode", "rpc", "--no-session"])
            .current_dir(home);
        burrow_provider::withhold_password(command.as_std_mut());
        let mut process = process::spawn(command, None).map_err(|e| e.to_string())?;
        for (id, kind) in [("models", "get_available_models"), ("state", "get_state")] {
            let _ = process.input.send(json!({"id": id, "type": kind}));
        }
        let read = async {
            let (mut available, mut current) = (None, None::<Option<String>>);
            while available.is_none() || current.is_none() {
                match process.output.recv().await {
                    Some(process::Output::Message(frame)) if frame["type"] == "response" => {
                        if frame["success"] != true {
                            return Err(format!(
                                "pi refused {}: {}",
                                frame["command"], frame["error"]
                            ));
                        }
                        match frame["id"].as_str() {
                            Some("models") => {
                                available = frame["data"]["models"].as_array().cloned();
                            }
                            Some("state") => {
                                current = Some(catalog::model_id(&frame["data"]["model"]));
                            }
                            _ => {}
                        }
                    }
                    Some(process::Output::Exited { stderr, .. }) => {
                        return Err(format!("pi exited: {}", stderr.trim()));
                    }
                    None => return Err("pi exited".into()),
                    _ => {}
                }
            }
            Ok((available.unwrap_or_default(), current.flatten()))
        };
        let (available, current) = tokio::time::timeout(CATALOG_TIMEOUT, read)
            .await
            .map_err(|_| "pi did not list its models in time".to_string())??;
        let models = catalog::models(&available, current.as_deref());
        let count = models.len();
        *self.models.write().unwrap_or_else(|p| p.into_inner()) = models;
        Ok(count)
    }
}

fn is_number(part: &str) -> bool {
    !part.is_empty() && part.chars().all(|c| c.is_ascii_digit())
}

/// What the provider offers, with the models read from pi.
pub fn info(models: Vec<Model>) -> ProviderInfo {
    ProviderInfo {
        id: "pi".into(),
        label: catalog::LABEL.into(),
        description: Some(catalog::DESCRIPTION.into()),
        modes: Vec::new(),
        default_mode_id: None,
        models,
        capabilities: Capabilities {
            streaming: true,
            session_persistence: true,
            dynamic_modes: true,
            mcp_servers: false,
            reasoning_stream: true,
            tool_invocations: true,
            steer: true,
        },
    }
}

impl Provider for PiProvider {
    fn info(&self) -> ProviderInfo {
        info(
            self.models
                .read()
                .unwrap_or_else(|p| p.into_inner())
                .clone(),
        )
    }

    fn start(&self, spec: SessionSpec) -> Result<ProviderSession, ProviderError> {
        let (commands, command_rx) = mpsc::unbounded_channel();
        let (events, event_rx) = mpsc::unbounded_channel();
        let mut env = spec.env.clone();
        let mut extensions = Vec::new();
        let bridge_dir = match &self.bridge_root {
            Some(root) => bridge::BridgeDir::create_in(root),
            None => bridge::BridgeDir::create(),
        }
        .map_err(|error| ProviderError::Start {
            provider: "pi".into(),
            message: format!("could not create pi's control bridge: {error}"),
        })?;
        extensions.push(bridge_dir.extension().display().to_string());
        let control = Arc::new(PiControlClient::new(bridge_dir.discovery().to_path_buf()));
        if !spec.mcp_servers.is_empty() {
            match self.mcp_extension() {
                Ok(Some(path)) => {
                    extensions.push(path.display().to_string());
                    env.push((
                        MCP_SERVERS_ENV.into(),
                        mcp_servers(&spec.mcp_servers).to_string(),
                    ));
                }
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(%error, "could not write pi's MCP extension; no agent tools");
                }
            }
        }
        let launcher = CliLauncher {
            binary: self.binary.clone(),
            cwd: PathBuf::from(&spec.cwd),
            env,
            unset: spec.unset.clone(),
            trace: self.trace_dir.as_ref().map(|dir| {
                let name = format!("pi-{}.jsonl", uuid::Uuid::new_v4().simple());
                dir.join(name)
            }),
        };
        let settings = Settings {
            model: spec.model.clone(),
            thinking: spec.thinking_option_id.clone(),
            append_system_prompt: spec.system_prompt.clone(),
            extensions,
        };
        let event_client = control.clone();
        let event_events = events.clone();
        tokio::spawn(async move {
            let (mut events, handle) = event_client.subscribe_events();
            while let Some(event) = events.recv().await {
                if event_client.is_closed() {
                    break;
                }
                match BridgeEvent::parse(&event) {
                    BridgeEvent::BackgroundWork { items } => {
                        let running = items
                            .iter()
                            .filter(|item| {
                                item["status"]
                                    .as_str()
                                    .is_none_or(|status| status == "running")
                            })
                            .count() as u64;
                        let _ = event_events.send(ProviderEvent::BackgroundWork {
                            running,
                            wakes: false,
                        });
                    }
                    BridgeEvent::SteerReleased { id } => {
                        let _ = event_events.send(ProviderEvent::SteerReleased { id });
                    }
                    BridgeEvent::SubmittedUserEntry { entry } => {
                        let _ = event_events.send(ProviderEvent::SubmittedUserEntry { entry });
                    }
                    BridgeEvent::EntryCapture {
                        reason,
                        tree_entries,
                    } => {
                        // Burrow has no branch-navigation UI, so capture
                        // snapshots are logged rather than kept in memory.
                        tracing::debug!(?reason, entries = tree_entries.len(), "Pi entry capture");
                    }
                    BridgeEvent::Other(value) => {
                        tracing::debug!(?value, "unrecognised Pi control event");
                    }
                }
            }
            handle.abort();
        });
        let session = Session::new(launcher, settings, spec.resume.clone(), events)
            .with_bridge(Bridge::new(bridge_dir, control.clone()));
        tokio::spawn(session.run(command_rx));
        Ok(ProviderSession {
            commands,
            events: event_rx,
            control: Some(control as Arc<dyn burrow_provider::SessionControl>),
        })
    }

    fn history(&self, cwd: &str, session_id: &str) -> Vec<burrow_provider::HistoryItem> {
        history::read(&history::sessions_dir(&[]), cwd, session_id)
    }
}

struct CliLauncher {
    binary: PathBuf,
    cwd: PathBuf,
    env: Vec<(String, String)>,
    unset: Vec<String>,
    trace: Option<PathBuf>,
}

/// The launch flags, as Paseo's `buildPiLaunch` makes them. A resumed
/// session starts on its own model; the session switches it afterwards.
pub fn arguments(resume: Option<&str>, settings: &Settings) -> Vec<String> {
    let mut args = vec!["--mode".to_string(), "rpc".to_string()];
    if resume.is_none()
        && let Some(model) = &settings.model
    {
        args.extend(["--model".into(), model.clone()]);
    }
    if let Some(level) = catalog::thinking_level(settings.thinking.as_deref()) {
        args.extend(["--thinking".into(), level.into()]);
    }
    if let Some(resume) = resume {
        args.extend(["--session".into(), resume.into()]);
    }
    if let Some(prompt) = settings
        .append_system_prompt
        .as_ref()
        .filter(|p| !p.trim().is_empty())
    {
        args.extend(["--append-system-prompt".into(), prompt.clone()]);
    }
    for extension in &settings.extensions {
        args.extend(["--extension".into(), extension.clone()]);
    }
    args
}

/// Servers as pi's `mcp.json` entries (`url` and `headers`; pi speaks
/// Streamable HTTP), as Paseo's `toPiMcpConfig` makes them.
pub fn mcp_servers(servers: &[McpServer]) -> Value {
    let entries = servers.iter().map(|server| {
        let headers: Map<String, Value> = (server.headers.iter())
            .map(|(name, value)| (name.clone(), value.clone().into()))
            .collect();
        let entry = json!({"url": server.url, "headers": headers});
        (server.name.clone(), entry)
    });
    Value::Object(entries.collect())
}

impl Launcher for CliLauncher {
    fn launch(&mut self, resume: Option<&str>, settings: &Settings) -> std::io::Result<Transport> {
        let mut command = tokio::process::Command::new(&self.binary);
        command
            .args(arguments(resume, settings))
            .current_dir(&self.cwd)
            .env_remove("NODE_OPTIONS");
        for key in &self.unset {
            command.env_remove(key);
        }
        for (key, value) in &self.env {
            command.env(key, value);
        }
        let process = process::spawn(command, self.trace.as_deref())?;
        Ok(Transport {
            input: process.input,
            output: process.output,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arguments_follow_paseo() {
        let settings = Settings {
            model: Some("google/gemini-2.5-flash-lite".into()),
            thinking: Some("low".into()),
            append_system_prompt: Some("Be brief.".into()),
            extensions: vec!["/state/pi/burrow-mcp-servers.mjs".into()],
        };
        assert_eq!(
            arguments(None, &settings).join(" "),
            "--mode rpc --model google/gemini-2.5-flash-lite --thinking low \
             --append-system-prompt Be brief. --extension /state/pi/burrow-mcp-servers.mjs"
        );
        let resumed = arguments(Some("abc"), &settings).join(" ");
        assert!(resumed.contains("--session abc"));
        assert!(
            !resumed.contains("--model"),
            "a resumed session starts on its own model"
        );
        let unknown = Settings {
            thinking: Some("ultracode".into()),
            ..Settings::default()
        };
        assert_eq!(arguments(None, &unknown), ["--mode", "rpc"]);
    }

    #[test]
    fn the_provider_entry_matches_paseo() {
        let info = info(Vec::new());
        assert_eq!(info.id, "pi");
        assert_eq!(info.label, "Pi");
        assert!(info.modes.is_empty() && info.default_mode_id.is_none());
        assert!(!info.capabilities.mcp_servers && info.capabilities.steer);
    }

    #[test]
    fn mcp_servers_become_http_entries_with_their_headers() {
        let server = McpServer {
            name: "paseo".into(),
            url: "http://127.0.0.1:4100/mcp".into(),
            headers: vec![("Authorization".into(), "Bearer t".into())],
            stdio: None,
        };
        assert_eq!(
            mcp_servers(&[server]),
            json!({"paseo": {"url": "http://127.0.0.1:4100/mcp",
                             "headers": {"Authorization": "Bearer t"}}})
        );
    }

    #[test]
    fn the_extension_is_written_once_and_sessions_without_servers_skip_it() {
        let dir = std::env::temp_dir().join(format!("burrow-pi-ext-{}", uuid::Uuid::new_v4()));
        let pi = PiProvider {
            binary: "pi".into(),
            version: None,
            trace_dir: None,
            models: Arc::default(),
            extension_dir: None,
            bridge_root: None,
        };
        assert_eq!(pi.mcp_extension().unwrap(), None);
        let pi = pi.with_extension_dir(dir.clone());
        let path = pi.mcp_extension().unwrap().unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), MCP_EXTENSION);
        std::fs::write(&path, "stale").unwrap();
        pi.mcp_extension().unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), MCP_EXTENSION);
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[cfg(all(test, unix))]
mod pi_start_tests {
    use super::*;
    use burrow_provider::{Command, ProviderEvent};
    use std::os::unix::fs::PermissionsExt;
    use std::time::Duration;

    fn node() -> Option<PathBuf> {
        let path = std::env::var_os("PATH").unwrap_or_default();
        std::env::split_paths(&path)
            .map(|dir| dir.join("node"))
            .find(|candidate| candidate.is_file())
    }

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "burrow-pi-{name}-{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn fake_pi(dir: &Path, node: &Path) -> PathBuf {
        let body = include_str!("../tests/fixtures/fake_pi.mjs");
        let body = body.strip_prefix("#!/usr/bin/env node\n").unwrap_or(body);
        let path = dir.join("pi");
        std::fs::write(&path, format!("#!{}\n{body}", node.display())).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    fn provider(binary: PathBuf, bridge_root: PathBuf, extension_dir: PathBuf) -> PiProvider {
        PiProvider {
            binary,
            version: None,
            trace_dir: None,
            models: Arc::default(),
            extension_dir: Some(extension_dir),
            bridge_root: Some(bridge_root),
        }
    }

    fn spec(cwd: &Path, args_log: &Path) -> SessionSpec {
        SessionSpec {
            cwd: cwd.to_string_lossy().into_owned(),
            system_prompt: None,
            env: vec![(
                "BURROW_FAKE_PI_ARGS".into(),
                args_log.to_string_lossy().into_owned(),
            )],
            unset: Vec::new(),
            mcp_servers: vec![McpServer {
                name: "paseo".into(),
                url: "http://127.0.0.1:4100/mcp".into(),
                headers: Vec::new(),
                stdio: None,
            }],
            ..SessionSpec::default()
        }
    }

    #[tokio::test]
    async fn start_passes_bridge_and_mcp_extensions_and_routes_background_work() {
        let Some(node) = node() else {
            eprintln!(
                "SKIP start_passes_bridge_and_mcp_extensions_and_routes_background_work: node not on PATH"
            );
            return;
        };
        let root = scratch("start");
        let bridge_root = root.join("bridges");
        let extension_dir = root.join("extensions");
        let cwd = root.join("cwd");
        for dir in [&bridge_root, &extension_dir, &cwd] {
            std::fs::create_dir_all(dir).unwrap();
        }
        let args_log = root.join("args.jsonl");
        let provider = provider(
            fake_pi(&root, &node),
            bridge_root.clone(),
            extension_dir.clone(),
        );
        let session = provider
            .start(spec(&cwd, &args_log))
            .expect("provider starts");
        let ProviderSession {
            commands,
            mut events,
            control,
        } = session;
        assert!(control.is_some(), "Pi exposes a session control handle");

        let background = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match events.recv().await {
                    Some(ProviderEvent::BackgroundWork { running, wakes }) => {
                        return (running, wakes);
                    }
                    Some(_) => {}
                    None => panic!("session events closed before BackgroundWork"),
                }
            }
        })
        .await
        .expect("BackgroundWork in time");
        assert_eq!(background, (1, false));

        let logged: Value =
            serde_json::from_str(&std::fs::read_to_string(&args_log).expect("fake pi argued"))
                .expect("args log line");
        let args: Vec<&str> = logged["args"]
            .as_array()
            .unwrap()
            .iter()
            .map(|value| value.as_str().unwrap())
            .collect();
        let extensions: Vec<&str> = args
            .iter()
            .enumerate()
            .filter(|(_, arg)| **arg == "--extension")
            .map(|(index, _)| args[index + 1])
            .collect();
        assert_eq!(extensions.len(), 2, "{args:?}");
        let bridge_extension = PathBuf::from(extensions[0]);
        assert!(
            bridge_extension.starts_with(&bridge_root),
            "{bridge_extension:?}"
        );
        assert!(
            bridge_extension
                .parent()
                .unwrap()
                .file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with(bridge::BRIDGE_DIR_PREFIX)
        );
        assert_eq!(
            PathBuf::from(extensions[1]),
            extension_dir.join("burrow-mcp-servers.mjs")
        );
        let mcp: Value = serde_json::from_str(
            logged["mcpServers"]
                .as_str()
                .expect("MCP servers carried in env"),
        )
        .unwrap();
        assert_eq!(mcp["paseo"]["url"], "http://127.0.0.1:4100/mcp");

        let bridge_dir = bridge_extension.parent().unwrap().to_path_buf();
        assert!(bridge_dir.exists());
        commands.send(Command::Shutdown).unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(event) = events.recv().await {
                if matches!(event, ProviderEvent::Exited { .. }) {
                    return;
                }
            }
            panic!("events closed before Exited");
        })
        .await
        .expect("Exited in time");
        assert!(!bridge_dir.exists(), "bridge dir removed on close");
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn start_cleans_up_bridge_when_pi_cannot_launch() {
        let root = scratch("failed");
        let bridge_root = root.join("bridges");
        let extension_dir = root.join("extensions");
        let cwd = root.join("cwd");
        for dir in [&bridge_root, &extension_dir, &cwd] {
            std::fs::create_dir_all(dir).unwrap();
        }
        let provider = provider(root.join("missing-pi"), bridge_root.clone(), extension_dir);
        let args_log = root.join("args.jsonl");
        let mut session = provider.start(spec(&cwd, &args_log)).expect("spawns task");
        let error = tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(event) = session.events.recv().await {
                if let ProviderEvent::Exited { error } = event {
                    return error;
                }
            }
            panic!("events closed before Exited");
        })
        .await
        .expect("Exited in time");
        assert!(error.is_some(), "failed launch reports an error");
        let left: Vec<_> = std::fs::read_dir(&bridge_root)
            .unwrap()
            .flatten()
            .map(|entry| entry.file_name())
            .collect();
        assert!(
            left.is_empty(),
            "bridge dir removed after failed start: {left:?}"
        );
        let _ = std::fs::remove_dir_all(root);
    }
}
