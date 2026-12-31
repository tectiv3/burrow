//! Burrow: a daemon that speaks the Paseo WebSocket protocol (v1).
//!
//! Phase 0 serves the handshake, owned subscriptions, the socket lease and
//! the directory and timeline reads a client makes on connect, from an
//! in-memory store. See `docs/burrow/design.md` for the architecture and roadmap.

#![forbid(unsafe_code)]

pub mod access_cli;
pub mod access_requests;
pub mod access_store;
pub mod agent_requests;
pub mod agents;
pub mod archive_lists;
pub mod attachments;
pub mod auth;
pub mod checkout_diff;
pub mod client;
pub mod clock;
pub mod coalesce;
pub mod commands;
pub mod commits;
pub mod connection;
pub mod connections;
pub mod daemon;
pub mod daemon_config;
pub mod daemon_requests;
pub mod device_auth;
pub mod discovery;
pub mod file_explorer;
pub mod file_upload;
pub mod find;
pub mod git;
pub mod handlers;
pub mod handoff;
pub mod home;
pub mod home_lock;
pub mod ids;
pub mod import_sessions;
pub mod labels;
pub mod mcp;
pub mod paseo_import;
pub mod paseo_lock;
pub mod persist;
pub mod project_key;
pub mod projection;
pub mod prompt_attachments;
pub mod push;
mod reply_images;
pub mod router;
pub mod sandbox;
pub mod schedules;
pub mod seed;
pub mod server;
pub mod setup;
pub mod status;
pub mod store;
pub mod subagents;
pub mod subscriptions;
pub mod suggest;
pub mod suggestions;
pub mod synced;
pub mod terminals;
pub mod text_match;
pub mod timeline;
pub mod usage;
pub mod working_checkout;
pub mod workspace_requests;
pub mod worktree_stat;
pub mod worktrees;

pub use daemon::{Config, DEFAULT_LISTEN, Daemon};
pub use server::{Running, start};
