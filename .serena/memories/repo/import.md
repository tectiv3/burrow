# Repo import

- Burrow is a fork extracted from Crusteo 0.3.3; origin is `git@github.com:tectiv3/burrow.git`.
- The fork had never been built or tested at import (per README/AGENTS).
- Rust workspace: edition 2024, resolver 3, members `crates/*`; binaries are `burrow` (`crates/burrow-daemon`) and test-only `fake-ssh` (`crates/paseo-client`, `test = false`).
- Paseo compatibility target is 0.19.1, documented in `docs/burrow/compatibility.md`.
- `BURROW_*` namespace is used for build/environment identity; wire-visible `crusteo.*` label keys and `crusteo_t*` tier prefixes stay unchanged for client/persisted-state compatibility.
