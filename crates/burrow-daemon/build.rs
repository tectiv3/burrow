use std::path::{Path, PathBuf};
use std::process::Command;

fn main() {
    // The commit and the version shown with it, for --version and the startup line.
    let commit = commit();
    println!("cargo:rustc-env=BURROW_VERSION={}", version(&commit));
    println!("cargo:rustc-env=BURROW_COMMIT={commit}");
    build_ps_helper();
}

/// The macOS stand-in for setuid `/bin/ps`, compiled beside the daemon. The
/// launcher symlinks it into `$PASEO_HOME/bin/ps` and points
/// `PASEO_PS_HELPER` at it; the daemon's process queries run it directly.
fn build_ps_helper() {
    if !matches!(
        std::env::var("CARGO_CFG_TARGET_OS").as_deref(),
        Ok("macos") | Ok("darwin")
    ) {
        return;
    }
    let out_dir = std::env::var("OUT_DIR").expect("OUT_DIR");
    let manifest = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let source = manifest.join("native/macos-ps.c");
    println!("cargo:rerun-if-changed={}", source.display());
    let target_arch =
        std::env::var("CARGO_CFG_TARGET_ARCH").expect("CARGO_CFG_TARGET_ARCH is set by Cargo");
    let clang_arch = match target_arch.as_str() {
        "aarch64" => "arm64",
        "x86_64" => "x86_64",
        other => panic!("unsupported macOS target architecture for paseo-ps: {other}"),
    };
    // OUT_DIR sits under target/<profile>/build (whose layout varies by
    // Cargo version); the parent of that build directory is the profile
    // directory the daemon binary is linked into.
    let profile_dir = Path::new(&out_dir)
        .ancestors()
        .find(|path| path.file_name() == Some(std::ffi::OsStr::new("build")))
        .and_then(Path::parent)
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from(&out_dir));
    let output = profile_dir.join("paseo-ps");

    let mut compilers: Vec<std::ffi::OsString> = Vec::new();
    if let Ok(target) = std::env::var("TARGET") {
        let key = format!("CC_{}", target.replace('-', "_"));
        if let Some(cc) = std::env::var_os(&key).filter(|c| !c.is_empty()) {
            compilers.push(cc);
        }
    }
    if let Some(cc) = std::env::var_os("CC").filter(|c| !c.is_empty()) {
        compilers.push(cc);
    }
    compilers.push("/usr/bin/clang".into());
    compilers.push("clang".into());
    let mut failures = Vec::new();
    for compiler in compilers {
        match Command::new(&compiler)
            .args(["-O2", "-Wall", "-Wextra", "-arch", clang_arch, "-o"])
            .arg(&output)
            .arg(&source)
            .output()
        {
            Ok(result) if result.status.success() => {
                println!("cargo:rustc-env=BURROW_PS_HELPER={}", output.display());
                return;
            }
            Ok(result) => failures.push(format!(
                "{}: {}",
                compiler.to_string_lossy(),
                String::from_utf8_lossy(&result.stderr).trim()
            )),
            Err(error) => failures.push(format!("{}: {error}", compiler.to_string_lossy())),
        }
    }
    panic!(
        "could not compile native/macos-ps.c: {}",
        failures.join("; ")
    );
}

/// What --version and About show: `0.2.0 (<commit>)` for a release, and
/// `0.2.0-internal-<commit>` for a build of `next` between releases, whose
/// version ends in `-internal`.
fn version(commit: &str) -> String {
    let version = std::env::var("CARGO_PKG_VERSION").unwrap_or_default();
    if version.ends_with("-internal") {
        format!("{version}-{commit}")
    } else {
        format!("{version} ({commit})")
    }
}

/// `BURROW_COMMIT` when it is set (a build from a source tarball or flake can
/// pass it), else git's full HEAD plus `-dirty` when the worktree has changes,
/// else HEAD read from git's files, else "unknown".
fn commit() -> String {
    println!("cargo:rerun-if-env-changed=BURROW_COMMIT");
    if let Ok(commit) = std::env::var("BURROW_COMMIT")
        && !commit.trim().is_empty()
    {
        return commit.trim().to_string();
    }
    let git = |args: &[&str]| {
        Command::new("git")
            .args(args)
            .output()
            .ok()
            .filter(|out| out.status.success())
            .map(|out| String::from_utf8_lossy(&out.stdout).trim().to_string())
    };
    // A commit or a checkout moves HEAD and appends to its log. A worktree
    // has a git dir of its own, so ask git where it is.
    if let Some(dir) = git(&["rev-parse", "--absolute-git-dir"]) {
        println!("cargo:rerun-if-changed={dir}/HEAD");
        println!("cargo:rerun-if-changed={dir}/logs/HEAD");
    }
    watch_worktree(&git);
    let head = git(&["rev-parse", "HEAD"])
        .or_else(head_from_files)
        .unwrap_or_else(|| "unknown".to_string());
    if head == "unknown" {
        return head;
    }
    let dirty = git(&["status", "--porcelain"]).is_some_and(|status| !status.is_empty());
    if dirty { format!("{head}-dirty") } else { head }
}

/// Emits rerun paths for every top-level entry git knows, so an edit, add or
/// delete in the checkout rebuilds this script and refreshes the `-dirty`
/// marker. The ignored `target` directory is left out.
fn watch_worktree(git: &impl Fn(&[&str]) -> Option<String>) {
    let Some(toplevel) = git(&["rev-parse", "--show-toplevel"]) else {
        return;
    };
    let Some(files) = git(&[
        "ls-files",
        "--full-name",
        "-co",
        "--exclude-standard",
        "--",
        ":/",
    ]) else {
        return;
    };
    let mut tops = std::collections::BTreeSet::new();
    for path in files.lines() {
        if let Some(top) = path.split('/').next().filter(|top| !top.is_empty()) {
            tops.insert(top.to_string());
        }
    }
    let toplevel = Path::new(&toplevel);
    for top in tops {
        println!("cargo:rerun-if-changed={}", toplevel.join(top).display());
    }
}

/// HEAD's full commit read from git's files, for a git that cannot follow
/// the checkout: a worktree made from WSL names its git dir `/mnt/d/...`,
/// which Windows' git cannot open.
fn head_from_files() -> Option<String> {
    use std::path::{Path, PathBuf};
    let read = |path: &Path| std::fs::read_to_string(path).ok();
    // `/mnt/d/src/...` from WSL is `D:/src/...` here.
    let native = |path: &str| -> PathBuf {
        let mut parts = path.splitn(4, '/');
        match (parts.next(), parts.next(), parts.next(), parts.next()) {
            (Some(""), Some("mnt"), Some(drive), Some(rest))
                if cfg!(windows) && drive.len() == 1 =>
            {
                PathBuf::from(format!("{}:/{rest}", drive.to_ascii_uppercase()))
            }
            _ => PathBuf::from(path),
        }
    };
    let manifest = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").ok()?);
    let dot_git = manifest
        .ancestors()
        .map(|dir| dir.join(".git"))
        .find(|p| p.exists())?;
    let git_dir = if dot_git.is_dir() {
        dot_git
    } else {
        native(read(&dot_git)?.trim().strip_prefix("gitdir:")?.trim())
    };
    let head_file = git_dir.join("HEAD");
    println!("cargo:rerun-if-changed={}", head_file.display());
    let head = read(&head_file)?;
    let full = match head.trim().strip_prefix("ref:") {
        None => head.trim().to_string(),
        Some(name) => {
            // A worktree keeps its branches in the main git dir.
            let common = match read(&git_dir.join("commondir")) {
                Some(dir) => git_dir.join(dir.trim()),
                None => git_dir.clone(),
            };
            let branch = common.join(name.trim());
            println!("cargo:rerun-if-changed={}", branch.display());
            match read(&branch) {
                Some(commit) => commit.trim().to_string(),
                None => read(&common.join("packed-refs"))?
                    .lines()
                    .find_map(|line| line.strip_suffix(name.trim()))?
                    .trim()
                    .to_string(),
            }
        }
    };
    (full.len() >= 7 && full.bytes().all(|b| b.is_ascii_hexdigit())).then_some(full)
}
