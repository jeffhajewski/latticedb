use std::env;
use std::path::{Path, PathBuf};
use std::process::Command;

fn emit_link_dir(dir: &Path, target_os: &str) {
    let dir_str = dir.to_string_lossy();
    println!("cargo:rustc-link-search=native={dir_str}");
    if target_os == "macos" || target_os == "linux" {
        println!("cargo:rustc-link-arg=-Wl,-rpath,{dir_str}");
    }
}

fn has_lattice_lib(dir: &Path, target_os: &str) -> bool {
    let candidates: &[&str] = match target_os {
        "macos" => &["liblattice.dylib", "liblattice.a"],
        "windows" => &["lattice.lib", "lattice.dll", "liblattice.a"],
        _ => &["liblattice.so", "liblattice.a"],
    };
    candidates.iter().any(|name| dir.join(name).exists())
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=LATTICE_LIB_DIR");
    println!("cargo:rerun-if-env-changed=PKG_CONFIG_PATH");

    let target_os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();

    // 1. Explicit LATTICE_LIB_DIR environment override.
    if let Ok(lib_dir) = env::var("LATTICE_LIB_DIR") {
        let trimmed = lib_dir.trim();
        if !trimmed.is_empty() {
            let path = PathBuf::from(trimmed);
            let resolved = path.canonicalize().unwrap_or(path);
            emit_link_dir(&resolved, &target_os);
            println!("cargo:rustc-link-lib=dylib=lattice");
            return;
        }
    }

    // 2. Repo-local ../../zig-out/lib (and ../../zig-out/bin on Windows).
    if let Ok(manifest_dir) = env::var("CARGO_MANIFEST_DIR") {
        let repo_root = Path::new(&manifest_dir).join("../..");
        let zig_lib = repo_root.join("zig-out/lib");
        if zig_lib.is_dir() && has_lattice_lib(&zig_lib, &target_os) {
            let resolved = zig_lib.canonicalize().unwrap_or(zig_lib);
            emit_link_dir(&resolved, &target_os);
            if target_os == "windows" {
                let zig_bin = repo_root.join("zig-out/bin");
                if zig_bin.is_dir() {
                    let resolved_bin = zig_bin.canonicalize().unwrap_or(zig_bin);
                    emit_link_dir(&resolved_bin, &target_os);
                }
            }
            println!("cargo:rustc-link-lib=dylib=lattice");
            return;
        }
    }

    // 3. System pkg-config fallback (`pkg-config --libs-only-L lattice`).
    if let Ok(output) = Command::new("pkg-config")
        .args(["--libs-only-L", "lattice"])
        .output()
    {
        if output.status.success() {
            let stdout = String::from_utf8_lossy(&output.stdout);
            let mut emitted_any = false;
            for token in stdout.split_whitespace() {
                if let Some(dir) = token.strip_prefix("-L") {
                    if !dir.is_empty() {
                        let path = PathBuf::from(dir);
                        let resolved = path.canonicalize().unwrap_or(path);
                        emit_link_dir(&resolved, &target_os);
                        emitted_any = true;
                    }
                }
            }
            if !emitted_any {
                if let Ok(libdir_out) = Command::new("pkg-config")
                    .args(["--variable=libdir", "lattice"])
                    .output()
                {
                    if libdir_out.status.success() {
                        let dir = String::from_utf8_lossy(&libdir_out.stdout);
                        let trimmed = dir.trim();
                        if !trimmed.is_empty() {
                            let path = PathBuf::from(trimmed);
                            let resolved = path.canonicalize().unwrap_or(path);
                            emit_link_dir(&resolved, &target_os);
                        }
                    }
                }
            }
        }
    }

    println!("cargo:rustc-link-lib=dylib=lattice");
}
