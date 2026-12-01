fn main() {
    println!("cargo:rerun-if-env-changed=NIXL_PREFIX");
    println!("cargo:rerun-if-env-changed=NIXL_NO_STUBS_FALLBACK");
    println!("cargo:rerun-if-env-changed=NIXL_PLUGIN_DIR");

    let prefix =
        std::env::var("NIXL_PREFIX").unwrap_or_else(|_| "/opt/nvidia/nvda_nixl".to_string());
    println!("cargo:rustc-env=S3WRK_NIXL_PREFIX={prefix}");

    // Production builds set NIXL_NO_STUBS_FALLBACK=1 (scripts/build.sh does).
    // A stub binary must not be what that environment produces: nixl-sys
    // refuses to fall back when the feature is on, and we refuse to compile
    // the stub-only feature set under the same variable.
    let no_stubs = std::env::var("NIXL_NO_STUBS_FALLBACK")
        .map(|value| value == "1")
        .unwrap_or(false);
    let nixl_feature = std::env::var_os("CARGO_FEATURE_NIXL").is_some();
    if no_stubs && !nixl_feature {
        panic!(
            "NIXL_NO_STUBS_FALLBACK=1 requires the nixl feature so missing \
             NIXL headers fail the build instead of producing a stub. \
             Use scripts/build.sh or: cargo build --release --features nixl"
        );
    }
    if nixl_feature {
        // nixl-sys links libstdc++. rust-lld does not search GCC's private
        // directory, where the unversioned libstdc++.so symlink lives.
        link_libstdcxx();
    }
}

fn link_libstdcxx() {
    let cxx = std::env::var("CXX").unwrap_or_else(|_| "g++".to_string());
    let Ok(output) = std::process::Command::new(&cxx)
        .arg("-print-file-name=libstdc++.so")
        .output()
    else {
        return;
    };
    if !output.status.success() {
        return;
    }
    let path = String::from_utf8_lossy(&output.stdout);
    let path = path.trim();
    let Some(dir) = std::path::Path::new(path).parent() else {
        return;
    };
    if dir.as_os_str().is_empty() {
        return;
    }
    println!("cargo:rustc-link-search=native={}", dir.display());
}
