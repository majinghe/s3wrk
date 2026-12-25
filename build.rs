fn main() {
    println!("cargo:rerun-if-env-changed=NIXL_PREFIX");
    println!("cargo:rerun-if-env-changed=NIXL_NO_STUBS_FALLBACK");
    println!("cargo:rerun-if-env-changed=NIXL_PLUGIN_DIR");
    println!("cargo:rerun-if-env-changed=CUOBJCLIENT_ROOT");
    println!("cargo:rerun-if-env-changed=CUDA_HOME");
    println!("cargo:rerun-if-env-changed=CUOBJECT_NO_STUBS_FALLBACK");
    println!("cargo:rerun-if-changed=native/cuobject.h");
    println!("cargo:rerun-if-changed=native/cuobject.cc");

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

    let cuobject_no_stubs = std::env::var("CUOBJECT_NO_STUBS_FALLBACK")
        .map(|value| value == "1")
        .unwrap_or(false);
    let cuobject_feature = std::env::var_os("CARGO_FEATURE_CUOBJECT").is_some();
    if cuobject_no_stubs && !cuobject_feature {
        panic!(
            "CUOBJECT_NO_STUBS_FALLBACK=1 requires the cuobject feature so missing \
             NVIDIA cuObject client headers fail the build instead of producing a stub. \
             Use scripts/build-cuobject.sh or: cargo build --release --features cuobject"
        );
    }
    if cuobject_feature {
        build_cuobject();
        // The C++ adapter uses exceptions and std::string. rustc does not
        // link libstdc++ unless the build script asks for it. Search-path
        // only is enough for NIXL because nixl-sys already links stdc++.
        link_libstdcxx();
        println!("cargo:rustc-link-lib=stdc++");
    }
}

fn build_cuobject() {
    let cuda = std::env::var("CUDA_HOME").unwrap_or_else(|_| "/usr/local/cuda".to_string());
    let sdk = std::env::var("CUOBJCLIENT_ROOT").unwrap_or_else(|_| cuda.clone());
    let mut missing = Vec::new();
    require_file(
        &mut missing,
        "cuobjclient.h",
        &[
            format!("{sdk}/include/cuobjclient.h"),
            format!("{cuda}/include/cuobjclient.h"),
            "/usr/include/cuobjclient.h".into(),
            "/usr/local/include/cuobjclient.h".into(),
        ],
    );
    require_file(
        &mut missing,
        "CUDA header",
        &[
            format!("{cuda}/include/cuda.h"),
            format!("{cuda}/include/cuda_runtime.h"),
            "/usr/include/cuda.h".into(),
            "/usr/local/cuda/include/cuda.h".into(),
        ],
    );
    require_file(
        &mut missing,
        "libibverbs header",
        &[
            "/usr/include/infiniband/verbs.h".into(),
            "/usr/local/include/infiniband/verbs.h".into(),
        ],
    );
    require_lib(&mut missing, "libcuobjclient", &sdk, &cuda);
    require_lib(&mut missing, "libcufile", &sdk, &cuda);
    if !missing.is_empty() {
        panic!(
            "cuObject feature requires the NVIDIA cuObject client SDK \
             (libcuobjclient, not libcuobjserver), cuFile, libibverbs headers, \
             and CUDA headers. CUDA headers do not mean a GPU is required. \
             Missing: {}. Set CUOBJCLIENT_ROOT and CUDA_HOME.",
            missing.join(", ")
        );
    }

    let out_dir = std::env::var("OUT_DIR").expect("OUT_DIR");
    let obj = format!("{out_dir}/cuobject.o");
    let cxx = std::env::var("CXX").unwrap_or_else(|_| "g++".to_string());
    let status = std::process::Command::new(&cxx)
        .args([
            "-std=c++17",
            "-fPIC",
            "-O2",
            "-c",
            "native/cuobject.cc",
            "-I",
            "native",
            "-I",
            &format!("{sdk}/include"),
            "-I",
            &format!("{cuda}/include"),
            "-o",
            &obj,
        ])
        .status()
        .unwrap_or_else(|err| panic!("failed to run {cxx} for cuObject: {err}"));
    if !status.success() {
        panic!(
            "compiling native/cuobject.cc failed. Install the NVIDIA cuObject \
             client SDK headers and a C++17 compiler."
        );
    }
    let lib = format!("{out_dir}/libs3wrk_cuobject.a");
    let ar = std::process::Command::new("ar")
        .args(["rcs", &lib, &obj])
        .status()
        .unwrap_or_else(|err| panic!("failed to archive cuObject objects: {err}"));
    if !ar.success() {
        panic!("archiving libs3wrk_cuobject.a failed");
    }
    println!("cargo:rustc-link-search=native={out_dir}");
    println!("cargo:rustc-link-lib=static=s3wrk_cuobject");
    for prefix in [&sdk, &cuda, &"/usr".to_string(), &"/usr/local".to_string()] {
        for dir in ["lib", "lib64", "lib/x86_64-linux-gnu"] {
            println!("cargo:rustc-link-search=native={prefix}/{dir}");
        }
    }
    println!("cargo:rustc-link-lib=cuobjclient");
    println!("cargo:rustc-link-lib=cufile");
}

fn require_file(missing: &mut Vec<String>, label: &str, candidates: &[String]) {
    if candidates
        .iter()
        .any(|path| std::path::Path::new(path).is_file())
    {
        return;
    }
    missing.push(label.to_string());
}

fn require_lib(missing: &mut Vec<String>, name: &str, sdk: &str, cuda: &str) {
    let stem = name.trim_start_matches("lib");
    let prefixes = [sdk, cuda, "/usr", "/usr/local"];
    let dirs = ["lib", "lib64", "lib/x86_64-linux-gnu"];
    for prefix in prefixes {
        for dir in dirs {
            for suffix in ["so", "so.1", "so.2", "a"] {
                let path = format!("{prefix}/{dir}/lib{stem}.{suffix}");
                if std::path::Path::new(&path).exists() {
                    return;
                }
            }
        }
    }
    missing.push(name.to_string());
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
