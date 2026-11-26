// Modified by the Spiral authors, 2026: the build remaps the paths it embeds
// in the library (BuildPathRemap), and its features are shared with the Swift
// build.

use std::{env, ffi::OsString, fs::create_dir_all};

use camino::{Utf8Path, Utf8PathBuf};
use clap::{Args, Subcommand, ValueEnum};
use uniffi_bindgen::bindings::{GenerateOptions, TargetLanguage, generate};
use xshell::cmd;

use crate::{
    Result,
    ffi_build::{BuildPathRemap, FFI_FEATURES, target_rustflags_variable},
    sh, workspace,
};

struct PackageValues {
    name: &'static str,
    features: &'static str,
}

#[derive(ValueEnum, Clone)]
enum Package {
    CryptoSDK,
    FullSDK,
}

impl Package {
    fn values(self) -> PackageValues {
        match self {
            Package::CryptoSDK => PackageValues { name: "matrix-sdk-crypto-ffi", features: "" },
            // Spiral: upstream also enables experimental-x509-identity-verification,
            // which no Spiral app uses.
            Package::FullSDK => PackageValues { name: "matrix-sdk-ffi", features: FFI_FEATURES },
        }
    }
}

#[derive(Args)]
pub struct KotlinArgs {
    #[clap(subcommand)]
    cmd: KotlinCommand,
}

#[derive(Subcommand)]
enum KotlinCommand {
    /// Builds the SDK for Android as an AAR.
    BuildAndroidLibrary {
        #[clap(value_enum, long)]
        package: Package,

        /// Build with the release profile
        #[clap(long)]
        release: bool,

        /// Build with a custom profile, takes precedence over `--release`
        #[clap(long)]
        profile: Option<String>,

        /// Build the given target only
        #[clap(long)]
        only_target: Option<String>,

        /// Move the generated files into the given src directory
        #[clap(long)]
        src_dir: Utf8PathBuf,
    },
}

impl KotlinArgs {
    pub fn run(self) -> Result<()> {
        let sh = sh();
        let _p = sh.push_dir(workspace::root_path()?);

        match self.cmd {
            KotlinCommand::BuildAndroidLibrary {
                release,
                profile,
                src_dir,
                only_target,
                package,
            } => {
                let profile = profile.as_deref().unwrap_or(if release { "release" } else { "dev" });
                build_android_library(profile, only_target, &src_dir, package)
            }
        }
    }
}

fn build_android_library(
    profile: &str,
    only_target: Option<String>,
    src_dir: &Utf8Path,
    package: Package,
) -> Result<()> {
    let package_values = package.values();
    let package_name = package_values.name;
    let package_features = package_values.features;

    let jni_libs_dir = src_dir.join("jniLibs");
    let jni_libs_dir_str = jni_libs_dir.as_str();

    let kotlin_generated_dir = src_dir.join("kotlin");
    create_dir_all(kotlin_generated_dir.clone())?;

    let uniffi_lib_path = if let Some(target) = only_target {
        println!("-- Building for {target} [1/1]");
        build_for_android_target(
            target.as_str(),
            profile,
            jni_libs_dir_str,
            package_name,
            package_features,
        )?
    } else {
        println!("-- Building for x86_64-linux-android[1/4]");
        build_for_android_target(
            "x86_64-linux-android",
            profile,
            jni_libs_dir_str,
            package_name,
            package_features,
        )?;
        println!("-- Building for aarch64-linux-android[2/4]");
        build_for_android_target(
            "aarch64-linux-android",
            profile,
            jni_libs_dir_str,
            package_name,
            package_features,
        )?;
        println!("-- Building for armv7-linux-androideabi[3/4]");
        build_for_android_target(
            "armv7-linux-androideabi",
            profile,
            jni_libs_dir_str,
            package_name,
            package_features,
        )?;
        println!("-- Building for i686-linux-android[4/4]");
        build_for_android_target(
            "i686-linux-android",
            profile,
            jni_libs_dir_str,
            package_name,
            package_features,
        )?
    };

    println!("-- Generate uniffi files");
    generate_uniffi_bindings(&uniffi_lib_path, &kotlin_generated_dir)?;

    println!("-- All done and hunky dory. Enjoy!");
    Ok(())
}

fn generate_uniffi_bindings(library_path: &Utf8Path, ffi_generated_dir: &Utf8Path) -> Result<()> {
    println!("-- library_path = {library_path}");
    generate(GenerateOptions {
        languages: vec![TargetLanguage::Kotlin],
        source: library_path.to_path_buf(),
        out_dir: ffi_generated_dir.to_path_buf(),
        ..GenerateOptions::default()
    })?;
    Ok(())
}

fn build_for_android_target(
    target: &str,
    profile: &str,
    dest_dir: &str,
    package_name: &str,
    features: &str,
) -> Result<Utf8PathBuf> {
    let sh = sh();

    // Spiral: a build that would leave the path remapping out stops instead.
    check_no_override(|variable| env::var_os(variable), target)?;

    // Spiral: the C flags are per target. cargo-ndk adds the target's own
    // `--target` to the most specific variable that is set, and in a plain
    // `CFLAGS` that would reach the C code built for the host, too.
    let remap = BuildPathRemap::new()?;
    let rustflags_variable = target_rustflags_variable(target);
    let rustflags = remap.rustflags_after(&rustflags_variable);
    let _rustflags_guard = sh.push_env(rustflags_variable, rustflags);
    let _cflags_guards = ["CFLAGS", "CXXFLAGS"].map(|variable| {
        let variable = format!("{variable}_{target}");
        let flags = remap.cflags_after(&variable);
        sh.push_env(variable, flags)
    });
    let _wrapper_guard =
        remap.manifest_dir_wrapper()?.map(|wrapper| sh.push_env("RUSTC_WRAPPER", wrapper));

    // `cargo build` would also produce the `lib` crate type, which silently
    // disables the profile's LTO. `cargo rustc` restricts the output to the
    // dynamic library, which `--lib` keeps apart from the packages' binaries.
    cmd!(
        sh,
        "cargo ndk --target {target} -o {dest_dir} rustc --lib --profile {profile} --package {package_name} --features {features} --crate-type cdylib"
    )
    .run()?;

    // The builtin dev profile has its files stored under target/debug, all
    // other targets have matching directory names
    let profile_dir_name = if profile == "dev" { "debug" } else { profile };
    let package_camel = package_name.replace('-', "_");
    let lib_name = format!("lib{package_camel}.so");
    Ok(workspace::target_path()?.join(target).join(profile_dir_name).join(lib_name))
}

/// Spiral: an error when the environment holds a variable that takes the place
/// of one this build sets; `var` reads an environment variable.
fn check_no_override(var: impl Fn(&str) -> Option<OsString>, target: &str) -> Result<()> {
    // Cargo takes the first of these that is set, even to nothing, and leaves
    // the target's own flags out.
    for variable in ["CARGO_ENCODED_RUSTFLAGS", "RUSTFLAGS"] {
        if var(variable).is_some() {
            let instead = target_rustflags_variable(target);
            return Err(format!(
                "{variable} is set, so cargo would ignore the flags that remap the paths: \
                 unset it and put your flags in {instead}"
            )
            .into());
        }
    }
    if var("RUSTC_WRAPPER").is_some_and(|wrapper| !wrapper.is_empty()) {
        return Err("RUSTC_WRAPPER is set, but this build needs its own to remap the paths: \
                    unset it"
            .into());
    }
    Ok(())
}

// The xtask binary has `test = false`: `cargo test -p xtask --bin xtask` runs
// these.
#[cfg(test)]
mod tests {
    use super::*;

    fn check(name: &str, value: &str) -> Result<(), String> {
        check_no_override(
            |variable| (variable == name).then(|| value.into()),
            "aarch64-linux-android",
        )
        .map_err(|error| error.to_string())
    }

    #[test]
    fn test_flags_that_replace_the_targets_are_refused() {
        for variable in ["RUSTFLAGS", "CARGO_ENCODED_RUSTFLAGS"] {
            for value in ["-Cdebuginfo=1", ""] {
                let error = check(variable, value).expect_err("it is refused");
                assert!(error.starts_with(variable), "{error}");
                assert!(error.ends_with("CARGO_TARGET_AARCH64_LINUX_ANDROID_RUSTFLAGS"), "{error}");
            }
        }
    }

    #[test]
    fn test_a_rustc_wrapper_is_refused() {
        check("RUSTC_WRAPPER", "sccache").expect_err("it is refused");
        check("RUSTC_WRAPPER", "").expect("an empty one is none");
    }

    #[test]
    fn test_the_targets_own_flags_are_accepted() {
        check("CARGO_TARGET_AARCH64_LINUX_ANDROID_RUSTFLAGS", "-Cdebuginfo=1")
            .expect("they are kept");
    }
}
