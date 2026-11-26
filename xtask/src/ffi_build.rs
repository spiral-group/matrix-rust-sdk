// Copyright 2026 the Spiral authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! What the Swift and the Kotlin builds of the FFI library share.

use std::{env, fs::create_dir_all, os::unix::fs::PermissionsExt};

use camino::{Utf8Path, Utf8PathBuf};

use crate::{Result, workspace};

/// The features enabled for matrix-sdk-ffi, the same on every platform.
///
/// `sentry` stays on: both Element X apps build a `SentryConfig` and call
/// `enableSentryLogging`. Spiral's apps pass no DSN, so it never starts.
pub(crate) const FFI_FEATURES: &str = "sentry";

/// Crates whose library code reads `env!("CARGO_MANIFEST_DIR")`, which no
/// remapping flag reaches: matrix-sdk-test's key fixtures call insta's
/// snapshot macros outside tests.
const MANIFEST_DIR_CRATES: &[&str] = &["matrix-sdk-test"];

/// The prefixes rewritten in the paths a build embeds in the library (panic
/// locations, `file!()`, C `__FILE__` and debug info), so that it names neither
/// the builder's home directory nor where the checkout sits.
pub(crate) struct BuildPathRemap {
    mappings: Vec<Mapping>,
    root: Utf8PathBuf,
    target: Utf8PathBuf,
}

/// A path prefix and what it is replaced with.
type Mapping = (String, &'static str);

impl BuildPathRemap {
    pub(crate) fn new() -> Result<Self> {
        let root = workspace::root_path()?;
        let target = workspace::target_path()?;
        let mappings = path_mappings(|variable| env::var(variable).ok(), &root, &target);

        // Cargo splits the flags variables on whitespace, so a path that
        // contains a space can't be remapped here.
        let (mappings, skipped): (Vec<_>, Vec<_>) =
            mappings.into_iter().partition(|(from, _)| !from.contains(char::is_whitespace));
        for (from, _) in skipped {
            println!("-- Not remapping {from}: the path contains whitespace");
        }

        Ok(Self { mappings, root, target })
    }

    /// The rustc flags that apply the mappings.
    pub(crate) fn rustflags(&self) -> Vec<String> {
        self.mappings.iter().map(|(from, to)| format!("--remap-path-prefix={from}={to}")).collect()
    }

    /// The value for a variable that holds rustc flags: what it already holds,
    /// then the flags that apply the mappings.
    pub(crate) fn rustflags_after(&self, variable: &str) -> String {
        after_held(variable, self.rustflags())
    }

    /// The value for a variable that holds C or C++ flags: what it already
    /// holds, then the flags that apply the mappings.
    pub(crate) fn cflags_after(&self, variable: &str) -> String {
        let flags = self.mappings.iter().map(|(from, to)| format!("-ffile-prefix-map={from}={to}"));
        after_held(variable, flags)
    }

    /// A `RUSTC_WRAPPER` that gives the crates in [`MANIFEST_DIR_CRATES`] a
    /// `CARGO_MANIFEST_DIR` relative to the workspace root, or `None` when a
    /// wrapper is already set (such as sccache), which this leaves alone.
    /// It must stay a real path: proc macros (ruma's derives) read the
    /// crate's Cargo.toml through it, and rustc runs in the workspace root.
    pub(crate) fn manifest_dir_wrapper(&self) -> Result<Option<Utf8PathBuf>> {
        if env::var_os("RUSTC_WRAPPER").is_some_and(|wrapper| !wrapper.is_empty()) {
            println!("-- RUSTC_WRAPPER is set: CARGO_MANIFEST_DIR is not remapped");
            return Ok(None);
        }
        create_dir_all(&self.target)?;
        let wrapper = self.target.join("spiral-rustc-wrapper.sh");
        std::fs::write(&wrapper, manifest_dir_wrapper_script(&self.root))?;
        std::fs::set_permissions(&wrapper, PermissionsExt::from_mode(0o755))?;
        Ok(Some(wrapper))
    }
}

/// What `variable` holds in the environment, then `flags`.
fn after_held(variable: &str, flags: impl IntoIterator<Item = String>) -> String {
    env::var(variable).ok().into_iter().chain(flags).collect::<Vec<_>>().join(" ")
}

/// The variable that adds rustc flags for one target. Unlike `RUSTFLAGS`, it
/// adds to the target's flags in `.cargo/config.toml` instead of replacing
/// them.
pub(crate) fn target_rustflags_variable(triple: &str) -> String {
    format!("CARGO_TARGET_{}_RUSTFLAGS", triple.to_uppercase().replace('-', "_"))
}

/// The mappings for a build in `root` whose output goes to `target`; `var`
/// reads an environment variable. One set to nothing counts as unset: its
/// prefix would match every path.
///
/// rustc applies the last prefix that matches, so the broadest comes first;
/// clang matches the longest prefix whatever the order.
fn path_mappings(
    var: impl Fn(&str) -> Option<String>,
    root: &Utf8Path,
    target: &Utf8Path,
) -> Vec<Mapping> {
    let var = |variable: &str| var(variable).filter(|value| !value.is_empty());
    let home = var("HOME");
    let in_home = |name: &str| home.as_ref().map(|home| format!("{home}/{name}"));
    let cargo_home = var("CARGO_HOME").or_else(|| in_home(".cargo"));
    let rustup_home = var("RUSTUP_HOME").or_else(|| in_home(".rustup"));

    let mut mappings = Vec::new();
    mappings.extend(home.map(|from| (from, "/home")));
    mappings.extend(cargo_home.map(|from| (from, "/cargo")));
    mappings.extend(rustup_home.map(|from| (from, "/rustup")));
    mappings.push((root.to_string(), "/matrix-rust-sdk"));
    if !target.starts_with(root) {
        mappings.push((target.to_string(), "/target"));
    }
    mappings
}

fn manifest_dir_wrapper_script(root: &Utf8Path) -> String {
    let crates = MANIFEST_DIR_CRATES.join("|");
    format!(
        "#!/bin/sh\n\
         # Written by `cargo xtask`: see BuildPathRemap.\n\
         case \"$CARGO_PKG_NAME\" in {crates})\n\
         \x20 case \"$CARGO_MANIFEST_DIR\" in '{root}'/*)\n\
         \x20   CARGO_MANIFEST_DIR=\"${{CARGO_MANIFEST_DIR#'{root}'/}}\"\n\
         \x20   export CARGO_MANIFEST_DIR;;\n\
         \x20 esac;;\n\
         esac\n\
         exec \"$@\"\n"
    )
}

// The xtask binary has `test = false`: `cargo test -p xtask --bin xtask` runs
// these.
#[cfg(test)]
mod tests {
    use std::process::Command;

    use super::*;

    const ROOT: &str = "/Users/me/src/sdk";

    fn mappings(vars: &[(&str, &str)], target: &str) -> Vec<Mapping> {
        path_mappings(
            |name| vars.iter().find(|(var, _)| *var == name).map(|(_, value)| (*value).to_owned()),
            ROOT.into(),
            target.into(),
        )
    }

    fn remap(mappings: &[(&str, &'static str)]) -> BuildPathRemap {
        BuildPathRemap {
            mappings: mappings.iter().map(|(from, to)| ((*from).to_owned(), *to)).collect(),
            root: ROOT.into(),
            target: "/Users/me/src/sdk/target".into(),
        }
    }

    /// What rustc makes of `path`: the last matching prefix wins.
    fn remapped(mappings: &[Mapping], path: &str) -> String {
        mappings
            .iter()
            .rev()
            .find_map(|(from, to)| Some(format!("{to}{}", path.strip_prefix(from)?)))
            .unwrap_or_else(|| path.to_owned())
    }

    #[test]
    fn test_the_narrowest_prefix_wins() {
        let mappings = mappings(&[("HOME", "/Users/me")], "/Users/me/src/sdk/target");

        for (path, expected) in [
            ("/Users/me/src/sdk/crates/a.rs", "/matrix-rust-sdk/crates/a.rs"),
            ("/Users/me/src/sdk/target/out.rs", "/matrix-rust-sdk/target/out.rs"),
            ("/Users/me/.cargo/registry/a.rs", "/cargo/registry/a.rs"),
            ("/Users/me/.rustup/toolchains/a.rs", "/rustup/toolchains/a.rs"),
            ("/Users/me/Library/Android/sdk/ndk/a.h", "/home/Library/Android/sdk/ndk/a.h"),
        ] {
            assert_eq!(remapped(&mappings, path), expected);
        }
    }

    #[test]
    fn test_cargo_and_rustup_outside_home_are_remapped() {
        let mappings = mappings(
            &[("HOME", "/Users/me"), ("CARGO_HOME", "/opt/cargo"), ("RUSTUP_HOME", "/opt/rustup")],
            "/Users/me/src/sdk/target",
        );

        assert_eq!(remapped(&mappings, "/opt/cargo/a.rs"), "/cargo/a.rs");
        assert_eq!(remapped(&mappings, "/opt/rustup/a.rs"), "/rustup/a.rs");
    }

    #[test]
    fn test_a_target_directory_outside_the_checkout_is_remapped() {
        let mappings = mappings(&[("HOME", "/Users/me")], "/Volumes/build/sdk");

        assert_eq!(remapped(&mappings, "/Volumes/build/sdk/out.rs"), "/target/out.rs");
    }

    #[test]
    fn test_without_a_home_the_checkout_is_still_remapped() {
        let mappings = mappings(&[], "/Users/me/src/sdk/target");

        assert_eq!(mappings, [(ROOT.to_owned(), "/matrix-rust-sdk")]);
    }

    #[test]
    fn test_a_variable_set_to_nothing_counts_as_unset() {
        assert_eq!(
            mappings(
                &[("HOME", "/Users/me"), ("CARGO_HOME", ""), ("RUSTUP_HOME", "")],
                "/Users/me/src/sdk/target"
            ),
            mappings(&[("HOME", "/Users/me")], "/Users/me/src/sdk/target")
        );
        assert_eq!(
            mappings(&[("HOME", "")], "/Users/me/src/sdk/target"),
            mappings(&[], "/Users/me/src/sdk/target")
        );
    }

    #[test]
    fn test_flags_keep_the_order_of_the_mappings() {
        let remap = remap(&[("/Users/me", "/home"), (ROOT, "/matrix-rust-sdk")]);

        assert_eq!(
            remap.rustflags(),
            [
                "--remap-path-prefix=/Users/me=/home",
                "--remap-path-prefix=/Users/me/src/sdk=/matrix-rust-sdk"
            ]
        );
        assert_eq!(
            remap.cflags_after("SPIRAL_TEST_UNSET_CFLAGS"),
            "-ffile-prefix-map=/Users/me=/home -ffile-prefix-map=/Users/me/src/sdk=/matrix-rust-sdk"
        );
    }

    #[test]
    fn test_flags_come_after_what_the_variable_holds() {
        // PATH is the one variable a test process is sure to have.
        let held = env::var("PATH").expect("PATH is set");
        let remap = remap(&[(ROOT, "/matrix-rust-sdk")]);

        assert_eq!(
            remap.rustflags_after("PATH"),
            format!("{held} --remap-path-prefix={ROOT}=/matrix-rust-sdk")
        );
        assert_eq!(
            remap.cflags_after("PATH"),
            format!("{held} -ffile-prefix-map={ROOT}=/matrix-rust-sdk")
        );
    }

    #[test]
    fn test_target_rustflags_variable() {
        assert_eq!(
            target_rustflags_variable("aarch64-linux-android"),
            "CARGO_TARGET_AARCH64_LINUX_ANDROID_RUSTFLAGS"
        );
    }

    /// The `CARGO_MANIFEST_DIR` a compiler started through the wrapper sees.
    fn manifest_dir_through_wrapper(package: &str, manifest_dir: &str) -> String {
        let output = Command::new("sh")
            .arg("-c")
            .arg(manifest_dir_wrapper_script(ROOT.into()))
            .args(["wrapper", "sh", "-c", "printf %s \"$CARGO_MANIFEST_DIR\""])
            .env("CARGO_PKG_NAME", package)
            .env("CARGO_MANIFEST_DIR", manifest_dir)
            .output()
            .expect("the wrapper runs");
        String::from_utf8(output.stdout).expect("the output is UTF-8")
    }

    #[test]
    fn test_the_wrapper_makes_the_fixtures_manifest_dir_relative() {
        assert_eq!(
            manifest_dir_through_wrapper(
                "matrix-sdk-test",
                "/Users/me/src/sdk/testing/matrix-sdk-test"
            ),
            "testing/matrix-sdk-test"
        );
    }

    #[test]
    fn test_the_wrapper_leaves_other_crates_alone() {
        for package in ["matrix-sdk", "matrix-sdk-test-macros", "my-matrix-sdk-test"] {
            let manifest_dir = format!("{ROOT}/crates/{package}");
            assert_eq!(manifest_dir_through_wrapper(package, &manifest_dir), manifest_dir);
        }
    }

    #[test]
    fn test_the_wrapper_leaves_paths_outside_the_checkout_alone() {
        for manifest_dir in
            ["/Users/me/.cargo/git/sdk/testing/matrix-sdk-test", "/Users/me/src/sdk-2/testing"]
        {
            assert_eq!(manifest_dir_through_wrapper("matrix-sdk-test", manifest_dir), manifest_dir);
        }
    }
}
