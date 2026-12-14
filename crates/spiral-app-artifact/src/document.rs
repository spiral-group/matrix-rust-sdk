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

//! The document a post's artifact runs in, and the policies of it and of
//! the shell that frames it.
//!
//! The document is written here, never read from the artifact, so a post
//! can't choose its own policy, add a script or an import map: the only
//! script it loads is the runtime's bootstrap, and the module travels inside
//! it as JSON, so `connect-src 'none'` holds with no exception. The host's
//! own guard scripts are not in it: each app adds them on top, as scripts
//! run at the document's start.
//!
//! Pure functions of the source and the origins, so a host process that
//! loads no SDK can be handed the finished bytes and strings.

use spiral_json::{Json, Style};

/// An artifact's document and the policy it is served with.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Document {
    /// The HTML, UTF-8.
    pub html: String,
    /// Its `Content-Security-Policy`, for the document and every runtime
    /// file served on the artifact's origin.
    pub csp: String,
}

const HEAD: &str = r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1,user-scalable=no,viewport-fit=cover">
<meta name="color-scheme" content="light dark">
<title>Spiral app</title>
<link rel="modulepreload" href="/runtime/v1/bootstrap.js">
<link rel="modulepreload" href="/runtime/v1/react.js">
<link rel="modulepreload" href="/runtime/v1/sdk.js">
<link rel="modulepreload" href="/runtime/v1/ui.js">
<link rel="stylesheet" href="/runtime/v1/ui.css">
<style>
  html,body{margin:0;padding:0;height:100%;background:transparent;overflow:hidden;
    font:14px/1.4 -apple-system,system-ui,sans-serif;-webkit-text-size-adjust:100%}
  #root{position:absolute;inset:0;overflow:hidden}
  html[data-spiral-viewport=expanded] #root{overflow:auto;-webkit-overflow-scrolling:touch}
</style>
</head>
<body>
<div id="root"></div>
<script type="application/json" id="spiral-artifact-source""#;

const TAIL: &str = r#"</script>
<script type="module" src="/runtime/v1/bootstrap.js"></script>
</body>
</html>"#;

/// The document of an artifact whose module is `source`, served from
/// `origin` inside the shell served from `shell_origin`.
///
/// The module is embedded as one JSON string (bytes that are not UTF-8 are
/// read as U+FFFD), `/` written `\/` and every `<` written `\u003c`, so no
/// text in it can close the element. `is_compiled` adds the fixed word
/// `data-compiled`, which only spares the compiler. The policy is
/// [`artifact_csp`]'s.
#[must_use]
pub fn artifact_document(
    source: &[u8],
    is_compiled: bool,
    origin: &str,
    shell_origin: &str,
) -> Document {
    let text = String::from_utf8_lossy(source).into_owned();
    let embedded = Json::String(text).encode(Style::Content).replace('<', "\\u003c");
    let compiled = if is_compiled { " data-compiled" } else { "" };
    let html = format!("{HEAD}{compiled}>{embedded}{TAIL}");
    Document { html, csp: artifact_csp(origin, shell_origin) }
}

/// The policy of an artifact served from `origin`, framed only by the shell
/// served from `shell_origin`: nothing reaches the network, nothing nests
/// a frame or a worker, scripts come from the origin and `blob:` (the
/// compiled module) alone. Either origin outside the grammar
/// ([`origin_allowed`]) fails closed: every source list is `'none'`, and
/// nothing loads.
#[must_use]
pub fn artifact_csp(origin: &str, shell_origin: &str) -> String {
    let (own, framer) = if origin_allowed(origin) && origin_allowed(shell_origin) {
        (origin, shell_origin)
    } else {
        (NONE, NONE)
    };
    let with =
        |sources: &str| if own == NONE { NONE.to_owned() } else { format!("{own} {sources}") };
    [
        "default-src 'none'".to_owned(),
        format!("script-src {}", with("blob:")),
        format!("style-src {}", with("'unsafe-inline'")),
        format!("img-src {}", with("data: blob:")),
        format!("font-src {own}"),
        format!("media-src {}", with("blob:")),
        "connect-src 'none'".to_owned(),
        "frame-src 'none'".to_owned(),
        "child-src 'none'".to_owned(),
        "worker-src 'none'".to_owned(),
        "object-src 'none'".to_owned(),
        "base-uri 'none'".to_owned(),
        "form-action 'none'".to_owned(),
        "webrtc 'block'".to_owned(),
        format!("frame-ancestors {framer}"),
    ]
    .join("; ")
}

/// The policy of the shell served from `shell_origin`: its own scripts and
/// styles, no network, and frames only from its platform's artifact
/// origins ([`artifact_frame_source`]). An origin that is not one of the two
/// shapes the apps serve fails closed: every source list is `'none'`, and
/// the shell neither runs nor frames anything.
#[must_use]
pub fn shell_csp(shell_origin: &str) -> String {
    let (own, frames) = match artifact_frame_source(shell_origin) {
        Some(frames) => (shell_origin.to_owned(), frames),
        None => (NONE.to_owned(), NONE.to_owned()),
    };
    let style = if own == NONE { NONE.to_owned() } else { format!("{own} 'unsafe-inline'") };
    [
        "default-src 'none'".to_owned(),
        format!("script-src {own}"),
        format!("style-src {style}"),
        "connect-src 'none'".to_owned(),
        format!("frame-src {frames}"),
        "object-src 'none'".to_owned(),
        "base-uri 'none'".to_owned(),
        "form-action 'none'".to_owned(),
        "webrtc 'block'".to_owned(),
    ]
    .join("; ")
}

const NONE: &str = "'none'";

/// The scheme of the app's own shell and artifact origins on iOS, served
/// by the app and nothing else: `spiral-app://shell`,
/// `spiral-app://a-<digest>`.
pub const APP_SCHEME: &str = "spiral-app";

/// The reserved top-level domain the shell and artifact hosts of a web
/// scheme live under: it never resolves (RFC 6761), so no host there is
/// anybody's site. Android's are `shell.spiral-post.invalid` and
/// `a<hex>.b<hex>.spiral-post.invalid`.
pub const RESERVED_DOMAIN_SUFFIX: &str = ".invalid";

/// Where a shell served from `shell_origin` may frame artifacts from. Only
/// the two shapes the apps serve are named, and everything else frames
/// nothing:
///
/// - [`APP_SCHEME`] with a host of one label (iOS's `spiral-app://shell`): the
///   scheme, `spiral-app:`, which only the app answers;
/// - `https` with a host `<label>.<domain>`, the domain under
///   [`RESERVED_DOMAIN_SUFFIX`] (Android's
///   `https://shell.spiral-post.invalid`): every host of the domain,
///   `https://*.spiral-post.invalid`, none of which resolves.
///
/// `None` for anything else, an origin outside the grammar included: any
/// other scheme (`content:`, `intent:`, `http:`), one label on `https`, a
/// domain that resolves (`https://shell.co.uk`) or the bare reserved domain
/// (`https://shell.invalid`). The shell's policy then names no source at
/// all.
#[must_use]
pub fn artifact_frame_source(shell_origin: &str) -> Option<String> {
    if !origin_allowed(shell_origin) {
        return None;
    }
    let (scheme, host) = shell_origin.split_once("://")?;
    match host.split_once('.') {
        None => (scheme == APP_SCHEME).then(|| format!("{scheme}:")),
        Some((_, domain)) => (scheme == "https" && domain.ends_with(RESERVED_DOMAIN_SUFFIX))
            .then(|| format!("{scheme}://*.{domain}")),
    }
}

/// Whether `origin` is one a policy may name: `<scheme>://<host>` and
/// nothing more, the scheme `[a-z][a-z0-9+.-]*`, the host dot-separated
/// labels of `[a-z0-9-]`, none empty. No port, path, user, capital, space
/// or `;`: an origin can never add a directive.
#[must_use]
pub fn origin_allowed(origin: &str) -> bool {
    let Some((scheme, host)) = origin.split_once("://") else { return false };
    let scheme_fits = scheme.bytes().enumerate().all(|(at, byte)| {
        byte.is_ascii_lowercase()
            || (at > 0 && (byte.is_ascii_digit() || matches!(byte, b'+' | b'.' | b'-')))
    });
    let host_fits = host.split('.').all(|label| {
        !label.is_empty()
            && label
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    });
    !scheme.is_empty() && scheme_fits && host_fits
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn origins_follow_the_grammar() {
        for good in ["spiral-app://shell", "https://shell.spiral-post.invalid", "spiral-app://a-0f"]
        {
            assert!(origin_allowed(good), "{good}");
        }
        for bad in [
            "",
            "https://",
            "://x",
            "https://x/",
            "https://x:443",
            "HTTPS://x",
            "https://X",
            "https://a..b",
            "https://.a",
            "https://a.",
            "https://a; script-src *",
            "https://a b",
            "1x://a",
            "https://a@b",
        ] {
            assert!(!origin_allowed(bad), "{bad:?}");
        }
    }

    #[test]
    fn a_shell_frames_its_platforms_artifacts_only() {
        assert_eq!(artifact_frame_source("spiral-app://shell").as_deref(), Some("spiral-app:"));
        assert_eq!(
            artifact_frame_source("https://shell.spiral-post.invalid").as_deref(),
            Some("https://*.spiral-post.invalid")
        );
        for open in [
            "https://shell",
            "http://shell",
            "data://x",
            "content://shell",
            "intent://x",
            "a://b",
            "https://shell.com",
            "https://shell.co.uk",
            "https://shell.invalid",
            "http://shell.spiral-post.invalid",
            "spiral-app://shell.spiral-post.invalid",
        ] {
            assert_eq!(artifact_frame_source(open), None, "{open}");
        }
    }
}
