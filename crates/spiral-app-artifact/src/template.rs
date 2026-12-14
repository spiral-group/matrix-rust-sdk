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

//! A template packed on the phone, and what its post claims.

use crate::{MAX_MANIFEST_BYTES, Manifest, PackRefusal, digest, is_blank, pack};

/// A template packed as its post will name it: the container, and the
/// claim its post makes about it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackedTemplate {
    /// The container: what is uploaded, its manifest the text given.
    pub packed: Vec<u8>,
    /// The lowercase hex SHA-256 of [`PackedTemplate::packed`]: the post's
    /// `sha256`, the client's own, as no agent claims one for a template.
    pub sha256: String,
    /// The manifest's `app_id`: never blank.
    pub app_id: String,
    /// The manifest's `runtime`, as written (blank included: every reader
    /// reads a blank one as `1`).
    pub runtime: String,
    /// The manifest's `aspect`, as written; `1:1` when it is not a string.
    pub aspect: String,
    /// The post's `title` and `body`: the title given, or the `app_id` when
    /// that is blank ([`is_blank`]), so no post goes out naming nothing.
    pub title: String,
}

/// Pack a template's manifest text and module, as a phone publishes a
/// catalogue template under `title`: the manifest written exactly as given,
/// the module under the manifest's `entry`, the digest the packed bytes'
/// own. A blank title is not refused: the post takes its `app_id` instead.
///
/// Refused, with nothing built, in this order: a manifest past
/// [`MAX_MANIFEST_BYTES`] ([`PackRefusal::ManifestTooLarge`]); one a reader
/// can't read, or that names no `app_id` (blank counts as none), no
/// `runtime` string or no list of `capabilities` strings: no post could be
/// published from it ([`PackRefusal::ManifestUnreadable`]); and a container
/// past [`crate::MAX_ARTIFACT_BYTES`] ([`PackRefusal::TooLarge`], counted
/// from the lengths): published, it would be a post nobody opens, so it is
/// refused before anything is uploaded. The module is text, so it is UTF-8.
pub fn pack_template(
    manifest_text: &str,
    module: &str,
    title: &str,
) -> Result<PackedTemplate, PackRefusal> {
    if manifest_text.len() > MAX_MANIFEST_BYTES {
        return Err(PackRefusal::ManifestTooLarge);
    }
    let manifest = Manifest::from_json(manifest_text).ok_or(PackRefusal::ManifestUnreadable)?;
    let (Some(app_id), Some(runtime), Some(_)) =
        (manifest.app_id, manifest.runtime, manifest.capabilities)
    else {
        return Err(PackRefusal::ManifestUnreadable);
    };
    let packed = pack(manifest_text, &manifest.entry, module.as_bytes())?;
    let title = if is_blank(title) { app_id.clone() } else { title.to_owned() };
    Ok(PackedTemplate {
        sha256: digest(&packed),
        packed,
        app_id,
        runtime,
        aspect: manifest.aspect,
        title,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MAX_ARTIFACT_BYTES, open};

    const MANIFEST: &str =
        r#"{"app_id":"tpl-dice","runtime":"1.1","entry":"app.js","capabilities":["ui.haptic"]}"#;

    #[test]
    fn a_template_packs_as_given_and_opens_under_its_own_digest() {
        let template = pack_template(MANIFEST, "export{}", "Кубик").unwrap();
        let artifact = open(&template.packed, &template.sha256).unwrap();
        assert_eq!(artifact.manifest.json, MANIFEST);
        assert_eq!(artifact.source, b"export{}");
        assert_eq!(
            (template.app_id.as_str(), template.runtime.as_str(), template.aspect.as_str()),
            ("tpl-dice", "1.1", "1:1")
        );
        assert_eq!(template.title, "Кубик");
    }

    #[test]
    fn a_blank_title_is_the_app_id() {
        for blank in ["", " ", "\u{a0}\u{3000}\n"] {
            assert_eq!(pack_template(MANIFEST, "", blank).unwrap().title, "tpl-dice", "{blank:?}");
        }
        assert_eq!(pack_template(MANIFEST, "", "\u{200b}").unwrap().title, "\u{200b}");
    }

    #[test]
    fn a_manifest_no_post_could_be_published_from_is_refused() {
        for manifest in [
            r#"{"runtime":"1","entry":"app.js","capabilities":[]}"#,
            r#"{"app_id":" ","runtime":"1","entry":"app.js","capabilities":[]}"#,
            r#"{"app_id":"x","entry":"app.js","capabilities":[]}"#,
            r#"{"app_id":"x","runtime":1,"entry":"app.js","capabilities":[]}"#,
            r#"{"app_id":"x","runtime":"1","entry":"app.js"}"#,
            r#"{"app_id":"x","runtime":"1","entry":"app.js","capabilities":[1]}"#,
            r#"{"app_id":"x","runtime":"1","capabilities":[]}"#,
            "not json",
        ] {
            assert_eq!(
                pack_template(manifest, "", "T"),
                Err(PackRefusal::ManifestUnreadable),
                "{manifest}"
            );
        }
        let too_large = format!(r#"{{"x":"{}"}}"#, "a".repeat(MAX_MANIFEST_BYTES));
        assert_eq!(pack_template(&too_large, "", "T"), Err(PackRefusal::ManifestTooLarge));
    }

    #[test]
    fn a_template_past_what_any_reader_opens_is_refused() {
        let module = "a".repeat(usize::try_from(MAX_ARTIFACT_BYTES).unwrap());
        let manifest_entry = format!("manifest.json\n{}\n{MANIFEST}", MANIFEST.len());
        let module_entry = format!("app.js\n{}\n", module.len());
        let byte_count = (b"SPIRALv1\n".len() + manifest_entry.len() + module_entry.len()) as u64
            + MAX_ARTIFACT_BYTES;
        assert_eq!(
            pack_template(MANIFEST, &module, "T"),
            Err(PackRefusal::TooLarge { byte_count })
        );
    }
}
