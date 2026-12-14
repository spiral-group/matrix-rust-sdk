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

//! The artifact of a Spiral Interactive Post: a manifest and one module,
//! packed into one container whose SHA-256 the post names.
//!
//! ```text
//! SPIRALv1\n
//! manifest.json\n<decimal byte count>\n<bytes>
//! <entry>\n<decimal byte count>\n<bytes>
//! ```
//!
//! The format is written down in Spiral's
//! `docs/DESIGNS/android/W9-post-host.md` § 2, and
//! `tests/data/W9-post-artifact-vectors.json` holds this crate to its
//! answers. The apps are to run the same vectors through the FFI, and the
//! shell's and the backend's packers their `container` section; none of
//! them does yet.
//!
//! What a reader downloads was put there by whoever posted it, so [`open`]
//! treats it as hostile: it weighs it first, then compares its digest with
//! the one the post claims, and only then reads a byte of it. The reader
//! is a loop over the bytes, and the manifest is read by `spiral-json`, which
//! does not recurse either.
//!
//! Whether an opened artifact runs here is [`mount_verdict`]'s to say: the
//! runtimes this build plays, the nine capabilities and the all-or-nothing
//! grant. The row's shape before anything loads is [`display_aspect`]'s.
//!
//! A phone that publishes a catalogue template packs it with
//! [`pack_template`], which refuses before any upload what no reader would
//! open. A generation thread learns which published post it edits from a
//! [`LivePost`] marker, read and written here, the newest one found in the
//! server's read of the thread by [`LivePostRead`]; its root, a seed and the
//! person's words are written by [`request_content`], [`seed_content`] and
//! [`thread_text`] as the backend reads them, and [`publish_destination`]
//! says where its draft goes.
//!
//! The catalogue of ready posts is read by [`Catalog::parse`]: its shelves,
//! search, links and the titles a template's post shows, in the reader's
//! language; a file fetched from it is checked by [`digest_matches`].
//!
//! A mounted post's requests to its host are read by [`bridge_request`],
//! which checks the grant on every call and the arguments' shape, and the
//! replies are written by [`ok_reply`], [`failure_reply`] and [`time_reply`].
//! The document an artifact runs in and its policy are
//! [`artifact_document`]'s, the shell's policy [`shell_csp`]'s.
//!
//! The crate does no I/O, holds no clock and starts no tasks.

#![forbid(unsafe_code)]
#![deny(
    missing_docs,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
#![cfg_attr(
    test,
    allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

mod bridge;
mod capability;
mod catalog;
mod container;
mod document;
mod live_post;
mod manifest;
mod mount;
mod send_budget;
mod template;
mod thread;

use std::fmt;

use sha2::{Digest as _, Sha256};

pub use crate::{
    bridge::{
        BridgeCode, BridgeRequest, HapticStrength, MAX_BRIDGE_REQUEST_BYTES,
        MAX_ECHOED_METHOD_BYTES, MAX_PRIVATE_STATE_BYTES, MAX_TIME_MS, NOT_AN_OPERATION_MESSAGE,
        NOT_ENCODED_MESSAGE, TOO_LARGE_MESSAGE, bridge_request, failure_reply, ok_reply,
        private_state_message, time_reply,
    },
    capability::{CAPABILITY_NAMES, Capability, grant},
    catalog::{
        BASE_LANGUAGE, CATALOG_FORMAT, Catalog, CatalogItem, CatalogRefusal, CatalogSection,
        DECIDE_SECTION, FALLBACK_LANGUAGE, Fact, INTRODUCTION, MAX_CATALOG_BYTES, MAX_FACTS,
        Players, Resolution, STILL_LANGUAGES, Still, TEMPLATE_APP_ID_PREFIX, TWO_SECTION,
        digest_matches, fold, template_title,
    },
    container::{
        COMPILED_ENTRY, MAGIC, MANIFEST_ENTRY, MAX_COUNT_DIGITS, MAX_MANIFEST_BYTES, pack,
    },
    document::{
        APP_SCHEME, Document, RESERVED_DOMAIN_SUFFIX, artifact_csp, artifact_document,
        artifact_frame_source, origin_allowed, shell_csp,
    },
    live_post::{LIVE_POST_BODY_PREFIX, LIVE_POST_KEY, LivePost, LivePostAction},
    manifest::{
        DEFAULT_ASPECT, DEFAULT_MAX_STATE_BYTES, DEFAULT_STATE_CHANNEL, MAX_ENTRY_BYTES, Manifest,
        Origin, entry_name_allowed,
    },
    mount::{
        DEFAULT_RUNTIME, MAX_EVENT_BYTES, MountRefusal, MountVerdict, NARROWEST_ASPECT,
        POST_MSGTYPE, SUPPORTED_RUNTIMES, WIDEST_ASPECT, claims_a_post, display_aspect,
        effective_runtime, is_blank, is_post, mount_verdict, runtime_supported,
    },
    send_budget::{MAX_CHANGE_WORDING_BYTES, MAX_POST_CONTENT_BYTES},
    template::{PackedTemplate, pack_template},
    thread::{
        AgentDm, LIVE_POST_MAX_PAGES, LIVE_POST_PAGE_SIZE, LivePostRead, LivePostReadError,
        MAX_REQUEST_MEMBERS, OriginCheck, PublishDestination, REQUEST_KEY, REQUEST_VERSION,
        RequestMember, SEED_BODY_PREFIX, SEED_KEY, SeedRefusal, is_local_agent, newest_live_post,
        origin_check, publish_destination, request_content, request_room_name, seed_check,
        seed_content, thread_text,
    },
};

/// The most a post's artifact may weigh, in bytes: 2 MiB. What counts is the
/// packed container, the bytes the post's digest is of: as a publisher packs
/// it, before it is encrypted and uploaded, and as a reader holds it after
/// the download and decryption. Not the manifest's or the module's own sizes,
/// nor what the transfer weighed. A reader opens one up to and including it,
/// and a publisher refuses a bigger one before the upload
/// ([`artifact_opens`]).
pub const MAX_ARTIFACT_BYTES: u64 = 2 * 1024 * 1024;

/// Whether a reader opens an artifact whose packed container (the bytes its
/// digest is of, unencrypted) has `byte_count` bytes: up to and including
/// [`MAX_ARTIFACT_BYTES`]. The one comparison, so a publisher refuses before
/// the upload exactly what every reader refuses after the download
/// (operator, 2026-12-07, both apps).
#[must_use]
pub fn artifact_opens(byte_count: u64) -> bool {
    byte_count <= MAX_ARTIFACT_BYTES
}

/// The lowercase hex SHA-256 of packed bytes: an artifact's identity, what a
/// post names in its `sha256`.
#[must_use]
pub fn digest(packed: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";

    let mut out = String::with_capacity(64);
    for byte in Sha256::digest(packed) {
        for nibble in [byte >> 4, byte & 0xf] {
            out.push(HEX.get(usize::from(nibble)).copied().map_or('0', char::from));
        }
    }
    out
}

/// An artifact a reader may run: its digest was the one claimed, and its
/// bytes are a container.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Artifact {
    /// The lowercase hex SHA-256 of the packed bytes.
    pub digest: String,
    /// What the manifest says.
    pub manifest: Manifest,
    /// The entry module's bytes, as packed: UTF-8.
    pub source: Vec<u8>,
    /// How many bytes the packed container has.
    pub packed_byte_count: u64,
}

impl Artifact {
    /// Whether the module is compiled already (`app.js`), so the frame need
    /// not load the compiler. A claim, not trust: the frame checks the
    /// module's imports all the same.
    #[must_use]
    pub fn is_compiled(&self) -> bool {
        self.manifest.is_compiled()
    }
}

/// Why packed bytes are not an artifact a reader runs. Every refusal is
/// final: the same bytes are refused the same way on every phone, every time.
/// That a download failed, and may succeed later, is the fetcher's word, not
/// one of these.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// Past [`MAX_ARTIFACT_BYTES`]; nothing else was looked at.
    TooLarge {
        /// How many bytes there were.
        byte_count: u64,
    },
    /// Their SHA-256 is not the one the post claims; nothing was read.
    DigestMismatch,
    /// The digest matched, and the bytes are not a container.
    NotAContainer(Fault),
    /// The digest matched, and the manifest is not UTF-8, not JSON as
    /// `spiral-json` reads it, not an object, or names no entry
    /// [`entry_name_allowed`] allows: one lowercase name with one extension.
    ManifestUnreadable,
}

/// What makes packed bytes not a container.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// They don't start with [`MAGIC`].
    WrongMagic,
    /// A name or a byte count has no newline after it, or an entry's body
    /// runs past the end.
    Truncated,
    /// A byte count is not `0` or a digit 1 to 9 followed by digits, or has
    /// more than [`MAX_COUNT_DIGITS`] digits.
    ByteCount,
    /// The first entry is not [`MANIFEST_ENTRY`].
    ManifestNotFirst,
    /// The manifest's byte count is past [`MAX_MANIFEST_BYTES`]; it was not
    /// read.
    ManifestTooLarge,
    /// The second entry is not the one the manifest names.
    EntryNotNamed,
    /// Bytes follow the second entry.
    TrailingBytes,
    /// The entry's bytes are not UTF-8: no overlong form, no surrogate, no
    /// character cut short (operator, 2026-12-07, «Відмовляти всюди»).
    SourceNotUtf8,
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooLarge { byte_count } => write!(f, "the artifact has {byte_count} bytes"),
            Self::DigestMismatch => f.write_str("the artifact is not the one the post names"),
            Self::NotAContainer(fault) => write!(f, "not a container: {fault}"),
            Self::ManifestUnreadable => f.write_str("the manifest can't be read"),
        }
    }
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::WrongMagic => "wrong magic",
            Self::Truncated => "truncated",
            Self::ByteCount => "a byte count out of grammar",
            Self::ManifestNotFirst => "the first entry is not the manifest",
            Self::ManifestTooLarge => "the manifest is too large",
            Self::EntryNotNamed => "the entry is not the one the manifest names",
            Self::TrailingBytes => "bytes after the last entry",
            Self::SourceNotUtf8 => "the module is not UTF-8",
        })
    }
}

impl std::error::Error for Refusal {}

/// Why [`pack`] makes no container: every reader would refuse it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PackRefusal {
    /// The manifest is past [`MAX_MANIFEST_BYTES`]; it was not read.
    ManifestTooLarge,
    /// The manifest is not one a reader reads
    /// ([`Refusal::ManifestUnreadable`]).
    ManifestUnreadable,
    /// The entry is not the one the manifest names.
    EntryNotNamed,
    /// The module is not UTF-8.
    SourceNotUtf8,
    /// The container would be past [`MAX_ARTIFACT_BYTES`].
    TooLarge {
        /// How many bytes it would have.
        byte_count: u64,
    },
}

impl fmt::Display for PackRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ManifestTooLarge => f.write_str("the manifest is too large"),
            Self::ManifestUnreadable => f.write_str("the manifest can't be read"),
            Self::EntryNotNamed => f.write_str("the entry is not the one the manifest names"),
            Self::SourceNotUtf8 => f.write_str("the module is not UTF-8"),
            Self::TooLarge { byte_count } => {
                write!(f, "the artifact would have {byte_count} bytes")
            }
        }
    }
}

impl std::error::Error for PackRefusal {}

/// Open packed bytes a post claims have the digest `claimed_sha256`, in this
/// order: their size ([`artifact_opens`]), their digest (compared with the
/// claim, case aside), and only then their contents. Bytes too large are
/// not hashed, and bytes that are not the ones claimed are not read.
pub fn open(packed: &[u8], claimed_sha256: &str) -> Result<Artifact, Refusal> {
    let byte_count = u64::try_from(packed.len()).unwrap_or(u64::MAX);
    if !artifact_opens(byte_count) {
        return Err(Refusal::TooLarge { byte_count });
    }

    let digest = digest(packed);
    if !digest.eq_ignore_ascii_case(claimed_sha256) {
        return Err(Refusal::DigestMismatch);
    }

    let (manifest, source) = container::unpack(packed)?;
    Ok(Artifact { digest, manifest, source: source.to_vec(), packed_byte_count: byte_count })
}

#[cfg(test)]
mod tests {
    use super::*;

    const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    fn packed() -> Vec<u8> {
        pack(r#"{"entry":"app.jsx"}"#, "app.jsx", b"x").unwrap()
    }

    #[test]
    fn the_bound_itself_opens() {
        assert!(artifact_opens(0));
        assert!(artifact_opens(MAX_ARTIFACT_BYTES));
        assert!(!artifact_opens(MAX_ARTIFACT_BYTES + 1));
    }

    #[test]
    fn the_digest_is_lowercase_hex() {
        assert_eq!(digest(b""), EMPTY_SHA256);
    }

    #[test]
    fn a_claim_is_compared_case_aside() {
        let packed = packed();
        let claim = digest(&packed).to_ascii_uppercase();
        assert_eq!(open(&packed, &claim).unwrap().digest, digest(&packed));
    }

    #[test]
    fn a_claim_that_is_not_the_digest_is_a_mismatch() {
        let packed = packed();
        let digest = digest(&packed);
        let (longer, spaced) = (format!("{digest}0"), format!(" {digest}"));
        for claim in ["", &digest[1..], &longer, &spaced] {
            assert_eq!(open(&packed, claim), Err(Refusal::DigestMismatch), "{claim:?}");
        }
    }

    #[test]
    fn size_comes_before_the_digest_and_the_digest_before_the_contents() {
        let too_large = vec![b'x'; 2 * 1024 * 1024 + 1];
        let byte_count = MAX_ARTIFACT_BYTES + 1;
        assert_eq!(open(&too_large, &digest(&too_large)), Err(Refusal::TooLarge { byte_count }));
        assert_eq!(open(&too_large, "nonsense"), Err(Refusal::TooLarge { byte_count }));

        let not_a_container = b"PK\x03\x04";
        assert_eq!(open(not_a_container, EMPTY_SHA256), Err(Refusal::DigestMismatch));
        assert_eq!(
            open(not_a_container, &digest(not_a_container)),
            Err(Refusal::NotAContainer(Fault::WrongMagic))
        );
    }

    #[test]
    fn an_opened_artifact_says_what_it_carries() {
        let packed = pack(r#"{"entry":"app.js"}"#, "app.js", b"export{}").unwrap();
        let artifact = open(&packed, &digest(&packed)).unwrap();
        assert!(artifact.is_compiled());
        assert_eq!(artifact.source, b"export{}");
        assert_eq!(artifact.manifest.json, r#"{"entry":"app.js"}"#);
        assert_eq!(artifact.packed_byte_count, u64::try_from(packed.len()).unwrap());
    }
}
