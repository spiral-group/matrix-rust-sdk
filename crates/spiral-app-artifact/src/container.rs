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

//! The container's bytes: writing them, and reading them back.

use crate::{Fault, Manifest, PackRefusal, Refusal, artifact_opens};

/// What every container starts with, its newline included.
pub const MAGIC: &[u8] = b"SPIRALv1\n";

/// The name of the first entry, the manifest.
pub const MANIFEST_ENTRY: &str = "manifest.json";

/// The entry of a module compiled before it was packed (a catalogue
/// template); anything else is source the frame compiles.
pub const COMPILED_ENTRY: &str = "app.js";

/// The most a manifest may weigh, in bytes: 16 KiB. Checked on its byte
/// count, before a byte of it is read: a 2 MiB manifest of a million list
/// items would weigh fifty times more once parsed (operator, 2026-12-07,
/// agreed with Android).
pub const MAX_MANIFEST_BYTES: usize = 16 * 1024;

/// The most digits a byte count may have. Seven hold every count a container
/// of [`crate::MAX_ARTIFACT_BYTES`] can have.
pub const MAX_COUNT_DIGITS: usize = 7;

/// Pack a manifest and a module into a container that every reader opens.
///
/// The manifest is written as the text it was given, never re-serialised: the
/// digest is of the bytes, and the bytes of a manifest are whatever its
/// writer wrote, key order and spaces included. Byte counts are of the
/// bytes, not of characters.
///
/// What a reader would refuse is refused here instead, in this order: a
/// manifest past [`MAX_MANIFEST_BYTES`], one a reader can't read (its entry
/// a name [`crate::entry_name_allowed`] refuses included), an entry that is
/// not the one the manifest names, a container
/// past [`crate::MAX_ARTIFACT_BYTES`] (counted from the lengths, before the
/// module is scanned or anything is built), and a module that is not UTF-8.
pub fn pack(manifest_text: &str, entry: &str, source: &[u8]) -> Result<Vec<u8>, PackRefusal> {
    if manifest_text.len() > MAX_MANIFEST_BYTES {
        return Err(PackRefusal::ManifestTooLarge);
    }
    let manifest =
        Manifest::read(manifest_text.as_bytes()).ok_or(PackRefusal::ManifestUnreadable)?;
    if manifest.entry != entry {
        return Err(PackRefusal::EntryNotNamed);
    }
    let byte_count = packed_byte_count(manifest_text.len(), entry.len(), source.len());
    if !artifact_opens(byte_count) {
        return Err(PackRefusal::TooLarge { byte_count });
    }
    if std::str::from_utf8(source).is_err() {
        return Err(PackRefusal::SourceNotUtf8);
    }
    Ok(write(manifest_text, entry, source))
}

/// How many bytes [`write`] writes for bodies and a name of these lengths.
fn packed_byte_count(manifest: usize, entry: usize, source: usize) -> u64 {
    let entry_bytes = |name: usize, body: usize| {
        let digits = body.checked_ilog10().map_or(1, |log| log + 1);
        [name, 1, digits as usize, 1, body]
            .into_iter()
            .fold(0_u64, |sum, part| sum.saturating_add(u64::try_from(part).unwrap_or(u64::MAX)))
    };
    u64::try_from(MAGIC.len())
        .unwrap_or(u64::MAX)
        .saturating_add(entry_bytes(MANIFEST_ENTRY.len(), manifest))
        .saturating_add(entry_bytes(entry, source))
}

/// The container's bytes, unchecked.
fn write(manifest_text: &str, entry: &str, source: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(
        MAGIC.len() + MANIFEST_ENTRY.len() + manifest_text.len() + entry.len() + source.len() + 20,
    );
    out.extend_from_slice(MAGIC);
    for (name, body) in [(MANIFEST_ENTRY, manifest_text.as_bytes()), (entry, source)] {
        out.extend_from_slice(name.as_bytes());
        out.push(b'\n');
        out.extend_from_slice(body.len().to_string().as_bytes());
        out.push(b'\n');
        out.extend_from_slice(body);
    }
    out
}

/// Read a container: its manifest and its entry's bytes.
pub(crate) fn unpack(packed: &[u8]) -> Result<(Manifest, &[u8]), Refusal> {
    let mut cursor = Cursor { rest: packed.strip_prefix(MAGIC).ok_or(Fault::WrongMagic)? };

    let count = cursor.header(MANIFEST_ENTRY.as_bytes(), Fault::ManifestNotFirst)?;
    if count > MAX_MANIFEST_BYTES {
        return Err(Fault::ManifestTooLarge.into());
    }
    let manifest = cursor.body(count)?;
    let manifest = Manifest::read(manifest).ok_or(Refusal::ManifestUnreadable)?;

    let count = cursor.header(manifest.entry.as_bytes(), Fault::EntryNotNamed)?;
    let source = cursor.body(count)?;
    if !cursor.rest.is_empty() {
        return Err(Fault::TrailingBytes.into());
    }
    // After the structure, so a container that is not one says so first.
    if std::str::from_utf8(source).is_err() {
        return Err(Fault::SourceNotUtf8.into());
    }

    Ok((manifest, source))
}

impl From<Fault> for Refusal {
    fn from(fault: Fault) -> Self {
        Self::NotAContainer(fault)
    }
}

/// What is left to read.
struct Cursor<'a> {
    rest: &'a [u8],
}

impl<'a> Cursor<'a> {
    /// An entry's `name\ncount\n`, whose name must be `expected`: its count.
    fn header(&mut self, expected: &[u8], wrong_name: Fault) -> Result<usize, Fault> {
        if self.line()? != expected {
            return Err(wrong_name);
        }
        byte_count(self.line()?).ok_or(Fault::ByteCount)
    }

    /// An entry's body of `count` bytes.
    fn body(&mut self, count: usize) -> Result<&'a [u8], Fault> {
        let (body, rest) = self.rest.split_at_checked(count).ok_or(Fault::Truncated)?;
        self.rest = rest;
        Ok(body)
    }

    /// The bytes before the next newline, which is passed.
    fn line(&mut self) -> Result<&'a [u8], Fault> {
        let newline = self.rest.iter().position(|&byte| byte == b'\n').ok_or(Fault::Truncated)?;
        let (line, rest) = self.rest.split_at_checked(newline).ok_or(Fault::Truncated)?;
        self.rest = rest.get(1..).unwrap_or_default();
        Ok(line)
    }
}

/// A byte count as every packer writes one: `0`, or a digit 1 to 9 followed
/// by digits, at most [`MAX_COUNT_DIGITS`] of them (operator, 2026-12-07,
/// «Суворо»). No sign, no space, no leading zero, no other notation.
fn byte_count(text: &[u8]) -> Option<usize> {
    match text {
        [] | [b'0', _, ..] => None,
        _ if text.len() > MAX_COUNT_DIGITS => None,
        _ => text.iter().try_fold(0_usize, |count, &byte| {
            byte.is_ascii_digit().then(|| count * 10 + usize::from(byte - b'0'))
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_byte_count_is_zero_or_digits_without_a_leading_zero() {
        for (text, count) in [("0", 0), ("1", 1), ("10", 10), ("2097152", 2_097_152)] {
            assert_eq!(byte_count(text.as_bytes()), Some(count), "{text}");
        }
        assert_eq!(byte_count(b"9999999"), Some(9_999_999));
        for text in [
            "",
            "-1",
            "+5",
            "05",
            "00",
            "0x10",
            "1e3",
            " 5",
            "5 ",
            "5\r",
            "1_0",
            "١",
            "10000000",
            "99999999999999999999",
        ] {
            assert_eq!(byte_count(text.as_bytes()), None, "{text:?}");
        }
    }

    #[test]
    fn what_is_packed_is_the_text_as_given() {
        let packed = pack("{ \"entry\" : \"app.jsx\" }", "app.jsx", "Привіт".as_bytes()).unwrap();
        assert_eq!(
            packed,
            "SPIRALv1\nmanifest.json\n23\n{ \"entry\" : \"app.jsx\" }app.jsx\n12\nПривіт"
                .as_bytes()
        );
    }

    #[test]
    fn a_container_reads_back() {
        let packed = pack(r#"{"entry":"app.jsx"}"#, "app.jsx", b"app.jsx\n999\n").unwrap();
        let (manifest, source) = unpack(&packed).unwrap();
        assert_eq!(manifest.entry, "app.jsx");
        assert_eq!(source, b"app.jsx\n999\n");
    }

    #[test]
    fn each_fault_is_found() {
        let faults: [(&[u8], Fault); 10] = [
            (b"SPIRALv1\nmanifest.json\n16385\n{}", Fault::ManifestTooLarge),
            (b"SPIRALv2\n", Fault::WrongMagic),
            (b"SPIRALv1\nmanifest.json", Fault::Truncated),
            (b"SPIRALv1\napp.jsx\n1\nx", Fault::ManifestNotFirst),
            (b"SPIRALv1\nmanifest.json\n+5\n", Fault::ByteCount),
            (b"SPIRALv1\nmanifest.json\n99\n{}", Fault::Truncated),
            (
                b"SPIRALv1\nmanifest.json\n19\n{\"entry\":\"app.jsx\"}app.js\n0\n",
                Fault::EntryNotNamed,
            ),
            (
                b"SPIRALv1\nmanifest.json\n19\n{\"entry\":\"app.jsx\"}app.jsx\n0\n\n",
                Fault::TrailingBytes,
            ),
            (
                b"SPIRALv1\nmanifest.json\n19\n{\"entry\":\"app.jsx\"}app.jsx\n2\n\xc0\xaf",
                Fault::SourceNotUtf8,
            ),
            (
                b"SPIRALv1\nmanifest.json\n19\n{\"entry\":\"app.jsx\"}app.jsx\n1\n\x80x",
                Fault::TrailingBytes,
            ),
        ];
        for (packed, fault) in faults {
            assert_eq!(unpack(packed), Err(Refusal::NotAContainer(fault)), "{fault:?}");
        }
    }

    #[test]
    fn what_a_reader_would_refuse_is_not_packed() {
        let manifest = r#"{"entry":"app.jsx"}"#;
        let refusals: [(&str, &str, &[u8], PackRefusal); 6] = [
            (&"x".repeat(MAX_MANIFEST_BYTES + 1), "app.jsx", b"", PackRefusal::ManifestTooLarge),
            ("{", "app.jsx", b"", PackRefusal::ManifestUnreadable),
            (manifest, "app.js", b"", PackRefusal::EntryNotNamed),
            (r#"{"entry":"a\nb"}"#, "a\nb", b"", PackRefusal::ManifestUnreadable),
            (manifest, "app.jsx", b"\xc0\xaf", PackRefusal::SourceNotUtf8),
            (
                manifest,
                "app.jsx",
                &[b'a'; 2 * 1024 * 1024],
                PackRefusal::TooLarge { byte_count: 2 * 1024 * 1024 + 61 },
            ),
        ];
        for (manifest, entry, source, refusal) in refusals {
            assert_eq!(pack(manifest, entry, source), Err(refusal), "{refusal:?}");
        }
    }

    #[test]
    fn the_length_is_counted_as_written() {
        for (manifest, entry, source) in [(0, 0, 0), (9, 1, 10), (19, 7, 99), (100, 6, 2_097_152)] {
            let written = write(&"m".repeat(manifest), &"e".repeat(entry), &vec![b's'; source]);
            assert_eq!(packed_byte_count(manifest, entry, source), written.len() as u64);
        }
    }

    #[test]
    fn what_is_packed_opens() {
        let manifest =
            format!(r#"{{"entry":"app.jsx","x":"{}"}}"#, "a".repeat(MAX_MANIFEST_BYTES - 26));
        assert_eq!(manifest.len(), MAX_MANIFEST_BYTES);
        let packed = pack(&manifest, "app.jsx", "ї".as_bytes()).unwrap();
        let (opened, source) = unpack(&packed).unwrap();
        assert_eq!((opened.json.as_str(), source), (manifest.as_str(), "ї".as_bytes()));
    }
}
