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

// Spiral (posts crate P4): the catalogue of ready posts, for the apps.
//
// Reading `index.json`, its shelves, search, links, facts and the titles a
// template's post shows are `spiral-app-artifact`'s, pure and synchronous;
// its golden vectors (`W9-post-artifact-vectors.json`, sections `catalog`,
// `catalog_title`, `catalog_digest`) run in `cargo test` and in each app
// through these functions. Fetching the files, the HTTP status and keeping
// the titles stay in the app; the words and icons of a fact too.

use std::sync::Arc;

use spiral_app_artifact::{
    Catalog, CatalogItem, CatalogRefusal, CatalogSection, Fact, MAX_CATALOG_BYTES, Resolution,
    Still, digest_matches, template_title,
};

/// Read `index.json` for a reader of `languages`: the app's resolved
/// locales, filtered to the localizations it ships, in the reader's order
/// of preference (iOS's `Bundle.preferredLocalizations`; Android's AppCompat
/// list, or the adjusted default one, filtered the same way). `uk-UA` reads
/// as `uk`. A title, a description and an ask are in the first of them the
/// template has, else English, else Ukrainian (the catalogue's base), else
/// any: Rust adds `en`, then `uk`, itself, so the app passes neither unless
/// the reader chose it.
///
/// `NewerFormat` asks for an update; `Unreadable` is a failed load, as a
/// failed fetch is. Nothing inside fails the catalogue: an item that can't
/// be read is left out, a fact this build doesn't know is skipped, and a
/// template for a newer runtime resolves as `NeedsNewerApp`.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_catalog_parse(
    index_json: String,
    languages: Vec<String>,
) -> Result<Arc<SpiralCatalog>, SpiralCatalogRefusal> {
    let catalog = Catalog::parse(&index_json, &languages)?;
    Ok(Arc::new(SpiralCatalog { catalog }))
}

/// The most `index.json`, or the titles kept from it, may weigh, in bytes:
/// the fetcher can stop its download here. `spiral_catalog_parse` refuses
/// anything larger as `Unreadable`.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_catalog_max_bytes() -> u64 {
    MAX_CATALOG_BYTES as u64
}

/// Why `index.json` gives no catalogue.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error, uniffi::Error)]
pub enum SpiralCatalogRefusal {
    /// Its format is newer than this build reads: ask for an update.
    #[error("the catalogue's format is newer than this build reads")]
    NewerFormat,
    /// It is not a catalogue this build reads: a failed load.
    #[error("the catalogue can't be read")]
    Unreadable,
}

impl From<CatalogRefusal> for SpiralCatalogRefusal {
    fn from(refusal: CatalogRefusal) -> Self {
        match refusal {
            CatalogRefusal::NewerFormat => Self::NewerFormat,
            CatalogRefusal::Unreadable => Self::Unreadable,
        }
    }
}

/// A catalogue read in the reader's languages. It never changes: a new
/// `index.json` is a new one.
#[derive(uniffi::Object)]
pub struct SpiralCatalog {
    catalog: Catalog,
}

#[matrix_sdk_ffi_macros::export]
impl SpiralCatalog {
    /// Every template this build runs, in the catalogue's order.
    pub fn items(&self) -> Vec<SpiralCatalogItem> {
        self.catalog.items().iter().map(SpiralCatalogItem::from).collect()
    }

    /// The shelves, as a room of `people` (joined people, agents aside) sees
    /// them: in a room of two the «two» shelf first, in any other the
    /// «decide» one, the rest in the catalogue's order. `None` or `0` is an
    /// unknown count: the catalogue's order. Order them once per open, so
    /// shelves never move under a reader.
    pub fn sections(&self, people: Option<u32>) -> Vec<SpiralCatalogSection> {
        self.catalog.sections(people).into_iter().map(|section| self.section(section)).collect()
    }

    /// What a catalogue link's template id is to this build.
    pub fn resolve(&self, id: String) -> SpiralCatalogResolution {
        match self.catalog.resolve(&id) {
            Resolution::Template(item) => SpiralCatalogResolution::Template { item: item.into() },
            Resolution::NeedsNewerApp => SpiralCatalogResolution::NeedsNewerApp,
            Resolution::Unknown => SpiralCatalogResolution::Unknown,
        }
    }

    /// What a search finds: templates whose title or description, or the
    /// title of a shelf they are on, holds `query`, case and diacritics
    /// aside; only on the shelf `section_id` (the chosen chip) when it names
    /// one, else on every shelf in the order `sections(people)` gives; each
    /// template once. `None` when the query is no search (blank): show the
    /// shelves, or the chosen one. An empty list found nothing.
    pub fn search(
        &self,
        query: String,
        people: Option<u32>,
        section_id: Option<String>,
    ) -> Option<Vec<SpiralCatalogItem>> {
        let found = self.catalog.search(&query, people, section_id.as_deref())?;
        Some(found.into_iter().map(SpiralCatalogItem::from).collect())
    }

    /// The introduction's three, left, middle, right: dots, the who's-it
    /// wheel and sea battle, each a shelf doesn't hold replaced by the next
    /// template the shelves hold.
    pub fn introduction(&self) -> Vec<SpiralCatalogItem> {
        self.catalog.introduction().into_iter().map(SpiralCatalogItem::from).collect()
    }

    /// The «New» slider: what the catalogue lists as new, in its order, only
    /// templates a shelf holds. Shown over the shelves only, not over a
    /// chosen shelf or a search.
    pub fn new_items(&self) -> Vec<SpiralCatalogItem> {
        self.catalog.new_items().into_iter().map(SpiralCatalogItem::from).collect()
    }

    /// The titles to keep, in every language, of every template the
    /// catalogue lists (those this build can't run too): store this text
    /// after each catalogue read and give it to
    /// `spiral_catalog_template_title`.
    pub fn titles_json(&self) -> String {
        self.catalog.titles_json()
    }
}

impl SpiralCatalog {
    fn section(&self, section: &CatalogSection) -> SpiralCatalogSection {
        SpiralCatalogSection {
            id: section.id.clone(),
            title: section.title.clone(),
            items: section
                .items
                .iter()
                .filter_map(|id| self.catalog.item(id))
                .map(SpiralCatalogItem::from)
                .collect(),
        }
    }
}

/// A template this build runs, in the reader's language.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralCatalogItem {
    /// What a catalogue link names; its post's `app_id` is `tpl-` and this.
    pub id: String,
    /// The title to show, and to publish its post under.
    pub title: String,
    /// The description to show.
    pub description: String,
    /// What the agent asks first, for a template that is only a shape until
    /// it is filled: never sent as it is, it opens with the agent. `None`
    /// for a template that can be sent.
    pub ask: Option<String>,
    /// Its aspect as written: `spiral_post_display_aspect` sizes it.
    pub aspect: String,
    /// The runtime it needs (`1` when it names none).
    pub runtime: String,
    /// The path, under the catalogue's base, of its source: what a thread
    /// with the agent starts from.
    pub source: String,
    /// The path of the module to pack, publish and run: the compiled one
    /// when the catalogue has it, else the source.
    pub module: String,
    /// The SHA-256 the module must have, when the catalogue gives one
    /// (`spiral_catalog_digest_matches`); a module that doesn't is missing.
    pub module_sha256: Option<String>,
    /// The path of its manifest: the text to pack as it is.
    pub manifest: String,
    /// The still its card shows, `None` when it has none.
    pub still: Option<SpiralCatalogStill>,
    /// Its page's facts, at most three: who it is for, then how it plays.
    /// Each app phrases them and picks their icons.
    pub facts: Vec<SpiralCatalogFact>,
    /// Whether its card wears the «New» badge.
    pub is_new: bool,
}

impl From<&CatalogItem> for SpiralCatalogItem {
    fn from(item: &CatalogItem) -> Self {
        Self {
            id: item.id.clone(),
            title: item.title.clone(),
            description: item.description.clone(),
            ask: item.ask.clone(),
            aspect: item.aspect.clone(),
            runtime: item.runtime.clone(),
            source: item.source.clone(),
            module: item.module.clone(),
            module_sha256: item.module_sha256.clone(),
            manifest: item.manifest.clone(),
            still: item.still.as_ref().map(SpiralCatalogStill::from),
            facts: item.facts.iter().copied().map(SpiralCatalogFact::from).collect(),
            is_new: item.is_new,
        }
    }
}

/// A card's still: uk, ru or English, the reader's when it is one of them.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralCatalogStill {
    /// Its path under the catalogue's base.
    pub path: String,
    /// The SHA-256 it must have, when the catalogue gives one
    /// (`spiral_catalog_digest_matches`); a still that doesn't is missing.
    pub sha256: Option<String>,
    /// The language it is drawn in.
    pub language: String,
}

impl From<&Still> for SpiralCatalogStill {
    fn from(still: &Still) -> Self {
        Self {
            path: still.path.clone(),
            sha256: still.sha256.clone(),
            language: still.language.clone(),
        }
    }
}

/// A shelf: its title in the reader's language and what this build runs of
/// it, never nothing.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SpiralCatalogSection {
    /// Its id, for a chip.
    pub id: String,
    /// Its title.
    pub title: String,
    /// Its templates, in order.
    pub items: Vec<SpiralCatalogItem>,
}

/// What a catalogue link's template id is to this build.
// Crossing the FFI, a variant is lowered by value whatever its size, and
// uniffi has no `Box` to shrink it with; one is made per link opened.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SpiralCatalogResolution {
    /// A template it runs: open its page when a shelf holds it.
    Template { item: SpiralCatalogItem },
    /// In the catalogue, for a runtime this build doesn't play: ask for an
    /// update rather than say it is gone.
    NeedsNewerApp,
    /// Not in the catalogue (any more).
    Unknown,
}

/// One fact on a post's page, from the closed set the shell's
/// `catalog-facts.mjs` keeps.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, uniffi::Enum)]
pub enum SpiralCatalogFact {
    /// Each plays alone; the chat keeps the table.
    PlayersSolo,
    /// Two take the seats, anyone in the chat can watch.
    PlayersTwo,
    /// The whole chat takes part.
    PlayersGroup,
    /// A move or an answer stays hidden until everyone has chosen.
    Sealed,
    /// The same, on a template for two: until both have chosen.
    SealedTwo,
    /// Something only one person sees.
    Secret,
    /// Players take turns.
    Turns,
    /// It changes on every phone at once.
    Live,
    /// One result, the same on every phone.
    SameForAll,
    /// A score that stays in the chat.
    Score,
    /// The chat's people are the content.
    Names,
    /// The agent fills it in first.
    AgentFills,
    /// Everyone sees who chose what.
    Shown,
    /// Everyone adds their own to one shared thing.
    Together,
}

impl From<Fact> for SpiralCatalogFact {
    fn from(fact: Fact) -> Self {
        match fact {
            Fact::PlayersSolo => Self::PlayersSolo,
            Fact::PlayersTwo => Self::PlayersTwo,
            Fact::PlayersGroup => Self::PlayersGroup,
            Fact::Sealed => Self::Sealed,
            Fact::SealedTwo => Self::SealedTwo,
            Fact::Secret => Self::Secret,
            Fact::Turns => Self::Turns,
            Fact::Live => Self::Live,
            Fact::SameForAll => Self::SameForAll,
            Fact::Score => Self::Score,
            Fact::Names => Self::Names,
            Fact::AgentFills => Self::AgentFills,
            Fact::Shown => Self::Shown,
            Fact::Together => Self::Together,
        }
    }
}

/// The card title of a post published from the catalogue (`app_id`
/// `tpl-<id>`), in the reader's `languages` as `spiral_catalog_parse` reads
/// them, from `stored_titles_json` (the last `titles_json()` kept). `None`
/// for any other post, a template the kept titles don't name, or nothing
/// readable kept: the post's own title stands.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_catalog_template_title(
    stored_titles_json: String,
    app_id: String,
    languages: Vec<String>,
) -> Option<String> {
    template_title(&stored_titles_json, &app_id, &languages)
}

/// Whether a file fetched from the catalogue, a module or a still, is the
/// one its index describes: its SHA-256 is `expected` (hex, case aside). A
/// file that isn't is treated as missing: a grey still, Send off.
#[matrix_sdk_ffi_macros::export]
pub fn spiral_catalog_digest_matches(bytes: Vec<u8>, expected: String) -> bool {
    digest_matches(&bytes, &expected)
}

#[cfg(test)]
mod tests {
    use super::*;

    const INDEX: &str = r#"{"runtime":"1","new":["b"],
        "sections":[{"id":"decide","title":"Вирішити","titles":{"en":"Decide"},"items":["a"]},
                    {"id":"two","title":"Вдвох","titles":{"en":"For two"},"items":["b","later"]}],
        "items":[
            {"id":"a","title":"Кубик","titles":{"en":"Dice"},"description":"Кидок","aspect":"1:1",
             "source":"a/app.jsx","module":"a/app.js","manifest":"a/manifest.json",
             "stills":{"uk":"a/still.uk.jpg"},"sha256":{"module":"aa","stills":{"uk":"uu"}},
             "players":"2","traits":["sealed"]},
            {"id":"b","title":"Опитування","description":"","aspect":"3:4","source":"b/app.jsx",
             "manifest":"b/manifest.json","asks":{"uk":"Що?"},"runtime":"1.3"},
            {"id":"later","title":"Пізніше","description":"","aspect":"1:1","source":"l.jsx",
             "manifest":"l.json","runtime":"2"}]}"#;

    fn parsed(languages: &[&str]) -> Arc<SpiralCatalog> {
        let languages = languages.iter().map(|code| (*code).to_owned()).collect();
        spiral_catalog_parse(INDEX.to_owned(), languages).unwrap()
    }

    #[test]
    fn a_catalogue_reaches_the_app_as_its_records() {
        let catalog = parsed(&["en-US"]);
        let dice = SpiralCatalogItem {
            id: "a".to_owned(),
            title: "Dice".to_owned(),
            description: "Кидок".to_owned(),
            ask: None,
            aspect: "1:1".to_owned(),
            runtime: "1".to_owned(),
            source: "a/app.jsx".to_owned(),
            module: "a/app.js".to_owned(),
            module_sha256: Some("aa".to_owned()),
            manifest: "a/manifest.json".to_owned(),
            still: Some(SpiralCatalogStill {
                path: "a/still.uk.jpg".to_owned(),
                sha256: Some("uu".to_owned()),
                language: "uk".to_owned(),
            }),
            facts: vec![SpiralCatalogFact::PlayersTwo, SpiralCatalogFact::SealedTwo],
            is_new: false,
        };
        assert_eq!(catalog.items()[0], dice);
        assert_eq!(
            catalog.resolve("a".to_owned()),
            SpiralCatalogResolution::Template { item: dice }
        );
        assert_eq!(catalog.resolve("later".to_owned()), SpiralCatalogResolution::NeedsNewerApp);
        assert_eq!(catalog.resolve("gone".to_owned()), SpiralCatalogResolution::Unknown);

        let shelves = catalog.sections(Some(2));
        assert_eq!(shelves[0].title, "For two");
        assert_eq!(shelves[0].items.len(), 1);
        assert_eq!(shelves[0].items[0].ask.as_deref(), Some("Що?"));
        assert!(shelves[0].items[0].is_new);
        assert_eq!(catalog.new_items().len(), 1);
        assert_eq!(catalog.introduction().len(), 2);

        assert_eq!(catalog.search(" ".to_owned(), None, None), None);
        let found = catalog.search("FOR".to_owned(), None, Some("decide".to_owned())).unwrap();
        assert!(found.is_empty());
        let found = catalog.search("for".to_owned(), None, None).unwrap();
        assert_eq!(found[0].id, "b");
    }

    #[test]
    fn refusals_titles_and_digests_reach_the_app() {
        assert_eq!(
            spiral_catalog_parse(r#"{"runtime":"2"}"#.to_owned(), vec![]).err(),
            Some(SpiralCatalogRefusal::NewerFormat)
        );
        assert_eq!(
            spiral_catalog_parse("{}".to_owned(), vec![]).err(),
            Some(SpiralCatalogRefusal::Unreadable)
        );

        let stored = parsed(&[]).titles_json();
        let title = |app_id: &str, language: &str| {
            spiral_catalog_template_title(
                stored.clone(),
                app_id.to_owned(),
                vec![language.to_owned()],
            )
        };
        assert_eq!(title("tpl-a", "en").as_deref(), Some("Dice"));
        assert_eq!(title("tpl-later", "en").as_deref(), Some("Пізніше"));
        assert_eq!(title("a", "en"), None);

        assert_eq!(spiral_catalog_max_bytes(), 4 * 1024 * 1024);
        let past = "x".repeat(usize::try_from(spiral_catalog_max_bytes()).unwrap() + 1);
        assert_eq!(
            spiral_catalog_parse(past, vec![]).err(),
            Some(SpiralCatalogRefusal::Unreadable)
        );

        let digest = spiral_app_artifact::digest(b"still");
        assert!(spiral_catalog_digest_matches(b"still".to_vec(), digest.to_uppercase()));
        assert!(!spiral_catalog_digest_matches(b"other".to_vec(), digest));
    }
}
