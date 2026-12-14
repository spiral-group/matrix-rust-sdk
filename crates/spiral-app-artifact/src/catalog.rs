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

//! The catalogue of ready posts, as `/catalog/index.json` lists it: what a
//! phone shows on its shelves, finds by a search, opens from a link and
//! titles a template's post with.
//!
//! `index.json` is written by `spiral-app-shell`'s `catalog:pack` and
//! served by our own server, so it is trusted to be ours, not to be
//! current: a newer catalogue may carry templates for a runtime this build
//! doesn't play, facts it doesn't know, or a format it can't read, and each
//! degrades rather than fails (decision 96). Fetching it, checking the HTTP
//! status and keeping the titles stay in the app.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use spiral_json::{Json, Members, Numbers, Style};
use unicode_normalization::{UnicodeNormalization as _, char::is_combining_mark};

use crate::{digest, effective_runtime, runtime_supported};

/// The catalogue format this build reads: `index.json`'s own `runtime`.
pub const CATALOG_FORMAT: &str = "1";

/// The language a catalogue's base `title`, `description` and section
/// `title` are written in: read last, after the app's languages and
/// [`FALLBACK_LANGUAGE`].
pub const BASE_LANGUAGE: &str = "uk";

/// The language read when none of the app's own is there, before
/// [`BASE_LANGUAGE`]: a reader of a language the catalogue isn't written in
/// sees the English the rest of the app shows them, not the Ukrainian.
pub const FALLBACK_LANGUAGE: &str = "en";

/// The languages a template's still is drawn in. A reader of any other sees
/// the English one.
pub const STILL_LANGUAGES: [&str; 3] = ["uk", "ru", "en"];

/// The introduction's fan, left, middle, right: three real posts with little
/// text. A catalogue without one of them takes the next template a shelf
/// holds in its place.
pub const INTRODUCTION: [&str; 3] = ["dots", "who-wheel", "sea-battle"];

/// The most a catalogue's text, or the titles kept from one, may weigh, in
/// bytes; past it, it is not read. Today's is about 60 KiB.
pub const MAX_CATALOG_BYTES: usize = 4 * 1024 * 1024;

/// The most facts a post's page shows: who it is for, then how it plays.
pub const MAX_FACTS: usize = 3;

/// The `app_id` prefix of a template published from the catalogue.
pub const TEMPLATE_APP_ID_PREFIX: &str = "tpl-";

/// The shelf a room of two sees first.
pub const TWO_SECTION: &str = "two";

/// The shelf any other room sees first.
pub const DECIDE_SECTION: &str = "decide";

/// Why `index.json` gives no catalogue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CatalogRefusal {
    /// Its format is newer than this build reads: an update, not an error.
    NewerFormat,
    /// It is not a catalogue: past [`MAX_CATALOG_BYTES`], not JSON as
    /// `spiral-json` reads it, not an object, or without a `runtime` string,
    /// a `sections` list or an `items` list.
    Unreadable,
}

impl fmt::Display for CatalogRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NewerFormat => "the catalogue's format is newer than this build reads",
            Self::Unreadable => "the catalogue can't be read",
        })
    }
}

impl std::error::Error for CatalogRefusal {}

/// Who a template is for: `players` in `index.json`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Players {
    /// `1`: each plays alone; the chat keeps the table.
    Solo,
    /// `2`: two take the seats, anyone in the chat can watch.
    Two,
    /// `2+`: the whole chat takes part.
    Group,
}

impl Players {
    fn from_wire(text: &str) -> Option<Self> {
        match text {
            "1" => Some(Self::Solo),
            "2" => Some(Self::Two),
            "2+" => Some(Self::Group),
            _ => None,
        }
    }
}

/// One fact on a post's page: who it is for, or how it plays. A closed set
/// (`catalog-facts.mjs` in `spiral-app-shell`): each app phrases it and
/// picks its icon; no template carries words for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Fact {
    /// `players` `1`.
    PlayersSolo,
    /// `players` `2`.
    PlayersTwo,
    /// `players` `2+`.
    PlayersGroup,
    /// A move or an answer stays hidden until everyone has chosen.
    Sealed,
    /// [`Fact::Sealed`] on a template for two: hidden until both have chosen.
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
    /// The agent fills it in first (the template `asks`).
    AgentFills,
    /// Everyone sees who chose what.
    Shown,
    /// Everyone adds their own to one shared thing.
    Together,
}

impl Fact {
    fn of_players(players: Players) -> Self {
        match players {
            Players::Solo => Self::PlayersSolo,
            Players::Two => Self::PlayersTwo,
            Players::Group => Self::PlayersGroup,
        }
    }

    /// A trait as `index.json` writes it, phrased for `players`.
    fn of_trait(name: &str, players: Option<Players>) -> Option<Self> {
        Some(match name {
            "sealed" if players == Some(Players::Two) => Self::SealedTwo,
            "sealed" => Self::Sealed,
            "secret" => Self::Secret,
            "turns" => Self::Turns,
            "live" => Self::Live,
            "sameForAll" => Self::SameForAll,
            "score" => Self::Score,
            "names" => Self::Names,
            "agentFills" => Self::AgentFills,
            "shown" => Self::Shown,
            "together" => Self::Together,
            _ => return None,
        })
    }
}

/// The still a card shows, as the catalogue serves it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Still {
    /// Its path under the catalogue's base.
    pub path: String,
    /// The hex SHA-256 the file must have, when the catalogue gives one
    /// ([`digest_matches`]).
    pub sha256: Option<String>,
    /// The language it is drawn in.
    pub language: String,
}

/// A template this build can run, in the reader's language.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogItem {
    /// Its id: what a catalogue link names, and its post's `app_id` after
    /// [`TEMPLATE_APP_ID_PREFIX`].
    pub id: String,
    /// Its title in the reader's language ([`Catalog::parse`]).
    pub title: String,
    /// Its description, the same way.
    pub description: String,
    /// What the agent asks first, the same way, for a template that is only
    /// a shape until someone fills it; such a template is never sent as it
    /// is. `None` for any other.
    pub ask: Option<String>,
    /// Its `aspect`, as written.
    pub aspect: String,
    /// The runtime it needs: `1` when it names none or a blank one.
    pub runtime: String,
    /// The path of its source: what a thread with the agent starts from.
    pub source: String,
    /// The path of the module to publish and run: the compiled `module` when
    /// the catalogue has one, else `source`.
    pub module: String,
    /// The hex SHA-256 [`CatalogItem::module`] must have, when the catalogue
    /// gives one for a compiled module.
    pub module_sha256: Option<String>,
    /// The path of its manifest: the text to pack as given.
    pub manifest: String,
    /// The still its card shows, `None` when it has none.
    pub still: Option<Still>,
    /// Its page's facts: players first, then its traits in the catalogue's
    /// order, each once, at most [`MAX_FACTS`]; only those this build knows.
    pub facts: Vec<Fact>,
    /// Whether the catalogue lists it as new: its card wears the badge.
    pub is_new: bool,
}

/// A shelf: a section of the catalogue with what this build runs of it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogSection {
    /// Its id.
    pub id: String,
    /// Its title in the reader's language.
    pub title: String,
    /// Its templates' ids, in order, each once: only templates this build
    /// runs, and never none (a section left with none is not a shelf).
    pub items: Vec<String>,
}

/// What a catalogue link's template id is to this build.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Resolution<'a> {
    /// A template it runs.
    Template(&'a CatalogItem),
    /// In the catalogue, for a runtime this build doesn't play: ask for an
    /// update rather than say it is gone.
    NeedsNewerApp,
    /// Not in the catalogue (any more).
    Unknown,
}

/// A catalogue read in the reader's languages.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Catalog {
    items: Vec<CatalogItem>,
    sections: Vec<CatalogSection>,
    needs_newer_build: BTreeSet<String>,
    new_ids: Vec<String>,
    titles: BTreeMap<String, BTreeMap<String, String>>,
    /// Each item's place in `items`, by id: every lookup is a map's.
    index: BTreeMap<String, usize>,
}

/// A template as `index.json` lists it, before the runnable filter.
struct Listed {
    id: String,
    title: String,
    titles: BTreeMap<String, String>,
    description: String,
    descriptions: BTreeMap<String, String>,
    asks: BTreeMap<String, String>,
    aspect: String,
    /// `None` when `runtime` is there and not a string: no runtime this
    /// build plays.
    runtime: Option<String>,
    source: String,
    module: Option<String>,
    module_sha256: Option<String>,
    manifest: String,
    stills: BTreeMap<String, String>,
    still_sha256: BTreeMap<String, String>,
    players: Option<Players>,
    traits: Vec<String>,
}

impl Catalog {
    /// Read `index.json` for a reader of `languages`: the app's resolved
    /// locales, filtered to the localizations it ships, best first (iOS's
    /// `Bundle.preferredLocalizations`). A title, a description and an ask
    /// are in the first of them the template has, else English
    /// ([`FALLBACK_LANGUAGE`]), else Ukrainian ([`BASE_LANGUAGE`]), else the
    /// first it has by language code: the app adds neither `en` nor `uk`
    /// itself. A language matches by its full code, then by its primary
    /// subtag (`uk-UA` reads as `uk`).
    ///
    /// Refused as [`CatalogRefusal::Unreadable`] past
    /// [`MAX_CATALOG_BYTES`], when it isn't one JSON object as `spiral-json`
    /// reads it (no member named twice), or its `runtime` isn't a string;
    /// as [`CatalogRefusal::NewerFormat`] when that string isn't
    /// [`CATALOG_FORMAT`]; and as unreadable again when `sections` or
    /// `items` isn't a list.
    ///
    /// Inside, nothing fails the catalogue. An item is read when it is an
    /// object whose `id` is a non-empty string and whose `title`,
    /// `description`, `aspect`, `source` and `manifest` are strings; any
    /// other is left out, and so is a later item with an id already read.
    /// A `runtime` that is `null` reads as absent, as a blank one does: `1`.
    /// Other optional fields of the wrong type read as absent, maps keep only
    /// their string values, and lists their strings. An item whose
    /// `runtime` (a blank one is `1`) this build doesn't play is no
    /// template here and resolves as [`Resolution::NeedsNewerApp`]; one
    /// whose `runtime` is not a string the same. A section is read when its
    /// `id` and `title` are strings and its `items` a list; it keeps the
    /// ids of templates this build runs, each once, and goes when none is
    /// left, as a later section with an id already read does.
    pub fn parse(text: &str, languages: &[String]) -> Result<Self, CatalogRefusal> {
        let root = read_object(text).ok_or(CatalogRefusal::Unreadable)?;
        let format =
            root.get("runtime").and_then(Json::as_str).ok_or(CatalogRefusal::Unreadable)?;
        if format != CATALOG_FORMAT {
            return Err(CatalogRefusal::NewerFormat);
        }
        let listed_sections =
            root.get("sections").and_then(Json::as_array).ok_or(CatalogRefusal::Unreadable)?;
        let listed_items =
            root.get("items").and_then(Json::as_array).ok_or(CatalogRefusal::Unreadable)?;

        let mut seen = BTreeSet::new();
        let mut listed = Vec::new();
        for item in listed_items {
            if let Some(item) = Listed::read(item)
                && seen.insert(item.id.clone())
            {
                listed.push(item);
            }
        }

        let titles = listed
            .iter()
            .map(|item| (item.id.clone(), with_base(&item.titles, &item.title)))
            .collect();

        let (runnable, newer): (Vec<_>, Vec<_>) = listed
            .into_iter()
            .partition(|item| item.runtime.as_deref().is_some_and(runtime_supported));
        let needs_newer_build = newer.into_iter().map(|item| item.id).collect();
        let runnable_ids: BTreeSet<&str> = runnable.iter().map(|item| item.id.as_str()).collect();

        let mut new_ids: Vec<String> = Vec::new();
        let mut is_new = BTreeSet::new();
        for id in root.get("new").map(strings).unwrap_or_default() {
            if runnable_ids.contains(id.as_str()) && is_new.insert(id.clone()) {
                new_ids.push(id);
            }
        }

        let mut sections: Vec<CatalogSection> = Vec::new();
        let mut section_ids = BTreeSet::new();
        for section in listed_sections {
            if let Some(section) = read_section(section, &runnable_ids, languages)
                && section_ids.insert(section.id.clone())
            {
                sections.push(section);
            }
        }

        let items: Vec<CatalogItem> = runnable
            .iter()
            .map(|item| item.localized(languages, is_new.contains(&item.id)))
            .collect();
        let index =
            items.iter().enumerate().map(|(place, item)| (item.id.clone(), place)).collect();

        Ok(Self { items, sections, needs_newer_build, new_ids, titles, index })
    }

    /// Every template this build runs, in the catalogue's order.
    pub fn items(&self) -> &[CatalogItem] {
        &self.items
    }

    /// The template this build runs with this id.
    pub fn item(&self, id: &str) -> Option<&CatalogItem> {
        self.index.get(id).and_then(|place| self.items.get(*place))
    }

    /// The shelves, as a room of `people` sees them: in a room of two the
    /// [`TWO_SECTION`] first, in any other the [`DECIDE_SECTION`] first, and
    /// the rest in the catalogue's order. `None`, or `0`, is an unknown
    /// count: the catalogue's own order.
    pub fn sections(&self, people: Option<u32>) -> Vec<&CatalogSection> {
        let first = match people {
            None | Some(0) => return self.sections.iter().collect(),
            Some(2) => TWO_SECTION,
            Some(_) => DECIDE_SECTION,
        };
        let (front, rest): (Vec<_>, Vec<_>) =
            self.sections.iter().partition(|section| section.id == first);
        front.into_iter().chain(rest).collect()
    }

    /// What a catalogue link's template id is to this build.
    pub fn resolve(&self, id: &str) -> Resolution<'_> {
        match self.item(id) {
            Some(item) => Resolution::Template(item),
            None if self.needs_newer_build.contains(id) => Resolution::NeedsNewerApp,
            None => Resolution::Unknown,
        }
    }

    /// The ids `index.json` lists for a runtime this build doesn't play.
    pub fn needs_newer_build(&self) -> &BTreeSet<String> {
        &self.needs_newer_build
    }

    /// What a search for `query` finds: the templates whose title or
    /// description, or the title of a shelf they are on, holds the query,
    /// case and diacritics aside ([`fold`]). Only on the shelf `section_id`
    /// when it names one, else on every shelf in the order a room of
    /// `people` sees them ([`Catalog::sections`]); each template once, where
    /// it is first found.
    ///
    /// `None` when the query is no search: blank, or nothing once folded.
    /// The app shows the shelves (or the chosen one) then. `Some` of an empty
    /// list is a search that found nothing.
    pub fn search(
        &self,
        query: &str,
        people: Option<u32>,
        section_id: Option<&str>,
    ) -> Option<Vec<&CatalogItem>> {
        let query = fold(query.trim());
        if query.is_empty() {
            return None;
        }
        let chosen = section_id.and_then(|id| self.sections.iter().find(|s| s.id == id));
        let shelves = chosen.map_or_else(|| self.sections(people), |section| vec![section]);

        let mut found: Vec<&CatalogItem> = Vec::new();
        let mut seen = BTreeSet::new();
        for section in shelves {
            let on_shelf = fold(&section.title).contains(&query);
            for item in section.items.iter().filter_map(|id| self.item(id)) {
                let matches = on_shelf
                    || fold(&item.title).contains(&query)
                    || fold(&item.description).contains(&query);
                if matches && seen.insert(item.id.as_str()) {
                    found.push(item);
                }
            }
        }
        Some(found)
    }

    /// The introduction's three, left, middle, right: [`INTRODUCTION`],
    /// each that no shelf holds replaced in its place by the next template
    /// the shelves hold (in the catalogue's order) that is not one of them.
    /// Fewer than three only when the shelves hold fewer.
    pub fn introduction(&self) -> Vec<&CatalogItem> {
        let held = self.shelved();
        let on_shelf: BTreeSet<&str> = held.iter().copied().collect();
        let mut spares = held.iter().filter(|id| !INTRODUCTION.contains(*id));
        INTRODUCTION
            .iter()
            .filter_map(|wanted| {
                if on_shelf.contains(wanted) { Some(*wanted) } else { spares.next().copied() }
            })
            .filter_map(|id| self.item(id))
            .collect()
    }

    /// The «New» slider's templates: `new` in its order, each once, only
    /// templates this build runs that a shelf holds.
    pub fn new_items(&self) -> Vec<&CatalogItem> {
        let held: BTreeSet<&str> = self.shelved().into_iter().collect();
        self.new_ids
            .iter()
            .filter(|id| held.contains(id.as_str()))
            .filter_map(|id| self.item(id))
            .collect()
    }

    /// The titles to keep for [`template_title`]: every template the
    /// catalogue lists, those this build can't run included (their posts are
    /// still titled), by id, each a map from language to title with the base
    /// title under [`BASE_LANGUAGE`] unless a translation is there. Compact
    /// JSON, keys sorted.
    pub fn titles_json(&self) -> String {
        let all = self
            .titles
            .iter()
            .map(|(id, titles)| (id.clone(), Json::Object(string_members(titles))))
            .collect();
        Json::Object(all).encode(Style::Content)
    }

    /// Every id a shelf holds, each once, in the catalogue's order.
    fn shelved(&self) -> Vec<&str> {
        let mut seen = BTreeSet::new();
        let mut held = Vec::new();
        for id in self.sections.iter().flat_map(|section| &section.items) {
            if seen.insert(id.as_str()) {
                held.push(id.as_str());
            }
        }
        held
    }
}

impl Listed {
    fn read(item: &Json) -> Option<Self> {
        let item = item.as_object()?;
        let text = |key: &str| item.get(key).and_then(Json::as_str).map(ToOwned::to_owned);
        let id = text("id").filter(|id| !id.is_empty())?;
        let digests = item.get("sha256").and_then(Json::as_object);
        let module = text("module");
        Some(Self {
            title: text("title")?,
            description: text("description")?,
            aspect: text("aspect")?,
            source: text("source")?,
            manifest: text("manifest")?,
            titles: map(item.get("titles")),
            descriptions: map(item.get("descriptions")),
            asks: map(item.get("asks")),
            runtime: match item.get("runtime") {
                None | Some(Json::Null) => Some(String::new()),
                Some(runtime) => runtime.as_str().map(ToOwned::to_owned),
            },
            module_sha256: module.as_ref().and(
                digests
                    .and_then(|digests| digests.get("module"))
                    .and_then(Json::as_str)
                    .map(ToOwned::to_owned),
            ),
            module,
            stills: map(item.get("stills")),
            still_sha256: map(digests.and_then(|digests| digests.get("stills"))),
            players: item.get("players").and_then(Json::as_str).and_then(Players::from_wire),
            traits: item.get("traits").map(strings).unwrap_or_default(),
            id,
        })
    }

    fn localized(&self, languages: &[String], is_new: bool) -> CatalogItem {
        let title = pick(languages, &with_base(&self.titles, &self.title)).unwrap_or_default();
        let description =
            pick(languages, &with_base(&self.descriptions, &self.description)).unwrap_or_default();
        CatalogItem {
            id: self.id.clone(),
            title,
            description,
            ask: pick(languages, &self.asks),
            aspect: self.aspect.clone(),
            runtime: effective_runtime(self.runtime.as_deref().unwrap_or_default()).to_owned(),
            source: self.source.clone(),
            module: self.module.clone().unwrap_or_else(|| self.source.clone()),
            module_sha256: self.module_sha256.clone(),
            manifest: self.manifest.clone(),
            still: self.still(languages),
            facts: self.facts(),
            is_new,
        }
    }

    /// The still for `languages`: the first of them the catalogue draws
    /// stills in ([`STILL_LANGUAGES`]), else English; when the template has
    /// none in that language, its English one, else the first it has by
    /// language code.
    fn still(&self, languages: &[String]) -> Option<Still> {
        let wanted = first_language(languages, |code| STILL_LANGUAGES.contains(&code))
            .unwrap_or_else(|| FALLBACK_LANGUAGE.to_owned());
        let language = [wanted.as_str(), FALLBACK_LANGUAGE]
            .into_iter()
            .find(|language| self.stills.contains_key(*language))
            .or_else(|| self.stills.keys().next().map(String::as_str))?;
        Some(Still {
            path: self.stills.get(language)?.clone(),
            sha256: self.still_sha256.get(language).cloned(),
            language: language.to_owned(),
        })
    }

    fn facts(&self) -> Vec<Fact> {
        let mut facts: Vec<Fact> = self.players.map(Fact::of_players).into_iter().collect();
        for name in &self.traits {
            if let Some(fact) = Fact::of_trait(name, self.players)
                && !facts.contains(&fact)
            {
                facts.push(fact);
            }
        }
        facts.truncate(MAX_FACTS);
        facts
    }
}

fn read_section(
    section: &Json,
    runnable: &BTreeSet<&str>,
    languages: &[String],
) -> Option<CatalogSection> {
    let section = section.as_object()?;
    let id = section.get("id").and_then(Json::as_str)?;
    let title = section.get("title").and_then(Json::as_str)?;
    let listed = section.get("items")?.as_array()?;
    let mut items: Vec<String> = Vec::new();
    let mut seen = BTreeSet::new();
    for id in listed.iter().filter_map(Json::as_str) {
        if runnable.contains(id) && seen.insert(id) {
            items.push(id.to_owned());
        }
    }
    if items.is_empty() {
        return None;
    }
    let title = pick(languages, &with_base(&map(section.get("titles")), title))?;
    Some(CatalogSection { id: id.to_owned(), title, items })
}

/// The title kept for a catalogue template's post: `app_id` is
/// [`TEMPLATE_APP_ID_PREFIX`] and an id `stored` (what
/// [`Catalog::titles_json`] gave) holds with a [`BASE_LANGUAGE`] title, in
/// the first of `languages` it has, else English, else the base title, as
/// [`Catalog::parse`] picks one. `None` for any other `app_id`, an id not kept,
/// or `stored` past [`MAX_CATALOG_BYTES`] or not a JSON object: the post's own
/// title stands.
pub fn template_title(stored: &str, app_id: &str, languages: &[String]) -> Option<String> {
    let id = app_id.strip_prefix(TEMPLATE_APP_ID_PREFIX)?;
    let titles = map(read_object(stored)?.get(id));
    if !titles.contains_key(BASE_LANGUAGE) {
        return None;
    }
    pick(languages, &titles)
}

/// Whether a file fetched from the catalogue is the one it describes: its
/// SHA-256 is `expected`, a hex digest, compared case aside. For a module
/// and a still alike; a file that is not is treated as missing.
pub fn digest_matches(bytes: &[u8], expected: &str) -> bool {
    digest(bytes).eq_ignore_ascii_case(expected)
}

/// Text as a search compares it: compatibility-decomposed (NFKD), lowercased
/// character by character, `ß` read as `ss` and `ς` as `σ`, every mark
/// (General_Category M) taken out. So case, accents, the breve of `й` and
/// the diaeresis of `ї`, and full-width forms all match their plain letters.
pub fn fold(text: &str) -> String {
    let mut folded = String::with_capacity(text.len());
    for character in text.nfkd().flat_map(char::to_lowercase) {
        match character {
            'ß' => folded.push_str("ss"),
            'ς' => folded.push('σ'),
            mark if is_combining_mark(mark) => {}
            other => folded.push(other),
        }
    }
    folded
}

/// The text of the first of `languages` that `texts` holds
/// ([`first_language`]), else its [`FALLBACK_LANGUAGE`], else its
/// [`BASE_LANGUAGE`], else the first it holds by language code. `None` when
/// it holds none.
fn pick(languages: &[String], texts: &BTreeMap<String, String>) -> Option<String> {
    first_language(languages, |code| texts.contains_key(code))
        .and_then(|code| texts.get(&code))
        .or_else(|| texts.get(FALLBACK_LANGUAGE))
        .or_else(|| texts.get(BASE_LANGUAGE))
        .or_else(|| texts.values().next())
        .cloned()
}

/// The first of `languages` that `has`, by its full code, then by its
/// primary subtag in lowercase (the part before `-` or `_`: `uk-UA` and
/// `uk_UA` read as `uk`): the code it has it under.
fn first_language(languages: &[String], has: impl Fn(&str) -> bool) -> Option<String> {
    languages.iter().find_map(|language| {
        if has(language) {
            return Some(language.clone());
        }
        let primary = language.split(['-', '_']).next().unwrap_or_default().to_ascii_lowercase();
        has(&primary).then_some(primary)
    })
}

/// The translations, with `base` under [`BASE_LANGUAGE`] unless one is there.
fn with_base(translations: &BTreeMap<String, String>, base: &str) -> BTreeMap<String, String> {
    let mut all = translations.clone();
    all.entry(BASE_LANGUAGE.to_owned()).or_insert_with(|| base.to_owned());
    all
}

/// One JSON object as `spiral-json` reads it, within [`MAX_CATALOG_BYTES`].
fn read_object(text: &str) -> Option<Members> {
    if text.len() > MAX_CATALOG_BYTES {
        return None;
    }
    match Json::parse(text, Numbers::AsWritten)? {
        Json::Object(members) => Some(members),
        _ => None,
    }
}

/// An object's string members; anything else, or no object, is none.
fn map(value: Option<&Json>) -> BTreeMap<String, String> {
    value
        .and_then(Json::as_object)
        .into_iter()
        .flatten()
        .filter_map(|(key, value)| Some((key.clone(), value.as_str()?.to_owned())))
        .collect()
}

/// A list's strings; anything else in it, or no list, is none.
fn strings(value: &Json) -> Vec<String> {
    value
        .as_array()
        .unwrap_or_default()
        .iter()
        .filter_map(Json::as_str)
        .map(ToOwned::to_owned)
        .collect()
}

fn string_members(texts: &BTreeMap<String, String>) -> Members {
    texts.iter().map(|(key, text)| (key.clone(), Json::String(text.clone()))).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn languages(codes: &[&str]) -> Vec<String> {
        codes.iter().map(|code| (*code).to_owned()).collect()
    }

    const INDEX: &str = r#"{
        "version": 1, "runtime": "1", "new": ["b", "zz", "b", 7, "newer"],
        "sections": [
            {"id": "decide", "title": "Вирішити", "titles": {"en": "Decide"}, "items": ["a", "newer", 3]},
            {"id": "two", "title": "Вдвох", "titles": {"en": "For two"}, "items": ["b", "b"]},
            {"id": "gone", "title": "Нове", "items": ["newer"]}
        ],
        "items": [
            {"id": "a", "title": "Кубик", "titles": {"en": "Dice", "ru": "Кубик"}, "description": "Кидок",
             "aspect": "1:1", "source": "a/app.jsx", "module": "a/app.js", "manifest": "a/manifest.json",
             "stills": {"uk": "a/still.uk.jpg", "en": "a/still.en.jpg"},
             "sha256": {"module": "aa", "stills": {"en": "ee"}},
             "players": "2", "traits": ["sealed", "turns", 5, "sealed", "unknown", "score", "live"]},
            {"id": "b", "title": "Голосування", "description": "Оберіть", "aspect": "3:4",
             "source": "b/app.jsx", "manifest": "b/manifest.json", "asks": {"en": "What?", "uk": "Що?"},
             "runtime": "1.1"},
            {"id": "newer", "title": "Нове", "description": "", "aspect": "1:1", "source": "n.jsx",
             "manifest": "n.json", "runtime": "2"},
            {"id": "a", "title": "Друге", "description": "", "aspect": "1:1", "source": "", "manifest": ""},
            {"title": "Без id"}
        ]
    }"#;

    #[test]
    fn a_catalogue_reads_what_this_build_runs() {
        let catalog = Catalog::parse(INDEX, &languages(&["en-GB"])).unwrap();
        let ids: Vec<&str> = catalog.items().iter().map(|item| item.id.as_str()).collect();
        assert_eq!(ids, ["a", "b"]);
        let a = catalog.item("a").unwrap();
        assert_eq!((a.title.as_str(), a.description.as_str()), ("Dice", "Кидок"));
        assert_eq!(a.module, "a/app.js");
        assert_eq!(a.module_sha256.as_deref(), Some("aa"));
        assert_eq!(
            a.still,
            Some(Still {
                path: "a/still.en.jpg".to_owned(),
                sha256: Some("ee".to_owned()),
                language: "en".to_owned()
            })
        );
        assert_eq!(a.facts, [Fact::PlayersTwo, Fact::SealedTwo, Fact::Turns]);
        assert!(!a.is_new);
        let b = catalog.item("b").unwrap();
        assert_eq!((b.module.as_str(), b.module_sha256.as_deref()), ("b/app.jsx", None));
        assert_eq!(b.ask.as_deref(), Some("What?"));
        assert!(b.is_new);
        assert_eq!(b.runtime, "1.1");

        assert_eq!(catalog.resolve("newer"), Resolution::NeedsNewerApp);
        assert_eq!(catalog.resolve("zz"), Resolution::Unknown);
        assert_eq!(catalog.resolve("a"), Resolution::Template(a));

        let shelves: Vec<&str> = catalog.sections(None).iter().map(|s| s.id.as_str()).collect();
        assert_eq!(shelves, ["decide", "two"]);
        let shelves: Vec<&str> = catalog.sections(Some(2)).iter().map(|s| s.id.as_str()).collect();
        assert_eq!(shelves, ["two", "decide"]);
        assert_eq!(catalog.sections(None)[1].items, ["b"]);
        assert_eq!(catalog.new_items(), [b]);
    }

    #[test]
    fn the_language_falls_back_to_english_then_the_base_then_any() {
        let pick = |codes: &[&str], texts: &[(&str, &str)]| {
            let texts = texts.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect();
            pick(&languages(codes), &texts)
        };
        assert_eq!(pick(&["ru"], &[("uk", "у"), ("en", "e")]).as_deref(), Some("e"));
        assert_eq!(pick(&["de"], &[("uk", "у"), ("ru", "р")]).as_deref(), Some("у"));
        assert_eq!(pick(&["uk-UA"], &[("uk", "у"), ("en", "e")]).as_deref(), Some("у"));
        assert_eq!(pick(&["UK_ua"], &[("uk", "у"), ("en", "e")]).as_deref(), Some("у"));
        assert_eq!(pick(&["de"], &[("ru", "р"), ("en", "e")]).as_deref(), Some("e"));
        assert_eq!(pick(&["de"], &[("ru", "р"), ("pl", "p")]).as_deref(), Some("p"));
        assert_eq!(pick(&["de"], &[]), None);
    }

    #[test]
    fn a_search_folds_case_and_marks() {
        assert_eq!(fold("ÉCOLE Straße ΣΟΦΟΣ"), "ecole strasse σοφοσ");
        assert_eq!(fold("Йод Їжак ﬁ ＡＢ"), "иод іжак fi ab");
        let catalog = Catalog::parse(INDEX, &languages(&["uk"])).unwrap();
        let found = |query: &str, section: Option<&str>| {
            catalog
                .search(query, None, section)
                .map(|found| found.iter().map(|item| item.id.clone()).collect::<Vec<_>>())
        };
        assert_eq!(found("  ", None), None);
        assert_eq!(found("КУБ", None), Some(vec!["a".to_owned()]));
        assert_eq!(found("вдвох", None), Some(vec!["b".to_owned()]));
        assert_eq!(found("о", Some("two")), Some(vec!["b".to_owned()]));
        assert_eq!(found("xyz", None), Some(vec![]));
    }

    #[test]
    fn what_is_not_a_catalogue_is_refused() {
        let refused = |text: &str| Catalog::parse(text, &[]).err();
        assert_eq!(refused(r#"{"runtime":"2"}"#), Some(CatalogRefusal::NewerFormat));
        assert_eq!(
            refused(r#"{"runtime":1,"sections":[],"items":[]}"#),
            Some(CatalogRefusal::Unreadable)
        );
        assert_eq!(
            refused(r#"{"runtime":"1","sections":{},"items":[]}"#),
            Some(CatalogRefusal::Unreadable)
        );
        assert_eq!(
            refused(r#"{"runtime":"1","runtime":"1","sections":[],"items":[]}"#),
            Some(CatalogRefusal::Unreadable)
        );
        assert_eq!(refused("[]"), Some(CatalogRefusal::Unreadable));
        assert_eq!(refused(r#"{"runtime":"1","sections":[],"items":[]}"#), None);
    }

    #[test]
    fn a_template_post_is_titled_from_the_kept_titles() {
        let catalog = Catalog::parse(INDEX, &[]).unwrap();
        let stored = catalog.titles_json();
        assert!(stored.contains(r#""newer":{"uk":"Нове"}"#), "{stored}");
        let title =
            |app_id: &str, codes: &[&str]| template_title(&stored, app_id, &languages(codes));
        assert_eq!(title("tpl-a", &["en"]).as_deref(), Some("Dice"));
        assert_eq!(title("tpl-a", &["de"]).as_deref(), Some("Dice"));
        assert_eq!(title("tpl-a", &["uk"]).as_deref(), Some("Кубик"));
        assert_eq!(title("tpl-newer", &["en"]).as_deref(), Some("Нове"));
        assert_eq!(title("a", &["en"]), None);
        assert_eq!(title("tpl-zz", &["en"]), None);
        assert_eq!(template_title("{", "tpl-a", &[]), None);
    }

    #[test]
    fn a_digest_matches_case_aside() {
        let expected = digest(b"x");
        assert!(digest_matches(b"x", &expected));
        assert!(digest_matches(b"x", &expected.to_ascii_uppercase()));
        assert!(!digest_matches(b"y", &expected));
        assert!(!digest_matches(b"x", ""));
    }
}
