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

//! What must hold of the feed beside the vectors.

use std::collections::HashMap;

use proptest::{collection::vec, prelude::*, sample::select};
use spiral_platform::{
    FailureCode,
    connection::ConnectionState,
    feed::{
        Badge, CommentValues, CreateCommentAnswer, CreatePostAnswer, Delivery, FeedCore,
        FeedEffect, FeedList, FeedListValues, FeedTicket, LikeOutcome, Likes, NEW_POSTS_CAP,
        NEW_POSTS_KEPT, PostAnswer, PostValues,
    },
    wire::{Counts, FeedChange, PostState},
};

const ME: &str = "@me:spiral.md";
const ANN: &str = "@ann:spiral.md";
/// `p2` is the person's own.
const POSTS: [&str; 4] = ["p4", "p3", "p2", "p1"];

fn post(id: &str) -> PostValues {
    let is_author = id == "p2";
    PostValues {
        id: id.to_owned(),
        author_id: if is_author { ME } else { ANN }.to_owned(),
        is_author,
        state: PostState::Visible,
        counts: Counts::default(),
        liked: false,
        hidden: false,
    }
}

fn lists() -> [FeedList; 4] {
    let author = |author: &str| FeedList::Author(author.to_owned());
    [FeedList::Latest, FeedList::OwnPosts, author(ANN), author(ME)]
}

fn ids(ids: &[&str]) -> Vec<String> {
    ids.iter().map(|id| (*id).to_owned()).collect()
}

/// Every post and list as a page gives them.
fn read_everything(core: &mut FeedCore) {
    core.upsert(POSTS.map(post));
    core.set_list(FeedList::Latest, ids(&POSTS), None);
    core.set_list(FeedList::OwnPosts, ids(&["p2"]), None);
    core.set_list(FeedList::Author(ANN.to_owned()), ids(&["p4", "p3", "p1"]), None);
    core.set_list(FeedList::Author(ME.to_owned()), ids(&["p2"]), None);
}

fn feed() -> FeedCore {
    let mut core = FeedCore::new(ME);
    read_everything(&mut core);
    core
}

type Values = (Vec<PostValues>, Vec<Option<FeedListValues>>, Vec<bool>);

/// The posts, the lists and which of them are stale.
fn values(core: &FeedCore) -> Values {
    (
        POSTS.iter().filter_map(|id| core.post(id)).cloned().collect(),
        lists().iter().map(|list| core.list(list).cloned()).collect(),
        lists().iter().map(|list| core.is_stale(list)).collect(),
    )
}

fn ticket(effect: &FeedEffect) -> FeedTicket {
    match effect {
        FeedEffect::ReadList { ticket, .. }
        | FeedEffect::ReadPost { ticket, .. }
        | FeedEffect::ReadBadge { ticket, .. }
        | FeedEffect::CreatePost { ticket, .. }
        | FeedEffect::CreateComment { ticket, .. } => *ticket,
        FeedEffect::SaveDraft { .. } | FeedEffect::DeleteDraft { .. } => {
            panic!("{effect:?} has no ticket")
        }
    }
}

fn counts(post: &str, likes: i64) -> FeedChange {
    let counts = Counts { likes, comments: likes * 2, shares: 0 };
    FeedChange::Counts { post: post.to_owned(), counts }
}

fn state(post: &str, state: &str) -> FeedChange {
    FeedChange::PostState { post: post.to_owned(), state: PostState::from(state) }
}

fn updated(post: &str) -> FeedChange {
    FeedChange::PostUpdated { post: post.to_owned() }
}

fn published(post: &str) -> FeedChange {
    FeedChange::PostPublished { post: post.to_owned(), author: ANN.to_owned() }
}

fn any_post() -> impl Strategy<Value = String> {
    select(POSTS.to_vec()).prop_map(str::to_owned)
}

fn any_change() -> impl Strategy<Value = FeedChange> {
    prop_oneof![
        (any_post(), select(vec!["visible", "held", "hidden_author", "removed", "gone", "newer"]))
            .prop_map(|(post, to)| state(&post, to)),
        any_post().prop_map(|post| published(&post)),
        any_post().prop_map(|post| updated(&post)),
        (any_post(), 0..5i64).prop_map(|(post, likes)| counts(&post, likes)),
        any_post().prop_map(|post| FeedChange::CommentAdded { post, comment: None }),
        (any_post(), any::<bool>())
            .prop_map(|(post, liked)| FeedChange::ViewerLike { post, liked }),
        any_post().prop_map(|post| FeedChange::Hidden { post }),
        any_post().prop_map(|post| FeedChange::Unhidden { post }),
        Just(FeedChange::Blocks),
        Just(FeedChange::Activity),
        Just(FeedChange::Notice),
    ]
}

/// What the stream said of each post last.
fn said(changes: &[FeedChange]) -> HashMap<&str, PostValues> {
    let mut said: HashMap<_, _> = POSTS.map(|id| (id, post(id))).into();
    for change in changes {
        match change {
            FeedChange::PostState { post, state } => {
                said.get_mut(post.as_str()).unwrap().state = state.clone();
            }
            FeedChange::Counts { post, counts } => {
                said.get_mut(post.as_str()).unwrap().counts = *counts;
            }
            FeedChange::ViewerLike { post, liked } => {
                said.get_mut(post.as_str()).unwrap().liked = *liked;
            }
            FeedChange::Hidden { post } => said.get_mut(post.as_str()).unwrap().hidden = true,
            FeedChange::Unhidden { post } => said.get_mut(post.as_str()).unwrap().hidden = false,
            _ => {}
        }
    }
    said
}

proptest! {
    /// The values are what the stream said last, whatever came before, and a
    /// page that was read before any of it changes none of them.
    #[test]
    fn test_the_last_word_stays(changes in vec(any_change(), 0..40)) {
        let mut core = feed();
        core.apply(changes.clone());
        let said = said(&changes);
        for _ in 0..2 {
            for id in POSTS {
                prop_assert_eq!(core.post(id), said.get(id));
            }
            for (list, values) in lists().iter().zip(values(&core).1) {
                for id in values.unwrap().ids {
                    let post = core.post(&id).unwrap();
                    let is_listed = match list {
                        // As on iOS, a post of the person's own that went stays
                        // in their list until the next read of it.
                        FeedList::OwnPosts => true,
                        _ => post.state == PostState::Visible && !post.hidden,
                    };
                    prop_assert!(is_listed, "{id} in {list:?}");
                }
            }
            // The page that was in flight.
            read_everything(&mut core);
        }
    }

    /// A frame delivered again changes no value. (What is stale may be more:
    /// a read too many, never one too few.)
    #[test]
    fn test_a_frame_delivered_again_changes_nothing(before in vec(any_change(), 0..10), frame in vec(any_change(), 0..10)) {
        let mut core = feed();
        core.apply(before);
        core.apply(frame.clone());
        let once = values(&core);
        core.apply(frame);
        let twice = values(&core);
        prop_assert_eq!(&twice.0, &once.0);
        prop_assert_eq!(&twice.1, &once.1);
        for (once, twice) in once.2.iter().zip(&twice.2) {
            prop_assert!(twice >= once);
        }
    }

    /// How the server cut the changes into frames does not matter.
    #[test]
    fn test_any_cut_into_frames_is_the_same(changes in vec(any_change(), 0..30), size in 1usize..6) {
        let mut whole = feed();
        whole.show_list(FeedList::Latest, 1);
        let mut cut = feed();
        cut.show_list(FeedList::Latest, 1);
        let whole_effects = whole.apply(changes.clone());
        let mut cut_effects = Vec::new();
        for frame in changes.chunks(size) {
            cut_effects.extend(cut.apply(frame.to_vec()));
        }
        prop_assert_eq!(values(&cut), values(&whole));
        prop_assert_eq!(cut.new_posts_count(), whole.new_posts_count());
        prop_assert_eq!(cut_effects, whole_effects);
    }

    /// Changes of different posts don't see each other.
    #[test]
    fn test_changes_of_different_posts_commute(changes in vec(any_change(), 0..30)) {
        let post_of = |change: &FeedChange| match change {
            FeedChange::PostPublished { post, .. }
            | FeedChange::PostState { post, .. }
            | FeedChange::PostUpdated { post }
            | FeedChange::Counts { post, .. }
            | FeedChange::CommentAdded { post, .. }
            | FeedChange::CommentRemoved { post, .. }
            | FeedChange::ViewerLike { post, .. }
            | FeedChange::Hidden { post }
            | FeedChange::Unhidden { post } => post.clone(),
            FeedChange::Blocks | FeedChange::Activity | FeedChange::Notice => String::new(),
        };
        let mut sorted = changes.clone();
        sorted.sort_by_key(post_of);
        let mut core = feed();
        core.apply(changes);
        let mut other = feed();
        other.apply(sorted);
        prop_assert_eq!(values(&core), values(&other));
        prop_assert_eq!(core.new_posts_count(), other.new_posts_count());
    }
}

/// Something that happens to the feed.
#[derive(Clone, Debug)]
enum Op {
    Apply(Vec<FeedChange>),
    Everything,
    Connection(ConnectionState),
    ShowList(FeedList, u64),
    StopList(FeedList, u64),
    ShowPost(String, u64),
    StopPost(String, u64),
    ReadEverything,
    BeginLike(String),
    EndLike(String, bool),
    SetHidden(String, bool),
    RemovePost(String),
    Publish(String),
    Retry(String),
    Discard(String),
    Comment(String, String),
    RemoveComment(String, String),
    /// Every request on its way is lost.
    Abandon,
    /// Answers a request on its way: the index, and how.
    Answer(prop::sample::Index, u8),
}

fn any_op() -> impl Strategy<Value = Op> {
    let key = || select(vec!["k1", "k2"]).prop_map(str::to_owned);
    let list = || {
        select(vec![
            FeedList::Latest,
            FeedList::OwnPosts,
            FeedList::Author(ANN.to_owned()),
            FeedList::Comments("p3".to_owned()),
            FeedList::Activity,
            FeedList::Notices,
        ])
    };
    let connection = select(vec![
        ConnectionState::Live,
        ConnectionState::Refused,
        ConnectionState::Waiting { attempt: 1, offline: true },
    ]);
    prop_oneof![
        4 => vec(any_change(), 0..4).prop_map(Op::Apply),
        1 => Just(Op::Everything),
        1 => connection.prop_map(Op::Connection),
        2 => (list(), 0..2u64).prop_map(|(list, owner)| Op::ShowList(list, owner)),
        1 => (list(), 0..2u64).prop_map(|(list, owner)| Op::StopList(list, owner)),
        2 => (any_post(), 0..2u64).prop_map(|(post, owner)| Op::ShowPost(post, owner)),
        1 => (any_post(), 0..2u64).prop_map(|(post, owner)| Op::StopPost(post, owner)),
        1 => Just(Op::ReadEverything),
        1 => any_post().prop_map(Op::BeginLike),
        1 => (any_post(), any::<bool>()).prop_map(|(post, answered)| Op::EndLike(post, answered)),
        1 => (any_post(), any::<bool>()).prop_map(|(post, hidden)| Op::SetHidden(post, hidden)),
        1 => any_post().prop_map(Op::RemovePost),
        1 => key().prop_map(Op::Publish),
        1 => key().prop_map(Op::Retry),
        1 => key().prop_map(Op::Discard),
        1 => (key(), any_post()).prop_map(|(key, post)| Op::Comment(key, post)),
        1 => (key(), any_post()).prop_map(|(comment, post)| Op::RemoveComment(comment, post)),
        1 => Just(Op::Abandon),
        6 => (any::<prop::sample::Index>(), any::<u8>()).prop_map(|(at, how)| Op::Answer(at, how)),
    ]
}

/// A feed with the requests it waits for.
struct Driven {
    core: FeedCore,
    waiting: Vec<FeedEffect>,
}

impl Driven {
    fn take(&mut self, effects: Vec<FeedEffect>) -> Result<(), TestCaseError> {
        for effect in effects {
            if matches!(effect, FeedEffect::SaveDraft { .. } | FeedEffect::DeleteDraft { .. }) {
                continue;
            }
            // One read of a thing at a time.
            let is_same = |other: &FeedEffect| match (other, &effect) {
                (FeedEffect::ReadList { list, .. }, FeedEffect::ReadList { list: other, .. }) => {
                    list == other
                }
                (FeedEffect::ReadPost { post, .. }, FeedEffect::ReadPost { post: other, .. }) => {
                    post == other
                }
                (
                    FeedEffect::ReadBadge { badge, .. },
                    FeedEffect::ReadBadge { badge: other, .. },
                ) => badge == other,
                _ => false,
            };
            prop_assert!(!self.waiting.iter().any(is_same), "{effect:?} twice");
            self.waiting.push(effect);
        }
        Ok(())
    }

    fn answer(&mut self, effect: &FeedEffect, how: u8) -> Vec<FeedEffect> {
        let core = &mut self.core;
        let failure = || FailureCode::new("transport");
        match effect {
            FeedEffect::ReadList { ticket, .. } => core.finish_list(*ticket, how.is_multiple_of(2)),
            FeedEffect::ReadPost { post: id, ticket } => {
                let answer = match how % 3 {
                    0 => PostAnswer::Read(post(id)),
                    1 => PostAnswer::NotFound,
                    _ => PostAnswer::Failed,
                };
                core.finish_post(*ticket, answer)
            }
            FeedEffect::ReadBadge { ticket, .. } => {
                core.finish_badge(*ticket, how.is_multiple_of(2))
            }
            FeedEffect::CreatePost { ticket, .. } => {
                let answer = match how % 3 {
                    0 => CreatePostAnswer::Made(post("p2")),
                    1 => CreatePostAnswer::KeyReused {
                        new_key: format!("new-{}", u64::from(*ticket)),
                    },
                    _ => CreatePostAnswer::Failed(failure()),
                };
                core.finish_create_post(*ticket, answer)
            }
            FeedEffect::CreateComment { key, ticket, .. } => {
                let comment = CommentValues { id: key.clone(), is_visible: true, reply_to: None };
                let answer = match how % 2 {
                    0 => CreateCommentAnswer::Made(comment),
                    _ => CreateCommentAnswer::Failed(failure()),
                };
                core.finish_create_comment(*ticket, answer);
                Vec::new()
            }
            FeedEffect::SaveDraft { .. } | FeedEffect::DeleteDraft { .. } => Vec::new(),
        }
    }

    fn perform(&mut self, op: Op) -> Result<(), TestCaseError> {
        let core = &mut self.core;
        let effects = match op {
            Op::Apply(changes) => core.apply(changes),
            Op::Everything => core.mark_everything_stale(),
            Op::Connection(state) => core.set_connection(state),
            Op::ShowList(list, owner) => core.show_list(list, owner),
            Op::StopList(list, owner) => {
                core.stop_showing_list(&list, owner);
                Vec::new()
            }
            Op::ShowPost(post, owner) => core.show_post(&post, owner),
            Op::StopPost(post, owner) => {
                core.stop_showing_post(&post, owner);
                Vec::new()
            }
            Op::ReadEverything => {
                read_everything(core);
                Vec::new()
            }
            Op::BeginLike(post) => {
                core.begin_like(&post);
                Vec::new()
            }
            Op::EndLike(post, is_answered) => {
                let likes = Likes { likes: 1, liked: true };
                let outcome = if is_answered {
                    LikeOutcome::Answered(likes)
                } else {
                    LikeOutcome::Refused { rollback: likes }
                };
                core.end_like(&post, outcome)
            }
            Op::SetHidden(post, hidden) => core.set_hidden(&post, hidden),
            Op::RemovePost(post) => core.remove_post(&post),
            Op::Publish(key) => core.publish(&key),
            Op::Retry(key) => core.retry_post(&key),
            Op::Discard(key) => core.discard_post(&key),
            Op::Comment(key, post) => core.send_comment(&key, &post),
            Op::RemoveComment(comment, post) => {
                core.remove_comment(&comment, &post);
                Vec::new()
            }
            Op::Abandon => {
                let lost = std::mem::take(&mut self.waiting);
                let effects = self.core.abandon_requests();
                // They come after all: ignored.
                for effect in lost {
                    prop_assert_eq!(self.answer(&effect, 0), []);
                }
                let mut pending = self.core.pending_posts().iter();
                prop_assert!(pending.all(|post| post.delivery != Delivery::Sending));
                effects
            }
            Op::Answer(at, how) => {
                if self.waiting.is_empty() {
                    return Ok(());
                }
                let effect = self.waiting.remove(at.index(self.waiting.len()));
                let effects = self.answer(&effect, how);
                // Answered again: ignored.
                prop_assert_eq!(self.answer(&effect, how), []);
                effects
            }
        };
        self.take(effects)
    }
}

proptest! {
    /// Whatever happens in whatever order: no panic, one read of a thing at a
    /// time, no count below zero; and once every request is answered nothing
    /// is on its way and the line at the top is gone.
    #[test]
    fn test_everything_settles(ops in vec(any_op(), 0..80), cap in select(vec![2, 100])) {
        let mut driven =
            Driven { core: FeedCore::with_facts_cap(ME, cap), waiting: Vec::new() };
        for op in ops {
            driven.perform(op)?;
            for id in POSTS {
                if let Some(post) = driven.core.post(id) {
                    prop_assert!(post.counts.comments >= 0);
                }
            }
        }
        driven.perform(Op::Connection(ConnectionState::Live))?;
        for _ in 0..100 {
            let Some(effect) = driven.waiting.pop() else { break };
            let effects = driven.answer(&effect, 0);
            driven.take(effects)?;
        }
        prop_assert!(driven.waiting.is_empty(), "{:?}", driven.waiting);
        prop_assert_eq!(driven.core.status(), None);
        for pending in driven.core.pending_posts() {
            prop_assert_ne!(&pending.delivery, &Delivery::Sending);
        }
        prop_assert!(driven.core.pending_comments().iter().all(|pending| pending.delivery != Delivery::Sending));
    }
}

#[test]
fn test_a_refused_like_goes_back_over_what_was_said_before_it() {
    let mut core = feed();
    core.apply([counts("p3", 2)]);
    core.begin_like("p3");
    core.set_likes("p3", Likes { likes: 6, liked: true });
    let rollback = Likes { likes: 5, liked: false };
    core.end_like("p3", LikeOutcome::Refused { rollback });
    let post = core.post("p3").unwrap();
    assert_eq!((post.counts.likes, post.liked), (5, false));
}

/// The person likes here while their other device unlikes, or the reverse:
/// the heart keeps the tap until its answer, then shows what the stream said
/// since the tap began, which the server ordered after the tap or not.
#[test]
fn test_another_device_s_like_during_a_like_wins_when_the_like_ends() {
    for answered in [true, false] {
        for other in [true, false] {
            let mut core = feed();
            core.begin_like("p3");
            core.set_likes("p3", Likes { likes: 1, liked: true });
            core.apply([FeedChange::ViewerLike { post: "p3".to_owned(), liked: other }]);
            assert!(core.post("p3").unwrap().liked, "the tap shows until its answer");

            let outcome = if answered {
                LikeOutcome::Answered(Likes { likes: 1, liked: true })
            } else {
                LikeOutcome::Refused { rollback: Likes { likes: 0, liked: false } }
            };
            core.end_like("p3", outcome);
            assert_eq!(core.post("p3").unwrap().liked, other, "answered {answered}");
            read_everything(&mut core);
            assert_eq!(core.post("p3").unwrap().liked, other, "a page read after it");
        }
    }
}

#[test]
fn test_the_likers_are_stale_only_when_their_number_moves() {
    let likers = FeedList::Likers("p3".to_owned());
    let mut core = feed();
    core.set_list(likers.clone(), vec![], None);
    core.apply([FeedChange::Counts {
        post: "p3".to_owned(),
        counts: Counts { likes: 0, comments: 1, shares: 1 },
    }]);
    assert!(!core.is_stale(&likers));
    core.apply([counts("p3", 1)]);
    assert!(core.is_stale(&likers));
}

#[test]
fn test_the_pill_counts_a_post_once_and_up_to_its_cap() {
    let mut core = feed();
    for _ in 0..2 {
        core.apply((0..98).map(|number| published(&format!("new-{number}"))));
        assert_eq!(core.new_posts_count(), 98);
    }
    core.add_new_posts(ids(&["new-97", "new-98", "new-99", "p4"]));
    assert_eq!(core.new_posts_count(), 99);
    core.clear_new_posts();
    assert_eq!(core.new_posts_count(), 0);
}

#[test]
fn test_the_wrong_answer_to_a_ticket_is_ignored_and_the_right_one_still_counts() {
    let mut core = feed();
    core.show_post("p3", 1);
    let effects = core.apply([updated("p3")]);
    let ticket = ticket(&effects[0]);
    assert_eq!(core.finish_list(ticket, true), []);
    core.finish_badge(ticket, true);
    let read = PostValues { liked: true, ..post("p3") };
    core.finish_post(ticket, PostAnswer::Read(read));
    assert!(core.post("p3").unwrap().liked);
}

#[test]
fn test_two_screens_show_a_list_until_both_stop() {
    let mut core = feed();
    core.show_list(FeedList::Latest, 1);
    core.show_list(FeedList::Latest, 2);
    core.stop_showing_list(&FeedList::Latest, 1);
    let list_reads = |effects: Vec<FeedEffect>| {
        effects.iter().filter(|effect| matches!(effect, FeedEffect::ReadList { .. })).count()
    };
    assert_eq!(list_reads(core.apply([FeedChange::Blocks])), 1);
    core.stop_showing_list(&FeedList::Latest, 2);
    assert_eq!(list_reads(core.apply([FeedChange::Blocks])), 0);
}

/// Whoever performed the effects is gone with every answer.
#[test]
fn test_lost_requests_are_asked_for_again_where_they_show() {
    let mut core = feed();
    core.set_connection(ConnectionState::Live);
    core.show_list(FeedList::Latest, 1);
    core.show_post("p3", 1);
    core.mark_everything_stale();
    core.apply([updated("p3"), FeedChange::Blocks]);
    core.show_list(FeedList::OwnPosts, 1);
    core.stop_showing_list(&FeedList::OwnPosts, 1);
    assert!(core.status().is_some());

    let effects = core.abandon_requests();
    let asked: Vec<_> = effects
        .iter()
        .map(|effect| match effect {
            FeedEffect::ReadList { list: FeedList::Latest, .. } => "latest",
            FeedEffect::ReadPost { post, .. } if post == "p3" => "p3",
            FeedEffect::ReadBadge { badge: Badge::Activity, .. } => "activity",
            FeedEffect::ReadBadge { badge: Badge::Notices, .. } => "notices",
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(asked, ["latest", "p3", "activity", "notices"]);
    assert!(core.is_stale(&FeedList::OwnPosts), "off screen: read when it shows");
    assert!(core.status().is_some(), "the catch-up goes on");
    for effect in effects {
        match effect {
            FeedEffect::ReadList { ticket, .. } => assert_eq!(core.finish_list(ticket, true), []),
            FeedEffect::ReadPost { ticket, .. } => {
                assert_eq!(core.finish_post(ticket, PostAnswer::Read(post("p3"))), []);
            }
            FeedEffect::ReadBadge { ticket, .. } => assert_eq!(core.finish_badge(ticket, true), []),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(core.status(), None);
}

#[test]
fn test_what_was_sent_and_lost_has_failed_and_keeps_its_key() {
    let mut core = feed();
    let effects = core.publish("k1");
    core.send_comment("c1", "p3");
    assert_eq!(core.abandon_requests(), []);

    let abandoned = Delivery::Failed(FailureCode::new(FailureCode::ABANDONED));
    assert_eq!(core.pending_posts()[0].delivery, abandoned);
    assert_eq!(core.pending_comments()[0].delivery, abandoned);
    // Its answer after all is ignored; the retry sends the same key.
    core.finish_create_post(ticket(&effects[0]), CreatePostAnswer::Made(post("p2")));
    assert_eq!(core.pending_posts().len(), 1);
    assert!(
        matches!(&core.retry_post("k1")[..], [FeedEffect::CreatePost { key, .. }] if key == "k1")
    );
    assert_eq!(core.retry_comment("c1").len(), 1);
}

#[test]
fn test_a_like_whose_answer_was_lost_is_read() {
    let mut core = feed();
    core.show_list(FeedList::Latest, 1);
    core.begin_like("p3");
    core.set_likes("p3", Likes { likes: 1, liked: true });
    let effects = core.abandon_requests();
    assert!(matches!(&effects[..], [FeedEffect::ReadPost { post, .. }] if post == "p3"));
    assert!(!core.is_like_in_flight("p3"));
    core.finish_post(ticket(&effects[0]), PostAnswer::Read(post("p3")));
    assert_eq!(core.post("p3"), Some(&post("p3")));
}

#[test]
fn test_nothing_on_its_way_is_nothing_to_abandon() {
    let mut core = feed();
    core.show_list(FeedList::Latest, 1);
    let before = values(&core);
    assert_eq!(core.abandon_requests(), []);
    assert_eq!(values(&core), before);
}

#[test]
fn test_an_answer_wins_over_what_was_said_just_before_the_like() {
    let mut core = feed();
    let unliked = FeedChange::ViewerLike { post: "p3".to_owned(), liked: false };
    core.apply([counts("p3", 4), unliked]);
    core.begin_like("p3");
    core.end_like("p3", LikeOutcome::Answered(Likes { likes: 5, liked: true }));
    read_everything(&mut core);
    let post = core.post("p3").unwrap();
    assert_eq!((post.counts.likes, post.liked), (5, true));
}

/// The server said nothing of the counts but the likes.
#[test]
fn test_an_answer_says_nothing_of_the_other_counts() {
    let mut core = feed();
    core.begin_like("p3");
    core.end_like("p3", LikeOutcome::Answered(Likes { likes: 5, liked: true }));
    let counts = Counts { likes: 6, comments: 7, shares: 8 };
    core.upsert([PostValues { counts, ..post("p3") }]);
    let post = core.post("p3").unwrap();
    assert_eq!((post.counts, post.liked), (counts, true));
}

#[test]
fn test_a_read_during_a_like_ends_all_that_was_said_but_the_like() {
    let mut core = feed();
    core.show_post("p3", 1);
    let liked = FeedChange::ViewerLike { post: "p3".to_owned(), liked: true };
    core.apply([FeedChange::Hidden { post: "p3".to_owned() }, state("p3", "held"), liked]);
    let effects = core.apply([updated("p3")]);
    core.begin_like("p3");
    core.finish_post(ticket(&effects[0]), PostAnswer::Read(post("p3")));
    let post = core.post("p3").unwrap();
    assert!(!post.hidden);
    assert_eq!(post.state, PostState::Visible);
    assert!(post.liked);
}

#[test]
fn test_a_write_ends_a_post_s_stale_mark() {
    let mut core = feed();
    core.apply([updated("p3"), updated("p1")]);
    core.upsert([post("p3")]);
    assert_eq!(core.show_post("p3", 1), []);
    assert_eq!(core.show_post("p1", 1).len(), 1);
}

#[test]
fn test_the_person_s_hidden_post_stays_in_their_own_list() {
    let mut core = feed();
    core.set_hidden("p2", true);
    assert_eq!(core.list(&FeedList::OwnPosts).unwrap().ids, ["p2"]);
    assert_eq!(core.list(&FeedList::Latest).unwrap().ids, ["p4", "p3", "p1"]);
    assert_eq!(core.list(&FeedList::Author(ME.to_owned())).unwrap().ids, [""; 0]);
}

/// Known as theirs by the post, whoever the change names.
#[test]
fn test_the_person_s_own_post_is_not_new() {
    let mut core = feed();
    core.set_list(FeedList::Latest, vec![], None);
    core.apply([published("p2")]);
    assert_eq!(core.new_posts_count(), 0);
    core.apply([published("p3")]);
    assert_eq!(core.new_posts_count(), 1);
}

#[test]
fn test_the_pill_remembers_so_many_and_not_more() {
    let mut core = feed();
    let names = || (0..NEW_POSTS_KEPT + 50).map(|number| format!("new-{number}"));
    core.apply(names().map(|name| published(&name)));
    core.add_new_posts(names());
    assert_eq!(core.new_posts_count(), NEW_POSTS_CAP);
    // What it remembers goes; nothing more was held.
    core.set_list(FeedList::Latest, names().take(NEW_POSTS_KEPT).collect(), None);
    assert_eq!(core.new_posts_count(), 0);
}

/// A post not found stays marked, as on iOS: the next show reads it again (the
/// block may have been lifted).
#[test]
fn test_a_post_not_found_is_read_when_it_shows_again() {
    let mut core = feed();
    core.show_post("p3", 1);
    let effects = core.apply([updated("p3")]);
    assert_eq!(core.finish_post(ticket(&effects[0]), PostAnswer::NotFound), []);
    core.stop_showing_post("p3", 1);
    assert_eq!(core.show_post("p3", 1).len(), 1);
}

#[test]
fn test_a_post_whose_facts_were_evicted_is_as_after_a_gap() {
    let mut core = FeedCore::with_facts_cap(ME, 2);
    read_everything(&mut core);
    core.show_post("p4", 1);
    core.apply([counts("p4", 7), counts("p3", 7)]);

    // The third post's facts take the place of the first one's, which is read
    // again as it is shown.
    let effects = core.apply([counts("p1", 7)]);
    assert!(matches!(&effects[..], [FeedEffect::ReadPost { post, .. }] if post == "p4"));
    read_everything(&mut core);
    let likes = |id: &str| core.post(id).unwrap().counts.likes;
    assert_eq!((likes("p4"), likes("p3"), likes("p1")), (0, 7, 7));
}

#[test]
fn test_a_fact_written_again_is_not_the_oldest() {
    let mut core = FeedCore::with_facts_cap(ME, 2);
    read_everything(&mut core);
    core.apply([counts("p4", 1), counts("p3", 1), counts("p4", 2), counts("p1", 1)]);
    read_everything(&mut core);
    let likes = |id: &str| core.post(id).unwrap().counts.likes;
    assert_eq!((likes("p4"), likes("p3"), likes("p1")), (2, 0, 1));
}

#[test]
fn test_a_badge_is_read_on_its_own_only_while_its_list_is_not_shown() {
    let read = |badge| move |effect: &FeedEffect| matches!(effect, FeedEffect::ReadBadge { badge: read, .. } if *read == badge);
    let mut core = feed();
    let effects = core.apply([FeedChange::Activity, FeedChange::Activity, FeedChange::Notice]);
    assert_eq!(effects.len(), 2);
    assert!(effects.iter().any(read(Badge::Activity)) && effects.iter().any(read(Badge::Notices)));

    let mut core = feed();
    core.show_list(FeedList::Activity, 1);
    let effects = core.apply([FeedChange::Activity]);
    assert!(matches!(&effects[..], [FeedEffect::ReadList { list: FeedList::Activity, .. }]));
    core.stop_showing_list(&FeedList::Activity, 1);
}

/// A block or an unblock moves the server's unread count both ways, so the
/// Feed badge is read as on `feed.activity`, also when Activity was never
/// opened this session.
#[test]
fn test_a_block_reads_the_feed_badge_though_activity_was_never_held() {
    let mut core = feed();
    assert!(core.list(&FeedList::Activity).is_none());
    let effects = core.apply([FeedChange::Blocks]);
    assert!(
        matches!(&effects[..], [FeedEffect::ReadBadge { badge: Badge::Activity, .. }]),
        "{effects:?}"
    );
    assert!(!core.is_stale(&FeedList::Activity), "a list not held has nothing to read again");
    assert!(core.is_stale(&FeedList::Latest));
    core.finish_badge(ticket(&effects[0]), true);
    let effects = core.apply([FeedChange::Blocks]);
    assert!(matches!(&effects[..], [FeedEffect::ReadBadge { badge: Badge::Activity, .. }]));

    // Shown, the list is read again, which brings the badge with it.
    let mut core = feed();
    core.show_list(FeedList::Activity, 1);
    let effects = core.apply([FeedChange::Blocks]);
    assert!(matches!(&effects[..], [FeedEffect::ReadList { list: FeedList::Activity, .. }]));
    core.stop_showing_list(&FeedList::Activity, 1);
}

/// A list a screen showed is marked by a change though its first page, the
/// app's own read, isn't held yet: the page may be from before it. The
/// return reads the list, and that page's write keeps the mark until it does
/// (1.0.4 hardening, RELEASE-1.0.4 line 107).
#[test]
fn test_a_list_shown_before_a_block_is_read_on_the_return() {
    let mut core = feed();
    assert!(core.show_list(FeedList::Activity, 1).is_empty(), "the app reads the first page");
    core.stop_showing_list(&FeedList::Activity, 1);
    let effects = core.apply([FeedChange::Blocks]);
    assert!(matches!(&effects[..], [FeedEffect::ReadBadge { badge: Badge::Activity, .. }]));
    assert!(core.is_stale(&FeedList::Activity), "the first page may predate the block");
    core.finish_badge(ticket(&effects[0]), true);

    // The old first page answers while the screen is away: the mark stays,
    // and the badge it set is read again after it.
    let effects = core.set_list(FeedList::Activity, ids(&[]), None);
    assert!(matches!(&effects[..], [FeedEffect::ReadBadge { badge: Badge::Activity, .. }]));
    assert!(core.is_stale(&FeedList::Activity));
    core.finish_badge(ticket(&effects[0]), true);

    let effects = core.show_list(FeedList::Activity, 1);
    assert!(matches!(&effects[..], [FeedEffect::ReadList { list: FeedList::Activity, .. }]));
    assert!(!core.is_stale(&FeedList::Activity), "the read the core started clears it");
}

/// A badge read on its way when the stream resumes is read once more if it
/// fails, as a list's and a post's are (RELEASE-1.0.4 line 108).
#[test]
fn test_a_badge_read_failing_after_a_resume_is_read_again() {
    let mut core = feed();
    let effects = core.apply([FeedChange::Activity]);
    assert!(matches!(&effects[..], [FeedEffect::ReadBadge { badge: Badge::Activity, .. }]));
    assert!(core.reread_stale_shown().is_empty(), "one read of a badge at a time");
    let effects = core.finish_badge(ticket(&effects[0]), false);
    assert!(
        matches!(&effects[..], [FeedEffect::ReadBadge { badge: Badge::Activity, .. }]),
        "{effects:?}"
    );
    // A failure with no resume during it waits for the next resume.
    assert!(core.finish_badge(ticket(&effects[0]), false).is_empty());
}

#[test]
fn test_a_reused_key_names_the_text_it_was() {
    let mut core = feed();
    let effects = core.publish("k1");
    let answer = CreatePostAnswer::KeyReused { new_key: "k2".to_owned() };
    let effects = core.finish_create_post(ticket(&effects[0]), answer);
    let draft = FeedEffect::SaveDraft { key: "k2".to_owned(), previous_key: "k1".to_owned() };
    assert_eq!(effects, [draft]);
    assert_eq!(core.retry_post("k1"), []);
    assert_eq!(core.retry_post("k2").len(), 1);
    // On its way: neither sent twice nor given up.
    assert_eq!(core.retry_post("k2"), []);
    assert_eq!(core.discard_post("k2"), []);
}

/// The session's screens start anew: nothing of before is held or shown, and
/// no answer to a request of before does anything. The connection stays.
#[test]
fn test_a_forgotten_feed_holds_nothing_and_ignores_answers_of_before() {
    let mut core = FeedCore::new(ME);
    read_everything(&mut core);
    let _ = core.set_connection(ConnectionState::Live);
    let before = core.show_post("p1", 1);
    let old = before.iter().map(ticket).next();
    let _ = core.mark_everything_stale();
    let stale = core.show_list(FeedList::Latest, 1);
    let old_list = stale.iter().map(ticket).next().expect("Latest is read again");

    core.forget();

    assert_eq!(core.post("p1"), None);
    assert_eq!(core.list(&FeedList::Latest), None);
    assert_eq!(core.finish_list(old_list, true), vec![]);
    if let Some(old) = old {
        assert_eq!(core.finish_post(old, PostAnswer::Read(post("p1"))), vec![]);
        assert_eq!(core.post("p1"), None, "an answer of before writes nothing");
    }
    assert_eq!(core.show_list(FeedList::Latest, 2), vec![], "the screen reads it first");
    let new = ticket(core.publish("k1").first().expect("a post is sent"));
    assert!(u64::from(new) > u64::from(old_list), "tickets never repeat");
    let _ = core.set_connection(ConnectionState::Live);
    assert_eq!(core.status(), None, "the connection is the session's, not the screens'");
}

/// The app learns which list a ticket reads, while it is awaited only.
#[test]
fn test_a_list_ticket_names_its_list_until_it_is_answered() {
    let mut core = FeedCore::new(ME);
    read_everything(&mut core);
    let _ = core.show_list(FeedList::Latest, 1);
    let effects = core.set_hidden("p1", false);
    let read = ticket(effects.first().expect("Latest is read again"));
    let post = ticket(core.publish("k1").first().expect("a post is sent"));

    assert_eq!(core.awaited_list(read), Some(FeedList::Latest));
    assert_eq!(core.awaited_list(post), None, "not a list's");
    let _ = core.finish_list(read, true);
    assert_eq!(core.awaited_list(read), None, "answered");
}
