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

//! The driver against a server on localhost: R1 § 15's rules for it.

#![cfg(not(target_family = "wasm"))]

mod support;

use std::time::Duration;

use spiral_platform::{
    connection::{ConnectionState, SyncStatus},
    driver::{FeedView, FeedViewValue, Reentrant},
    feed::{FeedEffect, FeedList, FeedTicket, PostValues},
};
use support::*;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::mpsc,
    time::timeout,
};

// ---------------------------------------------------------------------------
// Frames reach the cores
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_a_fresh_ready_reads_the_list_on_screen() {
    let (base, _heads) = server(vec![stream(ready("1-0"), HOLD)]).await;
    let mut session = session(&base);
    session
        .sync
        .feed(|core| {
            core.set_list(FeedList::Latest, vec![P1.to_owned()], None);
            ((), core.show_list(FeedList::Latest, 1))
        })
        .unwrap();

    session.sync.start(false).unwrap();

    session.state(|state| state == ConnectionState::Live).await;
    let read = loop {
        let batch = session.feed_batch().await;
        if let Some(read) =
            batch.iter().find(|effect| matches!(effect, FeedEffect::ReadList { .. }))
        {
            break read.clone();
        }
    };
    assert!(matches!(read, FeedEffect::ReadList { list: FeedList::Latest, .. }));
}

#[tokio::test]
async fn test_a_change_of_the_stream_reaches_the_feed() {
    let body = format!("{}{}", ready("1-0"), counts("2-0", P1, 7));
    let (base, _heads) = server(vec![stream(body, HOLD)]).await;
    let session = session(&base);
    session
        .sync
        .feed(|core| {
            ((), {
                core.upsert([post(P1)]);
                vec![]
            })
        })
        .unwrap();

    session.sync.start(false).unwrap();

    timeout(WAIT, async {
        while likes(&session) != 7 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the change was applied");
}

/// The person's like from their other device: the heart of a post on screen
/// follows, both ways.
#[tokio::test]
async fn test_a_like_from_another_device_reaches_the_post_on_screen() {
    for liked in [true, false] {
        let body = format!("{}{}", ready("1-0"), viewer_like("2-0", P1, liked));
        let (base, _heads) = server(vec![stream(body, HOLD)]).await;
        let session = session(&base);
        session
            .sync
            .feed(|core| {
                core.upsert([PostValues { liked: !liked, ..post(P1) }]);
                core.set_list(FeedList::Latest, vec![P1.to_owned()], None);
                core.show_list(FeedList::Latest, 1);
                ((), vec![])
            })
            .unwrap();
        let (first, mut subscriber) =
            session.sync.subscribe_feed(FeedView::Post(P1.to_owned())).unwrap();
        assert!(matches!(first, FeedViewValue::Post(Some(post)) if post.liked == !liked));

        session.sync.start(false).unwrap();

        let next = timeout(WAIT, subscriber.next()).await.expect("the view was told").unwrap();
        let FeedViewValue::Post(Some(post)) = next else { panic!("the post, held") };
        assert_eq!(post.liked, liked);
    }
}

#[tokio::test]
async fn test_a_closed_stream_says_nothing_after_and_is_dropped() {
    let (closed, mut closed_rx) = mpsc::unbounded_channel();
    let late = script(move |mut socket| async move {
        socket.write_all(HEAD).await.unwrap();
        socket.write_all(ready("1-0").as_bytes()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        let _ = socket.write_all(counts("2-0", P1, 7).as_bytes()).await;
        // The client's end of the connection: closed, or held until HOLD.
        let mut rest = [0u8; 16];
        if let Ok(Ok(0)) = timeout(HOLD, socket.read(&mut rest)).await {
            let _ = closed.send(());
        }
    });
    let (base, _heads) = server(vec![late]).await;
    let session = session(&base);
    session
        .sync
        .feed(|core| {
            ((), {
                core.upsert([post(P1)]);
                vec![]
            })
        })
        .unwrap();
    session.sync.start(false).unwrap();
    session.state(|state| state == ConnectionState::Live).await;

    session.sync.set_foreground(false).unwrap();
    tokio::time::sleep(Duration::from_millis(600)).await;

    assert_eq!(likes(&session), 0);
    assert_eq!(session.sync.subscribe_state().0, ConnectionState::Idle);
    timeout(Duration::from_secs(2), closed_rx.recv())
        .await
        .expect("the background closes the connection")
        .unwrap();
}

#[tokio::test]
async fn test_every_failed_attempt_reaches_both_cores() {
    let (base, _heads) = server(vec![status(500)]).await;
    let mut session = session(&base);

    session.sync.start(false).unwrap();

    session.state(|state| matches!(state, ConnectionState::Waiting { offline: false, .. })).await;
    let badges = session.feed_batch().await;
    assert!(
        badges.iter().filter(|effect| matches!(effect, FeedEffect::ReadBadge { .. })).count() == 2,
        "the feed reads its badges when the stream fails: {badges:?}"
    );
    let status = session.sync.agents(|core| (core.status(), vec![])).unwrap();
    assert_eq!(status, Some(SyncStatus::Updating));
}

/// 1.0.4 defect 19: a list on screen whose catch-up read failed is read
/// again when the stream comes back where it left off.
#[tokio::test]
async fn test_a_resumed_stream_reads_again_a_feed_list_whose_read_failed() {
    let resumed = "event: ready\ndata: {\"position\": \"5-0\", \"fresh\": false}\n\n".to_owned();
    let (base, _heads) =
        server(vec![stream(ready("5-0"), Duration::ZERO), stream(resumed, HOLD)]).await;
    let mut session = session(&base);
    session
        .sync
        .feed(|core| {
            core.set_list(FeedList::Latest, vec![P1.to_owned()], None);
            ((), core.show_list(FeedList::Latest, 1))
        })
        .unwrap();

    session.sync.start(false).unwrap();

    let first = next_list_read(&mut session).await;
    session.sync.feed(|core| ((), core.finish_list(first, false))).unwrap();
    let again = next_list_read(&mut session).await;
    assert_ne!(again, first);
    session.state(|state| state == ConnectionState::Live).await;
}

/// The ticket of the next read of Latest the feed asks for.
async fn next_list_read(session: &mut Session) -> FeedTicket {
    loop {
        for effect in session.feed_batch().await {
            if let FeedEffect::ReadList { list: FeedList::Latest, ticket } = effect {
                return ticket;
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Positions
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_an_early_end_resumes_from_the_last_position() {
    let body = format!("{}{}", ready("5-0"), counts("6-0", P1, 1));
    let (base, mut heads) =
        server(vec![stream(body, Duration::ZERO), stream(ready("6-0"), HOLD)]).await;
    let session = session(&base);

    session.sync.start(false).unwrap();

    let first = next_head(&mut heads).await;
    assert!(!first.contains("last-event-id"), "{first}");
    let second = next_head(&mut heads).await;
    assert!(second.contains("since=6-0"), "{second}");
}

#[tokio::test]
async fn test_an_event_too_long_starts_the_next_stream_without_a_position() {
    let long = format!("{}event: changes\ndata: {}", ready("5-0"), "x".repeat(1024 * 1024 + 1));
    let (base, mut heads) =
        server(vec![stream(long, Duration::ZERO), stream(ready("9-0"), HOLD)]).await;
    let session = session(&base);

    session.sync.start(false).unwrap();

    next_head(&mut heads).await;
    let second = next_head(&mut heads).await;
    assert!(!second.contains("last-event-id"), "{second}");
    assert!(!second.contains("since="), "{second}");
}

// ---------------------------------------------------------------------------
// Inputs of the app
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_a_language_change_reopens_the_stream_in_it() {
    let (base, mut heads) =
        server(vec![stream(ready("1-0"), HOLD), stream(ready("1-0"), HOLD)]).await;
    let session = session(&base);
    session.sync.start(false).unwrap();
    session.state(|state| state == ConnectionState::Live).await;
    let first = next_head(&mut heads).await;
    assert!(!first.contains("accept-language"), "{first}");

    session.sync.set_language(Some("uk".to_owned())).unwrap();

    let second = next_head(&mut heads).await;
    assert!(second.contains("accept-language: uk"), "{second}");
    assert!(second.contains("since=1-0"), "the position stays: {second}");
}

#[tokio::test]
async fn test_the_network_back_ends_a_wait_for_it() {
    let (base, mut heads) = server(vec![dropped(), stream(ready("1-0"), HOLD)]).await;
    let session = session(&base);
    session.sync.start(false).unwrap();
    next_head(&mut heads).await;
    session.state(|state| matches!(state, ConnectionState::Waiting { offline: true, .. })).await;

    let started = tokio::time::Instant::now();
    session.sync.retry_now().unwrap();
    next_head(&mut heads).await;

    assert!(started.elapsed() < Duration::from_millis(700), "not after the 1 s wait");
}

// ---------------------------------------------------------------------------
// Panics, order and delivery
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_a_panic_in_the_stream_is_a_broken_stream_tried_again() {
    let (base, _heads) = server(vec![stream(ready("1-0"), HOLD)]).await;
    let session = session_with(&base, tokens("t1", 1), 0, None);

    session.sync.start(false).unwrap();

    session.state(|state| state == ConnectionState::Waiting { attempt: 1, offline: false }).await;
    session.state(|state| state == ConnectionState::Live).await;
}

fn creates(effects: &[FeedEffect]) -> Vec<String> {
    effects
        .iter()
        .filter_map(|effect| match effect {
            FeedEffect::CreatePost { key, .. } => Some(key.clone()),
            _ => None,
        })
        .collect()
}

fn publish(session: &Session, key: &str) {
    session.sync.feed(|core| ((), core.publish(key))).unwrap();
}

#[tokio::test]
async fn test_a_sink_that_panics_loses_only_that_batch() {
    let (base, _heads) = server(vec![]).await;
    let mut session = session_with(&base, tokens("t1", 0), 1, None);

    publish(&session, "k1");
    publish(&session, "k2");

    assert_eq!(creates(&session.feed_batch().await), ["k2"]);
}

#[tokio::test]
async fn test_batches_are_delivered_in_the_order_of_their_steps() {
    let (base, _heads) = server(vec![]).await;
    let mut session = session(&base);

    for key in ["k1", "k2", "k3", "k4"] {
        publish(&session, key);
    }

    let mut keys = Vec::new();
    for _ in 0..4 {
        keys.extend(creates(&session.feed_batch().await));
    }
    assert_eq!(keys, ["k1", "k2", "k3", "k4"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_what_a_forgotten_feed_asked_for_is_not_delivered() {
    let (base, _heads) = server(vec![]).await;
    let (open, gate) = std::sync::mpsc::channel();
    let mut session = session_with(&base, tokens("t1", 0), 0, Some(gate));
    publish(&session, "k1");
    // The sink holds k1's batch.
    assert_eq!(creates(&session.feed_batch().await), ["k1"]);
    publish(&session, "k2");

    session.sync.forget_feed().unwrap();
    open.send(()).unwrap();
    publish(&session, "k3");

    assert_eq!(creates(&session.feed_batch().await), ["k3"]);
}

#[tokio::test]
async fn test_a_call_from_inside_a_step_is_refused_and_does_not_deadlock() {
    let (base, _heads) = server(vec![]).await;
    let session = session(&base);

    let inner = session.sync.agents(|_| (session.sync.feed(|_| ((), vec![])), vec![])).unwrap();

    assert_eq!(inner, Err(Reentrant));
    assert_eq!(session.sync.feed(|_| ((), vec![])), Ok(()), "the next call goes through");
}

#[tokio::test]
async fn test_a_view_sends_the_latest_and_ends_with_its_subscriber() {
    let (base, _heads) = server(vec![]).await;
    let session = session(&base);
    let (first, mut subscriber) =
        session.sync.subscribe_feed(FeedView::List(FeedList::Latest)).unwrap();
    assert_eq!(first, FeedViewValue::List(None));

    session
        .sync
        .feed(|core| {
            ((), {
                core.set_list(FeedList::Latest, vec![P1.to_owned()], None);
                vec![]
            })
        })
        .unwrap();

    let FeedViewValue::List(Some(list)) = timeout(WAIT, subscriber.next()).await.unwrap().unwrap()
    else {
        panic!("the list as read");
    };
    assert_eq!(list.values.ids, [P1]);
    assert_eq!(session.sync.views_followed(), Ok(1));
    drop(subscriber);
    session.sync.feed(|_| ((), vec![])).unwrap();
    assert_eq!(session.sync.views_followed(), Ok(0), "let go at the next step");
}

#[tokio::test]
async fn test_a_read_refreshes_no_view() {
    let (base, _heads) = server(vec![]).await;
    let session = session(&base);
    let (_, subscriber) = session.sync.subscribe_feed(FeedView::NewPosts).unwrap();
    drop(subscriber);

    let count = session.sync.feed_read(|core| core.new_posts_count()).unwrap();

    assert_eq!(count, 0);
    assert_eq!(session.sync.views_followed(), Ok(1), "a read went through no refresh");
}

// ---------------------------------------------------------------------------
// The session
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_without_a_session_nothing_is_asked_and_the_connection_stops() {
    let (base, mut heads) = server(vec![stream(ready("1-0"), HOLD)]).await;
    let tokens = tokens("t1", 0);
    *tokens.token.lock().unwrap() = None;
    let session = session_with(&base, tokens, 0, None);

    session.sync.start(false).unwrap();

    session.state(|state| state == ConnectionState::Idle).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(heads.try_recv().is_err(), "no request without a session");
}

#[tokio::test]
async fn test_a_stream_closes_when_its_session_goes() {
    let (closed, mut closed_rx) = mpsc::unbounded_channel();
    let held = script(move |mut socket| async move {
        socket.write_all(HEAD).await.unwrap();
        socket.write_all(ready("1-0").as_bytes()).await.unwrap();
        let mut rest = [0u8; 16];
        if let Ok(Ok(0)) = timeout(HOLD, socket.read(&mut rest)).await {
            let _ = closed.send(());
        }
    });
    let (base, _heads) = server(vec![held]).await;
    let tokens = tokens("t1", 0);
    let session = session_with(&base, tokens.clone(), 0, None);
    session.sync.start(false).unwrap();
    session.state(|state| state == ConnectionState::Live).await;

    *tokens.token.lock().unwrap() = None;

    session.state(|state| state == ConnectionState::Idle).await;
    timeout(Duration::from_secs(2), closed_rx.recv())
        .await
        .expect("the connection is closed")
        .unwrap();
}
