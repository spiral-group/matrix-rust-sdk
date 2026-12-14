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

//! The vectors of the feed.

use std::collections::HashMap;

use serde_json::{Value, json};
use spiral_platform::{
    FailureCode,
    feed::{
        Badge, CommentValues, CreateCommentAnswer, CreatePostAnswer, Delivery, FeedCore,
        FeedEffect, FeedList, FeedTicket, LikeOutcome, Likes, PostAnswer, PostValues,
    },
    wire::{Counts, PostState, SyncChange},
};

use crate::{
    array, check,
    connection::{parse_state, status},
    each, flag, owner, sorted, text,
    wire::post_state,
};

struct Runner {
    core: FeedCore,
    effects: Vec<String>,
    /// The requests on their way, by what the vectors call them.
    tickets: HashMap<String, Vec<FeedTicket>>,
    returned: Value,
}

pub fn run(vector: &Value) -> Result<(), String> {
    let mut runner = Runner {
        core: FeedCore::new(text(&vector["given"], "me")),
        effects: Vec::new(),
        tickets: HashMap::new(),
        returned: Value::Null,
    };
    for (index, step) in vector["steps"].as_array().unwrap().iter().enumerate() {
        let effects = runner.perform(&step["do"]);
        runner.take(effects);
        let Some(expect) = step["expect"].as_object() else { continue };
        for (key, expected) in expect {
            let (got, expected) = match key.as_str() {
                "effects" => {
                    let got = std::mem::take(&mut runner.effects).into();
                    (sorted(&got), sorted(expected))
                }
                _ => (runner.get(key, expected), expected.clone()),
            };
            check(&format!("step {index}, {key}"), &got, &expected)?;
        }
    }
    Ok(())
}

impl Runner {
    fn take(&mut self, effects: Vec<FeedEffect>) {
        for effect in effects {
            let (name, ticket) = match effect {
                FeedEffect::ReadList { list, ticket } => {
                    (format!("list:{}", list_name(&list)), Some(ticket))
                }
                FeedEffect::ReadPost { post, ticket } => (format!("post:{post}"), Some(ticket)),
                FeedEffect::ReadBadge { badge: Badge::Activity, ticket } => {
                    ("badge:activity".to_owned(), Some(ticket))
                }
                FeedEffect::ReadBadge { badge: Badge::Notices, ticket } => {
                    ("badge:notices".to_owned(), Some(ticket))
                }
                FeedEffect::CreatePost { key, ticket } => {
                    (format!("create_post:{key}"), Some(ticket))
                }
                FeedEffect::CreateComment { key, ticket, .. } => {
                    (format!("create_comment:{key}"), Some(ticket))
                }
                FeedEffect::SaveDraft { key, .. } => (format!("save_draft:{key}"), None),
                FeedEffect::DeleteDraft { key } => (format!("delete_draft:{key}"), None),
            };
            if let Some(ticket) = ticket {
                self.tickets.entry(name.clone()).or_default().push(ticket);
            }
            self.effects.push(name);
        }
    }

    fn ticket(&mut self, name: &str) -> FeedTicket {
        let tickets = self.tickets.get_mut(name).unwrap_or_else(|| panic!("{name} was not asked"));
        tickets.remove(0)
    }

    fn perform(&mut self, op: &Value) -> Vec<FeedEffect> {
        let core = &mut self.core;
        match text(op, "op") {
            "upsert" => core.upsert(array(op, "posts").iter().map(post)),
            "set_list" => {
                return core.set_list(
                    list(text(op, "list")),
                    strings(op, "ids"),
                    op["next"].as_str().map(str::to_owned),
                );
            }
            "show_list" => return core.show_list(list(text(op, "list")), owner(op)),
            "stop_list" => core.stop_showing_list(&list(text(op, "list")), owner(op)),
            "show_post" => return core.show_post(text(op, "post"), owner(op)),
            "stop_post" => core.stop_showing_post(text(op, "post"), owner(op)),
            "apply" => {
                let changes = array(op, "changes").iter().cloned().filter_map(|change| {
                    match SyncChange::decode(change) {
                        Some(SyncChange::Feed(change)) => Some(change),
                        _ => None,
                    }
                });
                return core.apply(changes);
            }
            "mark_everything_stale" => return core.mark_everything_stale(),
            "reread_stale_shown" => return core.reread_stale_shown(),
            "connection" => return core.set_connection(parse_state(text(op, "state"))),
            "finish_list" => {
                let ticket = self.ticket(&format!("list:{}", text(op, "list")));
                return self.core.finish_list(ticket, flag(op, "ok"));
            }
            "finish_post" => {
                let ticket = self.ticket(&format!("post:{}", text(op, "post")));
                let answer = match op["result"].as_str() {
                    Some("not_found") => PostAnswer::NotFound,
                    Some("error") => PostAnswer::Failed,
                    Some(other) => panic!("no such result: {other}"),
                    None => PostAnswer::Read(post(&op["result"])),
                };
                return self.core.finish_post(ticket, answer);
            }
            "finish_badge" => {
                let ticket = self.ticket(&format!("badge:{}", text(op, "badge")));
                return self.core.finish_badge(ticket, flag(op, "ok"));
            }
            "begin_like" => self.returned = core.begin_like(text(op, "post")).into(),
            "set_likes" => core.set_likes(text(op, "post"), likes(op)),
            "end_like" => {
                let outcome = match text(op, "outcome") {
                    "answered" => LikeOutcome::Answered(likes(op)),
                    "refused" => LikeOutcome::Refused { rollback: likes(op) },
                    other => panic!("no such outcome: {other}"),
                };
                return core.end_like(text(op, "post"), outcome);
            }
            "add_new" => core.add_new_posts(strings(op, "ids")),
            "clear_new" => core.clear_new_posts(),
            "set_hidden" => return core.set_hidden(text(op, "post"), flag(op, "hidden")),
            "remove_post" => return core.remove_post(text(op, "post")),
            "publish" => return core.publish(text(op, "key")),
            "publish_result" => {
                let ticket = self.ticket(&format!("create_post:{}", text(op, "key")));
                let answer = match op["error"].as_str() {
                    None => CreatePostAnswer::Made(post(&op["post"])),
                    Some("idempotency_key_reused") => {
                        CreatePostAnswer::KeyReused { new_key: text(op, "new_key").to_owned() }
                    }
                    Some(error) => CreatePostAnswer::Failed(FailureCode::new(error)),
                };
                return self.core.finish_create_post(ticket, answer);
            }
            "retry_post" => return core.retry_post(text(op, "key")),
            "discard_post" => return core.discard_post(text(op, "key")),
            "revise_post" => {
                let (key, effects) = core.revise_post(text(op, "key"), text(op, "new_key"));
                self.returned = key.into();
                return effects;
            }
            "restore_post" => {
                self.returned = core.restore_post(text(op, "original"), text(op, "from")).into();
            }
            "send_comment" => return core.send_comment(text(op, "key"), text(op, "post")),
            "comment_result" => {
                let ticket = self.ticket(&format!("create_comment:{}", text(op, "key")));
                let answer = match op["error"].as_str() {
                    None => CreateCommentAnswer::Made(comment(&op["comment"])),
                    Some(error) => CreateCommentAnswer::Failed(FailureCode::new(error)),
                };
                self.core.finish_create_comment(ticket, answer);
            }
            "upsert_comments" => core.upsert_comments(array(op, "comments").iter().map(comment)),
            "remove_comment" => core.remove_comment(text(op, "comment"), text(op, "post")),
            other => panic!("no such op: {other}"),
        }
        Vec::new()
    }

    /// What the runner holds of what `expected` names.
    fn get(&self, key: &str, expected: &Value) -> Value {
        let core = &self.core;
        match key {
            "lists" => {
                each(expected, |name, _| core.list(&list(name)).map(|list| list.ids.clone()).into())
            }
            "posts" => each(expected, |id, fields| {
                let Some(post) = core.post(id) else { return Value::Null };
                let post = json!({
                    "likes": post.counts.likes,
                    "comments": post.counts.comments,
                    "shares": post.counts.shares,
                    "liked": post.liked,
                    "hidden": post.hidden,
                    "state": post_state(&post.state),
                });
                each(fields, |field, _| post[field].clone())
            }),
            "stale" => each(expected, |name, _| core.is_stale(&list(name)).into()),
            "new_posts" => core.new_posts_count().into(),
            "status" => status(core.status()),
            "pending_posts" => core
                .pending_posts()
                .iter()
                .map(|pending| pending_value(&pending.key, &pending.delivery))
                .collect(),
            "pending_comments" => core
                .pending_comments()
                .iter()
                .map(|pending| pending_value(&pending.key, &pending.delivery))
                .collect(),
            "returned" => self.returned.clone(),
            "reply_to" => each(expected, |id, _| core.comment(id).unwrap().reply_to.clone().into()),
            other => panic!("no such check: {other}"),
        }
    }
}

fn strings(op: &Value, field: &str) -> Vec<String> {
    array(op, field).iter().map(|id| id.as_str().unwrap().to_owned()).collect()
}

fn likes(op: &Value) -> Likes {
    Likes { likes: op["likes"].as_i64().unwrap(), liked: flag(op, "liked") }
}

/// A post with the vectors' defaults.
fn post(value: &Value) -> PostValues {
    let number = |field: &str| value[field].as_i64().unwrap_or(0);
    let flag = |field: &str| value[field].as_bool().unwrap_or(false);
    PostValues {
        id: text(value, "id").to_owned(),
        author_id: value["author"].as_str().unwrap_or("@ann:spiral.md").to_owned(),
        is_author: flag("mine"),
        state: PostState::from(value["state"].as_str().unwrap_or("visible")),
        counts: Counts {
            likes: number("likes"),
            comments: number("comments"),
            shares: number("shares"),
        },
        liked: flag("liked"),
        hidden: flag("hidden"),
    }
}

fn comment(value: &Value) -> CommentValues {
    CommentValues {
        id: text(value, "id").to_owned(),
        is_visible: value["state"].as_str().is_none_or(|state| state == "visible"),
        reply_to: value["reply_to"].as_str().map(str::to_owned),
    }
}

fn pending_value(key: &str, delivery: &Delivery) -> Value {
    let delivery = match delivery {
        Delivery::Sending => "sending".to_owned(),
        Delivery::Failed(code) => format!("failed:{}", code.as_str()),
    };
    json!({ "key": key, "delivery": delivery })
}

fn list(name: &str) -> FeedList {
    match name.split_once('|') {
        Some(("author", author)) => FeedList::Author(author.to_owned()),
        Some(("comments", post)) => FeedList::Comments(post.to_owned()),
        Some(("likers", post)) => FeedList::Likers(post.to_owned()),
        None => match name {
            "latest" => FeedList::Latest,
            "own_posts" => FeedList::OwnPosts,
            "activity" => FeedList::Activity,
            "notices" => FeedList::Notices,
            _ => panic!("no such list: {name}"),
        },
        _ => panic!("no such list: {name}"),
    }
}

fn list_name(list: &FeedList) -> String {
    match list {
        FeedList::Latest => "latest".to_owned(),
        FeedList::OwnPosts => "own_posts".to_owned(),
        FeedList::Author(author) => format!("author|{author}"),
        FeedList::Comments(post) => format!("comments|{post}"),
        FeedList::Likers(post) => format!("likers|{post}"),
        FeedList::Activity => "activity".to_owned(),
        FeedList::Notices => "notices".to_owned(),
    }
}
