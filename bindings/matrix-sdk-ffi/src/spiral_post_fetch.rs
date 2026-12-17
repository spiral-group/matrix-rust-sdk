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

// Spiral (spiral.20): a post's artifact, read with its bound. Spiral
// (spiral.21): a generation thread's newest live-post marker, read from the
// server (`Room::spiral_post_live_post`, at the end of this file's code).
//
// A post names its artifact by a media source, and anybody in the room can
// name one as large as the server's upload limit. `loadMediaContentForSource`
// reads a file whole before the app can weigh it, so every viewer would pay
// for it in data and memory, once per digest. This read stops past
// `spiral_post_artifact_max_bytes()` instead, before decrypting anything.
//
// It is our own code over the SDK's public parts (its HTTP client and its
// session), not a change to `matrix-sdk`'s media code: the SDK's `send`
// reads a body whole before answering, so a bounded read has to stream the
// response itself. It never touches the SDK's media cache: that cache is
// keyed by the media's URL alone and serves a hit unchecked, so a room
// member who names another post's URL with bytes (or a key) of their own
// would otherwise poison the real post for every later read.

use std::{io::Read, sync::Arc, time::Duration};

use futures_util::{Stream, StreamExt};
use matrix_sdk::{
    Client as MatrixClient, Room as SdkRoom, RoomState, reqwest,
    room::{IncludeRelations, RelationsOptions},
    ruma::{
        EventId, MxcUri, RoomId, UInt,
        api::{
            Direction, Metadata, OutgoingRequestExt, auth_scheme::SendAccessToken,
            client::authenticated_media,
        },
        events::{
            relation::RelationType,
            room::{EncryptedFile, MediaSource as RumaMediaSource},
        },
    },
};
use matrix_sdk_base::crypto::AttachmentDecryptor;
use spiral_app_artifact::{
    LIVE_POST_MAX_PAGES, LIVE_POST_PAGE_SIZE, LivePost, LivePostRead, LivePostReadError,
};
use spiral_app_state::{PostOpening, RoomEncryption};

use crate::{
    client::Client,
    room::Room,
    ruma::MediaSource,
    spiral_app_state::spiral_post_artifact_max_bytes,
    spiral_apps::{
        ENCRYPTION_READ_BOUND, counts_as_it_came, known_encryption, opening_as_it_came,
        room_encryption,
    },
    spiral_post::SpiralLivePostMarker,
};

/// How long the whole read may take: the server's versions, the download
/// with its body, a token refresh and the second try. The SDK's own media
/// read has no limit because a file may be large; an artifact never is, and
/// a server trickling bytes must not hold the read forever.
const FETCH_TIMEOUT: Duration = Duration::from_secs(120);

/// How much of an error answer is read to find its `errcode`.
const ERROR_BODY_MAX_BYTES: u64 = 16 * 1024;

/// The server name of a media the send queue holds before it is uploaded
/// (`matrix-sdk`'s `media.rs`, `LOCAL_MXC_SERVER_NAME`, private there):
/// such a URL names nothing on any server.
const LOCAL_MXC_SERVER_NAME: &str = "send-queue.localhost";

/// Why a post's artifact wasn't read.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error, uniffi::Error)]
pub enum SpiralArtifactFetchError {
    /// Past `spiral_post_artifact_max_bytes()`: the read stopped there, and
    /// nothing was decrypted. Final: no reader opens it.
    #[error("the artifact has at least {at_least} bytes")]
    TooLarge {
        /// The bytes seen when the read stopped (or the length the server
        /// declared): past the bound, and no more than a lower bound.
        at_least: u64,
    },
    /// The server has no such media (`404 M_NOT_FOUND`).
    #[error("the server has no such artifact")]
    NotFound,
    /// The bytes didn't decrypt with the key the post gives, or weren't the
    /// ones its hash names.
    #[error("the artifact didn't decrypt: {msg}")]
    Undecryptable { msg: String },
    // The detail is `msg`, as in the SDK's other errors: uniffi makes this
    // error a Kotlin exception, whose own `message` a field of that name
    // would clash with (the Kotlin build refused it).
    /// Anything else: the network, the server, the session, a media not yet
    /// sent. Worth another try later.
    #[error("the artifact couldn't be read: {msg}")]
    Unavailable { msg: String },
}

impl SpiralArtifactFetchError {
    fn unavailable(error: impl std::fmt::Display) -> Self {
        Self::Unavailable { msg: error.to_string() }
    }

    fn undecryptable(error: impl std::fmt::Display) -> Self {
        Self::Undecryptable { msg: error.to_string() }
    }
}

#[matrix_sdk_ffi_macros::export]
impl Client {
    /// The bytes of a post's artifact, read with its bound: in place of
    /// `get_media_content` for an artifact. The packed container for a plain
    /// source; for an encrypted one, the ciphertext is counted (it is as long
    /// as the container) and decrypted only within the bound.
    ///
    /// Read through the authenticated download (`/_matrix/client/v1/media/
    /// download`, or MSC3916's unstable path on a server that announces only
    /// that), never the unauthenticated one, within 120 s for the whole call.
    /// The SDK's media cache is neither read nor written: it is keyed by the
    /// URL alone, which anybody can name with bytes of their own. So an
    /// artifact is fetched anew in each app session; the app keeps what it
    /// read in memory, keyed by digest and source. The caller adds no check
    /// of its own on the size: `spiral_post_open` weighs it again.
    pub async fn spiral_post_artifact_fetch(
        &self,
        source: Arc<MediaSource>,
    ) -> Result<Vec<u8>, SpiralArtifactFetchError> {
        fetch_artifact(&self.inner, source.media_source.clone(), spiral_post_artifact_max_bytes())
            .await
    }
}

async fn fetch_artifact(
    client: &MatrixClient,
    source: RumaMediaSource,
    max_bytes: u64,
) -> Result<Vec<u8>, SpiralArtifactFetchError> {
    fetch_artifact_within(client, source, max_bytes, FETCH_TIMEOUT).await
}

/// [`fetch_artifact`], the whole call bounded by `bound`.
async fn fetch_artifact_within(
    client: &MatrixClient,
    source: RumaMediaSource,
    max_bytes: u64,
    bound: Duration,
) -> Result<Vec<u8>, SpiralArtifactFetchError> {
    let url = match &source {
        RumaMediaSource::Plain(uri) => uri,
        RumaMediaSource::Encrypted(file) => &file.url,
    };
    // The check the SDK's own read makes (`Media::is_local_uri`): a media the
    // send queue holds has not reached any server yet.
    if url.server_name().is_ok_and(|server_name| server_name == LOCAL_MXC_SERVER_NAME) {
        return Err(SpiralArtifactFetchError::unavailable("the artifact isn't sent yet"));
    }

    tokio::time::timeout(bound, read_artifact(client, &source, max_bytes, bound))
        .await
        .unwrap_or_else(|_| {
            Err(SpiralArtifactFetchError::unavailable(format!(
                "the read took longer than {} s",
                bound.as_secs()
            )))
        })
}

async fn read_artifact(
    client: &MatrixClient,
    source: &RumaMediaSource,
    max_bytes: u64,
    bound: Duration,
) -> Result<Vec<u8>, SpiralArtifactFetchError> {
    match source {
        RumaMediaSource::Plain(uri) => download_within(client, uri, max_bytes, bound).await,
        RumaMediaSource::Encrypted(file) => {
            // AES-CTR: the ciphertext is exactly as long as the container.
            let ciphertext = download_within(client, &file.url, max_bytes, bound).await?;
            decrypt(ciphertext, file)
        }
    }
}

/// The authenticated download (`/_matrix/client/v1/media/download/…`, or
/// MSC3916's unstable path), read up to `max_bytes`; nothing unauthenticated.
/// An expired access token is refreshed through the SDK (`whoami`, whose
/// `send` refreshes on `M_UNKNOWN_TOKEN` as every SDK request does) and the
/// read tried once more.
async fn download_within(
    client: &MatrixClient,
    uri: &MxcUri,
    max_bytes: u64,
    bound: Duration,
) -> Result<Vec<u8>, SpiralArtifactFetchError> {
    let versions =
        client.supported_versions().await.map_err(SpiralArtifactFetchError::unavailable)?;
    if !authenticated_media::get_content::v1::Request::PATH_BUILDER.is_supported(&versions) {
        return Err(SpiralArtifactFetchError::unavailable(
            "the server doesn't serve authenticated media",
        ));
    }

    let mut refreshed = false;
    loop {
        let access_token = client.access_token();
        let send_access_token = match access_token.as_deref() {
            Some(token) => SendAccessToken::IfRequired(token),
            None => SendAccessToken::None,
        };
        let http_request = authenticated_media::get_content::v1::Request::from_uri(uri)
            .map_err(SpiralArtifactFetchError::unavailable)?
            .try_into_http_request::<Vec<u8>>(
                client.homeserver().as_str(),
                send_access_token,
                std::borrow::Cow::Borrowed(&versions),
            )
            .map_err(SpiralArtifactFetchError::unavailable)?;
        // reqwest's errors carry the URL, which names the media: it is left
        // out of every message the apps may log.
        let mut request = reqwest::Request::try_from(http_request)
            .map_err(|error| SpiralArtifactFetchError::unavailable(error.without_url()))?;
        // The SDK's HTTP client cuts every request at 30 s, its body
        // included; an artifact on a slow link may take longer, and the
        // whole call's bound is the one that counts.
        *request.timeout_mut() = Some(bound);

        let response = client
            .http_client()
            .execute(request)
            .await
            .map_err(|error| SpiralArtifactFetchError::unavailable(error.without_url()))?;
        let status = response.status();
        if status.is_success() {
            let declared = response.content_length();
            return read_within(body_chunks(response), declared, max_bytes).await;
        }

        let errcode = error_code(response).await;
        match (status.as_u16(), errcode.as_deref()) {
            (401, Some("M_UNKNOWN_TOKEN")) if !refreshed => {
                refreshed = true;
                client.whoami().await.map_err(SpiralArtifactFetchError::unavailable)?;
            }
            (404, Some("M_NOT_FOUND")) => return Err(SpiralArtifactFetchError::NotFound),
            (status, errcode) => {
                return Err(SpiralArtifactFetchError::unavailable(format!(
                    "the server answered {status} {}",
                    errcode.unwrap_or("without an error code")
                )));
            }
        }
    }
}

/// A response's body, chunk by chunk, its errors without the URL.
fn body_chunks(
    response: reqwest::Response,
) -> impl Stream<Item = Result<matrix_sdk::bytes::Bytes, reqwest::Error>> {
    response.bytes_stream().map(|chunk| chunk.map_err(reqwest::Error::without_url))
}

/// The body of `chunks`, stopped at the first chunk that takes it past
/// `max_bytes`: no more than one chunk is read past the bound, and none of
/// it is kept. A declared length past the bound stops it before any read.
async fn read_within<E: std::fmt::Display>(
    chunks: impl Stream<Item = Result<matrix_sdk::bytes::Bytes, E>>,
    declared: Option<u64>,
    max_bytes: u64,
) -> Result<Vec<u8>, SpiralArtifactFetchError> {
    if let Some(declared) = declared
        && declared > max_bytes
    {
        return Err(SpiralArtifactFetchError::TooLarge { at_least: declared });
    }
    let capacity = declared.unwrap_or(0).min(max_bytes);
    let mut body = Vec::with_capacity(usize::try_from(capacity).unwrap_or(0));
    let mut chunks = std::pin::pin!(chunks);
    while let Some(chunk) = chunks.next().await {
        let chunk = chunk.map_err(SpiralArtifactFetchError::unavailable)?;
        let read = body.len() as u64 + chunk.len() as u64;
        if read > max_bytes {
            return Err(SpiralArtifactFetchError::TooLarge { at_least: read });
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// The `errcode` of an error answer, from its first bytes.
async fn error_code(response: reqwest::Response) -> Option<String> {
    let body = read_within(body_chunks(response), None, ERROR_BODY_MAX_BYTES).await.ok()?;
    let value: serde_json::Value = serde_json::from_slice(&body).ok()?;
    value.get("errcode")?.as_str().map(ToOwned::to_owned)
}

fn decrypt(ciphertext: Vec<u8>, file: &EncryptedFile) -> Result<Vec<u8>, SpiralArtifactFetchError> {
    let byte_count = ciphertext.len();
    let mut cursor = std::io::Cursor::new(ciphertext);
    let mut reader = AttachmentDecryptor::new(&mut cursor, file.clone().into())
        .map_err(SpiralArtifactFetchError::undecryptable)?;
    let mut content = Vec::with_capacity(byte_count);
    reader.read_to_end(&mut content).map_err(SpiralArtifactFetchError::undecryptable)?;
    Ok(content)
}

/// How long a thread's read may take, every page included.
const LIVE_POST_READ_TIMEOUT: Duration = Duration::from_secs(60);

/// Why a generation thread's newest marker wasn't read. None of them is an
/// answer: the app never takes one for «no marker».
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error, uniffi::Error)]
pub enum SpiralThreadReadError {
    // The detail is `msg`, not `message`: see `SpiralArtifactFetchError`.
    /// The server didn't answer, or answered with an error: the network, the
    /// session, a thread root that isn't an event ID. It may be transient or
    /// permanent (a 403 or a 404 stays so), and `msg` doesn't say which: an
    /// app never offers another try as the only way out, publishing as new
    /// stays open.
    #[error("the thread couldn't be read: {msg}")]
    Unavailable { msg: String },
    /// One of the person's own events in the thread, newer than any marker
    /// read, couldn't be decrypted on this device: it may be the newest
    /// marker, so which post the thread edits can't be known and no update
    /// is possible. Publishing as new stays open. On a new device without
    /// the key backup the person's older events stay so, and every read
    /// answers this: it is no dead end, the app offers «Publish as new».
    #[error("an own event of the thread couldn't be decrypted")]
    Undecryptable,
    /// The server's read ended without the draft the person tapped: it is
    /// behind what the timeline showed. Worth another try.
    #[error("the thread's read didn't hold the draft")]
    Incomplete,
    /// The read took more than 50 pages, or more than 60 s for all of them:
    /// a server that answers with a next page forever, or one too slow. The
    /// apps' client retries a request (`retryLimit` 3, up to 30 s each)
    /// within that bound, so a network that hangs most likely ends here
    /// rather than as `Unavailable`.
    #[error("the thread's read took too long")]
    TooLong,
}

impl SpiralThreadReadError {
    fn unavailable(error: impl std::fmt::Display) -> Self {
        Self::Unavailable { msg: error.to_string() }
    }
}

impl From<LivePostReadError> for SpiralThreadReadError {
    fn from(error: LivePostReadError) -> Self {
        match error {
            LivePostReadError::Undecryptable => Self::Undecryptable,
            LivePostReadError::Incomplete => Self::Incomplete,
        }
    }
}

#[matrix_sdk_ffi_macros::export]
impl Room {
    /// The newest live-post marker of the generation thread whose root is
    /// `thread_root`, read from the server when the person taps the draft
    /// `draft_event_id`: the post «Update the post» replaces, `None` when
    /// the thread holds no marker. Pass it to
    /// `spiral_post_publish_destination`; the app orders nothing itself.
    ///
    /// It pages `/relations/{thread_root}/m.thread` backwards (the server's
    /// default, `b`; no `dir` sent), 100 events a page, not recursing, every
    /// time from the server: the SDK's event cache is neither read nor
    /// written. The newest marker is the first of the person's own (by
    /// `sender`, in this room) in the server's order, the room's topological
    /// order; no timestamp is read. The rule, and the events it skips or
    /// fails on, is the posts crate's `LivePostRead`. The read stops once it
    /// holds that marker and the draft (the root as the draft needs none),
    /// so a tap costs about one page per 100 events of the thread newer
    /// than both, the whole thread when it holds no marker: up to 50 pages,
    /// so the app shows that it is checking.
    ///
    /// It fails rather than answer `None` on anything it can't vouch for: a
    /// failed page, an event before the answer that may be the person's own
    /// but can't be read (not decrypted, oversize, unreadable JSON), a read
    /// without the draft, too many pages or too long
    /// ([`SpiralThreadReadError`]).
    ///
    /// In an encrypted room a marker in the clear is passed over: a server can
    /// write one with the person's name on it. It fails when the room's
    /// encryption can't be read.
    ///
    /// `None` too when the post the marker names was sent in the clear in a
    /// room that is encrypted now, this one or another. It isn't opened as it
    /// was sent, and an update would leave what came in the clear at its root,
    /// so the draft goes out as a new post. That takes the post itself, from
    /// the event cache, else one request of up to 10 s. A post that can't
    /// be read, or whose room isn't joined or isn't known to be encrypted,
    /// keeps its marker; an older marker is never looked for.
    ///
    /// A known limit: the server picks the thread's events, so in an
    /// encrypted room it could replay one of the person's own genuine
    /// markers from another thread of the same room.
    ///
    /// It assumes read-after-write: a marker this device sent counts once
    /// its send returned an event ID, because the server's `/relations`
    /// already holds it. That holds for one Synapse process; a homeserver
    /// with workers and replication lag could leave the newest marker out
    /// for a moment, and the draft would then offer the post before it.
    pub async fn spiral_post_live_post(
        &self,
        thread_root: String,
        draft_event_id: String,
    ) -> Result<Option<SpiralLivePostMarker>, SpiralThreadReadError> {
        read_live_post(&self.inner, &thread_root, &draft_event_id, LIVE_POST_READ_TIMEOUT)
            .await
            .map(|live| live.map(Into::into))
    }
}

/// [`Room::spiral_post_live_post`], the whole read bounded by `bound`.
async fn read_live_post(
    room: &SdkRoom,
    thread_root: &str,
    draft_event_id: &str,
    bound: Duration,
) -> Result<Option<LivePost>, SpiralThreadReadError> {
    let root = EventId::parse(thread_root).map_err(SpiralThreadReadError::unavailable)?;
    let live = tokio::time::timeout(bound, read_live_post_pages(room, &root, draft_event_id))
        .await
        .unwrap_or(Err(SpiralThreadReadError::TooLong))?;
    Ok(match live {
        Some(live) if is_refused_post(&room.client(), &live).await => None,
        live => live,
    })
}

/// How long the live post's own read may take, once its marker is known.
const LIVE_POST_OPENING_BOUND: Duration = Duration::from_secs(10);

/// Whether the post was sent in the clear in an encrypted room; false when
/// that can't be told.
async fn is_refused_post(client: &MatrixClient, live: &LivePost) -> bool {
    let (Ok(room_id), Ok(event_id)) =
        (RoomId::parse(&live.room_id), EventId::parse(&live.event_id))
    else {
        return false;
    };
    let Some(room) = client.get_room(&room_id).filter(|room| room.state() == RoomState::Joined)
    else {
        return false;
    };
    // In any other room no post is refused, and nothing need be read.
    if room_encryption(&room) != RoomEncryption::Encrypted {
        return false;
    }
    let read = room.load_or_fetch_event(&event_id, None);
    match tokio::time::timeout(LIVE_POST_OPENING_BOUND, read).await {
        Ok(Ok(post)) => {
            opening_as_it_came(&post, RoomEncryption::Encrypted) == PostOpening::SentInClear
        }
        _ => false,
    }
}

async fn read_live_post_pages(
    room: &SdkRoom,
    root: &EventId,
    draft_event_id: &str,
) -> Result<Option<LivePost>, SpiralThreadReadError> {
    let encryption = known_encryption(room, ENCRYPTION_READ_BOUND)
        .await
        .map_err(SpiralThreadReadError::unavailable)?;
    let mut read = LivePostRead::new(
        room.room_id().as_str(),
        root.as_str(),
        draft_event_id,
        room.own_user_id().as_str(),
    );
    let mut options = RelationsOptions {
        from: None,
        dir: Direction::Backward,
        limit: Some(UInt::from(LIVE_POST_PAGE_SIZE)),
        include_relations: IncludeRelations::RelationsOfType(RelationType::Thread),
        recurse: false,
    };
    for _ in 0..LIVE_POST_MAX_PAGES {
        let page = room
            .relations(root.to_owned(), options.clone())
            .await
            .map_err(SpiralThreadReadError::unavailable)?;
        for event in &page.chunk {
            // Decrypted when this device could; else as it came, typed
            // `m.room.encrypted`, which is how the crate tells it.
            read.read(event.raw().json().get(), counts_as_it_came(event, encryption))?;
        }
        match page.next_batch_token {
            Some(next) if !read.is_done() => options.from = Some(next),
            _ => return read.finish().map_err(Into::into),
        }
    }
    Err(SpiralThreadReadError::TooLong)
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    use matrix_sdk::{
        Client as MatrixClient, EncryptionState,
        media::{MediaFormat, MediaRequestParameters},
        ruma::{api::MatrixVersion, events::room::EncryptedFile, mxc_uri},
        test_utils::{client::MockClientBuilder, mocks::MatrixMockServer},
    };
    use matrix_sdk_base::{crypto::AttachmentEncryptor, media::store::IgnoreMediaRetentionPolicy};
    use matrix_sdk_test::{JoinedRoomBuilder, event_factory::EventFactory};
    use serde_json::json;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
    };
    use wiremock::{
        Mock, ResponseTemplate,
        matchers::{header, method, path, path_regex, query_param, query_param_is_missing},
    };

    use super::*;
    use crate::spiral_apps::clear_action_tests::{
        alice_and_bob, sent_encrypted, sent_encrypted_again,
    };

    const DOWNLOAD_PATH: &str = "/_matrix/client/v1/media/download/localhost/artifact";

    /// Any download of any media, authenticated or not.
    const ANY_DOWNLOAD: &str = "/download/";

    /// How long a test waits for a read that should end at once.
    const PROMPTLY: Duration = Duration::from_secs(10);

    fn max() -> u64 {
        spiral_post_artifact_max_bytes()
    }

    fn bytes(count: u64) -> Vec<u8> {
        (0..count).map(|i| (i % 251) as u8).collect()
    }

    fn plain() -> RumaMediaSource {
        RumaMediaSource::Plain(mxc_uri!("mxc://localhost/artifact").to_owned())
    }

    /// `content` encrypted as an attachment, and the source naming it.
    fn encrypted(content: &[u8]) -> (Vec<u8>, RumaMediaSource) {
        let mut reader = std::io::Cursor::new(content.to_vec());
        let mut encryptor = AttachmentEncryptor::new(&mut reader);
        let mut ciphertext = Vec::new();
        encryptor.read_to_end(&mut ciphertext).unwrap();
        let mut file = serde_json::to_value(encryptor.finish()).unwrap();
        file["url"] = json!("mxc://localhost/artifact");
        let file: EncryptedFile = serde_json::from_value(file).unwrap();
        (ciphertext, RumaMediaSource::Encrypted(Box::new(file)))
    }

    /// The download answers `answer`, to the session's own token only.
    async fn serve(server: &MatrixMockServer, answer: ResponseTemplate) {
        Mock::given(method("GET"))
            .and(path(DOWNLOAD_PATH))
            .and(header("authorization", "Bearer 1234"))
            .respond_with(answer)
            .mount(server.server())
            .await;
    }

    /// A read that must end at once, cut short if it doesn't.
    async fn fetch_promptly(
        client: &MatrixClient,
        source: RumaMediaSource,
    ) -> Result<Vec<u8>, SpiralArtifactFetchError> {
        tokio::time::timeout(PROMPTLY, fetch_artifact(client, source, max()))
            .await
            .expect("the read ended at once")
    }

    async fn cached(client: &MatrixClient, source: RumaMediaSource) -> Option<Vec<u8>> {
        let request = MediaRequestParameters { source, format: MediaFormat::File };
        client.media_store().lock().await.unwrap().get_media_content(&request).await.unwrap()
    }

    /// A homeserver on a raw socket: it reads one request head, answers
    /// `head`, then writes what `body` writes.
    async fn raw_server<F, Fut>(head: &'static str, body: F) -> MatrixClient
    where
        F: FnOnce(TcpStream) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut byte = [0u8; 1];
            while !request.ends_with(b"\r\n\r\n") {
                stream.read_exact(&mut byte).await.unwrap();
                request.push(byte[0]);
            }
            assert!(String::from_utf8_lossy(&request).starts_with(&format!("GET {DOWNLOAD_PATH}")));
            stream.write_all(head.as_bytes()).await.unwrap();
            body(stream).await;
        });
        MockClientBuilder::new(Some(&url)).build().await
    }

    #[tokio::test]
    async fn a_plain_artifact_of_exactly_the_bound_is_read() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        serve(&server, ResponseTemplate::new(200).set_body_bytes(bytes(max()))).await;

        let content = fetch_artifact(&client, plain(), max()).await.unwrap();

        assert_eq!(content, bytes(max()));
        assert_eq!(cached(&client, plain()).await, None, "nothing written to the media cache");
    }

    #[tokio::test]
    async fn a_plain_artifact_one_byte_past_the_bound_is_too_large() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        serve(&server, ResponseTemplate::new(200).set_body_bytes(bytes(max() + 1))).await;

        let fetched = fetch_artifact(&client, plain(), max()).await;

        assert_eq!(fetched, Err(SpiralArtifactFetchError::TooLarge { at_least: max() + 1 }));
    }

    /// A homeserver whose download never ends and declares no length: the
    /// read stops one chunk past the bound, rather than waiting for a body
    /// that never finishes.
    #[tokio::test]
    async fn an_endless_plain_artifact_stops_one_chunk_past_the_bound() {
        const CHUNK: usize = 64 * 1024;
        let head = "HTTP/1.1 200 OK\r\ncontent-type: application/octet-stream\r\n\
                    transfer-encoding: chunked\r\n\r\n";
        let client = raw_server(head, |mut stream| async move {
            let chunk = [format!("{CHUNK:x}\r\n").into_bytes(), vec![7u8; CHUNK], b"\r\n".to_vec()]
                .concat();
            while stream.write_all(&chunk).await.is_ok() {}
        })
        .await;

        let fetched = fetch_promptly(&client, plain()).await;

        let Err(SpiralArtifactFetchError::TooLarge { at_least }) = fetched else {
            panic!("too large: {fetched:?}");
        };
        assert!(at_least > max() && at_least <= max() + CHUNK as u64, "{at_least}");
    }

    /// A server that declares a huge length and then sends nothing: the read
    /// is refused on the declared length, without waiting for a byte.
    #[tokio::test]
    async fn a_declared_length_past_the_bound_is_too_large_before_any_byte() {
        let head = "HTTP/1.1 200 OK\r\ncontent-type: application/octet-stream\r\n\
                    content-length: 10000000000\r\n\r\n";
        let client = raw_server(head, |stream| async move {
            // Holds the connection open and silent.
            tokio::time::sleep(Duration::from_secs(3600)).await;
            drop(stream);
        })
        .await;

        let fetched = fetch_promptly(&client, plain()).await;

        assert_eq!(fetched, Err(SpiralArtifactFetchError::TooLarge { at_least: 10_000_000_000 }));
    }

    /// A small gzip body that inflates past the bound: the inflated bytes
    /// are what's counted.
    #[tokio::test]
    async fn a_gzip_body_that_inflates_past_the_bound_is_too_large() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
        encoder.write_all(&vec![0u8; usize::try_from(4 * max()).unwrap()]).unwrap();
        let gzipped = encoder.finish().unwrap();
        assert!((gzipped.len() as u64) < max() / 10, "a small body on the wire");
        serve(
            &server,
            ResponseTemplate::new(200)
                .insert_header("content-encoding", "gzip")
                .set_body_bytes(gzipped),
        )
        .await;

        let fetched = fetch_promptly(&client, plain()).await;

        assert!(
            matches!(fetched, Err(SpiralArtifactFetchError::TooLarge { at_least }) if at_least > max()),
            "{fetched:?}"
        );
    }

    /// Past the bound, the ciphertext isn't decrypted: these bytes aren't
    /// the ones the hash names, and decrypting them would fail as
    /// undecryptable instead.
    #[tokio::test]
    async fn an_encrypted_artifact_past_the_bound_is_too_large_before_decrypting() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let (_, source) = encrypted(b"the real artifact");
        serve(&server, ResponseTemplate::new(200).set_body_bytes(bytes(max() + 1))).await;

        let fetched = fetch_artifact(&client, source, max()).await;

        assert_eq!(fetched, Err(SpiralArtifactFetchError::TooLarge { at_least: max() + 1 }));
    }

    #[tokio::test]
    async fn an_encrypted_artifact_within_the_bound_is_decrypted() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let content = bytes(max());
        let (ciphertext, source) = encrypted(&content);
        assert_ne!(ciphertext, content);
        serve(&server, ResponseTemplate::new(200).set_body_bytes(ciphertext)).await;

        let fetched = fetch_artifact(&client, source.clone(), max()).await.unwrap();

        assert_eq!(fetched, content);
        assert_eq!(cached(&client, source).await, None, "nothing written to the media cache");
    }

    #[tokio::test]
    async fn bytes_that_do_not_decrypt_are_undecryptable() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let (_, source) = encrypted(b"the real artifact");
        serve(&server, ResponseTemplate::new(200).set_body_bytes(b"other bytes".to_vec())).await;

        let fetched = fetch_artifact(&client, source, max()).await;

        assert!(
            matches!(fetched, Err(SpiralArtifactFetchError::Undecryptable { .. })),
            "{fetched:?}"
        );
    }

    /// Somebody's bytes kept in the media cache under the artifact's URL (a
    /// hostile post naming it, read first by the SDK's own read) are not
    /// served, and the read doesn't overwrite them either.
    #[tokio::test]
    async fn the_media_cache_is_neither_read_nor_written() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let request = MediaRequestParameters { source: plain(), format: MediaFormat::File };
        client
            .media_store()
            .lock()
            .await
            .unwrap()
            .add_media_content(&request, b"planted".to_vec(), IgnoreMediaRetentionPolicy::No)
            .await
            .unwrap();
        serve(&server, ResponseTemplate::new(200).set_body_bytes(bytes(100))).await;

        let fetched = fetch_artifact(&client, plain(), max()).await;

        assert_eq!(fetched, Ok(bytes(100)), "read from the server");
        assert_eq!(cached(&client, plain()).await, Some(b"planted".to_vec()), "nothing written");
    }

    #[tokio::test]
    async fn a_missing_artifact_is_not_found() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        serve(
            &server,
            ResponseTemplate::new(404)
                .set_body_json(json!({ "errcode": "M_NOT_FOUND", "error": "Not found" })),
        )
        .await;

        let fetched = fetch_artifact(&client, plain(), max()).await;

        assert_eq!(fetched, Err(SpiralArtifactFetchError::NotFound));
    }

    /// A 404 that isn't the server's `M_NOT_FOUND` (a proxy's page, an
    /// endpoint the server doesn't know) says nothing about the artifact.
    #[tokio::test]
    async fn a_404_without_m_not_found_is_unavailable() {
        for answer in [
            ResponseTemplate::new(404).set_body_string("<html>Not Found</html>"),
            ResponseTemplate::new(404)
                .set_body_json(json!({ "errcode": "M_UNRECOGNIZED", "error": "Unrecognized" })),
        ] {
            let server = MatrixMockServer::new().await;
            let client = server.client_builder().build().await;
            serve(&server, answer).await;

            let fetched = fetch_artifact(&client, plain(), max()).await;

            assert!(
                matches!(fetched, Err(SpiralArtifactFetchError::Unavailable { .. })),
                "{fetched:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_server_error_is_unavailable() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        serve(
            &server,
            ResponseTemplate::new(502)
                .set_body_json(json!({ "errcode": "M_UNKNOWN", "error": "" })),
        )
        .await;

        let fetched = fetch_artifact(&client, plain(), max()).await;

        assert!(
            matches!(fetched, Err(SpiralArtifactFetchError::Unavailable { .. })),
            "{fetched:?}"
        );
    }

    fn unknown_token() -> ResponseTemplate {
        ResponseTemplate::new(401)
            .set_body_json(json!({ "errcode": "M_UNKNOWN_TOKEN", "error": "Expired" }))
    }

    #[tokio::test]
    async fn an_expired_token_is_refreshed_once_and_the_read_tried_again() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        server.mock_who_am_i().ok().expect(1).mount().await;
        Mock::given(method("GET"))
            .and(path(DOWNLOAD_PATH))
            .respond_with(unknown_token())
            .up_to_n_times(1)
            .expect(1)
            .mount(server.server())
            .await;
        serve(&server, ResponseTemplate::new(200).set_body_bytes(bytes(100))).await;

        let fetched = fetch_promptly(&client, plain()).await;

        assert_eq!(fetched, Ok(bytes(100)));
    }

    #[tokio::test]
    async fn a_token_refused_twice_is_unavailable_after_two_reads() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        server.mock_who_am_i().ok().expect(1).mount().await;
        Mock::given(method("GET"))
            .and(path(DOWNLOAD_PATH))
            .respond_with(unknown_token())
            .expect(2)
            .mount(server.server())
            .await;

        let fetched = fetch_promptly(&client, plain()).await;

        assert!(
            matches!(fetched, Err(SpiralArtifactFetchError::Unavailable { .. })),
            "{fetched:?}"
        );
    }

    /// A server without authenticated media isn't asked at all: not on the
    /// unauthenticated `/_matrix/media/v3/download`, not on an unstable path.
    #[tokio::test]
    async fn a_server_without_authenticated_media_is_unavailable_and_never_asked() {
        let server = MatrixMockServer::new().await;
        let client =
            server.client_builder().server_versions(vec![MatrixVersion::V1_0]).build().await;
        Mock::given(path_regex(ANY_DOWNLOAD))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(bytes(100)))
            .expect(0)
            .mount(server.server())
            .await;

        let fetched = fetch_artifact(&client, plain(), max()).await;

        assert!(
            matches!(fetched, Err(SpiralArtifactFetchError::Unavailable { .. })),
            "{fetched:?}"
        );
    }

    /// A server that refuses the token after a while, then answers the
    /// retried download's head and nothing more: the whole call, the first
    /// try's wait included, gives up at its bound, as `Unavailable`. Real
    /// time, with the bound shortened: paused time auto-advances while a
    /// connection is being set up, so the SDK's own 30 s request timeouts
    /// fired in its place.
    #[tokio::test]
    async fn the_whole_read_gives_up_at_its_bound() {
        const BOUND: Duration = Duration::from_secs(2);
        const FIRST_TRY: Duration = Duration::from_millis(1500);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let downloads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let downloads = downloads.clone();
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    let mut byte = [0u8; 1];
                    while !request.ends_with(b"\r\n\r\n") {
                        if stream.read_exact(&mut byte).await.is_err() {
                            return;
                        }
                        request.push(byte[0]);
                    }
                    let request = String::from_utf8_lossy(&request).into_owned();
                    let answer = |status: &str, body: &str| {
                        format!(
                            "HTTP/1.1 {status}\r\ncontent-type: application/json\r\n\
                             content-length: {}\r\nconnection: close\r\n\r\n{body}",
                            body.len()
                        )
                    };
                    let reply = if request.starts_with(&format!("GET {DOWNLOAD_PATH}")) {
                        if downloads.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                            tokio::time::sleep(FIRST_TRY).await;
                            answer(
                                "401 Unauthorized",
                                r#"{"errcode":"M_UNKNOWN_TOKEN","error":"Expired"}"#,
                            )
                        } else {
                            let head = "HTTP/1.1 200 OK\r\n\
                                        content-type: application/octet-stream\r\n\r\n";
                            let _ = stream.write_all(head.as_bytes()).await;
                            tokio::time::sleep(Duration::from_secs(3600)).await;
                            return;
                        }
                    } else {
                        answer("200 OK", r#"{"user_id":"@example:localhost","device_id":"D"}"#)
                    };
                    let _ = stream.write_all(reply.as_bytes()).await;
                });
            }
        });
        let client = MockClientBuilder::new(Some(&url)).build().await;
        let started = std::time::Instant::now();

        let fetched = tokio::time::timeout(
            Duration::from_secs(30),
            fetch_artifact_within(&client, plain(), max(), BOUND),
        )
        .await
        .expect("the read gave up");

        let took = started.elapsed();
        assert!(
            matches!(fetched, Err(SpiralArtifactFetchError::Unavailable { .. })),
            "{fetched:?}"
        );
        assert!(
            took >= BOUND && took < FIRST_TRY + BOUND,
            "at the whole call's bound, not per try: {took:?}, {fetched:?}"
        );
    }

    /// A media the send queue holds names no server: nothing is asked.
    #[tokio::test]
    async fn a_local_media_is_unavailable_without_a_request() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        Mock::given(path_regex(ANY_DOWNLOAD))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(bytes(100)))
            .expect(0)
            .mount(server.server())
            .await;
        let local = RumaMediaSource::Plain(mxc_uri!("mxc://send-queue.localhost/txn").to_owned());

        let fetched = fetch_artifact(&client, local, max()).await;

        assert!(
            matches!(fetched, Err(SpiralArtifactFetchError::Unavailable { .. })),
            "{fetched:?}"
        );
    }

    // The thread's read: `Room::spiral_post_live_post` over a server.

    const RELATIONS_PATH: &str = r"^/_matrix/client/v1/rooms/[^/]+/relations/[^/]+/m\.thread$";

    /// A thread's room on a server, and the session's own user ID.
    async fn thread_room() -> (MatrixMockServer, SdkRoom, String) {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room_id = matrix_sdk::ruma::room_id!("!dm:spiral.md");
        let room = server.sync_joined_room(&client, room_id).await;
        let _plain = server.mock_room_state_encryption().plain().mount_as_scoped().await;
        room.request_encryption_state().await.unwrap();
        let own = client.user_id().unwrap().to_string();
        (server, room, own)
    }

    /// A page of `events` (raw JSON texts, kept byte for byte), with `next`
    /// as its next page's token.
    fn page(events: &[String], next: Option<&str>) -> ResponseTemplate {
        let next = next.map(|next| format!(r#","next_batch":"{next}""#)).unwrap_or_default();
        let body = format!(r#"{{"chunk":[{}]{next}}}"#, events.join(","));
        ResponseTemplate::new(200).set_body_raw(body, "application/json")
    }

    /// The page the read asks for from `from` (`None`: the first) answers
    /// `answer`, `times` times when given.
    async fn serve_page(
        server: &MatrixMockServer,
        from: Option<&str>,
        answer: ResponseTemplate,
        times: Option<u64>,
    ) {
        let mock = Mock::given(method("GET"))
            .and(path_regex(RELATIONS_PATH))
            // Backward, newest first: the server's default, `b`, which Ruma
            // asks for by leaving `dir` out; and not recursing, which it
            // asks for by leaving `recurse` out.
            .and(query_param_is_missing("dir"))
            .and(query_param_is_missing("recurse"))
            .and(query_param("limit", "100"));
        let mock = match from {
            Some(from) => mock.and(query_param("from", from)),
            None => mock.and(query_param_is_missing("from")),
        }
        .respond_with(answer);
        let mock = match times {
            Some(times) => mock.expect(times),
            None => mock,
        };
        mock.mount(server.server()).await;
    }

    fn message(event_id: &str, sender: &str, content: serde_json::Value) -> String {
        json!({
            "type": "m.room.message",
            "event_id": event_id,
            "sender": sender,
            "origin_server_ts": 1,
            "content": content,
        })
        .to_string()
    }

    fn marker(event_id: &str, sender: &str, post: &str) -> String {
        message(event_id, sender, marker_content(&live(post).unwrap()))
    }

    fn marker_content(live: &LivePost) -> serde_json::Value {
        let content =
            live.marker_content(spiral_app_artifact::LivePostAction::Published, "G", "$root");
        serde_json::from_str(&content).unwrap()
    }

    fn words(event_id: &str, sender: &str) -> String {
        message(event_id, sender, json!({ "msgtype": "m.text", "body": "make it blue" }))
    }

    fn draft() -> String {
        words("$draft", "@assistant-example:localhost")
    }

    fn live(post: &str) -> Option<LivePost> {
        Some(LivePost {
            room_id: "!group:spiral.md".to_owned(),
            event_id: post.to_owned(),
            room_name: "G".to_owned(),
        })
    }

    async fn read_promptly(room: &SdkRoom) -> Result<Option<LivePost>, SpiralThreadReadError> {
        tokio::time::timeout(PROMPTLY, read_live_post(room, "$root", "$draft", PROMPTLY))
            .await
            .expect("the read ended at once")
    }

    #[tokio::test]
    async fn the_newest_marker_is_read_from_the_server_across_pages() {
        let (server, room, own) = thread_room().await;
        serve_page(&server, None, page(&[words("$t", &own), draft()], Some("p2")), Some(1)).await;
        let older = [marker("$m2", &own, "$new"), marker("$m1", &own, "$old")];
        serve_page(&server, Some("p2"), page(&older, None), Some(1)).await;
        assert_eq!(read_promptly(&room).await, Ok(live("$new")));
        server.server().verify().await;
    }

    #[tokio::test]
    async fn the_read_stops_once_it_holds_the_marker_and_the_draft() {
        let (server, room, own) = thread_room().await;
        let newest = [marker("$m2", &own, "$new"), draft()];
        serve_page(&server, None, page(&newest, Some("p2")), Some(1)).await;
        serve_page(&server, Some("p2"), page(&[], None), Some(0)).await;
        assert_eq!(read_promptly(&room).await, Ok(live("$new")));
        server.server().verify().await;
    }

    #[tokio::test]
    async fn the_read_goes_on_for_the_draft_after_the_marker() {
        let (server, room, own) = thread_room().await;
        serve_page(&server, None, page(&[marker("$m2", &own, "$new")], Some("p2")), Some(1)).await;
        serve_page(&server, Some("p2"), page(&[draft()], None), Some(1)).await;
        assert_eq!(read_promptly(&room).await, Ok(live("$new")));
        server.server().verify().await;
    }

    #[tokio::test]
    async fn a_failed_page_fails_the_read_rather_than_answer_none() {
        let (server, room, own) = thread_room().await;
        serve_page(&server, None, page(&[words("$t", &own), draft()], Some("p2")), None).await;
        let failure = ResponseTemplate::new(500)
            .set_body_json(json!({ "errcode": "M_UNKNOWN", "error": "down" }));
        serve_page(&server, Some("p2"), failure, None).await;
        assert!(matches!(
            read_promptly(&room).await,
            Err(SpiralThreadReadError::Unavailable { .. })
        ));
    }

    #[tokio::test]
    async fn a_read_without_the_draft_is_incomplete() {
        let (server, room, own) = thread_room().await;
        serve_page(&server, None, page(&[marker("$m1", &own, "$old")], None), None).await;
        assert_eq!(read_promptly(&room).await, Err(SpiralThreadReadError::Incomplete));
    }

    #[tokio::test]
    async fn an_own_event_this_device_cant_decrypt_fails_the_read() {
        let (server, room, own) = thread_room().await;
        let encrypted = json!({
            "type": "m.room.encrypted",
            "event_id": "$u",
            "sender": own,
            "origin_server_ts": 1,
            "content": {
                "algorithm": "m.megolm.v1.aes-sha2",
                "ciphertext": "AwgAEnACgAkLmt6qF84IK++J7UDH2Za1YVchHyprqTqsg",
                "device_id": "DEVICE",
                "sender_key": "Bb4iZ9dqcHqKHuHMbGbEu9P9CP9ckDsZcy0CshOCfwI",
                "session_id": "ZdvOU6jrO8gEaMSu1zHXZEtfVGHtwrt0fFyOeMHjGDs",
            },
        })
        .to_string();
        let events = [encrypted, marker("$m1", &own, "$old"), draft()];
        serve_page(&server, None, page(&events, None), None).await;
        assert_eq!(read_promptly(&room).await, Err(SpiralThreadReadError::Undecryptable));
    }

    /// A server can write a marker with the person's name on it: in an
    /// encrypted room one in the clear never moves a draft to another post.
    #[tokio::test]
    async fn a_live_post_marker_in_clear_is_ignored_in_an_encrypted_room() {
        let (server, room, own) = thread_room().await;
        let encryption = EventFactory::new().room(room.room_id()).sender(room.own_user_id());
        let encrypted =
            JoinedRoomBuilder::new(room.room_id()).add_state_event(encryption.room_encryption());
        server.sync_room(&room.client(), encrypted).await;
        assert!(room.encryption_state().is_encrypted());
        let events = [marker("$m2", &own, "$forged"), draft()];
        serve_page(&server, None, page(&events, None), None).await;
        assert_eq!(read_promptly(&room).await, Ok(None));
    }

    /// The person's own marker, as their other device or this one sent it.
    #[tokio::test]
    async fn a_decrypted_live_post_marker_is_read_in_an_encrypted_room() {
        let stores = tempfile::tempdir().unwrap();
        let (server, room, _bob, _bobs_room) = alice_and_bob(stores.path()).await;
        let own = room.own_user_id().to_string();
        let in_clear: serde_json::Value =
            serde_json::from_str(&marker("$m1", &own, "$new")).unwrap();
        let content = in_clear["content"].clone();
        let (sent, _key) = sent_encrypted(&server, &room, "$m1", "m.room.message", content).await;
        let events = [marker("$m2", &own, "$forged"), sent.to_string(), draft()];
        serve_page(&server, None, page(&events, None), None).await;
        assert_eq!(read_promptly(&room).await, Ok(live("$new")));
    }

    /// What a thread answers whose one marker names `$post` in the room
    /// `!group:spiral.md`, joined with `encryption`, when the server answers
    /// `answer` to the read of that post, made `reads` times.
    async fn live_post_in(
        encryption: EncryptionState,
        answer: ResponseTemplate,
        reads: u64,
    ) -> Option<LivePost> {
        let (server, room, own) = thread_room().await;
        let group = JoinedRoomBuilder::new(matrix_sdk::ruma::room_id!("!group:spiral.md"));
        let turned_on = EventFactory::new().sender(room.own_user_id()).room_encryption();
        let group = server
            .sync_room(
                &room.client(),
                if encryption.is_encrypted() { group.add_state_event(turned_on) } else { group },
            )
            .await;
        if matches!(encryption, EncryptionState::NotEncrypted) {
            let _plain = server.mock_room_state_encryption().plain().mount_as_scoped().await;
            group.request_encryption_state().await.unwrap();
        }
        assert_eq!(format!("{:?}", group.encryption_state()), format!("{encryption:?}"));
        serve_page(&server, None, page(&[marker("$m1", &own, "$post"), draft()], None), None).await;
        Mock::given(method("GET"))
            .and(path("/_matrix/client/v3/rooms/!group:spiral.md/event/$post"))
            .respond_with(answer)
            .expect(reads)
            .mount(server.server())
            .await;
        let read = read_promptly(&room).await.unwrap();
        server.server().verify().await;
        read
    }

    fn post_event(room_id: &str, event_id: &str, sender: &str) -> serde_json::Value {
        let content = json!({ "msgtype": "com.spiral.app", "body": "Where to?" });
        let mut event: serde_json::Value =
            serde_json::from_str(&message(event_id, sender, content)).unwrap();
        event["room_id"] = room_id.into();
        event
    }

    /// It isn't opened as it was sent, so it is no post to update.
    #[tokio::test]
    async fn a_live_post_sent_in_clear_is_none_once_its_room_is_encrypted() {
        let post = post_event("!group:spiral.md", "$post", "@example:localhost");
        let answer = || ResponseTemplate::new(200).set_body_json(&post);
        assert_eq!(live_post_in(EncryptionState::Encrypted, answer(), 1).await, None);
        // Where it opens, or may, the marker stands and the post isn't read.
        for encryption in [EncryptionState::NotEncrypted, EncryptionState::Unknown] {
            assert_eq!(live_post_in(encryption, answer(), 0).await, live("$post"));
        }
    }

    /// A read that fails is no answer about the post, nor is one this device
    /// can't decrypt.
    #[tokio::test]
    async fn a_live_post_that_cannot_be_read_keeps_its_marker() {
        let missing = json!({ "errcode": "M_NOT_FOUND", "error": "Event not found." });
        let mut undecryptable = post_event("!group:spiral.md", "$post", "@example:localhost");
        undecryptable["type"] = "m.room.encrypted".into();
        undecryptable["content"] = json!({
            "algorithm": "m.megolm.v1.aes-sha2",
            "ciphertext": "AwgAEnACgAkLmt6qF84IK++J7UDH2Za1YVchHyprqTqsg",
            "session_id": "ZdvOU6jrO8gEaMSu1zHXZEtfVGHtwrt0fFyOeMHjGDs",
        });
        for answer in [
            ResponseTemplate::new(404).set_body_json(missing),
            ResponseTemplate::new(200).set_body_json(undecryptable),
        ] {
            let read = live_post_in(EncryptionState::Encrypted, answer, 1).await;
            assert_eq!(read, live("$post"));
        }
    }

    /// The thread's own room was encrypted after the post went out, and the
    /// post sent since then is one to update.
    #[tokio::test]
    async fn in_the_threads_own_room_only_an_encrypted_live_post_is_updated() {
        let stores = tempfile::tempdir().unwrap();
        let (server, room, _bob, _bobs_room) = alice_and_bob(stores.path()).await;
        let (room_id, own) = (room.room_id().as_str(), room.own_user_id().as_str());
        let post = |event_id: &str| LivePost {
            room_id: room_id.to_owned(),
            event_id: event_id.to_owned(),
            room_name: "G".to_owned(),
        };
        let clear = post_event(room_id, "$clear", own);
        let content = clear["content"].clone();
        let (mut encrypted, _key) =
            sent_encrypted(&server, &room, "$encrypted", "m.room.message", content).await;
        encrypted["room_id"] = room_id.into();

        for (event, wanted) in [(clear, None), (encrypted, Some(post("$encrypted")))] {
            let event_id = event["event_id"].as_str().unwrap();
            let content = marker_content(&post(event_id));
            let marker =
                sent_encrypted_again(&server, &room, "$m1", "m.room.message", content).await;
            let _thread = Mock::given(method("GET"))
                .and(path_regex(RELATIONS_PATH))
                .respond_with(page(&[marker.to_string(), draft()], None))
                .mount_as_scoped(server.server())
                .await;
            let _post = Mock::given(method("GET"))
                .and(path(format!("/_matrix/client/v3/rooms/{room_id}/event/{event_id}")))
                .respond_with(ResponseTemplate::new(200).set_body_json(&event))
                .expect(1)
                .mount_as_scoped(server.server())
                .await;
            assert_eq!(read_promptly(&room).await, Ok(wanted), "{event_id}");
        }
    }

    /// «No marker» would be a guess in a room that may be encrypted.
    #[tokio::test]
    async fn a_read_fails_when_the_rooms_encryption_cannot_be_read() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room =
            server.sync_joined_room(&client, matrix_sdk::ruma::room_id!("!dm:spiral.md")).await;
        server.mock_room_state_encryption().error500().mount().await;
        serve_page(&server, None, page(&[draft()], None), None).await;
        assert!(matches!(
            read_promptly(&room).await,
            Err(SpiralThreadReadError::Unavailable { .. })
        ));
    }

    #[tokio::test]
    async fn an_endless_next_page_is_too_long() {
        let (server, room, own) = thread_room().await;
        serve_page(&server, None, page(&[words("$t", &own)], Some("again")), Some(1)).await;
        let again = page(&[words("$t", &own)], Some("again"));
        let more = u64::from(LIVE_POST_MAX_PAGES) - 1;
        serve_page(&server, Some("again"), again, Some(more)).await;
        assert_eq!(read_promptly(&room).await, Err(SpiralThreadReadError::TooLong));
        server.server().verify().await;
    }

    #[tokio::test]
    async fn a_read_past_its_bound_is_too_long() {
        let (server, room, own) = thread_room().await;
        let slow = page(&[words("$t", &own)], None).set_delay(Duration::from_secs(3600));
        serve_page(&server, None, slow, None).await;
        let read = read_live_post(&room, "$root", "$draft", Duration::from_millis(200));
        let read = tokio::time::timeout(PROMPTLY, read).await.expect("the bound held");
        assert_eq!(read, Err(SpiralThreadReadError::TooLong));
    }

    #[tokio::test]
    async fn a_root_that_isnt_an_event_id_is_unavailable() {
        let (_server, room, _own) = thread_room().await;
        let read = read_live_post(&room, "root", "$draft", PROMPTLY).await;
        assert!(matches!(read, Err(SpiralThreadReadError::Unavailable { .. })));
    }

    /// A vector's event: its text, or its parts (`text`, `repeat`) joined.
    fn text_of(event: &serde_json::Value) -> String {
        if let Some(text) = event.as_str() {
            return text.to_owned();
        }
        let part = |part: &serde_json::Value| match part["text"].as_str() {
            Some(text) => text.to_owned(),
            None => part["repeat"]
                .as_str()
                .unwrap()
                .repeat(usize::try_from(part["count"].as_u64().unwrap()).unwrap()),
        };
        event.as_array().unwrap().iter().map(part).collect()
    }

    /// The bug this read exists for: the SDK's relations read answers from
    /// the event cache once it holds any relation of the root. With the
    /// cache holding an old marker, that read still answers it, while this
    /// one asks the server and answers the newer marker there.
    #[tokio::test]
    async fn a_primed_event_cache_is_never_the_answer() {
        use matrix_sdk::ruma::{events::AnySyncTimelineEvent, serde::Raw};
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        assert!(client.event_cache().is_some(), "the event cache is on by default");
        let room_id = matrix_sdk::ruma::room_id!("!dm:spiral.md");
        let own = client.user_id().unwrap().to_string();
        let sync =
            |json: String| -> Raw<AnySyncTimelineEvent> { Raw::from_json_string(json).unwrap() };
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room_id)
                    .add_timeline_event(sync(words("$root", &own)))
                    .add_timeline_event(sync(marker("$m1", &own, "$old"))),
            )
            .await;
        let room = client.get_room(room_id).unwrap();
        server.mock_room_state_encryption().plain().mount().await;
        let root = matrix_sdk::ruma::event_id!("$root");

        // Cache primed: the SDK's read answers it, without the newer marker.
        let (_, cached) = room
            .load_or_fetch_event_with_relations(root, Some(vec![RelationType::Thread]), None)
            .await
            .unwrap();
        let cached: Vec<String> =
            cached.iter().filter_map(|event| event.event_id().map(|id| id.to_string())).collect();
        assert_eq!(cached, ["$m1"]);

        let newest = [marker("$m2", &own, "$new"), draft(), marker("$m1", &own, "$old")];
        serve_page(&server, None, page(&newest, None), Some(1)).await;
        assert_eq!(read_promptly(&room).await, Ok(live("$new")));
        server.server().verify().await;
    }

    /// Every `live_post_newest` vector, served as one page to a room: the
    /// SDK's read hands the crate what the server sent.
    #[tokio::test]
    async fn every_live_post_vector_reads_through_a_room() {
        let vectors: serde_json::Value = serde_json::from_str(include_str!(
            "../../../crates/spiral-app-artifact/tests/data/W9-post-artifact-vectors.json"
        ))
        .unwrap();
        let cases = vectors["live_post_newest"].as_array().unwrap();
        assert_eq!(cases.len(), 26);
        for case in cases {
            let name = &case["name"];
            let (server, room, own) = thread_room().await;
            // The vectors' person is this session's.
            let theirs = case["own_user_id"].as_str().unwrap();
            let events: Vec<String> = case["events"]
                .as_array()
                .unwrap()
                .iter()
                .map(|event| text_of(event).replace(theirs, &own))
                .collect();
            serve_page(&server, None, page(&events, None), None).await;
            assert_eq!(case["room_id"], "!dm:spiral.md", "{name}");
            let thread_root = case["thread_root"].as_str().unwrap();
            let draft = case["draft_event_id"].as_str().unwrap();
            assert_eq!(thread_root, "$root", "{name}");
            let read = read_live_post(&room, thread_root, draft, PROMPTLY).await;
            let wanted = &case["expect"];
            let wanted = match wanted["error"].as_str() {
                Some("undecryptable") => Err(SpiralThreadReadError::Undecryptable),
                Some("incomplete") => Err(SpiralThreadReadError::Incomplete),
                Some(other) => panic!("not an error: {other}"),
                None => Ok((!wanted["marker"].is_null()).then(|| LivePost {
                    room_id: wanted["marker"]["room_id"].as_str().unwrap().to_owned(),
                    event_id: wanted["marker"]["event_id"].as_str().unwrap().to_owned(),
                    room_name: wanted["marker"]["room_name"].as_str().unwrap().to_owned(),
                })),
            };
            assert_eq!(read, wanted, "{name}");
        }
    }
}
