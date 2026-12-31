//! Messages between the members, below `/group/` on the address of the REST interface.
//!
//! Every message and every answer is signed with a key made from the API key. The address of a
//! pod that is gone can belong to somebody else a moment later, and a wrong "stored it" would
//! be a lost write.
use super::state::{At, Contents, Snapshot, KEY};
use super::{log, Entry, Group, Id, Kind, Member, Vote};
use crate::engine::{Error, Incoming, Op};
use crate::frame;
use axum::body::{Body, Bytes};
use axum::http::{Request, StatusCode};
use axum::response::{IntoResponse, Response};
use futures_util::Stream;
use http_body_util::{BodyExt, Limited};
use openraft::errors::{NetworkError, RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::{Backoff, RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendError, AppendResult, ConflictHint, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::{OptionalSend, SnapshotMeta};
use ring::{digest, hmac};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

const SIGN: &str = "x-grauri-sign";
const NONCE: &str = "x-grauri-nonce";
const FROM: &str = "x-grauri-from";
/// Number of the member that a message is for. 0 if it is not known.
const TO: &str = "x-grauri-to";
const META: &str = "x-grauri-meta";
/// Length of the body, and a signature for it. Nobody else can make this server read much.
const SIZE: &str = "x-grauri-size";
const SIZE_SIGN: &str = "x-grauri-size-sign";
/// One entry can be as large as a request, which takes more room as an entry.
const LARGEST: usize = 3 << 30;
/// Parts of the contents that are sent to a new member.
const PART: usize = 1 << 20;

/// The key that signs messages, made from the API key.
pub fn key_of(secret: &str) -> hmac::Key {
    let base = hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes());
    hmac::Key::new(hmac::HMAC_SHA256, hmac::sign(&base, b"grauri group 1").as_ref())
}

fn hash(b: &[u8]) -> String {
    log_hex(digest::digest(&digest::SHA256, b).as_ref())
}

fn log_hex(b: &[u8]) -> String {
    crate::accounts::hex(b)
}

fn sign(key: &hmac::Key, parts: &[&str]) -> String {
    log_hex(hmac::sign(key, parts.join("\n").as_bytes()).as_ref())
}

fn signed(key: &hmac::Key, parts: &[&str], sign: &str) -> bool {
    crate::accounts::same(&self::sign(key, parts), sign)
}

/// What went wrong with a message.
#[derive(Debug)]
pub enum Trouble {
    /// Nobody was reached, or it was the wrong one.
    Away(String),
    /// Something may have arrived.
    Broken(String),
}

impl std::fmt::Display for Trouble {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (Trouble::Away(m) | Trouble::Broken(m)) = self;
        write!(f, "{m}")
    }
}

impl std::error::Error for Trouble {}

impl From<Trouble> for RPCError<Kind> {
    fn from(t: Trouble) -> Self {
        match t {
            Trouble::Away(_) => RPCError::Unreachable(Unreachable::new(&t)),
            Trouble::Broken(_) => RPCError::Network(NetworkError::new(&t)),
        }
    }
}

/// Everything besides the entries.
#[derive(Serialize, Deserialize)]
struct AppendHead {
    vote: Vote,
    before: Option<Id>,
    commit: Option<Id>,
}

/// The answer to it. The library has no form for the network.
#[derive(Serialize, Deserialize)]
enum Appended {
    Yes(Option<Id>),
    Conflict(Id, Option<Vec<Id>>),
    Higher(Vote),
}

fn pack(out: &mut Vec<u8>, part: &[u8]) {
    out.extend_from_slice(&(part.len() as u32).to_le_bytes());
    out.extend_from_slice(part);
}

fn unpack<'a>(rest: &mut &'a [u8]) -> Option<&'a [u8]> {
    let n = u32::from_le_bytes(rest.get(..4)?.try_into().ok()?) as usize;
    let part = rest.get(4..4 + n)?;
    *rest = &rest[4 + n..];
    Some(part)
}

fn json<T: Serialize>(v: &T) -> Vec<u8> {
    serde_json::to_vec(v).expect("messages are valid json")
}

/// How a pod introduces itself.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Hello {
    pub id: u64,
    pub member: Member,
    /// It has never belonged to a group.
    pub fresh: bool,
    pub leader: Option<u64>,
    /// The members with a vote, if it knows the leader.
    #[serde(default)]
    pub voters: Vec<u64>,
    /// Free bytes of its volume, if they are too few for new data.
    #[serde(default)]
    pub short: Option<u64>,
    /// SHA-256 of the certificate that it shows. Versions before 0.16 do not name it.
    #[serde(default)]
    pub fingerprint: String,
    /// Its volume does not answer.
    #[serde(default)]
    pub hangs: bool,
}

impl Group {
    /// Sends a message and checks who answers. `to` is 0 if the number is not known.
    async fn send(
        &self,
        what: &str,
        to: u64,
        address: &str,
        body: Vec<u8>,
        time: Duration,
    ) -> Result<Bytes, Trouble> {
        let nonce = log_hex(&super::random::<16>());
        let (from, to) = (self.id.to_string(), to.to_string());
        let size = body.len().to_string();
        let signs = (
            sign(&self.key, &["size", what, &from, &to, &nonce, &size]),
            sign(&self.key, &[what, &from, &to, &nonce, "", &hash(&body)]),
        );
        let request = Request::post(format!("http://{address}/group/{what}"))
            .header(FROM, &from)
            .header(TO, &to)
            .header(NONCE, &nonce)
            .header(SIZE, size)
            .header(SIZE_SIGN, signs.0)
            .header(SIGN, signs.1)
            .body(body.into())
            .map_err(|e| Trouble::Away(e.to_string()))?;
        let work = async {
            let answer = self.client.request(request).await.map_err(|e| {
                let text = format!("{address}: {e}");
                if e.is_connect() {
                    Trouble::Away(text)
                } else {
                    Trouble::Broken(text)
                }
            })?;
            let status = answer.status();
            let head = |n: &str| answer.headers().get(n).and_then(|v| v.to_str().ok()).map(String::from);
            let sign = head(SIGN).unwrap_or_default();
            let body = Limited::new(answer.into_body(), 64 << 20).collect().await;
            let body = body.map_err(|e| Trouble::Broken(format!("{address}: {e}")))?.to_bytes();
            if !signed(&self.key, &["answer", &nonce, status.as_str(), &hash(&body)], &sign) {
                return Err(Trouble::Away(format!("{address}: the answer is not from a member ({status})")));
            }
            if status == StatusCode::MISDIRECTED_REQUEST {
                return Err(Trouble::Away(format!("{address}: another member is there now")));
            }
            if status != StatusCode::OK {
                return Err(Trouble::Broken(format!("{address}: {}", String::from_utf8_lossy(&body))));
            }
            Ok(body)
        };
        let late = |_| Trouble::Broken(format!("{address}: no answer in {time:.1?}"));
        tokio::time::timeout(time, work).await.map_err(late)?
    }

    pub(super) async fn ask<Q: Serialize, A: DeserializeOwned>(
        &self,
        what: &str,
        to: u64,
        address: &str,
        q: &Q,
        time: Duration,
    ) -> Result<A, Trouble> {
        let raw = self.send(what, to, address, json(q), time).await?;
        serde_json::from_slice(&raw).map_err(|e| Trouble::Broken(format!("{address}: {e}")))
    }

    /// Answers a message of another member.
    pub async fn answer(self: Arc<Self>, what: String, request: Request<Body>) -> Response {
        let (parts, body) = request.into_parts();
        let head = |n: &str| {
            let v = parts.headers.get(n).and_then(|v| v.to_str().ok());
            v.unwrap_or_default().to_string()
        };
        let (from, to, nonce, meta, given) = (head(FROM), head(TO), head(NONCE), head(META), head(SIGN));
        let reply = |code: StatusCode, body: Vec<u8>| {
            let sign = sign(&self.key, &["answer", &nonce, code.as_str(), &hash(&body)]);
            (code, [(SIGN, sign)], body).into_response()
        };
        // Strangers get nothing that is signed.
        let stranger = || StatusCode::FORBIDDEN.into_response();
        let right = |body: &str| signed(&self.key, &[&what, &from, &to, &nonce, &meta, body], &given);
        if what == "contents" {
            if !right("stream") {
                return stranger();
            }
            if to != self.id.to_string() {
                return reply(StatusCode::MISDIRECTED_REQUEST, Vec::new());
            }
            return match self.receive(&meta, &nonce, body).await {
                Ok(body) => reply(StatusCode::OK, body),
                Err(e) => reply(StatusCode::INTERNAL_SERVER_ERROR, e.into_bytes()),
            };
        }
        let (size, size_sign) = (head(SIZE), head(SIZE_SIGN));
        if !signed(&self.key, &["size", &what, &from, &to, &nonce, &size], &size_sign) {
            return stranger();
        }
        let size = size.parse::<usize>().unwrap_or(0).min(LARGEST);
        let Ok(body) = Limited::new(body, size).collect().await else { return stranger() };
        let body = body.to_bytes();
        if !right(&hash(&body)) {
            return stranger();
        }
        if to != "0" && to != self.id.to_string() {
            return reply(StatusCode::MISDIRECTED_REQUEST, Vec::new());
        }
        match self.handle(&what, &body).await {
            Ok(body) => reply(StatusCode::OK, body),
            Err(e) => reply(StatusCode::INTERNAL_SERVER_ERROR, e.into_bytes()),
        }
    }

    async fn handle(self: &Arc<Self>, what: &str, body: &[u8]) -> Result<Vec<u8>, String> {
        fn read<T: DeserializeOwned>(b: &[u8]) -> Result<T, String> {
            serde_json::from_slice(b).map_err(|e| e.to_string())
        }
        if what == "hello" {
            let other: Hello = read(body)?;
            self.met(&other, false);
            return Ok(json(&self.hello()));
        }
        let raft = self.raft.get().ok_or("this member is just starting")?;
        let text = |e: &dyn std::fmt::Display| e.to_string();
        match what {
            "append" => {
                let rest = &mut &body[..];
                let head: AppendHead = read(unpack(rest).ok_or("the message is cut off")?)?;
                let mut entries: Vec<Entry> = Vec::new();
                while !rest.is_empty() {
                    let e = unpack(rest).and_then(log::decode);
                    entries.push(e.ok_or("an entry cannot be read")?);
                }
                let request = AppendEntriesRequest {
                    vote: head.vote,
                    prev_log_id: head.before,
                    entries,
                    leader_commit: head.commit,
                };
                let done = raft.append_entries(request).await.map_err(|e| text(&e))?;
                Ok(json(&match done {
                    Ok(id) => Appended::Yes(id),
                    Err(AppendError::Conflict { log_id, hint }) => {
                        Appended::Conflict(log_id, hint.map(|h| h.log_ids))
                    }
                    Err(AppendError::HigherVote(v)) => Appended::Higher(v),
                }))
            }
            "vote" => Ok(json(&raft.vote(read(body)?).await.map_err(|e| text(&e))?)),
            "pre-vote" => Ok(json(&raft.pre_vote(read(body)?).await.map_err(|e| text(&e))?)),
            "lead" => Ok(json(&raft.handle_transfer_leader(read(body)?).await.map_err(|e| text(&e))?)),
            "join" => {
                let other: Hello = read(body)?;
                self.met(&other, false);
                self.let_in(other).await?;
                Ok(json(&true))
            }
            _ => Err(format!("`{what}` is not known")),
        }
    }

    /// Takes over everything from the leader.
    async fn receive(&self, meta: &str, nonce: &str, body: Body) -> Result<Vec<u8>, String> {
        let (vote, meta): (Vote, SnapshotMeta<_, _>) =
            serde_json::from_str(meta).map_err(|e| e.to_string())?;
        let raft = self.raft.get().ok_or("this member is just starting")?;
        let engine = self.engine.get().ok_or("this member is just starting")?;
        let mut one = self.receiving.try_lock().map_err(|_| "the contents are on their way already")?;
        // Together with what is there now, which stays until everything has come.
        let narrow = || {
            let (free, all) = self.storage.room()?;
            let why =
                "the volume has too little room to take over the contents beside what it has; make it larger";
            (free < crate::fsio::reserve(all)).then(|| format!("{why} ({} MB are free)", free >> 20))
        };
        if one.is_some_and(|at| at.elapsed() < Duration::from_secs(60)) {
            return Err("there was too little room a moment ago".into());
        }
        let new = Incoming::new(&self.dir, engine.status().epoch).map_err(|e| e.to_string())?;
        let mut new = Some(new);
        let mut parts = Parts { body, have: Vec::new() };
        let (mut number, mut at) = (0u64, None);
        loop {
            let part = parts.next(&self.key, nonce, number).await?;
            number += 1;
            if let Some(why) = narrow() {
                eprintln!("{why}");
                *one = Some(Instant::now());
                return Err(why);
            }
            let last = part.is_empty();
            let mut own = new.take().expect("it is put back");
            let done = tokio::task::spawn_blocking(move || -> Result<_, Error> {
                let mut at = None;
                let ops = frame::decode_ops(&part).ok_or_else(|| Error::Corrupt("the contents".into()))?;
                for op in ops {
                    let Op::Put(k, v) = op else { continue };
                    if k == KEY {
                        at = Some(At::read(&v)?);
                    }
                    own.add(k, v)?;
                }
                if last {
                    own.finish()?;
                }
                Ok((own, at))
            });
            let (own, found) = done.await.map_err(|e| e.to_string())?.map_err(|e| e.to_string())?;
            new = Some(own);
            at = found.or(at);
            if last {
                break;
            }
        }
        if at.and_then(|a| a.id) != meta.last_log_id {
            return Err("the contents do not belong to their number".into());
        }
        println!("received all contents from the leader, {number} parts");
        crate::fsio::crash_point("contents-received");
        let snapshot = Snapshot { meta, snapshot: Contents::Came(new.expect("it was put back")) };
        let done = raft.install_full_snapshot(vote, snapshot).await.map_err(|e| e.to_string())?;
        Ok(json(&done))
    }
}

/// The parts of the contents: length, bytes and signature of each. An empty one is the end.
struct Parts {
    body: Body,
    have: Vec<u8>,
}

fn sign_part(key: &hmac::Key, nonce: &str, number: u64, part: &[u8]) -> hmac::Tag {
    let mut c = hmac::Context::with_key(key);
    c.update(b"part");
    c.update(nonce.as_bytes());
    c.update(&number.to_le_bytes());
    c.update(part);
    c.sign()
}

impl Parts {
    async fn next(&mut self, key: &hmac::Key, nonce: &str, number: u64) -> Result<Vec<u8>, String> {
        let mut need = 4;
        loop {
            if self.have.len() >= 4 {
                let n = u32::from_le_bytes(self.have[..4].try_into().expect("four bytes")) as usize;
                if n > LARGEST {
                    return Err("a part is too large".into());
                }
                need = 4 + n + 32;
            }
            if need > 4 && self.have.len() >= need {
                let rest = self.have.split_off(need);
                let whole = std::mem::replace(&mut self.have, rest);
                let (part, tag) = whole[4..].split_at(need - 36);
                if sign_part(key, nonce, number, part).as_ref() != tag {
                    return Err("a part is not from a member".into());
                }
                return Ok(part.to_vec());
            }
            let next = self.body.frame().await.ok_or("the contents are cut off")?;
            if let Ok(data) = next.map_err(|e| e.to_string())?.into_data() {
                self.have.extend_from_slice(&data);
            }
        }
    }
}

/// A body whose parts come from a thread.
struct Channel(tokio::sync::mpsc::Receiver<Result<Bytes, std::io::Error>>);

impl Stream for Channel {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, c: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_recv(c)
    }
}

/// `GRAURI_GROUP_LATE_MS`, only for tests.
fn late() -> Option<Duration> {
    static GIVEN: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
    let given = GIVEN.get_or_init(|| std::env::var("GRAURI_GROUP_LATE_MS").ok()?.parse().ok());
    given.map(Duration::from_millis)
}

/// The way to one other member.
pub struct Link {
    group: Arc<Group>,
    to: u64,
    member: Member,
}

#[derive(Clone)]
pub struct Links(pub Arc<Group>);

impl RaftNetworkFactory<Kind> for Links {
    type Network = Link;

    async fn new_client(&mut self, to: u64, member: &Member) -> Link {
        Link { group: self.0.clone(), to, member: member.clone() }
    }
}

impl Link {
    fn address(&self) -> String {
        self.group.where_is(self.to).map_or_else(|| self.member.address.clone(), |m| m.address)
    }

    async fn ask<Q: Serialize, A: DeserializeOwned>(
        &self,
        what: &str,
        q: &Q,
        o: &RPCOption,
    ) -> Result<A, RPCError<Kind>> {
        Ok(self.group.ask(what, self.to, &self.address(), q, o.soft_ttl()).await?)
    }
}

/// A member is getting everything. Its next entries stay in the log for a while.
struct Copy(Arc<Group>, u64);

impl Copy {
    fn new(group: Arc<Group>, to: u64, last: u64) -> Copy {
        group.copies.lock().insert(to, (last, None));
        Copy(group, to)
    }
}

impl Drop for Copy {
    fn drop(&mut self) {
        if let Some(c) = self.0.copies.lock().get_mut(&self.1) {
            c.1 = Some(Instant::now());
        }
    }
}

impl RaftNetworkV2<Kind> for Link {
    type SnapshotData = Contents;

    async fn append_entries(
        &mut self,
        q: AppendEntriesRequest<Kind>,
        o: RPCOption,
    ) -> Result<AppendResult<Kind>, RPCError<Kind>> {
        let mut body = Vec::new();
        pack(&mut body, &json(&AppendHead { vote: q.vote, before: q.prev_log_id, commit: q.leader_commit }));
        q.entries.iter().for_each(|e| pack(&mut body, &log::encode(e)));
        // For tests: entries come later than signs of life.
        if let (false, Some(late)) = (q.entries.is_empty(), late()) {
            tokio::time::sleep(late).await;
        }
        // Large entries take a while, also on the disk of the other member.
        let time = o.soft_ttl() + Duration::from_millis(body.len() as u64 >> 13);
        let raw = self.group.send("append", self.to, &self.address(), body, time).await?;
        let done = serde_json::from_slice(&raw).map_err(|e| Trouble::Broken(e.to_string()))?;
        Ok(match done {
            Appended::Yes(id) => Ok(id),
            Appended::Conflict(log_id, hint) => {
                Err(AppendError::Conflict { log_id, hint: hint.map(ConflictHint::new) })
            }
            Appended::Higher(v) => Err(AppendError::HigherVote(v)),
        })
    }

    async fn vote(
        &mut self,
        q: VoteRequest<Kind>,
        o: RPCOption,
    ) -> Result<VoteResponse<Kind>, RPCError<Kind>> {
        self.ask("vote", &q, &o).await
    }

    async fn pre_vote(
        &mut self,
        q: VoteRequest<Kind>,
        o: RPCOption,
    ) -> Result<VoteResponse<Kind>, RPCError<Kind>> {
        self.ask("pre-vote", &q, &o).await
    }

    async fn transfer_leader(
        &mut self,
        q: TransferLeaderRequest<Kind>,
        o: RPCOption,
    ) -> Result<TransferLeaderResponse<Kind>, RPCError<Kind>> {
        self.ask("lead", &q, &o).await
    }

    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snapshot: Snapshot,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        o: RPCOption,
    ) -> Result<SnapshotResponse<Kind>, StreamingError<Kind>> {
        let group = self.group.clone();
        let meta = String::from_utf8(json(&(vote, &snapshot.meta))).expect("json is text");
        // The parts are signed with a number of this transfer, which the head has to name.
        let last = snapshot.meta.last_log_id.map_or(0, |i| i.index);
        let _copy = Copy::new(self.group.clone(), self.to, last);
        let transfer = group.send_contents(self.to, self.address(), meta, snapshot.snapshot, o.hard_ttl());
        let work = async {
            let done = transfer
                .await
                .and_then(|raw| serde_json::from_slice(&raw).map_err(|e| Trouble::Broken(e.to_string())));
            if done.is_err() {
                // Every try costs the engine a look at all contents.
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
            done.map_err(|e| RPCError::from(e).into())
        };
        tokio::select! {
            done = work => done,
            closed = cancel => Err(closed.into()),
        }
    }

    fn backoff(&self) -> Option<Backoff> {
        Some(Backoff::new(std::iter::repeat(Duration::from_millis(200))))
    }
}

impl Group {
    async fn send_contents(
        self: Arc<Self>,
        to: u64,
        address: String,
        meta: String,
        contents: Contents,
        time: Duration,
    ) -> Result<Bytes, Trouble> {
        let nonce = log_hex(&super::random::<16>());
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let (key, own, runtime) = (self.key.clone(), nonce.clone(), self.runtime.clone());
        let work = move || -> Result<(), Error> {
            let mut number = 0;
            let mut send = |part: &[u8]| {
                let mut out = Vec::with_capacity(part.len() + 36);
                pack(&mut out, part);
                out.extend_from_slice(sign_part(&key, &own, number, part).as_ref());
                number += 1;
                // Nobody waits for ever for a member that stands still.
                let sent =
                    runtime.block_on(tokio::time::timeout(Duration::from_secs(30), tx.send(Ok(out.into()))));
                sent.ok()
                    .and_then(Result::ok)
                    .ok_or_else(|| Error::Io("the other member stopped reading".into()))
            };
            let (mut ops, mut size) = (Vec::new(), 0);
            contents.visit(&mut |k, v| {
                size += k.len() + v.len() + 9;
                ops.push(Op::Put(k, v));
                if size >= PART {
                    size = 0;
                    send(&frame::encode_ops(&std::mem::take(&mut ops))?)?;
                }
                Ok(())
            })?;
            if !ops.is_empty() {
                send(&frame::encode_ops(&ops)?)?;
            }
            send(&[])
        };
        let reading = tokio::task::spawn_blocking(work);
        let (from, to) = (self.id.to_string(), to.to_string());
        let sign = sign(&self.key, &["contents", &from, &to, &nonce, &meta, "stream"]);
        let request = Request::post(format!("http://{address}/group/contents"))
            .header(FROM, from)
            .header(TO, to)
            .header(NONCE, &nonce)
            .header(META, meta)
            .header(SIGN, sign)
            .body(Body::from_stream(Channel(rx)))
            .map_err(|e| Trouble::Away(e.to_string()))?;
        let sent = async {
            let broken = |e: &dyn std::fmt::Display| Trouble::Broken(format!("{address}: {e}"));
            let answer = self.client.request(request).await.map_err(|e| broken(&e))?;
            let status = answer.status();
            let given = answer.headers().get(SIGN).and_then(|v| v.to_str().ok()).map(String::from);
            let body = Limited::new(answer.into_body(), 1 << 20).collect().await.map_err(|e| broken(&e))?;
            let body = body.to_bytes();
            let parts = ["answer", &nonce, status.as_str(), &hash(&body)];
            if !signed(&self.key, &parts, &given.unwrap_or_default()) {
                return Err(broken(&format!("the answer is not from a member ({status})")));
            }
            if status != StatusCode::OK {
                return Err(broken(&String::from_utf8_lossy(&body)));
            }
            Ok(body)
        };
        let late = |_| Trouble::Broken(format!("{address}: no answer in {time:.1?}"));
        let done = tokio::time::timeout(time, sent).await.map_err(late)?;
        // A part that could not be read here is the better explanation.
        match reading.await {
            Ok(Err(e)) if done.is_err() => Err(Trouble::Broken(e.to_string())),
            _ => done,
        }
    }
}
