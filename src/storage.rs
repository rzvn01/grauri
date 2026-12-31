//! Watches whether the storage of this server still answers.
//!
//! A network volume that is out of reach gives no error: whoever reads from it waits. The server
//! still answers searches from its memory then, but does not see what others write meanwhile. If
//! another server of the same installation still reaches the storage, this one is not ready until
//! its own storage answers again. If nobody reaches it, nothing can have changed, and all of them
//! go on answering.
use crate::access::Keys;
use crate::fsio;
use crate::ha::Ha;
use crate::relay::{Connector, ANYBODY, UNKNOWN};
use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, StatusCode};
use http_body_util::{BodyExt, Limited};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Time between two looks at the storage.
const PAUSE: Duration = Duration::from_secs(1);
/// A look that takes longer than this is a sign that the storage is out of reach.
const PATIENCE: Duration = Duration::from_secs(10);
/// Time between two rounds of questions to the other servers, and for each answer.
const ROUND: Duration = Duration::from_secs(3);
const ANSWER: Duration = Duration::from_secs(2);
/// Other servers are forgotten after this time without a word, and at most so many are known.
const FORGET: Duration = Duration::from_secs(600);
const MOST: usize = 16;
/// Says who asks.
const PEER: &str = "x-grauri-peer";

/// What a server says about itself, and how the others reach it.
#[derive(Serialize, Deserialize, Clone, Default)]
pub struct Peer {
    pub address: String,
    /// SHA-256 of its certificate, empty without encryption.
    pub fingerprint: String,
    /// Its storage does not answer.
    pub hangs: bool,
}

/// Room that is kept free, of a volume with this size.
pub fn reserve(size: u64) -> u64 {
    fsio::reserve(size)
}

#[derive(Default)]
pub struct Storage {
    /// When the present look began.
    began: Mutex<Option<Instant>>,
    room: Mutex<Option<(u64, u64)>>,
    peers: Mutex<BTreeMap<String, (Peer, Instant)>>,
    /// Another server reaches the storage, and this one does not.
    behind: AtomicBool,
}

impl Storage {
    /// Looks at the storage from now on, in a thread of its own that may wait for ever.
    pub fn watch(dir: &Path) -> Arc<Storage> {
        let storage = Arc::new(Storage::default());
        let (watched, dir) = (Arc::downgrade(&storage), dir.to_path_buf());
        let look = move || {
            while let Some(s) = watched.upgrade() {
                *s.began.lock() = Some(Instant::now());
                // An error is an answer too.
                let _ = fsio::read_small(&dir.join("OWNER"));
                let room = fsio::room(&dir).ok();
                *s.room.lock() = room;
                *s.began.lock() = None;
                drop(s);
                std::thread::sleep(PAUSE);
            }
        };
        std::thread::Builder::new().name("storage".into()).spawn(look).expect("thread starts");
        storage
    }

    /// For how long the storage has not answered.
    pub fn silent(&self) -> Duration {
        self.began.lock().map_or(Duration::ZERO, |at| at.elapsed())
    }

    /// Whether the storage seems to be out of reach.
    pub fn hangs(&self) -> bool {
        self.silent() > PATIENCE
    }

    /// Free bytes and size of the volume, as of the last look.
    pub fn room(&self) -> Option<(u64, u64)> {
        *self.room.lock()
    }

    /// Whether answers from memory can be older than what others have stored.
    pub fn is_behind(&self) -> bool {
        self.behind.load(Ordering::Relaxed) && self.hangs()
    }

    /// Notes what became of a round of questions.
    pub fn compare(&self, another_reaches_it: bool) {
        let behind = self.hangs() && another_reaches_it;
        if self.behind.swap(behind, Ordering::Relaxed) != behind {
            match behind {
                true => {
                    eprintln!("the storage does not answer here, but another server reaches it; not ready")
                }
                false => println!("the storage answers again"),
            }
        }
    }

    /// Whether the storage hangs, for others.
    pub fn said(&self) -> String {
        serde_json::json!({ "hangs": self.hangs() }).to_string()
    }

    /// Asks this server from now on, with the certificate that it has now.
    fn remember(&self, peer: Peer) {
        let mut peers = self.peers.lock();
        if peers.len() < MOST || peers.contains_key(&peer.address) {
            peers.insert(peer.address.clone(), (peer, Instant::now()));
        }
    }

    /// The answer to another server that asks, and that is asked from now on as well.
    pub fn answer(&self, headers: &HeaderMap) -> String {
        let peer = headers.get(PEER).and_then(|v| serde_json::from_slice::<Peer>(v.as_bytes()).ok());
        if let Some(peer) = peer.filter(|p| !p.address.is_empty()) {
            self.remember(peer);
        }
        self.said()
    }

    /// Asks the leader and everybody who has asked this server, again and again. For servers
    /// that share a directory: those of a group tell each other anyway.
    pub async fn ask_others(self: Arc<Storage>, ha: Arc<Ha>, keys: Keys, address: String) {
        loop {
            let me = Peer {
                address: address.clone(),
                fingerprint: ha.fingerprint.lock().clone(),
                hangs: self.hangs(),
            };
            // A leader is remembered: whoever takes over from it goes on asking it. So it learns the
            // certificate of the new leader, also if its own storage hangs from then on. A server
            // makes a new certificate at every start. What is known from a storage that hangs is old.
            let leader = ha.state().leader.filter(|b| b.address != address && !me.hangs);
            if let Some(b) = leader {
                self.remember(Peer { address: b.address, fingerprint: b.fingerprint, hangs: false });
            }
            let mut others: Vec<Peer> = {
                let mut peers = self.peers.lock();
                peers.retain(|_, (_, at)| at.elapsed() < FORGET);
                peers.values().map(|(p, _)| p.clone()).collect()
            };
            let strict = ha.strict.load(Ordering::Relaxed);
            others.retain(|p| {
                p.address != address && p.fingerprint != UNKNOWN && !(strict && p.fingerprint.is_empty())
            });
            let asked = others.iter().map(|p| ask(p, &me, &keys));
            let answers = futures_util::future::join_all(asked).await;
            self.compare(answers.into_iter().flatten().any(|hangs| !hangs));
            tokio::time::sleep(ROUND).await;
        }
    }
}

/// Whether the storage of another server hangs. None if it does not say. If this server cannot
/// prove whom it asks, it asks without its key and says nothing about itself: the other one can have
/// a new certificate since its last start, and a storage that hangs does not tell it. A stranger who
/// answers can only make a server not ready whose storage is out of reach.
async fn ask(peer: &Peer, me: &Peer, keys: &Keys) -> Option<bool> {
    let known = question(peer, "/peer", Some((me, keys)));
    match tokio::time::timeout(ANSWER, known).await.ok().flatten() {
        None if me.hangs => tokio::time::timeout(ANSWER, question(peer, "/storage", None)).await.ok()?,
        answer => answer,
    }
}

async fn question(peer: &Peer, path: &str, with: Option<(&Peer, &Keys)>) -> Option<bool> {
    #[derive(Deserialize)]
    struct Answer {
        hangs: bool,
    }
    let scheme = if peer.fingerprint.is_empty() { "http" } else { "https" };
    let whom = if with.is_some() { &peer.fingerprint } else { ANYBODY };
    let expected = if peer.fingerprint.is_empty() { "" } else { whom };
    let expected = Arc::new(std::sync::Mutex::new(expected.to_string()));
    let client = Client::builder(TokioExecutor::new()).build(Connector { expected, grpc: false });
    let mut request = Request::get(format!("{scheme}://{}{path}", peer.address));
    if let Some((me, keys)) = with {
        request = request.header(PEER, HeaderValue::from_str(&serde_json::to_string(me).ok()?).ok()?);
        if let Some(key) = &keys.full {
            request = request.header("api-key", key);
        }
    }
    let answer = client.request(request.body(Body::empty()).ok()?).await.ok()?;
    if answer.status() != StatusCode::OK {
        return None;
    }
    let body = Limited::new(answer.into_body(), 1 << 10).collect().await.ok()?.to_bytes();
    serde_json::from_slice::<Answer>(&body).ok().map(|a| a.hangs)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_server_that_is_alone_with_the_problem_is_behind() {
        let s = Storage::default();
        s.compare(true);
        assert!(!s.is_behind() && !s.hangs());
        *s.began.lock() = Instant::now().checked_sub(PATIENCE * 2);
        s.compare(false);
        assert!(!s.is_behind() && s.hangs());
        s.compare(true);
        assert!(s.is_behind());
        // As soon as the storage answers, without another round of questions.
        *s.began.lock() = None;
        assert!(!s.is_behind());
    }

    #[test]
    fn whoever_asks_is_asked_and_the_list_stays_short() {
        let s = Storage::default();
        for i in 0..100 {
            let peer = Peer { address: format!("server-{i}:6333"), ..Peer::default() };
            let mut head = HeaderMap::new();
            head.insert(PEER, serde_json::to_string(&peer).unwrap().parse().unwrap());
            assert_eq!(s.answer(&head), r#"{"hangs":false}"#);
        }
        s.answer(&HeaderMap::new());
        assert_eq!(s.peers.lock().len(), MOST);
        // One that is known has a new certificate after a start.
        let again = Peer { address: "server-3:6333".into(), fingerprint: "new".into(), hangs: false };
        s.remember(again);
        let peers = s.peers.lock();
        assert_eq!((peers.len(), &*peers["server-3:6333"].0.fingerprint), (MOST, "new"));
    }
}
