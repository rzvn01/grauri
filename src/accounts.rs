//! People who sign in to the dashboard, and API keys for single applications.
//! Both are stored with the data, so every instance knows them.
use crate::company::{Identity, Refused};
use crate::rights::{self, Documents};
use crate::token::Token;
use crate::types::{ApiError, ApiResult};
use parking_lot::Mutex;
use ring::rand::{SecureRandom, SystemRandom};
use ring::{digest, hmac, pbkdf2};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const PREFIX: &str = "m/account/";
pub const COOKIE: &str = "grauri";
/// A session ends after this time at the latest.
pub const SESSION: u64 = 12 * 3600;
const ROUNDS: u32 = 600_000;
const SHORTEST: usize = 12;
const LONGEST: usize = 200;
/// Wrong passwords in a row before an account is locked for a while.
const TRIES: u32 = 10;
const LOCK: Duration = Duration::from_secs(15 * 60);

#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Debug)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    /// Everything, users and keys included.
    Admin,
    /// Changes data and collections.
    Editor,
    Reader,
}

/// Who somebody is for the provider of the company.
#[derive(Serialize, Deserialize, Clone, PartialEq)]
pub struct Link {
    issuer: String,
    subject: String,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct User {
    #[serde(default)]
    pub name: String,
    pub role: Role,
    /// None: all collections.
    #[serde(default)]
    pub collections: Option<Vec<String>>,
    /// Further collections of which only some points are shown.
    #[serde(default, skip_serializing_if = "Documents::is_empty")]
    pub documents: Documents,
    /// Empty for somebody who signs in with an account of the company.
    password: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub company: Option<Link>,
    #[serde(default)]
    pub disabled: bool,
    /// The password is temporary.
    #[serde(default)]
    pub must_change: bool,
    /// Sessions carry this number. A new one ends them all.
    #[serde(default)]
    stamp: u64,
    pub created: u64,
    #[serde(default)]
    pub last_login: Option<u64>,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct ApiKey {
    pub name: String,
    pub role: Role,
    #[serde(default)]
    pub collections: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Documents::is_empty")]
    pub documents: Documents,
    /// SHA-256 of the key. The key itself is long and random, so this is enough.
    hash: String,
    pub by: String,
    pub created: u64,
    pub expires: Option<u64>,
}

#[derive(Default, Clone)]
pub struct Accounts {
    pub users: BTreeMap<String, User>,
    pub keys: BTreeMap<String, ApiKey>,
    /// Signs sessions.
    secret: Option<Vec<u8>>,
    /// Sessions that were ended by signing out, until they would have ended anyway.
    ended: BTreeMap<String, u64>,
}

/// Somebody with a valid session.
#[derive(Clone)]
pub struct Person {
    pub username: String,
    pub name: String,
    pub role: Role,
    pub collections: Option<Vec<String>>,
    pub must_change: bool,
    /// Has no password here.
    pub company: bool,
    pub rights: Arc<Token>,
}

fn bad(m: impl Into<String>) -> ApiError {
    ApiError::BadRequest(m.into())
}

/// Seconds since 1970.
pub fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

fn random(bytes: usize) -> Vec<u8> {
    let mut out = vec![0; bytes];
    SystemRandom::new().fill(&mut out).expect("the system gives random numbers");
    out
}

/// Bytes as hexadecimal digits.
pub fn hex(b: &[u8]) -> String {
    b.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    let b = s.as_bytes();
    if !b.len().is_multiple_of(2) || !s.is_ascii() {
        return None;
    }
    (0..b.len() / 2).map(|i| u8::from_str_radix(&s[2 * i..2 * i + 2], 16).ok()).collect()
}

/// Readable, without letters that look alike: about 80 random bits.
fn temporary_password() -> String {
    const LETTERS: &[u8] = b"abcdefghjkmnpqrstuvwxyz23456789";
    let letters: Vec<char> =
        random(16).iter().map(|b| LETTERS[*b as usize % LETTERS.len()] as char).collect();
    letters.chunks(4).map(|c| c.iter().collect::<String>()).collect::<Vec<_>>().join("-")
}

/// One at a time: a hash is slow on purpose, and many sign-ins must not take all processors.
static HASHING: Mutex<()> = Mutex::new(());

fn hash(password: &str) -> String {
    let _turn = HASHING.lock();
    let salt = random(16);
    let mut out = [0; 32];
    let rounds = NonZeroU32::new(ROUNDS).expect("not zero");
    pbkdf2::derive(pbkdf2::PBKDF2_HMAC_SHA256, rounds, &salt, password.as_bytes(), &mut out);
    format!("pbkdf2-sha256${ROUNDS}${}${}", hex(&salt), hex(&out))
}

fn verify(password: &str, stored: &str) -> bool {
    let parts: Vec<&str> = stored.split('$').collect();
    let ["pbkdf2-sha256", rounds, salt, want] = parts[..] else { return false };
    let (Ok(rounds), Some(salt), Some(want)) = (rounds.parse::<NonZeroU32>(), unhex(salt), unhex(want))
    else {
        return false;
    };
    let _turn = HASHING.lock();
    pbkdf2::verify(pbkdf2::PBKDF2_HMAC_SHA256, rounds, &salt, password.as_bytes(), &want).is_ok()
}

fn check_password(password: &str, username: &str) -> ApiResult<()> {
    let n = password.chars().count();
    if !(SHORTEST..=LONGEST).contains(&n) {
        return Err(bad(format!("a password needs {SHORTEST} to {LONGEST} characters")));
    }
    // Very short names are part of many words.
    if username.len() > 3 && password.to_lowercase().contains(&username.to_lowercase()) {
        return Err(bad("the password must not contain the user name"));
    }
    Ok(())
}

fn role_of(v: &Value) -> ApiResult<Role> {
    serde_json::from_value(v.clone()).map_err(|_| bad("`role` must be admin, editor or reader"))
}

/// A list limits access; null or nothing means all collections.
fn collections_of(v: &Value) -> ApiResult<Option<Vec<String>>> {
    let Some(list) = v.as_array() else {
        return if v.is_null() { Ok(None) } else { Err(bad("`collections` must be a list")) };
    };
    let names: Option<Vec<String>> = list.iter().map(|x| x.as_str().map(String::from)).collect();
    let mut names = names.ok_or_else(|| bad("`collections` must be a list of names"))?;
    names.sort();
    names.dedup();
    if names.is_empty() {
        return Err(bad("choose at least one collection, or all"));
    }
    Ok(Some(names))
}

fn check_key(role: Role, documents: &Documents) -> ApiResult<()> {
    match role {
        Role::Admin => Err(bad("a key can be for an editor or a reader")),
        Role::Editor if !documents.is_empty() => Err(bad("only a reader can be limited to some documents")),
        _ => Ok(()),
    }
}

/// A name, and the address if only sign-ins from there are counted.
type Counted = (String, Option<String>);

/// Failed sign-ins of this instance.
static FAILED: Mutex<BTreeMap<Counted, (u32, Instant)>> = Mutex::new(BTreeMap::new());

fn counted(username: &str, from: Option<&str>) -> Counted {
    (username.into(), from.map(String::from))
}

/// Whether somebody can have this name. Sign-ins with other names are not counted.
fn is_username(name: &str) -> bool {
    let fine = |c: char| c.is_ascii_alphanumeric() || "._@-".contains(c);
    !name.is_empty() && name.len() <= 64 && name.chars().all(fine)
}

/// Wrong passwords for one name from everywhere. Much more than for one address, or anybody
/// could keep others out.
const ALL_TRIES: u32 = 200;

fn full(e: Option<&(u32, Instant)>, tries: u32) -> bool {
    e.is_some_and(|(n, at)| *n >= tries && at.elapsed() < LOCK)
}

/// Whether somebody at this address has to wait.
fn locked(username: &str, from: &str) -> bool {
    let failed = FAILED.lock();
    full(failed.get(&counted(username, None)), ALL_TRIES)
        || full(failed.get(&counted(username, Some(from))), TRIES)
}

fn locked_anywhere(username: &str) -> bool {
    let failed = FAILED.lock();
    let mut each = failed.range(counted(username, None)..).take_while(|(k, _)| k.0 == username);
    each.any(|(k, e)| full(Some(e), if k.1.is_none() { ALL_TRIES } else { TRIES }))
}

fn count_wrong(username: &str, from: &str) {
    let mut failed = FAILED.lock();
    failed.retain(|_, (_, at)| at.elapsed() < LOCK);
    for k in [counted(username, None), counted(username, Some(from))] {
        if failed.len() >= 10_000 && !failed.contains_key(&k) {
            // The one that was quiet for the longest time makes room.
            let oldest = failed.iter().min_by_key(|(_, e)| e.1).map(|(k, _)| k.clone());
            oldest.map(|k| failed.remove(&k));
        }
        let e = failed.entry(k).or_insert((0, Instant::now()));
        *e = (e.0 + 1, Instant::now());
    }
}

fn unlock(username: &str) {
    FAILED.lock().retain(|k, _| k.0 != username);
}

static BOUND: std::sync::OnceLock<Vec<u8>> = std::sync::OnceLock::new();

/// Sessions also need the API key of the server. The stored secret is in every backup, and
/// must not be enough to make a session.
pub fn bind_sessions(key: &str) {
    let _ = BOUND.set(key.as_bytes().to_vec());
}

fn session_key(secret: &[u8]) -> hmac::Key {
    let own = BOUND.get().map_or(&[][..], |k| k);
    let both = hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, secret), own);
    hmac::Key::new(hmac::HMAC_SHA256, both.as_ref())
}

/// Changes to store: the key below `PREFIX` and the new value, None to delete.
pub type Save = Vec<(String, Option<Vec<u8>>)>;

/// Whether an entry below `PREFIX` is of a kind that is stored here.
pub(crate) fn known(key: &str) -> bool {
    matches!(key.split_once('/'), Some(("user" | "key" | "secret" | "ended", _)))
}

fn stored<T: Serialize>(kind: &str, name: &str, v: &T) -> (String, Option<Vec<u8>>) {
    (format!("{kind}/{name}"), Some(serde_json::to_vec(v).expect("accounts are valid json")))
}

impl Accounts {
    /// Takes over what was read from the storage. False if it is not understood.
    pub fn apply(&mut self, key: &str, value: Option<&[u8]>) -> bool {
        let Some((kind, name)) = key.split_once('/') else { return false };
        match (kind, value) {
            ("user", Some(v)) => serde_json::from_slice(v).map(|u| self.users.insert(name.into(), u)).is_ok(),
            ("key", Some(v)) => serde_json::from_slice(v).map(|k| self.keys.insert(name.into(), k)).is_ok(),
            ("secret", Some(v)) => {
                self.secret = Some(v.to_vec());
                true
            }
            ("ended", Some(v)) => {
                let until = std::str::from_utf8(v).ok().and_then(|v| v.parse().ok());
                until.map(|t| self.ended.insert(name.into(), t)).is_some()
            }
            ("ended", None) => {
                self.ended.remove(name);
                true
            }
            ("user", None) => {
                self.users.remove(name);
                true
            }
            ("key", None) => {
                self.keys.remove(name);
                true
            }
            _ => false,
        }
    }

    fn person(&self, username: &str) -> Option<Person> {
        let u = self.users.get(username).filter(|u| !u.disabled)?;
        Some(Person {
            username: username.into(),
            name: if u.name.is_empty() { username.into() } else { u.name.clone() },
            role: u.role,
            collections: rights::all(&u.collections, &u.documents),
            must_change: u.must_change,
            company: u.company.is_some(),
            rights: Arc::new(Token::of(u.role, u.collections.as_deref()).with(&u.documents)),
        })
    }

    /// What `sign` was given, until its end.
    fn signed(&self, cookie: &str) -> Option<Value> {
        let secret = session_key(self.secret.as_ref()?);
        let (text, mac) = cookie.rsplit_once('.')?;
        hmac::verify(&secret, text.as_bytes(), &unhex(mac)?).ok()?;
        let v: Value = serde_json::from_slice(&unhex(text)?).ok()?;
        (v["until"].as_u64()? > now()).then_some(v)
    }

    /// What a browser keeps while its person is at the provider of the company.
    pub fn start_flow(&self, flow: &Value, seconds: u64) -> ApiResult<String> {
        self.sign(&json!({"flow": flow, "until": now() + seconds}))
    }

    /// What was kept at the start of a sign-in through a provider, if the cookie is ours and not
    /// too old.
    pub fn flow(&self, cookie: &str) -> Option<Value> {
        self.signed(cookie)?.get("flow").cloned()
    }

    /// Lets in somebody whom the provider has confirmed. The rights are those that the groups
    /// give now. Also returns what to store, even if the answer is no.
    pub fn enter(&self, who: &Identity) -> (Result<String, Refused>, Save) {
        let link = Link { issuer: who.issuer.clone(), subject: who.subject.clone() };
        // The name can change at the provider. The person is still the same.
        let known = self.users.iter().find(|(_, u)| u.company.as_ref() == Some(&link));
        let username = known.map_or(&who.username, |k| k.0);
        let no = |word, why: &str| Err(Refused(word, format!("{username}: {why}")));
        if known.is_none() && self.users.contains_key(username) {
            return (no("taken", "somebody else has this user name here"), Vec::new());
        }
        let Some(rights) = &who.rights else {
            // Whoever has left all groups has no use for older sessions either.
            let ended =
                known.map(|(_, u)| stored("user", username, &User { stamp: u.stamp + 1, ..u.clone() }));
            return (no("group", "none of the groups has a role here"), ended.into_iter().collect());
        };
        if known.is_some_and(|(_, u)| u.disabled) {
            return (no("disabled", "the account is disabled here"), Vec::new());
        }
        let user = User {
            name: who.name.clone(),
            role: rights.role,
            collections: rights.collections.clone(),
            documents: Documents::new(),
            password: String::new(),
            company: Some(link),
            disabled: false,
            must_change: false,
            stamp: known.map_or_else(now, |(_, u)| u.stamp),
            created: known.map_or_else(now, |(_, u)| u.created),
            last_login: Some(now()),
        };
        (Ok(username.clone()), vec![stored("user", username, &user)])
    }

    /// The person of a session, or None if it is not valid any more.
    pub fn session(&self, cookie: &str) -> Option<Person> {
        let v = self.signed(cookie)?;
        if v["id"].as_str().is_some_and(|i| self.ended.contains_key(i)) {
            return None;
        }
        let username = v["user"].as_str()?;
        if username.is_empty() {
            // Signed in with the API key of the server. A new key ends the session.
            v["key"].as_str()?;
            return Some(Person {
                username: String::new(),
                name: "API key".into(),
                role: Role::Admin,
                collections: None,
                must_change: false,
                company: false,
                rights: Arc::new(Token::of(Role::Admin, None)),
            });
        }
        let u = self.users.get(username)?;
        (v["stamp"].as_u64()? == u.stamp).then(|| self.person(username))?
    }

    /// Part of a session that belongs to the API key of the server.
    pub fn key_of(cookie: &str) -> Option<String> {
        let v: Value = serde_json::from_slice(&unhex(cookie.rsplit_once('.')?.0)?).ok()?;
        v["key"].as_str().map(String::from)
    }

    /// The secret for sessions, made when it is needed first.
    pub fn need_secret(&self) -> Option<Save> {
        self.secret.is_none().then(|| vec![("secret/session".into(), Some(random(32)))])
    }

    /// Signing out. A copy of the cookie does not work any more either.
    pub fn end(&self, cookie: &str) -> Save {
        let read = || serde_json::from_slice::<Value>(&unhex(cookie.rsplit_once('.')?.0)?).ok();
        let Some(v) = self.session(cookie).and_then(|_| read()) else { return Vec::new() };
        let (Some(id), Some(until)) = (v["id"].as_str(), v["until"].as_u64()) else { return Vec::new() };
        let old = self.ended.iter().filter(|(_, until)| **until <= now());
        let mut save: Save = old.map(|(id, _)| (format!("ended/{id}"), None)).collect();
        save.push((format!("ended/{id}"), Some(until.to_string().into_bytes())));
        save
    }

    fn sign(&self, v: &Value) -> ApiResult<String> {
        let mut v = v.clone();
        v["id"] = json!(hex(&random(12)));
        let secret = self.secret.as_ref().ok_or_else(|| bad("sessions are not ready"))?;
        let text = hex(v.to_string().as_bytes());
        let mac = hmac::sign(&session_key(secret), text.as_bytes());
        Ok(format!("{text}.{}", hex(mac.as_ref())))
    }

    /// A new session for a user, as the value of the cookie.
    pub fn start(&self, username: &str) -> ApiResult<String> {
        let stamp = self.users.get(username).map(|u| u.stamp);
        self.sign(&json!({"user": username, "stamp": stamp, "until": now() + SESSION}))
    }

    /// A session for somebody who knows the API key of the server.
    pub fn start_with_key(&self, key: &str) -> ApiResult<String> {
        self.sign(&json!({"user": "", "key": digest_of(key), "until": now() + SESSION}))
    }

    /// The rights of an API key that was made here.
    pub fn key(&self, given: &str) -> Option<Arc<Token>> {
        let id = given.strip_prefix("grk_")?.split('_').next()?;
        let k = self.keys.get(id)?;
        let valid = k.expires.is_none_or(|e| e > now()) && same(&k.hash, &digest_of(given));
        let rights = || Token::of(k.role, k.collections.as_deref()).with(&k.documents).named(&k.name);
        valid.then(|| Arc::new(rights()))
    }

    /// Everything except secrets.
    pub fn list_users(&self) -> Value {
        let one = |(username, u): (&String, &User)| {
            json!({"username": username, "name": u.name, "role": u.role,
                "collections": rights::all(&u.collections, &u.documents), "documents": u.documents,
                "disabled": u.disabled, "mustChange": u.must_change, "locked": locked_anywhere(username),
                "company": u.company.is_some(),
                "created": u.created, "lastLogin": u.last_login})
        };
        json!({"users": self.users.iter().map(one).collect::<Vec<_>>()})
    }

    /// All API keys without their secrets, for the dashboard.
    pub fn list_keys(&self) -> Value {
        let one = |(id, k): (&String, &ApiKey)| {
            json!({"id": id, "name": k.name, "role": k.role,
                "collections": rights::all(&k.collections, &k.documents), "documents": k.documents, "by": k.by,
                "created": k.created, "expires": k.expires})
        };
        json!({"keys": self.keys.iter().map(one).collect::<Vec<_>>()})
    }

    /// A change by an administrator. Also returns what to tell them.
    pub fn change_user(&self, ask: &Value, who: &str) -> ApiResult<(Value, Save)> {
        let username = ask["username"].as_str().unwrap_or_default().trim().to_lowercase();
        let known =
            |u: Option<&User>| u.cloned().ok_or_else(|| bad(format!("there is no user `{username}`")));
        let mut told = json!({});
        let mut user = match ask["action"].as_str() {
            Some("create") => {
                if !is_username(&username) {
                    return Err(bad(
                        "a user name has 1 to 64 letters, digits, dots, dashes, underscores or @",
                    ));
                }
                if self.users.contains_key(&username) {
                    return Err(ApiError::Conflict(format!("the user `{username}` exists already")));
                }
                let password = temporary_password();
                told = json!({"password": password});
                User {
                    name: String::new(),
                    role: role_of(&ask["role"])?,
                    collections: None,
                    documents: Documents::new(),
                    password: hash(&password),
                    company: None,
                    disabled: false,
                    must_change: true,
                    stamp: now(),
                    created: now(),
                    last_login: None,
                }
            }
            Some("update") => known(self.users.get(&username))?,
            Some("reset") => {
                let mut u = known(self.users.get(&username))?;
                let password = temporary_password();
                told = json!({"password": password});
                (u.password, u.must_change, u.stamp) = (hash(&password), true, u.stamp + 1);
                unlock(&username);
                u
            }
            Some("delete") => {
                known(self.users.get(&username))?;
                if username == who {
                    return Err(bad("you cannot delete your own account"));
                }
                return Ok((told, vec![(format!("user/{username}"), None)]));
            }
            _ => return Err(bad("`action` must be create, update, reset or delete")),
        };
        let given = |k: &&str| ask.get(*k).is_some();
        if user.company.is_some()
            && (ask["action"] == "reset" || ["name", "role", "collections", "documents"].iter().any(given))
        {
            return Err(bad("name, password and rights of this person come from the account of the company"));
        }
        if let Some(name) = ask["name"].as_str() {
            user.name = name.trim().chars().take(120).collect();
        }
        if !ask["role"].is_null() {
            user.role = role_of(&ask["role"])?;
        }
        let listed = ask.get("collections").map(collections_of).transpose()?;
        (user.collections, user.documents) =
            rights::change(ask, listed, (&user.collections, &user.documents))?;
        if user.role != Role::Reader && !user.documents.is_empty() {
            return Err(bad("only a reader can be limited to some documents"));
        }
        if user.role == Role::Admin && user.collections.is_some() {
            return Err(bad("an administrator always has access to all collections"));
        }
        if let Some(disabled) = ask["disabled"].as_bool() {
            if disabled && username == who {
                return Err(bad("you cannot disable your own account"));
            }
            // Old sessions do not come back when the account is enabled again.
            user.stamp += u64::from(user.disabled != disabled);
            user.disabled = disabled;
        }
        if username == who && user.role != Role::Admin {
            return Err(bad("you cannot take away your own administrator role"));
        }
        if ask["unlock"] == json!(true) {
            unlock(&username);
        }
        Ok((told, vec![stored("user", &username, &user)]))
    }

    /// A new API key. Its secret is only in this answer.
    pub fn create_key(&self, ask: &Value, by: &str) -> ApiResult<(Value, Save)> {
        let name: String = ask["name"].as_str().unwrap_or_default().trim().chars().take(120).collect();
        if name.is_empty() {
            return Err(bad("a key needs a name"));
        }
        let role = role_of(&ask["role"])?;
        let expires = match &ask["days"] {
            Value::Null => None,
            d => match d.as_u64() {
                Some(d @ 1..=3650) => Some(now() + d * 86400),
                _ => return Err(bad("`days` must be from 1 to 3650")),
            },
        };
        let id = hex(&random(6));
        let key = format!("grk_{id}_{}", hex(&random(24)));
        let listed = collections_of(&ask["collections"])?;
        let (collections, documents) = rights::change(ask, Some(listed), (&None, &Documents::new()))?;
        check_key(role, &documents)?;
        let hash = digest_of(&key);
        let new = ApiKey { name, role, collections, documents, hash, by: by.into(), created: now(), expires };
        Ok((json!({"id": id, "key": key}), vec![stored("key", &id, &new)]))
    }

    /// Changes the name or the rights of a key. The key itself and its end stay.
    pub fn change_key(&self, id: &str, ask: &Value) -> ApiResult<(Value, Save)> {
        let known = self.keys.get(id).cloned();
        let mut key =
            known.ok_or_else(|| ApiError::NotFound(format!("Not found: there is no key `{id}`")))?;
        if let Some(name) = ask["name"].as_str() {
            key.name = name.trim().chars().take(120).collect();
            if key.name.is_empty() {
                return Err(bad("a key needs a name"));
            }
        }
        if !ask["role"].is_null() {
            key.role = role_of(&ask["role"])?;
        }
        let listed = ask.get("collections").map(collections_of).transpose()?;
        (key.collections, key.documents) = rights::change(ask, listed, (&key.collections, &key.documents))?;
        check_key(key.role, &key.documents)?;
        Ok((json!(true), vec![stored("key", id, &key)]))
    }

    /// Checks a sign-in and returns the stamp of the account. The reason for a refusal is the
    /// same for unknown names. Takes a while.
    pub fn check(&self, username: &str, password: &str, from: &str) -> Result<u64, String> {
        let wrong = || "User name or password is wrong.".to_string();
        // Nobody can have such a name, so nothing is looked up or counted for it.
        if !is_username(username) {
            return Err(wrong());
        }
        if locked(username, from) {
            return Err("Too many wrong passwords. Try again in 15 minutes, or ask an administrator.".into());
        }
        let user = self.users.get(username);
        // Takes as long for a name that does not exist.
        const NOBODY: &str = "pbkdf2-sha256$600000$00000000000000000000000000000000$0000000000000000000000000000000000000000000000000000000000000000";
        let own = user.map(|u| u.password.as_str()).filter(|p| !p.is_empty());
        let right = verify(password, own.unwrap_or(NOBODY)) && own.is_some();
        let Some(user) = user.filter(|u| right && !u.disabled) else {
            count_wrong(username, from);
            return Err(wrong());
        };
        FAILED.lock().remove(&counted(username, Some(from)));
        Ok(user.stamp)
    }

    /// Notes a sign-in, unless the account changed since its password was checked.
    pub fn signed_in(&self, username: &str, stamp: u64) -> Result<Save, String> {
        let user = self.users.get(username).filter(|u| u.stamp == stamp && !u.disabled);
        let user = user.ok_or("The account has just changed. Sign in again.")?;
        Ok(vec![stored("user", username, &User { last_login: Some(now()), ..user.clone() })])
    }

    /// A new password, chosen by the person who knows the old one.
    pub fn change_password(&self, username: &str, old: &str, new: &str) -> ApiResult<Save> {
        let user = self.users.get(username).ok_or_else(|| bad("this sign-in has no password"))?;
        if user.company.is_some() {
            return Err(bad("this account has no password here"));
        }
        if locked(username, "own") || !verify(old, &user.password) {
            count_wrong(username, "own");
            crate::access::WRONG.fetch_add(1, Ordering::Relaxed);
            return Err(bad("the current password is wrong"));
        }
        check_password(new, username)?;
        if old == new {
            return Err(bad("the new password must be different"));
        }
        let user = User { password: hash(new), must_change: false, stamp: user.stamp + 1, ..user.clone() };
        Ok(vec![stored("user", username, &user)])
    }
}

/// SHA-256 of a text, as hexadecimal digits.
pub fn digest_of(text: &str) -> String {
    hex(digest::digest(&digest::SHA256, text.as_bytes()).as_ref())
}

/// Compares two secrets in a time that does not tell where they differ.
pub fn same(a: &str, b: &str) -> bool {
    a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0, |d, (x, y)| d | (x ^ y)) == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn save(a: &mut Accounts, s: Save) {
        s.iter().for_each(|(k, v)| assert!(a.apply(k, v.as_deref())));
    }

    #[test]
    fn a_session_ends_with_a_new_password_and_when_disabled() {
        let mut a = Accounts::default();
        let s = a.need_secret().unwrap();
        save(&mut a, s);
        let ask = json!({"action": "create", "username": "Anna", "role": "reader", "collections": ["x"]});
        let (told, s) = a.change_user(&ask, "").unwrap();
        save(&mut a, s);
        let first = told["password"].as_str().unwrap().to_string();
        assert!(a.check("anna", "wrong", "x").is_err() && a.check("nobody", &first, "x").is_err());
        let stamp = a.check("anna", &first, "x").unwrap();
        let s = a.signed_in("anna", stamp).unwrap();
        save(&mut a, s);
        let session = a.start("anna").unwrap();
        assert!(a.session(&session).unwrap().must_change);
        assert!(a.change_password("anna", &first, "short").is_err());
        assert!(a.change_password("anna", &first, "Anna-has-a-long-one").is_err());
        let s = a.change_password("anna", &first, "a much longer one").unwrap();
        save(&mut a, s);
        assert!(a.session(&session).is_none(), "an old session must end");
        let session = a.start("anna").unwrap();
        assert!(!a.session(&session).unwrap().must_change);
        let forged = session.replacen(&session[..2], "7c", 1);
        assert!(a.session(&forged).is_none() && a.session("").is_none() && a.session("7b7d.00").is_none());
        let (_, s) =
            a.change_user(&json!({"action": "update", "username": "anna", "disabled": true}), "").unwrap();
        save(&mut a, s);
        assert!(a.session(&session).is_none(), "a disabled user must be out");
        assert!(a.check("anna", "a much longer one", "x").is_err());
    }

    #[test]
    fn a_person_of_the_company_is_known_by_the_subject_and_not_by_the_name() {
        use crate::company::Rights;
        let mut a = Accounts::default();
        let s = a.need_secret().unwrap();
        save(&mut a, s);
        let ask = json!({"action": "create", "username": "anna", "role": "admin"});
        let s = a.change_user(&ask, "").unwrap().1;
        save(&mut a, s);
        let who = |subject: &str, name: &str, role: Option<Role>| Identity {
            issuer: "i".into(),
            subject: subject.into(),
            username: name.into(),
            name: "N".into(),
            rights: role.map(|role| Rights { role, collections: None }),
        };
        // Nobody becomes a user who exists already by taking the name.
        let (r, s) = a.enter(&who("1", "anna", Some(Role::Reader)));
        assert_eq!((r.unwrap_err().0, s.len()), ("taken", 0));
        let (r, s) = a.enter(&who("2", "bea", None));
        assert_eq!((r.unwrap_err().0, s.len()), ("group", 0));
        let (r, s) = a.enter(&who("2", "bea", Some(Role::Reader)));
        assert_eq!(r.unwrap(), "bea");
        save(&mut a, s);
        assert_eq!(a.enter(&who("3", "bea", Some(Role::Admin))).0.unwrap_err().0, "taken");
        assert!(a.check("bea", "", "x").is_err() && a.change_password("bea", "", "a long password").is_err());
        let session = a.start("bea").unwrap();
        assert!(a.session(&session).is_some_and(|p| p.role == Role::Reader && p.company));
        // Another name and another role at the provider.
        let (r, s) = a.enter(&who("2", "beatrix", Some(Role::Editor)));
        assert_eq!(r.unwrap(), "bea");
        save(&mut a, s);
        assert!(a.session(&session).unwrap().role == Role::Editor && a.users.len() == 2);
        for ask in [
            json!({"action": "reset", "username": "bea"}),
            json!({"action": "update", "username": "bea", "role": "admin"}),
            json!({"action": "update", "username": "bea", "collections": null}),
        ] {
            assert!(a.change_user(&ask, "anna").is_err(), "{ask}");
        }
        // Whoever is in no group any more is out at once.
        let (r, s) = a.enter(&who("2", "bea", None));
        assert_eq!(r.unwrap_err().0, "group");
        save(&mut a, s);
        assert!(a.session(&session).is_none());
        let ask = json!({"action": "update", "username": "bea", "disabled": true});
        let s = a.change_user(&ask, "anna").unwrap().1;
        save(&mut a, s);
        assert_eq!(a.enter(&who("2", "bea", Some(Role::Admin))).0.unwrap_err().0, "disabled");
    }

    #[test]
    fn a_flow_is_no_session_and_a_session_is_no_flow() {
        let mut a = Accounts::default();
        let s = a.need_secret().unwrap();
        save(&mut a, s);
        let flow = a.start_flow(&json!({"state": "x"}), 60).unwrap();
        assert_eq!(a.flow(&flow).unwrap(), json!({"state": "x"}));
        assert!(a.session(&flow).is_none() && a.flow(&a.start_with_key("k").unwrap()).is_none());
        assert!(a.flow(&a.start_flow(&json!({}), 0).unwrap()).is_none() && a.flow("7b7d.00").is_none());
    }

    #[test]
    fn nobody_locks_themselves_out() {
        let mut a = Accounts::default();
        let (_, s) =
            a.change_user(&json!({"action": "create", "username": "me", "role": "admin"}), "").unwrap();
        save(&mut a, s);
        for ask in [
            json!({"action": "delete", "username": "me"}),
            json!({"action": "update", "username": "me", "disabled": true}),
            json!({"action": "update", "username": "me", "role": "reader"}),
        ] {
            assert!(a.change_user(&ask, "me").is_err(), "{ask}");
        }
    }

    #[test]
    fn a_name_with_an_address_counts_for_nobody_else() {
        let mut a = Accounts::default();
        let ask = json!({"action": "create", "username": "hanna", "role": "reader"});
        let (told, s) = a.change_user(&ask, "").unwrap();
        save(&mut a, s);
        let password = told["password"].as_str().unwrap();
        // Names that nobody can have are refused, and nothing is counted for them.
        let long = "a".repeat(65);
        for name in ["hanna 10.0.0.7", "hanna\t10.0.0.7", "", "h\u{e4}nna", long.as_str()] {
            assert!(!is_username(name) && a.check(name, "wrong", "10.9.9.9").is_err(), "{name:?}");
            assert!(FAILED.lock().keys().all(|k| k.0 != name), "{name:?} was counted");
        }
        assert!(!locked("hanna", "10.0.0.7") && !locked_anywhere("hanna"));
        assert!(a.check("hanna", password, "10.0.0.7").is_ok());
        // Wrong passwords at one address lock the name there, and only there.
        for _ in 0..TRIES {
            assert!(a.check("hanna", "wrong", "10.0.0.8").is_err());
        }
        assert!(locked("hanna", "10.0.0.8") && locked_anywhere("hanna") && !locked("hanna", "10.0.0.7"));
        assert!(a.check("hanna", password, "10.0.0.8").is_err() && a.check("hanna", password, "").is_ok());
        // The name from everywhere and the name at an address are two counters.
        let failed = FAILED.lock();
        let of = |from| failed.get(&counted("hanna", from)).map(|e| e.0);
        assert_eq!((of(None), of(Some("10.0.0.8")), of(Some("10.0.0.7"))), (Some(TRIES), Some(TRIES), None));
        assert_eq!(failed.keys().filter(|k| k.0 == "hanna").count(), 2);
    }

    #[test]
    fn keys_work_until_they_expire() {
        let mut a = Accounts::default();
        assert!(a.create_key(&json!({"name": "x", "role": "admin"}), "me").is_err());
        let (told, s) = a.create_key(&json!({"name": "x", "role": "reader", "days": 1}), "me").unwrap();
        save(&mut a, s);
        let key = told["key"].as_str().unwrap();
        assert!(a.key(key).is_some() && a.key(&key[..key.len() - 1]).is_none());
        // Other rights for the same key.
        let id = told["id"].as_str().unwrap();
        let rule = json!({"must": [{"key": "g", "match": {"any": ["x"]}}]});
        let ask = json!({"collections": ["a", "b"], "documents": {"a": rule}});
        let (_, s) = a.change_key(id, &ask).unwrap();
        save(&mut a, s);
        assert!(a.key(key).is_some_and(|t| t.rules().is_some()));
        let k = &a.list_keys()["keys"][0];
        assert_eq!(
            (&k["name"], &k["documents"]["a"], &k["collections"]),
            (&json!("x"), &rule, &json!(["a", "b"]))
        );
        for wrong in [
            json!({"role": "editor"}),
            json!({"role": "admin", "documents": {}, "collections": null}),
            json!({"collections": null}),
            json!({"documents": {"a": {}}}),
            json!({"name": " "}),
        ] {
            assert!(a.change_key(id, &wrong).is_err(), "{wrong}");
        }
        assert!(a.change_key("none", &json!({})).is_err());
        let (_, s) = a.change_key(id, &json!({"role": "editor", "documents": {}})).unwrap();
        save(&mut a, s);
        assert!(a.key(key).is_some_and(|t| t.rules().is_none()));
        a.keys.values_mut().for_each(|k| k.expires = Some(now() - 1));
        assert!(a.key(key).is_none());
    }
}
