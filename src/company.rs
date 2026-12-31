//! Signing in with an account of the company: OpenID Connect, authorization code with PKCE.
//! What a person may do comes from their groups.
use crate::accounts::Role;
use crate::s3::{roots, Connector};
use crate::token::{decode, encode};
use axum::body::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{Request, Uri};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use percent_encoding::{utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};
use ring::rand::{SecureRandom, SystemRandom};
use ring::{digest, signature};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

const PLAIN: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'.').remove(b'~');
/// The way back from the sign-in page, below the address of the server.
pub const BACK: &str = "/auth/company/callback";
/// Holds what one sign-in has to bring back.
pub const COOKIE: &str = "grauri-signin";
/// Somebody who needs longer begins again.
pub const PATIENCE: u64 = 600;
/// Clocks may differ by this many seconds.
const LEEWAY: u64 = 60;
const LARGEST: usize = 1 << 20;

/// What a group gives. None: all collections.
#[derive(Clone, Debug, PartialEq)]
pub struct Rights {
    pub role: Role,
    pub collections: Option<Vec<String>>,
}

pub struct Settings {
    pub issuer: String,
    pub client: String,
    pub secret: Option<String>,
    /// Address of this server as browsers see it.
    pub url: String,
    pub scopes: String,
    /// Claims with the name and with the groups. Dots lead into objects.
    pub username: String,
    pub groups: String,
    pub roles: BTreeMap<String, Rights>,
    /// Text of the button.
    pub label: String,
    /// Additional certificate authority (PEM).
    pub ca: Option<String>,
    /// `http://server:port`
    pub proxy: Option<String>,
}

/// Why nobody was signed in: a word for the page, and more for the log.
#[derive(Debug)]
pub struct Refused(pub &'static str, pub String);

type Result<T> = std::result::Result<T, Refused>;

/// Somebody whom the provider has confirmed.
#[derive(Debug)]
pub struct Identity {
    pub issuer: String,
    /// Never changes and is never given to anybody else, unlike the name.
    pub subject: String,
    pub username: String,
    pub name: String,
    /// None if no group gives any.
    pub rights: Option<Rights>,
}

struct Provider {
    authorize: String,
    token: String,
    keys: String,
    /// The secret is sent in the body, not in a header.
    in_body: bool,
}

#[derive(Default)]
struct Known {
    provider: Option<(Arc<Provider>, Instant)>,
    keys: Option<(Arc<Vec<Value>>, Instant)>,
    /// A provider that does not answer is not asked again for every visitor.
    failed: Option<(String, Instant)>,
}

pub struct Company {
    pub settings: Settings,
    client: Client<Connector, Full<Bytes>>,
    known: tokio::sync::Mutex<Known>,
}

fn random() -> String {
    let mut out = [0; 32];
    SystemRandom::new().fill(&mut out).expect("the system gives random numbers");
    encode(&out)
}

/// Codes and secrets pass here, so only this computer may do without encryption.
fn check_address(url: &str) -> std::result::Result<(), String> {
    let uri: Uri = url.parse().map_err(|_| format!("{url} is not a URL"))?;
    let host = uri.host().unwrap_or_default().trim_matches(['[', ']']);
    let here = host == "localhost" || host.parse::<std::net::IpAddr>().is_ok_and(|a| a.is_loopback());
    match uri.scheme_str() {
        Some("https") if !host.is_empty() => Ok(()),
        Some("http") if here => Ok(()),
        _ => Err(format!("{url} must begin with https://")),
    }
}

/// `{"group": "admin", "other": {"role": "reader", "collections": ["a"]}}`
pub fn roles_of(text: &str) -> std::result::Result<BTreeMap<String, Rights>, String> {
    let v: Value = serde_json::from_str(text).map_err(|e| e.to_string())?;
    let all =
        v.as_object().filter(|o| !o.is_empty()).ok_or("it must be an object with at least one group")?;
    let one = |(group, v): (&String, &Value)| {
        let wrong = |m: &str| format!("group `{group}`: {m}");
        let role = if v.is_string() { v } else { &v["role"] };
        let role: Role = serde_json::from_value(role.clone())
            .map_err(|_| wrong("the role must be admin, editor or reader"))?;
        if v.as_object().is_some_and(|o| o.keys().any(|k| !["role", "collections"].contains(&k.as_str()))) {
            return Err(wrong("only `role` and `collections` are known"));
        }
        let collections = match &v["collections"] {
            Value::Null => None,
            list => {
                let names = list.as_array().filter(|l| !l.is_empty());
                let names = names.and_then(|l| l.iter().map(|n| n.as_str().map(String::from)).collect());
                Some(names.ok_or_else(|| wrong("`collections` must be a list of names"))?)
            }
        };
        if role == Role::Admin && collections.is_some() {
            return Err(wrong("an administrator always has access to all collections"));
        }
        Ok((group.clone(), Rights { role, collections }))
    };
    all.iter().map(one).collect()
}

/// The strongest role counts, with the collections of all groups that give this role.
fn rights_of(roles: &BTreeMap<String, Rights>, groups: &[String]) -> Option<Rights> {
    let rank = |r: &Role| [Role::Admin, Role::Editor, Role::Reader].iter().position(|x| x == r);
    let mine: Vec<&Rights> = groups.iter().filter_map(|g| roles.get(g)).collect();
    let role = mine.iter().map(|r| r.role).min_by_key(rank)?;
    let lists = mine.iter().filter(|r| r.role == role).map(|r| r.collections.as_ref());
    let all: Option<Vec<&Vec<String>>> = lists.collect();
    let collections = all.map(|l| {
        let mut names: Vec<String> = l.into_iter().flatten().cloned().collect();
        names.sort();
        names.dedup();
        names
    });
    Some(Rights { role, collections })
}

/// A claim by its name, or by the way to it: `realm_access.roles`.
fn claim<'a>(claims: &'a Value, name: &str) -> &'a Value {
    match claims.get(name) {
        Some(v) => v,
        None => name.split('.').fold(claims, |v, k| &v[k]),
    }
}

fn texts(v: &Value) -> Vec<String> {
    match v {
        Value::String(s) => vec![s.clone()],
        Value::Array(l) => l.iter().filter_map(|x| x.as_str().map(String::from)).collect(),
        _ => Vec::new(),
    }
}

/// As names of users are here. Two people cannot share one, see `Accounts::enter`.
fn username_of(text: &str) -> String {
    let fine = |c: char| if c.is_ascii_alphanumeric() || "._@-".contains(c) { c } else { '-' };
    text.trim().to_lowercase().chars().map(fine).take(64).collect()
}

/// Checks the signature with one key. None if key and method do not belong together.
fn signed(key: &Value, method: &str, text: &[u8], mac: &[u8]) -> Option<bool> {
    let part = |n: &str| decode(key[n].as_str()?);
    if key["use"].as_str().is_some_and(|u| u != "sig") || key["alg"].as_str().is_some_and(|a| a != method) {
        return None;
    }
    let rsa: Option<&signature::RsaParameters> = match method {
        "RS256" => Some(&signature::RSA_PKCS1_2048_8192_SHA256),
        "RS384" => Some(&signature::RSA_PKCS1_2048_8192_SHA384),
        "RS512" => Some(&signature::RSA_PKCS1_2048_8192_SHA512),
        "PS256" => Some(&signature::RSA_PSS_2048_8192_SHA256),
        "PS384" => Some(&signature::RSA_PSS_2048_8192_SHA384),
        "PS512" => Some(&signature::RSA_PSS_2048_8192_SHA512),
        _ => None,
    };
    if let Some(how) = rsa {
        if key["kty"] != "RSA" {
            return None;
        }
        let key = signature::RsaPublicKeyComponents { n: part("n")?, e: part("e")? };
        return Some(key.verify(how, text, mac).is_ok());
    }
    let (how, curve): (&'static dyn signature::VerificationAlgorithm, _) = match method {
        "ES256" => (&signature::ECDSA_P256_SHA256_FIXED, "P-256"),
        "ES384" => (&signature::ECDSA_P384_SHA384_FIXED, "P-384"),
        "EdDSA" => (&signature::ED25519, "Ed25519"),
        _ => return None,
    };
    if key["crv"] != curve {
        return None;
    }
    let mut point = part("x")?;
    if curve != "Ed25519" {
        point = [vec![4], point, part("y")?].concat();
    }
    Some(signature::UnparsedPublicKey::new(how, point).verify(text, mac).is_ok())
}

/// Method, name of the key and claims of a token whose signature was not checked.
fn read(token: &str) -> Option<(String, Option<String>, Value)> {
    let parts: Vec<&str> = token.split('.').collect();
    let [head, claims, _] = parts[..] else { return None };
    let json = |part: &str| serde_json::from_slice::<Value>(&decode(part)?).ok();
    let head = json(head)?;
    // Whoever does not know a critical part must not accept the token.
    if head.get("crit").is_some() {
        return None;
    }
    Some((head["alg"].as_str()?.into(), head["kid"].as_str().map(String::from), json(claims)?))
}

/// None if no key fits, so newer keys may help.
fn verify(token: &str, keys: &[Value]) -> Option<bool> {
    let (method, id, _) = read(token)?;
    let (text, mac) = token.rsplit_once('.')?;
    let mac = decode(mac)?;
    let fits = |k: &&Value| id.is_none() || k["kid"].as_str() == id.as_deref();
    let tried: Vec<bool> =
        keys.iter().filter(fits).filter_map(|k| signed(k, &method, text.as_bytes(), &mac)).collect();
    (!tried.is_empty()).then(|| tried.contains(&true))
}

impl Settings {
    /// Everything that must be true of a token besides its signature.
    fn identity(&self, claims: &Value, nonce: &str, now: u64) -> std::result::Result<Identity, String> {
        if claims["iss"] != self.issuer.as_str() {
            return Err("the token comes from another issuer".into());
        }
        let audience = texts(&claims["aud"]);
        let party = &claims["azp"];
        if !audience.contains(&self.client)
            || (!party.is_null() && *party != self.client.as_str())
            || (audience.len() > 1 && party.is_null())
        {
            return Err("the token is for another application".into());
        }
        let time = |n: &str| claims[n].as_f64();
        if time("exp").is_none_or(|t| t + (LEEWAY as f64) < now as f64) {
            return Err("the token has expired".into());
        }
        if time("nbf").is_some_and(|t| t > (now + LEEWAY) as f64) {
            return Err("the token is not valid yet; compare the clocks".into());
        }
        if nonce.is_empty() || claims["nonce"] != nonce {
            return Err("the token belongs to another sign-in".into());
        }
        let subject = claims["sub"].as_str().filter(|s| !s.is_empty()).ok_or("the token has no `sub`")?;
        let given = claim(claims, &self.username).as_str().or(claims["email"].as_str()).unwrap_or(subject);
        let username = username_of(given);
        if username.is_empty() {
            return Err(format!("the claim `{}` is empty", self.username));
        }
        let groups = claim(claims, &self.groups);
        if groups.is_null() && !claims["_claim_names"][&self.groups].is_null() {
            return Err(
                "the person has too many groups for a token. Let the provider send only the groups of \
                        this application, or roles of it"
                    .into(),
            );
        }
        Ok(Identity {
            issuer: self.issuer.clone(),
            subject: subject.into(),
            username,
            name: claims["name"].as_str().unwrap_or_default().trim().chars().take(120).collect(),
            rights: rights_of(&self.roles, &texts(groups)),
        })
    }
}

impl Company {
    /// Checks the settings. The provider is asked at the first sign-in.
    pub fn new(mut settings: Settings) -> std::result::Result<Company, String> {
        check_address(&settings.issuer)?;
        check_address(&settings.url)?;
        settings.url = settings.url.trim_end_matches('/').into();
        if !settings.scopes.split(' ').any(|s| s == "openid") {
            return Err("the scopes must contain `openid`".into());
        }
        let proxy = match &settings.proxy {
            None => None,
            Some(p) => {
                let uri: Uri = p.parse().map_err(|_| format!("the proxy {p} is not a URL"))?;
                let host = uri.host().filter(|_| uri.scheme_str() == Some("http"));
                Some((
                    host.ok_or("the proxy must be http://server:port")?.into(),
                    uri.port_u16().unwrap_or(80),
                ))
            }
        };
        let connector = Connector { tls: roots(settings.ca.as_deref())?, proxy };
        let client =
            Client::builder(TokioExecutor::new()).pool_idle_timeout(Duration::from_secs(20)).build(connector);
        Ok(Company { settings, client, known: Default::default() })
    }

    async fn ask(&self, request: Request<Full<Bytes>>) -> std::result::Result<Value, String> {
        let address = request.uri().to_string();
        let work = async {
            let answer = self.client.request(request).await.map_err(|e| {
                let cause = std::error::Error::source(&e).map(|s| format!(": {s}")).unwrap_or_default();
                format!("{e}{cause}")
            })?;
            let status = answer.status();
            let body =
                Limited::new(answer.into_body(), LARGEST).collect().await.map_err(|e| e.to_string())?;
            let v: Value = serde_json::from_slice(&body.to_bytes()).unwrap_or_default();
            if status.is_success() && v.is_object() {
                return Ok(v);
            }
            let text = |n: &str| v[n].as_str().unwrap_or_default().chars().take(300).collect::<String>();
            Err(format!("status {status} {} {}", text("error"), text("error_description")))
        };
        let done = tokio::time::timeout(Duration::from_secs(15), work).await;
        done.unwrap_or_else(|_| Err("no answer in 15 seconds".into())).map_err(|e| format!("{address}: {e}"))
    }

    async fn get(&self, url: &str) -> std::result::Result<Value, String> {
        let request = Request::get(url).header("accept", "application/json").body(Full::default());
        self.ask(request.map_err(|e| e.to_string())?).await
    }

    async fn provider(&self, known: &mut Known) -> Result<Arc<Provider>> {
        if let Some((p, _)) = known.provider.as_ref().filter(|(_, at)| at.elapsed().as_secs() < 3600) {
            return Ok(p.clone());
        }
        if let Some((why, _)) = known.failed.as_ref().filter(|(_, at)| at.elapsed().as_secs() < 10) {
            return Err(Refused("unreachable", why.clone()));
        }
        let found = async {
            let issuer = &self.settings.issuer;
            let url = format!("{}/.well-known/openid-configuration", issuer.trim_end_matches('/'));
            let v = self.get(&url).await?;
            if v["issuer"] != issuer.as_str() {
                return Err(format!("{url} describes the issuer {}, not {issuer}", v["issuer"]));
            }
            let one = |n: &str| {
                let url = v[n].as_str().ok_or_else(|| format!("{url} has no `{n}`"))?;
                check_address(url).map(|_| url.to_string())
            };
            let ways = texts(&v["token_endpoint_auth_methods_supported"]);
            let has = |w: &str| ways.iter().any(|x| x == w);
            Ok(Arc::new(Provider {
                authorize: one("authorization_endpoint")?,
                token: one("token_endpoint")?,
                keys: one("jwks_uri")?,
                in_body: has("client_secret_post") && !has("client_secret_basic"),
            }))
        };
        match found.await {
            Ok(p) => {
                known.provider = Some((p.clone(), Instant::now()));
                known.failed = None;
                Ok(p)
            }
            Err(why) => {
                known.failed = Some((why.clone(), Instant::now()));
                Err(Refused("unreachable", why))
            }
        }
    }

    /// Where the browser goes, and what it has to bring back.
    pub async fn begin(&self) -> Result<(String, Value)> {
        let provider = self.provider(&mut *self.known.lock().await).await?;
        let (state, nonce, verifier) = (random(), random(), random());
        let challenge = encode(digest::digest(&digest::SHA256, verifier.as_bytes()).as_ref());
        let back = self.settings.url.clone() + BACK;
        let all = [
            ("response_type", "code"),
            ("client_id", &self.settings.client),
            ("redirect_uri", &back),
            ("scope", &self.settings.scopes),
            ("state", &state),
            ("nonce", &nonce),
            ("code_challenge", &challenge),
            ("code_challenge_method", "S256"),
        ];
        let mark = if provider.authorize.contains('?') { "&" } else { "?" };
        let url = format!("{}{mark}{}", provider.authorize, form(&all));
        Ok((url, json!({"state": state, "nonce": nonce, "verifier": verifier})))
    }

    /// `args` came with the browser, `flow` is from its cookie.
    pub async fn finish(&self, args: &[(String, String)], flow: &Value) -> Result<Identity> {
        let arg = |n: &str| args.iter().find(|(k, _)| k == n).map_or("", |(_, v)| v);
        let kept = |n: &str| flow[n].as_str().unwrap_or_default();
        // First of all: without it, others could sign a browser in with their own account.
        if kept("state").is_empty() || !crate::accounts::same(kept("state"), arg("state")) {
            return Err(Refused("expired", "the answer belongs to no sign-in of this browser".into()));
        }
        if !arg("error").is_empty() {
            // Any visitor can send this. It must not look like other lines of the log.
            let cut = |n: &str| arg(n).chars().filter(|c| !c.is_control()).take(300).collect::<String>();
            return Err(Refused("refused", format!("{} {}", cut("error"), cut("error_description"))));
        }
        if arg("code").is_empty() {
            return Err(Refused("refused", "the answer has no code".into()));
        }
        // Answers of several providers cannot be mixed up if this one says who it is.
        if !arg("iss").is_empty() && arg("iss") != self.settings.issuer {
            return Err(Refused("refused", "the answer comes from another issuer".into()));
        }
        let provider = self.provider(&mut *self.known.lock().await).await?;
        let s = &self.settings;
        let back = s.url.clone() + BACK;
        let mut all = vec![
            ("grant_type", "authorization_code"),
            ("code", arg("code")),
            ("redirect_uri", &back),
            ("code_verifier", kept("verifier")),
        ];
        let mut request = Request::post(&provider.token)
            .header("accept", "application/json")
            .header("content-type", "application/x-www-form-urlencoded");
        match &s.secret {
            Some(secret) if !provider.in_body => {
                let both = format!("{}:{}", escape(&s.client), escape(secret));
                request = request.header("authorization", format!("Basic {}", standard(both.as_bytes())));
            }
            secret => {
                all.push(("client_id", &s.client));
                secret.iter().for_each(|x| all.push(("client_secret", x)));
            }
        }
        let request = request.body(Full::from(form(&all)));
        let request = request.map_err(|e| Refused("unreachable", e.to_string()))?;
        let answer = self.ask(request).await.map_err(|e| Refused("refused", e))?;
        let wrong = |m: &str| Refused("refused", m.to_string());
        let token = answer["id_token"].as_str().ok_or_else(|| wrong("the provider gave no `id_token`"))?;
        if !self.genuine(token, &provider).await? {
            return Err(wrong("the signature of the token is wrong"));
        }
        let (_, _, claims) = read(token).ok_or_else(|| wrong("the token cannot be read"))?;
        s.identity(&claims, kept("nonce"), crate::accounts::now()).map_err(|m| Refused("refused", m))
    }

    async fn genuine(&self, token: &str, provider: &Provider) -> Result<bool> {
        let mut known = self.known.lock().await;
        if let Some((keys, at)) = &known.keys {
            match verify(token, keys) {
                Some(done) if at.elapsed().as_secs() < 3600 => return Ok(done),
                // A key that is not known may be new, but nobody can make this ask all the time.
                None if at.elapsed().as_secs() < 30 => return Ok(false),
                _ => {}
            }
        }
        let v = self.get(&provider.keys).await.map_err(|e| Refused("unreachable", e))?;
        let keys = Arc::new(v["keys"].as_array().cloned().unwrap_or_default());
        known.keys = Some((keys.clone(), Instant::now()));
        Ok(verify(token, &keys) == Some(true))
    }
}

fn escape(text: &str) -> String {
    utf8_percent_encode(text, PLAIN).to_string()
}

fn form(all: &[(&str, &str)]) -> String {
    all.iter().map(|(k, v)| format!("{k}={}", escape(v))).collect::<Vec<_>>().join("&")
}

/// The older letters of Base64, filled up.
fn standard(b: &[u8]) -> String {
    let mut text = encode(b).replace('-', "+").replace('_', "/");
    while !text.len().is_multiple_of(4) {
        text.push('=');
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use ring::signature::KeyPair;

    fn settings() -> Settings {
        Settings {
            issuer: "https://id.example.org/x".into(),
            client: "grauri".into(),
            secret: None,
            url: "https://db.example.org/".into(),
            scopes: "openid profile".into(),
            username: "preferred_username".into(),
            groups: "groups".into(),
            roles: roles_of(r#"{"boss": "admin", "a": {"role": "reader", "collections": ["x", "y"]}, "b": {"role": "reader", "collections": ["z", "x"]}, "all": "reader", "e": {"role": "editor", "collections": ["x"]}}"#)
                .unwrap(),
            label: String::new(),
            ca: None,
            proxy: None,
        }
    }

    fn claims() -> Value {
        json!({"iss": "https://id.example.org/x", "aud": "grauri", "sub": "17", "exp": 2000, "nonce": "n",
            "preferred_username": "Anna Bell", "name": "Anna", "groups": ["a", "b", "unknown"]})
    }

    #[test]
    fn groups_give_the_strongest_role_and_all_its_collections() {
        let roles = settings().roles;
        let of = |g: &[&str]| rights_of(&roles, &g.iter().map(|s| s.to_string()).collect::<Vec<_>>());
        let some = |l: &[&str]| Some(l.iter().map(|s| s.to_string()).collect::<Vec<_>>());
        assert_eq!(of(&["a", "b"]), Some(Rights { role: Role::Reader, collections: some(&["x", "y", "z"]) }));
        assert_eq!(of(&["a", "all"]), Some(Rights { role: Role::Reader, collections: None }));
        assert_eq!(of(&["all", "e"]), Some(Rights { role: Role::Editor, collections: some(&["x"]) }));
        assert_eq!(of(&["e", "boss"]), Some(Rights { role: Role::Admin, collections: None }));
        assert!(of(&["unknown"]).is_none() && of(&[]).is_none());
        for wrong in [
            "",
            "{}",
            "[]",
            r#"{"a": "owner"}"#,
            r#"{"a": {"role": "reader", "collection": ["x"]}}"#,
            r#"{"a": {"role": "reader", "collections": []}}"#,
            r#"{"a": {"role": "admin", "collections": ["x"]}}"#,
        ] {
            assert!(roles_of(wrong).is_err(), "{wrong}");
        }
    }

    #[test]
    fn a_token_must_be_for_this_sign_in() {
        let s = settings();
        let who = s.identity(&claims(), "n", 1000).unwrap();
        assert_eq!((who.username.as_str(), who.subject.as_str()), ("anna-bell", "17"));
        assert_eq!(who.rights.unwrap().collections.unwrap(), ["x", "y", "z"]);
        for (k, v) in [
            ("iss", json!("https://id.example.org/x/")),
            ("iss", Value::Null),
            ("aud", json!("other")),
            ("aud", json!(["grauri", "other"])),
            ("azp", json!("other")),
            ("exp", json!(900)),
            ("exp", Value::Null),
            ("exp", json!("2000")),
            ("nbf", json!(1100)),
            ("nonce", json!("m")),
            ("nonce", Value::Null),
            ("sub", json!("")),
            ("sub", Value::Null),
        ] {
            let mut c = claims();
            c[k] = v.clone();
            assert!(s.identity(&c, "n", 1000).is_err(), "{k}: {v}");
        }
        assert!(s.identity(&claims(), "", 1000).is_err());
        let mut c = claims();
        (c["aud"], c["azp"]) = (json!(["grauri", "other"]), json!("grauri"));
        assert!(s.identity(&c, "n", 1000).is_ok());
        c["groups"] = Value::Null;
        assert!(s.identity(&c, "n", 1000).unwrap().rights.is_none());
        c["_claim_names"] = json!({"groups": "src1"});
        assert!(s.identity(&c, "n", 1000).unwrap_err().contains("too many groups"));
    }

    #[test]
    fn claims_are_found_by_name_or_by_the_way_to_them() {
        let c = json!({"a.b": 1, "a": {"b": 2, "c": ["x"]}});
        assert_eq!(
            (claim(&c, "a.b"), claim(&c, "a.c"), claim(&c, "z.y")),
            (&json!(1), &json!(["x"]), &Value::Null)
        );
    }

    #[test]
    fn only_the_right_key_and_method_are_accepted() {
        let rng = SystemRandom::new();
        let how = &signature::ECDSA_P256_SHA256_FIXED_SIGNING;
        let make = || {
            let file = signature::EcdsaKeyPair::generate_pkcs8(how, &rng).unwrap();
            signature::EcdsaKeyPair::from_pkcs8(how, file.as_ref(), &rng).unwrap()
        };
        let public = |k: &signature::EcdsaKeyPair, id: &str| {
            let p = k.public_key().as_ref();
            json!({"kty": "EC", "crv": "P-256", "kid": id, "x": encode(&p[1..33]), "y": encode(&p[33..])})
        };
        let token = |k: &signature::EcdsaKeyPair, head: Value| {
            let text = format!(
                "{}.{}",
                encode(head.to_string().as_bytes()),
                encode(claims().to_string().as_bytes())
            );
            format!("{text}.{}", encode(k.sign(&rng, text.as_bytes()).unwrap().as_ref()))
        };
        let (one, two) = (make(), make());
        let keys = [public(&one, "1"), public(&two, "2")];
        let good = token(&one, json!({"alg": "ES256", "kid": "1"}));
        assert_eq!(verify(&good, &keys), Some(true));
        assert_eq!(
            verify(&token(&two, json!({"alg": "ES256"})), &keys),
            Some(true),
            "without a name, each is tried"
        );
        assert_eq!(verify(&token(&one, json!({"alg": "ES256", "kid": "2"})), &keys), Some(false));
        assert_eq!(verify(&token(&one, json!({"alg": "ES256", "kid": "3"})), &keys), None);
        for head in [
            json!({"alg": "none", "kid": "1"}),
            json!({"alg": "HS256", "kid": "1"}),
            json!({"alg": "RS256", "kid": "1"}),
            json!({"alg": "ES384", "kid": "1"}),
            json!({"alg": "ES256", "kid": "1", "crit": ["x"]}),
            json!({"kid": "1"}),
        ] {
            assert_eq!(verify(&token(&one, head.clone()), &keys), None, "{head}");
        }
        // Other claims under the same signature.
        let mut other = claims();
        other["sub"] = json!("18");
        let parts: Vec<&str> = good.split('.').collect();
        let changed = format!("{}.{}.{}", parts[0], encode(other.to_string().as_bytes()), parts[2]);
        assert_eq!(verify(&changed, &keys), Some(false));
        assert!(verify("a.b", &keys).is_none() && verify("", &keys).is_none());
        // A key for something else.
        let mut key = keys[0].clone();
        key["use"] = json!("enc");
        assert_eq!(verify(&good, &[key]), None);
    }

    #[test]
    fn secrets_only_go_through_encrypted_connections() {
        for fine in
            ["https://id.example.org", "http://127.0.0.1:8080/x", "http://localhost:1", "http://[::1]:2"]
        {
            assert!(check_address(fine).is_ok(), "{fine}");
        }
        for wrong in
            ["http://id.example.org", "http://localhost.example.org", "ftp://x", "x", "", "https:///x"]
        {
            assert!(check_address(wrong).is_err(), "{wrong}");
        }
        assert_eq!(standard(b"a:b?>"), "YTpiPz4=");
    }

    #[tokio::test]
    async fn an_answer_for_another_browser_is_refused_first() {
        let c = Company::new(settings()).unwrap();
        let args = |s: &str| vec![("state".to_string(), s.to_string()), ("code".into(), "c".into())];
        for (state, flow) in
            [("a", json!({"state": "b"})), ("", json!({"state": ""})), ("", json!({})), ("a", Value::Null)]
        {
            assert_eq!(c.finish(&args(state), &flow).await.unwrap_err().0, "expired");
        }
        let args = [args("a"), vec![("error".into(), "access_denied".into())]].concat();
        assert_eq!(c.finish(&args, &json!({"state": "a"})).await.unwrap_err().0, "refused");
    }
}
