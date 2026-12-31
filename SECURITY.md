# Security

Please report a vulnerability in Grauri privately: open the **Security** tab of this repository and choose **Report a vulnerability**. Do not open a public issue for it.

Say which version you use (`GET /` shows it as `build`, and the commit of its sources as `commit`) and how to reproduce the problem. Fixes go into the `main` branch.

## Users and API keys

People sign in to the dashboard with a user name, applications send an API key. Administrators manage both in the dashboard.

| Role | May |
| --- | --- |
| Reader | Search and read |
| Editor | Also change points, collections, indexes and snapshots, and start backups and their checks |
| Administrator | Everything: also users, keys and restoring backups |

Readers and editors can be limited to some collections. They then see nothing of the others and cannot create collections. Snapshots of a deleted collection stay for a restore, but these keys do not get them when a new collection has the same name. A key can have an end date and works over REST and gRPC like the main key, but with fewer rights.

- Passwords have at least 12 characters and are stored as PBKDF2-SHA256 with 600,000 rounds. Of keys only a hash is stored, so they are shown once.
- After 10 wrong passwords from one address, an account is locked for that address for 15 minutes, after 200 for every address. Administrators can unlock it.
- Every sign-in whose name and password or key are checked leaves a line in the log (with standbys, in that of the leader): the name, the address and the result, never the password or the key. A name that no user has is not written, because it may be a password in the wrong field. After 60 refused sign-ins in a minute, only the number of the others follows. If the header `x-forwarded-for` names an address, the log says `from <this address> through <address of the connection>`: only the second one is certain, the first is as reliable as the proxy in front. If a sign-in came through a standby, the address of the connection is that of the standby. `/metrics` counts all wrong passwords, and requests without a valid key.
- A session ends after 12 hours, and at once when the person signs out, the password changes or the account is disabled or deleted. Its cookie cannot be read by scripts. Use HTTPS, so that nobody on the way can read it.
- Users and keys are stored with the data. Backups in S3 contain their hashes. A restore brings back only collections, unless a restore of everything asks for them with `"accounts": true`.
- A restore with `"accounts": true` makes every user and key valid as it was in the backup: also those that were disabled or deleted later, and passwords and keys that were replaced later. So it is accepted only from `GRAURI_API_KEY`, not from an administrator or a token, and only by an installation that has no users and no keys of its own. Sessions of the old installation stay invalid. The backup is trusted here: whoever can write to the bucket can put accounts into it, so protect the bucket like the API key.
- `GRAURI_API_KEY` always works and has full access. Keep it for emergencies and automation.
- The log of the leader has a line for every request to delete a collection, a user or a key, or to restore something, with the account that sent it: `user "anna": asked to delete the collection "docs"`. Of a key it shows the name, `token` is a [token](#tokens), and `API key` is the key of the server, or anybody where there is none.

## Accounts of a company

People can sign in to the dashboard with the account they have already, through any provider of OpenID Connect such as Keycloak or Microsoft Entra ID. The password stays at the provider. Set the variables that begin with `GRAURI_OIDC_` (Helm: `oidc`), see [Settings](docs/settings.md).

1. Register Grauri at the provider as a web application with the authorization code flow, and allow the address `https://<your Grauri>/auth/company/callback`.
2. Let the provider put the groups into the ID token. In Keycloak, add a mapper of the kind "Group Membership" to the client. In Entra ID, add the groups claim to the ID token; it contains the object IDs of the groups, not their names.
3. Give each group a role in `GRAURI_OIDC_ROLES`.

- Whoever is in none of these groups does not get in. In several of them, the strongest role counts, with the collections of all groups that give this role.
- A person is recognised by the identifier that never changes at the provider, not by the name. If the name belongs to somebody else in Grauri, the sign-in is refused.
- Rights are read at every sign-in. A session lasts up to 12 hours, also if somebody loses a group or their account at the provider meanwhile. Disable the user in Grauri to end it at once.
- These users appear under Users, where they can be disabled. Their name, password and rights are changed at the provider only.
- Users with a password and the API key go on working beside it. Applications use keys or tokens.
- The connection to the provider must be encrypted. Grauri checks signature, issuer, audience, times and nonce of the ID token, and uses PKCE. The log says why a sign-in was refused.

## Tokens

A token gives access to some collections only, and can expire. Turn tokens on with `GRAURI_TOKENS=true` (Helm: `tokens: true`). They are JSON Web Tokens signed with HS256 and the API key, and are sent in place of the key. Everyone who knows the API key can create them:

```python
import jwt  # pip install pyjwt
import time

token = jwt.encode({
    "exp": int(time.time()) + 3600,
    "access": [{"collection": "docs", "access": "rw"}, {"collection": "images", "access": "r"}],
}, API_KEY, algorithm="HS256")
```

| Claim | Meaning |
| --- | --- |
| `access` | `"m"`: everything. `"r"`: read everything. A list: only these collections, each with `"r"` (read), `"prw"` (also change points) or `"rw"` (also change indexes, vector names and snapshots). **Without this claim, everything is allowed** |
| `exp` | End of validity in seconds since 1970. Without it, the token does not expire |
| `value_exists` | `{"collection": "users", "matches": [{"key": "name", "value": "ana"}]}`: the token is valid as long as a point with these values exists. Delete the point to withdraw the token |

A new API key makes all tokens invalid. Use a long random key: whoever has a token can try to guess a short one. Creating, changing and deleting collections, aliases and backups needs `"m"`. A token has to fit into the head of a request: 64 KB over HTTP/1, 16 KB over HTTP/2, which gRPC always uses.

## Only some documents of a collection

A reader, a key or a token can be limited to the points of a collection that match a filter. The server applies this rule to every request, so the application cannot forget it. Without a rule, a reader sees all documents of the collections it may read.

In the dashboard, choose the role Reader and "Only these" collections for a user or a key. Then each collection has either all documents or a rule: a field that is one of some values, or any filter as JSON. "Count the documents" tells how many fit it now. The lists mark limited collections, and "Rules" shows the rules. Only readers can have rules: with another role, or with access to all collections, the dashboard asks before it removes them.

Through the API, send the rule with the names of the collections (`POST /keys`, `POST /users`):

```json
{"name": "chat of the HR team", "role": "reader", "collections": ["docs", "images"],
 "documents": {"docs": {"must": [{"key": "groups", "match": {"any": ["hr", "all"]}}]}}}
```

This key reads all of `images`, and of `docs` only the points whose `groups` contain `hr` or `all`. In a token, limited collections are in a claim of their own and not in `access`, which has to be there, even if it is empty:

```python
rule = {"must": [{"key": "groups", "match": {"any": ["hr", "all"]}}]}
token = jwt.encode({"exp": int(time.time()) + 3600, "access": [], "grauri_documents": {"docs": rule}}, API_KEY, algorithm="HS256")
```

**A rule** has the lists `must`, `should` and `must_not` with at least one condition each: `match` with `value`, `any` or `except`, `range`, `is_empty`, `is_null`, `has_id`, `nested`, or another filter. Everything else, a spelling mistake and an empty filter are refused, and a token with such a rule gives no access at all. Prefer `must`: with `must_not`, points without the field are visible. Changes of a rule or of a point count from the next request on. `PATCH /keys/{id}` changes `name`, `role`, `collections` and `documents` of a key that exists; what is not sent stays, except that a rule goes with its collection.

**Hidden points do not exist** for such a key: not in results, groups, counts, facets, samples and distances, not by their id, and not as an example or in `lookup_from` and `with_lookup`. Statistics for IDF and BM25 come from the visible points only, so scores do not tell which words the others contain. Scores always come from the original vectors, also with `rescore: false`. The information about the collection counts the visible points and gives 0 indexed vectors.

**What cannot be limited is refused:** every change of the collection, its snapshots, backups, metrics, and every kind of request that Grauri does not list as safe. An alias does not lead around a rule for its collection. A token may still change other collections that `access` names.

Some things stay visible: names and settings of the collection, with its fields that have an index, and how long an answer takes, which grows with the number of all points and with how many of them contain a searched word. If that is too much, use a collection of its own. Whoever may change points can also change the field that a rule looks at.

Create a payload index for the field of the rule, or every search reads the payload of all points it meets. Versions of Grauri without this function, and Qdrant, give such keys and tokens no access to the limited collections.

## Inside a cluster

A standby passes changes on to the leader with the key of the client. This connection is always encrypted, and the standby knows whom it talks to: every pod with a standby makes a certificate for itself at the start, and the leader names its fingerprint in the shared directory, or in a group in messages that are signed with a key made from the API key. So nobody learns a key by taking the address of a leader that has failed. A standby that does not know the fingerprint yet passes nothing on. Both pods need version 0.16 or later for this: an older one is still spoken to without encryption. The pods of a shared volume also ask each other over this way whether their storage answers. Only a pod whose own storage does not answer also asks without knowing whom, and then sends no key: whoever answers can only make this pod not ready.

Other connections are only encrypted with a certificate of your own (`tlsSecret`): from clients and the ingress to a pod, the signed messages of a group with the data in them, and requests to other cells (`cells`), which carry the API key. Set `tlsSecret` where you do not trust everything on the network of the cluster. For ingress-nginx, set `ingress.verifySecret` as well, because it does not check the certificate of a pod by itself.

## Limits

These limits apply to every key, so that no reader can use up the server: requests that only read may have 8 MB, run for 30 seconds and get an answer of up to 192 MB in memory, one distance matrix 2,000 points, one search 64 texts for models, and 16 snapshots can be downloaded at once. Of the tokens with `value_exists`, 64 are checked at the same time, and the others wait. Stored JSON has at most 100 levels. Clients that send nothing are disconnected after 20 seconds. An answer that nobody reads for 30 seconds is dropped. Large answers that are made or sent at the same time may take 256 MB together, and one of them up to 192 MB more, so that they cannot all refuse each other. They are refused earlier when the server is close to its [memory limit](docs/technical.md#when-memory-is-short).

A key that may write can still fill the memory and the disk with data. New data is refused then before the server stops, but for everybody, so give such a key only to applications you trust. Without an API key, everyone who reaches the server has full access; requests that a browser sends for other websites are refused.
