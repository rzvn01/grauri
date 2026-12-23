# Security

Please report a vulnerability in Grauri privately: open the **Security** tab of this repository and choose **Report a vulnerability**. Do not open a public issue for it.

Say which version you use (`GET /` shows it as `build`) and how to reproduce the problem. Fixes go into the `main` branch.

## Users and API keys

People sign in to the dashboard with a user name, applications send an API key. Administrators manage both in the dashboard.

| Role | May |
| --- | --- |
| Reader | Search and read |
| Editor | Also change points, collections, indexes and snapshots, and start backups |
| Administrator | Everything: also users, keys and restoring backups |

Readers and editors can be limited to some collections. They then see nothing of the others and cannot create collections. Snapshots of a deleted collection stay for a restore, but these keys do not get them when a new collection has the same name. A key can have an end date and works over REST and gRPC like the main key, but with fewer rights.

- Passwords have at least 12 characters and are stored as PBKDF2-SHA256 with 600,000 rounds. Of keys only a hash is stored, so they are shown once.
- After 10 wrong passwords from one address, an account is locked for that address for 15 minutes, after 200 for every address. Administrators can unlock it.
- A session ends after 12 hours, and at once when the person signs out, the password changes or the account is disabled or deleted. Its cookie cannot be read by scripts. Use HTTPS, so that nobody on the way can read it.
- Users and keys are stored with the data. Backups in S3 contain their hashes, but a restore brings back only collections.
- `GRAURI_API_KEY` always works and has full access. Keep it for emergencies and automation.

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

A new API key makes all tokens invalid. Use a long random key: whoever has a token can try to guess a short one. Creating, changing and deleting collections, aliases and backups needs `"m"`.

## Inside a cluster

Without a certificate for the pods (`tlsSecret`), requests between pods are not encrypted: from the ingress to a pod, and from a standby to the leader with the key of the client. Right after a leader has failed, its address may already belong to another pod. Set `tlsSecret` where you do not trust everything on the network of the cluster. A standby then accepts only the certificate that the leader named in the shared directory. For ingress-nginx, set `ingress.verifySecret` as well, because it does not check the certificate of a pod by itself.

## Limits

These limits apply to every key, so that no reader can use up the server: requests that only read may have 8 MB, run for 30 seconds and get an answer of up to 192 MB in memory, one distance matrix 2,000 points, one search 64 texts for models, and 16 snapshots can be downloaded at once. Stored JSON has at most 100 levels. Clients that send nothing are disconnected after 20 seconds. An answer that nobody reads for 30 seconds is dropped, and all answers that are made or sent together may take about 450 MB.

A key that may write can still fill the memory with data, so give it only to applications you trust. Without an API key, everyone who reaches the server has full access; requests that a browser sends for other websites are refused.
