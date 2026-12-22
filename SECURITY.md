# Security

Please report a vulnerability in Grauri privately: open the **Security** tab of this repository and choose **Report a vulnerability**. Do not open a public issue for it.

Say which version you use (`GET /` shows it as `build`) and how to reproduce the problem. Fixes go into the `main` branch.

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

## Limits

Restricted keys and tokens cannot use up the server: requests that only read may have 8 MB, one distance matrix 2,000 points, one search 64 texts for models, and 16 snapshots can be downloaded at once. Stored JSON has at most 100 levels. Clients that send nothing are disconnected after 20 seconds.

A key that may write can still fill the memory with data, so give it only to applications you trust. Without an API key, everyone who reaches the server has full access; requests that a browser sends for other websites are refused.
