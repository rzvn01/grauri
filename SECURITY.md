# Security policy

## Supported versions

Only the latest release gets security fixes. A fix comes as a new version, and [CHANGELOG.md](CHANGELOG.md) names it.

## Reporting a vulnerability

Please do not report vulnerabilities in public issues. Open the [Security tab](https://github.com/rzvn01/grauri/security) of this repository and choose **Report a vulnerability**. Only the maintainers can read the report.

Please include:

- The version and the commit. `GET /` shows them as `build` and `commit`
- How Grauri is installed, and the settings that matter for the problem
- The steps or a request that show the problem
- What an attacker gains

If the problem is confirmed, it is fixed in a new release and published as a security advisory. The advisory names you if you want that.

## Running Grauri safely

[Access and encryption](docs/access.md) describes users, keys, tokens and encrypted connections. The checklist in the [documentation](https://grauri.com/docs/security) says what to look at before others can reach an installation.
