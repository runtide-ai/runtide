# Security Policy

## Supported versions

Security fixes are prepared for the latest `0.x` release line. Pre-1.0 versions may contain
breaking changes; upgrade to the latest release before reporting an issue that is already fixed.

## Reporting a vulnerability

Do not open a public issue, discussion, or pull request for a security vulnerability. Report it
privately through GitHub's private vulnerability reporting for this repository:

1. Open the repository's **Security** tab.
2. Select **Report a vulnerability**.
3. Include the affected version or commit, a description of the impact, reproduction steps, and any
   suggested remediation.

Maintainers aim to acknowledge reports within 5 business days and will coordinate disclosure and a
fix with the reporter. Please keep the report private until a fix is released and disclosure is
agreed.

## Scope

The local subprocess sandbox and `LocalKms` implementation are development-only and are refused by
the `production` deployment profile. Reports about their intentional lack of isolation are out of
scope unless they bypass profile admission. Plaintext credentials and secrets must never appear in
logs, API responses, events, or error messages; reports of such leaks are in scope.
