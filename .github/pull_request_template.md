<!--
Keep each pull request to one logical change, and title it the way you would write a commit
subject, for example "ma-server: add readiness probe".
-->

### What changes and why

<!-- What problem this solves, and the docs/compatibility section it implements, if any. -->

### Compatibility

- [ ] No change to the Anthropic-compatible `/v1` API, the worker protocol, the database schema or migrations, authentication, environment variables or configuration
- [ ] Changes one of the above; the change is described above, documented in the same pull request, and has an ADR under `docs/adr/` when it alters a contract or invariant

### How I tested it

<!-- Tests added or changed, and the commands you ran. -->

### AI assistance

- [ ] No AI assistance
- [ ] AI-assisted. Tool(s): ___ . What it did: ___ . How I verified the result: ___ .

### Checklist

- [ ] `make check` passes locally
- [ ] `make deny` passes when dependencies changed
- [ ] Documentation updated if behavior or a contract changed, and anything deferred is recorded in `docs/roadmap.md`
