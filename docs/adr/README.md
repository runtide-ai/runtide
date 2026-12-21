# Architecture Decision Records

An ADR records a decision that others will build on. Write one before implementing a change to:

- the Anthropic wire contract or the Environment Worker protocol
- the database schema or migrations
- authentication, authorization, or fencing
- concurrency, ordering, or idempotency semantics
- the execution model or crate boundaries
- an external dependency that carries a security or licensing consequence

## Rules

- File name: `NNNN-short-title.md`, numbered sequentially. ADRs are immutable once accepted;
  supersede one with a new ADR that links to it. A later ADR that clarifies or partially replaces
  an accepted ADR is listed in that ADR's `Amended by` metadata line without rewriting its body.
- Status values: `Proposed`, `Accepted`, `Rejected`, `Superseded by ADR NNNN`. Accepted ADRs may
  carry `Amended by: [ADR NNNN](NNNN-title.md) (summary)`.
- Accepted ADRs may carry an optional `Implementation note` metadata line recording the current
  implementation state of the accepted body without rewriting the decision or context.
- Every PR that changes one of the areas above links its ADR in the PR template.

## Template

```md
# ADR NNNN: Title

- **Status**: Proposed
- **Deciders**: Runtide maintainers
- **Related**: ...
- **Amended by**: ... (optional; added when a later ADR clarifies or partially supersedes this one)
- **Implementation note**: ... (optional; records current implementation state without rewriting the accepted body)

## Context

What problem or constraint forces a decision. Include the evidence that made the choice necessary.

## Decision

What is decided, stated in the present tense as observable behavior or structural rules.

## Consequences

What becomes easier, what becomes harder, what must be updated, and what is explicitly out of
scope.

## Rejected alternatives

Each alternative with why it was not chosen.
```
