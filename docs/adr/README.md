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

## Convergence and closure

An ADR must converge to a reviewable, implementable decision. Do not let review feedback turn one
decision into an unbounded control-plane design.

- Keep the ADR bounded to one problem and one coherent decision. State explicit invariants,
  non-goals, deferred mechanisms, and acceptance criteria in the document.
- Prefer a small number of mechanisms that close the stated invariants over adding a new state
  machine, table, flag, protocol field, or compatibility path for every edge case. If a finding
  requires a new mechanism outside the original problem, either split it into a later ADR/design or
  explicitly defer it with rationale.
- Before adding scope, check whether an existing invariant, lock order, ownership rule, or
  safety proof already closes the finding. Fix the wording or missing invariant first; add a
  mechanism only when the gap is real and necessary.
- Review responses must classify each finding as accepted, deferred, or rejected with a concrete
  reason. Do not silently absorb open-ended follow-ups into the current ADR.
- A phase or decision is ready to accept only when there is no unresolved blocking contradiction,
  its scope is frozen, and its remaining items are implementation details or explicitly deferred
  work. Use a separate ADR or design document when a later phase needs new control-plane or
  compatibility mechanisms.
- Keep ADRs decision-focused: move implementation-level fixtures, module layouts, and step-by-step
  transaction recipes to a linked design document where they can evolve without reopening the
  decision.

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
