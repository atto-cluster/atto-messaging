# Testing

This repo is qualified by a Rust contract model plus an Atto fixture, per
the mandatory language policy in README.md: Rust and Atto are the only
implementation and testing languages, negative cases are required, skipped
cases never count as passing, and runs record exact revisions and outcomes.

## How to run

```bash
cargo test --all-targets
```

The CI contract workflow (`.github/workflows/contract.yml`) runs the same
command on every push and pull request.

## Rust contract model — `tests/model.rs`

A std-only model of the messaging contract: request/reply correlation,
bounded credits, explicit cancellation and per-domain ordering. Each rule
carries a positive and a negative case:

- `replies_correlate_to_their_request` — an unmatched reply is an error.
- `pipeline_credits_are_bounded` — no credit, no send.
- `cancellation_is_acknowledged` — a cancelled request stops at a
  checkpoint and the cancellation is acked.
- `ordering_is_per_domain` — FIFO holds inside a domain, not across.

Seeded tests use a deterministic LCG so a failure is replayable from the
same seed.

## Atto fixture — `atto/messaging.atto`

The same rules expressed in Atto. Marked NOT_EXECUTED: the Atto backend
for this repo is not yet verified, so the fixture is a written contract,
not a passing test, until a backend runs it. Outcomes will be recorded
here with the exact revision.

## Qualification areas

README.md names: ordering, cancellation and bounded credits, plus the
transport/mailbox/durability/processing acknowledgment distinction.
Covered today by the correlation, credit and cancellation cases; the
acknowledgment-tier matrix is tracked as an issue in this repo.