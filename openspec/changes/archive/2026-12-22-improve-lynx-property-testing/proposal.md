# Proposal

## Why

The Lynx laws tier is established (12 passing groups) but leaves documented
boundaries unconverted, covers only a slice of the pure domain surface, has
no runtime cross-check of its law statements, and gives slow, coarse
feedback. Broadening the laws, fuzzing them from ordinary tests, and
speeding up the tier turns formal verification from a narrow proof set into
a practical part of everyday testing.

## What Changes

- **Convert boundaries into proofs where feasible**: reassess the recorded
  boundaries (`LruCache.insert/evict`, `Range.subtract`, `Commit.advance_commit_index`,
  WAL/segment serialization, `ServerRuntime` transitions, linearizability
  history) and either prove them or record a sharper measured reason.
- **Broaden law coverage** to new modules: `RaftEx.Error` (`wrap/2`
  pass-through and idempotence, `error/2` shape), `RaftEx.Domain.Utils`
  (server-id helpers, `cons/2`, identity coercions),
  `RaftEx.Domain.Pipeline` (empty pipeline), `RaftEx.Domain.Invariant.check_recovery/1`,
  additional `Range`/`Seq` algebra, and `LeakyIntegrator` reset.
- **Fuzz laws from ordinary tests**: add `stream_data` as a test dependency
  and a `test/property/` suite that generates inputs for selected laws,
  calls the law functions defined by `Lynx.Case` (which validate
  `requires`/`ensures` at runtime), shrinks failures, and keeps regression
  examples. Property tests are seeded, bounded, and run in the default
  suite without Lean.
- **Tooling and CI speed**: area-scoped aliases (`test.laws.domain`,
  `test.laws.infra`, `test.laws.app` once laws exist), a debug alias that
  enables `LYNX_DEBUG=lean`, CI caching for Mix `_build`/`deps` in addition to
  `.elan`/`.lake`, tuned `LYNX_JOBS`/`LEAN_NUM_THREADS`, and documented
  cold/warm timings.
- Update `guides/formal-verification.md`, `docs/quality-baseline.md`, and the
  README testing section with the new inventory, aliases, and results.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `formal-verification`: laws gain a seeded property-fuzzing cross-check,
  and the laws tier gains area-scoped, cached, tuned execution guarantees.
- `test-coverage`: property fuzzing is added as a seeded, bounded tier of
  tests with reproducible failures and regression retention.

## Impact

- `mix.exs` (test deps, aliases), `mix.lock`, `.github/workflows/ci.yml`,
  `.formatter.exs` if new DSL declarations are needed.
- New and extended suites under `test/laws/`, new `test/property/` and
  support helpers in `test/support/`.
- `guides/formal-verification.md`, `docs/quality-baseline.md`, `README.md`,
  `CHANGELOG.md`.
- No production code change unless a law or fuzz run exposes a defect; such a
  defect is fixed test-first with the law kept as regression evidence.
