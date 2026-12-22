# Proposal

## Why

The current suite demonstrates behavior with examples, fault injection, and
coverage ratchets, but it cannot prove that core Raft invariants hold for
*all* inputs. Lynx (0.4.0) lets us state laws in Elixir and have Lean's kernel
check machine-written proofs, so properties such as log matching, commit
monotonicity, and WAL/snapshot round-trips become kernel-checked facts rather
than sampled evidence. Formal verification complements the existing tiers
instead of replacing them.

## What Changes

- Add `lynx` as a test-only dependency and pin a `lean-toolchain` file so
  Elan/Lake builds Lean with the version Lynx expects.
- **BREAKING** Raise the declared Elixir requirement from `~> 1.15` to
  `~> 1.18` (Lynx's minimum) and move CI from Elixir 1.15/OTP 26 to the
  supported modern pair, installing Elan + Lean in CI.
- Introduce law groups (`use Lynx.Case`) under `test/laws/` for all test
  areas, prioritized by value:
  - domain: server state transitions (commit advancement, election/vote
    rules, cluster/quorum arithmetic), log matching, state-machine apply and
    LRU/Seq/Range helpers;
  - infra persistence: WAL record encode/decode round-trips, recovery of a
    committed prefix from truncated/corrupt tails, snapshot serialization;
  - app: `server_law`/`unbounded_server_law` models for the Raft server and
    clients where the runtime can be modeled;
  - integration invariants that are expressible as pure properties.
- Add a dedicated `:laws` ExUnit tag and `mix test.laws` alias, keep the
  default `mix test` within its budget, and run laws in CI (with a cache for
  Lean artifacts).
- Document which areas Lynx cannot model (sockets, ports, external I/O,
  wall-clock timers) and what evidence remains the responsibility of the
  existing integration/chaos tiers.
- Record human-reviewed law statements as the specification of correctness;
  proofs may be produced by agents but laws are reviewed like tests.

## Capabilities

### New Capabilities

- `formal-verification`: how laws are written, grouped, reviewed, proven,
  and run; what Lynx covers; toolchain and CI requirements; boundary between
  kernel-checked proofs and example/fault-based tests.

### Modified Capabilities

- `test-coverage`: the verification contract gains a laws tier, its
  execution budget, gating policy, and stability expectations alongside the
  existing default/distributed/chaos tiers.

## Impact

- `mix.exs` (dependency, Elixir requirement, aliases), `mix.lock`,
  `lean-toolchain`, `.github/workflows/ci.yml`.
- New `test/laws/**` suites and law-support helpers; `test/test_helper.exs`
  tag configuration.
- Existing domain, persistence, and app modules become law subjects;
  production code changes only where a law exposes a defect.
- Docs: README testing section, `docs/quality-baseline.md`, and a Lynx guide.
- Developer machines and CI need Elan/Lean installed; the default suite stays
  runnable without it when laws are excluded.
