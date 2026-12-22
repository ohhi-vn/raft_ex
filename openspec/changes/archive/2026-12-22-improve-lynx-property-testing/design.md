# Design

## Context

See `proposal.md` for motivation and the spec deltas for the contract.
Current state that shapes the approach:

- 12 law groups pass under `mix test.laws` (Lynx 0.4.0, Lean v4.36.0,
  Elixir 1.18+), and `guides/formal-verification.md` records the boundaries.
- `Lynx.Case.law/2` defines a **public function** next to each proof; calling
  it with concrete values validates `requires`, then `ensures`, and raises on
  violation. This is the hook for fuzzing without Lean.
- There is no property-testing dependency today; `FaultInjection.rng/1`
  provides seeded randomness but no shrinking.
- `test/test_helper.exs` excludes `:laws` (and the heavy fault tiers), so the
  default suite is Lean-free and must stay within 600 s.
- CI caches only `.elan` and `deps/lynx/Lean/.lake` for laws; the Mix build is
  not cached and no parallelism knobs are set.

## Goals / Non-Goals

**Goals:**

- A seeded, shrinking property-fuzz layer over selected laws that runs in the
  default suite and keeps failing cases as deterministic regressions.
- More kernel-checked laws across new modules, plus boundary conversions where
  the measured blocker is removable.
- Area-scoped, cached, tunable laws execution with recorded cold/warm times.
- The boundary inventory and aliases stay consistent with `test/laws/`.

**Non-Goals:**

- Proving the full `ServerRuntime`/Raft server concurrency model or replacing
  integration/chaos tests.
- Forcing a proof where Lynx cannot model the code; a measured boundary with a
  covering tier is an acceptable outcome.
- Production-code changes, except test-first fixes for defects a law exposes.

## Decisions

### 1. StreamData for property generation and shrinking

Add `{:stream_data, "~> 1.2", only: :test}`. StreamData gives composable
generators and automatic shrinking, which is what turns a random failure into
a minimal regression case; the alternative (hand-rolled `FaultInjection.rng`
generators) has no shrinking and would leave large counterexamples.

### 2. `RaftEx.PropertyCase` owns seed and bounds

Add `test/support/property_case.ex`:

- `use ExUnit.Case, async: true` and `use StreamData`.
- `@property_max_runs 100` (overridable per module).
- Each property passes `initial_seed:` derived from `PROPERTY_SEED` when set,
  otherwise from the ExUnit run seed plus the property's module/name, so a run
  is reproducible and a single property can be replayed with
  `PROPERTY_SEED=<seed> mix test <file>`.
- StreamData's failure output (seed + shrunk input) is kept in the test log;
  the shrunk input is copied into a `regression` property or a plain ExUnit
  assertion so it runs deterministically forever after.

### 3. Fuzz targets are law functions, not reimplementations

Property tests call the generated law functions, so they exercise exactly the
`requires`/`ensures` pair that was reviewed and proven:

| Law module | Fuzzed laws |
|------------|-------------|
| `RangeTest` | `new_contains_bounds`, `invalid_bounds_are_nil`, `overlap_commutes`, `add_same_is_idempotent`, `add_nil_left` |
| `SeqTest` | `append_to_empty_sets_last`, `append_above_last_sets_last` |
| `LruCacheTest` | `new_has_size_zero`, `new_has_max_size`, `fetch_head_returns_value` |
| `InvariantTest` | `valid_indices_pass` and the five rejection laws |
| `ConnTest` | assign/get, overwrite, halt, status |
| `MachineSimpleTest` | `apply_runs_function` |
| `LeakyIntegratorTest`, `PlugTest` | zero read, `init/1` identity |
| `ElectionTest` | `votes_needed_is_strict_majority`, no-rejection agreement |
| `CommitTest`, `LogWalCodecTest` | partial-read transform, empty recovery range |

Generators are built to satisfy `requires` by construction (for example
`{a, b <- integer(), delta <- non_neg_integer()}` for ordered ranges) rather than
filtering, so bounded generation never spins.

### 4. Boundary conversion triage, in value order

Each attempt ends as a passing law or a sharper boundary note:

1. **`LruCache.insert/3` and `evict/2`** - depth refinement
   (`refine ⟨bound, fun depth le => ?_⟩`) plus lemmas for the translated
   `List.keytake/3`/`Erlang.lists` helpers.
2. **`Range.subtract/2`** - depth refinement for the `Enum.reject/2` closure,
   reusing the anonymous-function reduction that worked for `Machine.Simple`.
3. **`Commit.advance_commit_index/2`** - `Lynx.concurrent_of_invariant` with an
   invariant that the commit index is unchanged on the no-op path, cutting off
   ETS metrics.
4. **WAL/segment/snapshot serialization** - bitvector lemmas
   (`Lynx.Term.Bitstring.integerSegment_bits`, `ofBits`/`toBits`) for header and
   entry round-trips.
5. **Linearizability history** - depth refinement over the Enum callbacks.
6. **`ServerRuntime` transitions** - remaining boundary unless a pure effect
   needs only a short cutoff chain.

### 5. New law modules

Add groups for `RaftEx.Error` (`wrap/2` identity and staged idempotence,
`error/2` shape), `RaftEx.Domain.Utils` (server-id helpers, `cons/2`, identity
coercions), `RaftEx.Domain.Pipeline` (empty pipeline), `Invariant.check_recovery/1`
(WAL may lead the in-memory log during recovery), extra `Range`/`Seq` algebra,
and `LeakyIntegrator.reset/1`.

### 6. Area-scoped aliases and tuned CI

`mix.exs` gains `test.laws.domain`, `test.laws.infra`, and `test.laws.app`
aliases (each `test --only laws <dir>`; app may be empty until laws exist) and
documents `LYNX_DEBUG=lean mix test.laws` instead of a shell-dependent debug
alias. The laws CI job caches `_build` and `deps` keyed by `mix.lock` on top of
`.elan`/`.lake`, and sets `LYNX_JOBS=4` / `LEAN_NUM_THREADS=4` for the 4-core
runner. Cold and warm times are recorded in `docs/quality-baseline.md`.

### 7. Docs are part of the deliverable

`guides/formal-verification.md` gains the fuzz workflow, the new inventory
rows, the area aliases, and updated boundaries; `README.md` lists the laws and
property commands; `CHANGELOG.md` records the StreamData test dependency and
the new suite.

## Risks / Trade-offs

- **Lynx 0.4 cannot translate a target** → keep the measured boundary and its
  covering test tier rather than weakening the law.
- **Lean proof effort explodes** → time-box each conversion, prefer laws with
  small inputs, and stop at a documented reason.
- **Generators drift from `requires`** → construct inputs from the same
  constraints, assert the law's `requires` is satisfiable, and shrink via
  StreamData.
- **Property tests slow the default suite** → cap runs per property, keep the
  generators cheap, and record the suite time.
- **A new test-only dependency** → StreamData is test-only and does not affect
  the published package.
- **CI cache misses hide regressions** → record cold and warm timings and keep
  the laws job gating regardless of cache hits.

## Migration Plan

1. Add StreamData, `RaftEx.PropertyCase`, and the first fuzz properties; verify
   the default suite stays Lean-free and within budget.
2. Add the new law groups and fuzz them.
3. Convert boundaries in the order above, updating the guide after each.
4. Add area aliases, tune and cache CI, record timings, and run the full gates.

Rollback is removing the property suite, the StreamData dependency, the area
aliases, and any converted laws while restoring the guide's boundary rows; no
production code depends on any of it.

## Open Questions

None that change the specs or approach. Which boundary conversions succeed is
determined by the triage above, and the spec permits a measured boundary when
a proof is not tractable.
