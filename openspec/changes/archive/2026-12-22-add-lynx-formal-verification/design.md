# Design

## Context

See `proposal.md` for motivation and the spec deltas for the behavioral
contract. Current constraints that shape the approach:

- `mix.exs` declares `elixir: "~> 1.15"`; CI runs Elixir 1.15 / OTP 26, while
  Lynx requires Elixir 1.18+ and a Lean toolchain (Elan + Lake). The local
  toolchain (mise) already provides Elixir 1.20.5 / OTP 29.
- The suite is already tiered: `test/test_helper.exs` excludes
  `:distributed`, `:multi_host`, and `:faults`, and the `test-coverage`
  capability pins a 600 s default budget.
- Production code is layered `app` / `domain` / `infra` with heavy GenServer
  and file-I/O usage; Lynx can model processes but not sockets, ports,
  external I/O, or wall-clock time.
- Lynx groups laws per module and verifies all laws in a group together as
  one ExUnit test, so group size determines per-test verification time.

## Goals / Non-Goals

**Goals:**

- Laws for every area where the Erlang runtime model applies, with proofs
  checked by Lean's kernel and no `sorry`/extra axioms.
- A laws tier that is deterministic, documented, CI-gated, and excluded from
  the default run so contributors without Lean can still run `mix test`.
- Human-reviewed law statements, agent-written proofs.

**Non-Goals:**

- Proving the whole Raft implementation correct or replacing integration,
  chaos, and fault-injection tests.
- Model-checking real multi-node clusters, sockets, or file-system failures
  in Lean.
- Covering Elixir/Erlang features Lynx cannot translate; those areas keep
  their existing evidence and get a documented boundary.

## Decisions

### 1. Lynx as a test-only dependency with a pinned Lean toolchain

Add `{:lynx, "~> 0.4", only: :test}` and a root `lean-toolchain` whose Lean
version matches the `lynx` package's own toolchain (read it from the fetched
dependency at implementation time instead of hard-coding a version).
Elan installs that toolchain on demand.

*Alternatives considered:* an isolated `Mix.install` script (loses ExUnit
integration and shared test helpers) and vendoring Lean binaries (not
portable). Pinning via `lean-toolchain` matches Lynx's documented setup.

### 2. Raise the Elixir floor to 1.18 and modernize CI

Change `elixir:` to `"~> 1.18"` and run CI on Elixir 1.18 / OTP 27 (the floor
Lynx needs), installing Elan in the laws job. This is **BREAKING** for users
on 1.15-1.17 and is recorded in the changelog.

*Alternatives considered:* keeping 1.15 and isolating laws from CI (rejected
by the user: laws must gate CI).

### 3. Law layout mirrors `lib/` and reuses a shared law case

`test/laws/{domain,infra,app}/...` mirrors the source tree. A support module
`RaftEx.LawCase` wraps `use ExUnit.Case, async: false`, `use Lynx.Case`, and
`@moduletag :laws` (plus a bounded timeout) so each law file stays focused on
laws and proofs. `async: false` follows Lynx's own guidance that law groups
should not verify concurrently (each group spawns Lean work). Law groups are
kept small enough to verify within the timeout; slow groups are split rather
than raising the timeout.

### 4. Law targets by area (feasibility triaged during implementation)

- **domain** - `Server.Commit.advance_commit_index/2` (monotonic commit,
  term gate, no-op at or below current index), `Server.Election` vote/quorum
  arithmetic and log up-to-date rules, `Server.Cluster` majority/agreed
  commit math, `LruCache` (fetch-after-insert, bounded size, evict
  idempotence), `Seq`/`Range` operations, `Machine.Simple` apply composition.
- **infra persistence** - WAL codec encode/decode round-trips,
  `recovered_range/1` invariants (contiguous, ordered, committed prefix
  preserved under truncation/corruption), snapshot serialization
  round-trips, and segment serialization.
- **app** - pure runtime/effect transitions first (term and commit
  monotonicity, state transitions); `server_law`/`unbounded_server_law` for
  the Raft server and clients only where a small model is tractable.
- **integration/chaos** - expressible invariants only (e.g. history
  ordering of the linearizability harness); the rest is a documented
  boundary covered by existing tiers.

Each candidate is triaged: if Lynx cannot translate the code or the model is
not tractable, the reason is recorded in the boundary document instead of
forcing a law.

### 5. Laws are a separate `:laws` tier

`test_helper.exs` adds `:laws` to the excluded tags; `mix.exs` adds
`test.laws: ["test --only laws"]`. `mix test` therefore needs no Lean
toolchain. CI runs `mix test.laws` in a dedicated job with `.elan`/`.lake`
caches keyed by `lean-toolchain` and the lockfile.

### 6. A preflight check makes a missing toolchain loud

The laws alias/test setup checks for `lake` on `PATH` and aborts with an
actionable message naming Elan and `lean-toolchain`; it never silently skips.
Proof failures surface with the law name and goal.

### 7. Human-reviewed laws, agent-written proofs

Law statements (`requires`/`ensures`) are reviewed like tests: a law review
checklist verifies the property is meaningful, assumptions are not vacuous,
and the law is not a tautology. Proofs may be generated by agents because the
kernel rejects invalid ones. Laws remain callable from ordinary tests, so
fuzzing/counterexample runs can cross-check assumptions.

## Risks / Trade-offs

- **Lynx is early (0.4.0) and may not translate some code** → start with pure
  modules, use `cutoff` to exclude unreachable dependencies, record
  unsupported cases as documented boundaries, and file upstream bugs.
- **Lean verification is slow and CI-expensive** → small law groups, a
  separate CI job, Elan/Lake caching, bounded timeouts, and splitting groups
  instead of raising limits.
- **Weak or vacuous laws give false confidence** → human review, explicit
  vacuity scenarios in the spec, and cross-checking laws with fuzzing from
  ordinary tests.
- **Toolchain drift between Lynx and the project** → `lean-toolchain` is
  pinned to Lynx's version and cache keys include it.
- **Raising the Elixir floor breaks users on 1.15-1.17** → BREAKING changelog
  entry, README note, and a CI run at the new floor rather than only the
  newest version.
- **Whole-program translation pulls in large dependencies** → measure per
  group; use `cutoff` and narrow law inputs where possible.

## Migration Plan

1. Raise the Elixir requirement, add Lynx and `lean-toolchain`, update CI's
   Elixir/OTP pair, and install Elan in the laws job.
2. Add the law case support module, `:laws` tag exclusion, and alias; confirm
   `mix test` is unchanged without Lean.
3. Land law groups area by area (domain → persistence → app → integration
   invariants), each with proofs and a boundary note when a target is
   dropped.
4. Record the coverage/quality baseline before and after, and document how to
   run laws in README and the Lynx guide.

Rollback is removing the dependency, `lean-toolchain`, `test/laws/`, the
`:laws` tag/alias, and restoring the previous Elixir constraint and CI image;
no production code path depends on Lynx.

## Open Questions

- Which exact law groups in the app layer are tractable under Lynx's process
  model will be determined by the implementation triage; the spec allows a
  documented boundary when a model is not tractable.
