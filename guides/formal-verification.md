# Formal verification with Lynx

RaftEx uses [Lynx](https://hex.pm/packages/lynx) to state properties as Elixir
laws and prove them with Lean. A proof is accepted only if Lean's kernel
checks it, so a passing law is evidence for every input satisfying its
assumptions - not just the examples the ordinary suite happens to run.

Laws complement the example, integration, and chaos tiers. They do not
replace them: Lynx cannot model sockets, ports, external I/O, or wall-clock
time, and a law is only as good as its statement.

## Installation

Laws require Elixir 1.18 or later and a Lean toolchain:

1. Install [Elan](https://github.com/leanprover/elan), Lean's toolchain
   manager.
2. From the project root, run `lake --version`.

The repository pins Lean in `lean-toolchain`, and that version must match the
one shipped with the locked `lynx` dependency. Elan installs the pinned
toolchain on first use.

`lynx` is a `:test`-only dependency, so `mix deps.get` fetches it without
affecting production builds.

## Running laws

```sh
mix test.laws                  # all law groups (alias for: mix test --only laws)
mix test.laws test/laws/smoke_test.exs
mix test                       # default suite: laws excluded, no Lean needed
```

Law groups are tagged `:laws` and excluded in `test/test_helper.exs`, so the
default suite never needs Lean. Law groups run serially (`async: false`)
because each group may spawn a Lean process; use `LYNX_JOBS` and
`LEAN_NUM_THREADS` to tune parallelism instead.

Useful environment variables:

- `LYNX_DEBUG=lean` - per-module and per-law verification times.
- `LYNX_CACHE=0` - disable the verification cache.
- `LYNX_EXPORT=<dir>` - export elaborated proofs for independent kernel
  checks.

If `lake` is not on `PATH`, the laws tier fails with an actionable message
instead of skipping.

## Law inventory

Every law file is runnable on its own with `mix test.laws <file>`:

| Law file | Command |
|----------|---------|
| `test/laws/smoke_test.exs` | `mix test.laws test/laws/smoke_test.exs` |
| `test/laws/domain/range_test.exs` | `mix test.laws test/laws/domain/range_test.exs` |
| `test/laws/domain/seq_test.exs` | `mix test.laws test/laws/domain/seq_test.exs` |
| `test/laws/domain/lru_cache_test.exs` | `mix test.laws test/laws/domain/lru_cache_test.exs` |
| `test/laws/domain/invariant_test.exs` | `mix test.laws test/laws/domain/invariant_test.exs` |
| `test/laws/domain/conn_test.exs` | `mix test.laws test/laws/domain/conn_test.exs` |
| `test/laws/domain/machine_simple_test.exs` | `mix test.laws test/laws/domain/machine_simple_test.exs` |
| `test/laws/domain/leaky_integrator_test.exs` | `mix test.laws test/laws/domain/leaky_integrator_test.exs` |
| `test/laws/domain/plug_test.exs` | `mix test.laws test/laws/domain/plug_test.exs` |
| `test/laws/domain/error_test.exs` | `mix test.laws test/laws/domain/error_test.exs` |
| `test/laws/domain/utils_test.exs` | `mix test.laws test/laws/domain/utils_test.exs` |
| `test/laws/domain/server/election_test.exs` | `mix test.laws test/laws/domain/server/election_test.exs` |
| `test/laws/domain/server/commit_test.exs` | `mix test.laws test/laws/domain/server/commit_test.exs` |
| `test/laws/infra/persistence/log_wal_codec_test.exs` | `mix test.laws test/laws/infra/persistence/log_wal_codec_test.exs` |

## Writing a law

Put law files under `test/laws/`, mirroring `lib/`:

```elixir
defmodule RaftEx.Laws.SmokeTest do
  use RaftEx.LawCase

  def identity(value), do: value

  laws "identity" do
    law identity_returns_input(value),
      ensures: identity(value) == value,
      proof: ~LEAN"""
      simp [«identity_returns_input:ensures/1», «identity/1»]
      """
  end
end
```

`RaftEx.LawCase` provides `ExUnit.Case`, `Lynx.Case`, the `:laws` tag, a
10-minute timeout, and the Lean preflight check.

- `requires:` states the assumptions (defaults to `true`).
- `ensures:` states the property that must hold whenever `requires` does.
- `proof:` is the Lean tactic proof. Proofs may be written by agents, because
  an invalid proof cannot pass the kernel; law statements must not be.

Each `laws` group registers one ExUnit test, and Lynx verifies all laws in
the group together.

## Review checklist for laws

Review `requires` and `ensures` as carefully as production code:

- [ ] Is the property meaningful, or is it a tautology that holds for any
      implementation?
- [ ] Are the assumptions non-vacuous? A `requires` that excludes every
      interesting input proves nothing.
- [ ] Does the law pin the actual contract (round-trip, equivalence,
      idempotence, monotonicity, invariant), not an incidental detail?
- [ ] Would a plausible buggy implementation fail this law?
- [ ] Are boundary inputs (empty, zero, single element, error cases)
      reachable under `requires`?
- [ ] Is the law kept as regression evidence if it ever exposes a defect,
      without weakening its statement?

Changing `requires` or `ensures` after a proof fails is a specification
change, not a fix, and needs review as such.

## Fuzzing laws from ordinary tests

Laws are also ordinary Elixir functions: `Lynx.Case` defines `name(args)`,
which validates `requires` and then `ensures` on concrete values and raises on
a violation. Each law file also defines a property module with
`RaftEx.PropertyCase` (StreamData), so the default suite fuzzes selected laws
without Lean while `mix test.laws` still runs only the proofs.

Property runs are bounded (100 cases by default, `use RaftEx.PropertyCase,
max_runs: N` to override) and seeded from the ExUnit run seed. Replay a run:

```sh
PROPERTY_SEED=<seed> mix test test/laws/domain/range_test.exs
mix test --seed <seed>          # replay an entire ExUnit run
```

On failure StreamData prints the generated values, the shrunk
counterexample, and the seed. Copy the shrunk case into a deterministic
regression test (see `test/property/regression_test.exs`) before fixing the
defect; do not rely on a fresh random draw to rediscover it.

## Boundaries

Formal verification applies only where Lynx can translate the code and the
state space can be modeled. Each area records its boundaries here with the
tier that covers them instead.

### Domain

Kernel-checked laws live in `test/laws/domain/`:

- `RaftEx.Domain.Range` - construction contains both bounds, invalid bounds
  are `nil`, `overlap/2` commutes, `add(nil, range)` is the identity, and
  adding a range to itself is idempotent (`range_test.exs`).
- `RaftEx.Domain.Seq` - appending an index makes it the last element
  (`seq_test.exs`).
- `RaftEx.Domain.LruCache` - `new/2` has size zero and preserves `max_size`,
  fetching a value at the head returns it, inserting then fetching returns
  the value, and evicting after insert returns the entry (`lru_cache_test.exs`).
- `RaftEx.Domain.LeakyIntegrator` - a fresh integrator reads zero
  (`leaky_integrator_test.exs`).
- `RaftEx.Domain.Plug` - `init/1` is the identity (`plug_test.exs`).
- `RaftEx.Domain.Error` - `wrap/2` passes successes through, keeps staged
  errors idempotent, and stages unstaged errors (`error_test.exs`).
- `RaftEx.Domain.Utils` - server-id local-name helpers (`utils_test.exs`).
- `RaftEx.Domain.Server.Election` - `votes_needed/1` is a strict majority, and
  with no rejected votes the two- and three-argument checks agree
  (`server/election_test.exs`).
- `RaftEx.Domain.Server.Commit.transform_for_partial_read/3` - plain
  commands pass through and `$usr` commands are unwrapped
  (`server/commit_test.exs`).
- `RaftEx.Domain.Invariant.check/1` - a fully valid index set returns `:ok`,
  and each of the five violations is rejected with its documented reason even
  when every earlier ordering holds (`invariant_test.exs`).
- `RaftEx.Domain.Conn` - assigns round-trip and overwrite, `halt/1` sets
  `halted`, `put_status/2` sets `status` (`conn_test.exs`).
- `Machine.Simple` `apply/3` - applying a command runs the user
  function and returns the new state, proven at the higher-order embedding
  (`machine_simple_test.exs`).

Recorded boundaries:

| Target | Why not proven | Covered instead by |
|--------|----------------|--------------------|
| `Pipeline.run/2`, `init_plugs/1` (empty cases) | Enum reduces through the `Enumerable` protocol dispatcher, producing a depth-indexed goal | `test/domain/pipeline_test.exs` |
| `Server.Commit.advance_commit_index/2` | ETS metric updates make it concurrent; symbolic inputs need a full runtime invariant proof | `test/domain/server/characterization_refactor_test.exs`, `test/domain/server/replication_batching_test.exs` |
| `Server.Election.start_election/2` and vote handling | Full server state plus outbound RPC effects; only quorum arithmetic is pure enough to prove | `test/domain/server/election_test.exs`, `test/app/server_runtime_election_effects_test.exs` |

### Persistence

Kernel-checked laws live in `test/laws/infra/persistence/`:

- `LogWal.Codec` `recovered_range/1` - an empty recovery yields `{0, 0, []}`
  (`log_wal_codec_test.exs`).

Recorded boundaries:

| Target | Why not proven | Covered instead by |
|--------|----------------|--------------------|
| WAL record recovery, checksums, corruption | Reads file descriptors (`:file.read`) and decodes external terms; bit-syntax proofs are not automated | `test/infra/persistence/wal_corruption_test.exs`, `corruption_matrix_test.exs`, `logwal_failure_matrix_test.exs`, `log_wal_recovery_test.exs` |
| Segment and snapshot serialization round-trips | Building a header chains `Lynx.Term.Bitstring.integerSegment` binds and `append`; parsing needs `matchInteger`/`extract` lemmas that are not automated | `test/infra/persistence/log_segment_storage_test.exs`, `log_snapshot_test.exs` |
| Durable write failures (`/dev/full`, read-only rewrites) | External I/O and file-system errors are outside Lynx's model | `test/infra/persistence/log_wal_error_test.exs`, `logwal_failure_matrix_test.exs` |

### App and integration

No kernel-checked laws yet. The measured boundaries:

| Target | Why not proven | Covered instead by |
|--------|----------------|--------------------|
| `ServerRuntime.Effects.handle_effect/5` and other runtime transitions | The module pulls in the full runtime (garbage collection, `String.Chars`, `:unicode`, domain persistence); count-reducing it needs a long chain of cutoffs, and state includes file I/O and timers Lynx cannot model | `test/app/` (runtime callbacks, election effects, recovery) |
| `server_law`/`unbounded_server_law` for the Raft server plus clients | Server transitions touch WAL file I/O, sockets, and wall-clock timers; a faithful model would need large cutoffs and a hand-built abstraction | `test/integration/`, `test/multi_node_test.exs` |
| `Linearizability.verify/1` | `Enum.filter/sort_by/reduce_while` with closures produce depth-indexed goals, and the sorting chain has no reduction lemmas | `test/support/linearizability_test.exs`, `test/chaos/` |

Sockets, ports, external I/O, wall-clock timers, and multi-node clusters are
outside Lynx's model by design; the integration and chaos tiers remain their
evidence.
