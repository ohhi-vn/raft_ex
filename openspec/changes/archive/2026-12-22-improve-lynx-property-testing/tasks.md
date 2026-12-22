# Tasks

## 1. Property-fuzz harness

- [x] 1.1 Add `{:stream_data, "~> 1.2", only: :test}` to `mix.exs`, run `mix deps.get`, and verify `MIX_ENV=test mix deps` shows stream_data and the default suite is unaffected
- [x] 1.2 Add `test/support/property_case.ex` defining `RaftEx.PropertyCase` (ExUnit, StreamData, bounded `max_runs`, seed from `PROPERTY_SEED` or the ExUnit seed), and verify `MIX_ENV=test mix compile` succeeds
- [x] 1.3 Add one smoke property that calls a law function, and verify it passes with `PROPERTY_SEED=1 mix test test/laws/domain/range_test.exs test/property/smoke_test.exs` and fails reproducibly with the same seed when the law input is violating
- [x] 1.4 Document seed replay and regression retention in `guides/formal-verification.md`, and verify the documented replay command reproduces a recorded failure

## 2. Fuzz the existing laws by area

- [x] 2.1 Add properties for the `Range`, `Seq`, and `LruCache` law functions with generators that satisfy `requires` by construction, and verify each file with `mix test test/property/domain/...`
- [x] 2.2 Add properties for the `Invariant`, `Conn`, `Machine.Simple`, `LeakyIntegrator`, and `Plug` law functions, and verify each file
- [x] 2.3 Add properties for the `Election`, `Commit`, and WAL recovery-range law functions, and verify each file
- [x] 2.4 Validate the fuzz layer catches defects by temporarily weakening one law's `ensures`, confirming the property fails with a shrunk counterexample and seed, then restoring it and keeping the shrunk case as a deterministic regression test

## 3. New law groups

- [x] 3.1 Add `test/laws/domain/error_test.exs` with `RaftEx.Error.wrap/2` pass-through (`:ok`, `{:ok, _}`), staged-error idempotence, and `error/2` shape laws, and verify with `mix test.laws test/laws/domain/error_test.exs`
- [x] 3.2 Add `test/laws/domain/utils_test.exs` with server-id helper laws (`ra_server_id_to_local_name/1`), `cons/2`, and identity coercions (`to_binary/1` on binaries, `to_list/1` on lists), and verify the file
- [x] 3.3 Add `test/laws/domain/pipeline_test.exs` (empty pipeline returns the conn, empty init is empty), extend `invariant_test.exs` with `check_recovery/1` (valid set passes; WAL may lead the in-memory log), add extra `Range`/`Seq` algebra, and add `LeakyIntegrator.reset/1` reads zero, verifying each file
- [x] 3.4 Update the guide's law inventory so every file under `test/laws/` is listed with its command, and verify the list matches `find test/laws -name '*_test.exs'`

## 4. Boundary conversions

- [x] 4.1 Attempt proofs for `LruCache.insert/3` and `evict/2`; if not tractable, record a sharper measured reason, and verify the guide row names the blocker and covering test
- [x] 4.2 Attempt a proof for `Range.subtract/2` using depth refinement over the `Enum.reject/2` closure; verify with `mix test.laws test/laws/domain/range_test.exs` or record the boundary
- [x] 4.3 Attempt a `Lynx.concurrent_of_invariant` proof for the no-op path of `Commit.advance_commit_index/2`; verify with `mix test.laws test/laws/domain/server/commit_test.exs` or record the boundary
- [x] 4.4 Attempt WAL/segment/snapshot serialization round-trip laws using bitvector lemmas; verify each file or record the boundary
- [x] 4.5 Attempt linearizability history laws with depth refinement; verify or record the boundary, and confirm the guide names the covering chaos tests
- [x] 4.6 Reassess `ServerRuntime` transitions and record whether any pure effect is now tractable; verify the guide's app section reflects the outcome

## 5. Tooling, CI, and docs

- [x] 5.1 Add `test.laws.domain` and `test.laws.infra` aliases with `preferred_envs` (no `test.laws.app`: no app-level law is tractable yet, recorded as a boundary), and verify each alias runs only its area's files
- [x] 5.2 Cache Mix `_build`/`deps` in the laws CI job keyed by `mix.lock` on top of `.elan`/`.lake`, set `LYNX_JOBS=4` and `LEAN_NUM_THREADS=4`, and verify the workflow parses and the local equivalent passes
- [x] 5.3 Record cold and warm laws timings, property-suite timing, default-suite timing, and coverage in `docs/quality-baseline.md`, and verify the default suite is within 600 seconds and lib coverage is at least 97%
- [x] 5.4 Update `README.md`, `CHANGELOG.md`, and the Lynx guide with the property workflow, aliases, inventory, and boundaries, and verify every documented command matches an implemented alias
- [x] 5.5 Run the full gates (`mix precommit`, `mix test.laws`, the property suite, `mix quality.ci` with recorded exclusions) and record the results, noting format/Credo/Dialyzer items already red at baseline

## Workflow follow-up

- Archive the change after the project's review requirements are satisfied.
- Verify the archived spec and the guide inventory still match the implemented aliases.
