# Tasks

## 1. Toolchain and dependency setup

- [x] 1.1 Raise the declared Elixir requirement in `mix.exs` to `~> 1.18`, add a BREAKING note to `CHANGELOG.md` and the README install section, and verify `mix compile --warnings-as-errors` on Elixir 1.18+
- [x] 1.2 Add `{:lynx, "~> 0.4", only: :test}` to `mix.exs`, run `mix deps.get`, and verify `mix deps` shows lynx and `mix.lock` is updated
- [x] 1.3 Add a root `lean-toolchain` matching the fetched Lynx dependency's own toolchain, and verify it is byte-identical to `deps/lynx/lean-toolchain` and that `lake --version` works
- [x] 1.4 Move the main CI job to Elixir 1.18 / OTP 27; verify the workflow parses, `mix compile --warnings-as-errors` passes locally (1.20.5/OTP 29), and the pre-existing `mix format --check-formatted` / `mix credo --strict` failures are recorded as baseline items, not regressions

## 2. Laws tier harness

- [x] 2.1 Add `test/support/law_case.ex` defining `RaftEx.LawCase` (`ExUnit.Case`, async, `Lynx.Case`, `:laws` module tag, bounded timeout), and verify `MIX_ENV=test mix compile` succeeds
- [x] 2.2 Exclude `:laws` in `test/test_helper.exs` and add the `test.laws` alias to `mix.exs`, then verify `mix test` skips laws and `mix test.laws` includes them
- [x] 2.3 Add a preflight that fails with an actionable message when `lake` is missing, and verify it by running `mix test.laws` with `lake` removed from `PATH`
- [x] 2.4 Add one smoke law group under `test/laws/` with a trivial proven property, and verify `mix test.laws` passes end-to-end with Lean
- [x] 2.5 Write a Lynx guide covering installation, the law/ proof workflow, the review checklist for `requires`/`ensures`, and the laws tier commands, and verify every documented command runs as written

## 3. Domain laws

- [x] 3.1 Prove laws for `Server.Commit.transform_for_partial_read/3`, record the `advance_commit_index/2` boundary (concurrent ETS embedding) in the guide, and verify with `mix test.laws test/laws/domain/server/commit_test.exs`
- [x] 3.2 Prove quorum-arithmetic laws for `Server.Election` (`votes_needed/1` is a strict majority; two- and three-argument win checks agree without rejections), record the private log up-to-date rule as a boundary, and verify with `mix test.laws test/laws/domain/server/election_test.exs`
- [x] 3.3 Prove laws for the `LruCache` pure surface (`new/2` size and max size) and `Seq.append/2` last-element behavior, record the `LruCache` callback and `Machine.Simple.apply/3` higher-order paths as boundaries, and verify each laws file
- [x] 3.4 Record domain boundaries for code Lynx cannot model (for example metric side effects) in the guide, naming the module and the test tier that covers it, and verify the guide lists every skipped domain target

## 4. Persistence laws

- [x] 4.1 Prove the `LogWal.Codec.recovered_range/1` empty-range law, record WAL record round-trip/recovery as a boundary, and verify with `mix test.laws test/laws/infra/persistence/log_wal_codec_test.exs`
- [x] 4.2 Assess truncated/corrupted WAL tail laws, record the boundary (file descriptors and external term decoding) pointing at the WAL corruption/recovery tests, and verify each named test exists
- [x] 4.3 Assess snapshot and segment serialization round-trip laws, record the boundary (bitvector reasoning) pointing at the existing serialization tests, and verify each named test exists
- [x] 4.4 Record persistence boundaries (WAL recovery, serialization, file-system errors) in the guide with the covering fault-injection tests, and verify each named boundary maps to an existing test

## 5. App and integration laws

- [x] 5.1 Triage `App.ServerRuntime` transitions with a law attempt, record the measured boundary (full-runtime translation plus higher-order embedding), and verify the boundary names the app tests covering them
- [x] 5.2 Attempt a `server_law`/`unbounded_server_law` model for the Raft server plus clients; if tractable, prove an invariant and verify it, otherwise record the measured reason as a boundary in the guide
- [x] 5.3 Attempt linearizability history laws, record the measured boundary (Enum callbacks produce depth-indexed goals), and verify the guide names the existing harness tests
- [x] 5.4 Record app/integration boundaries (sockets, timers, multi-node clusters) in the guide, verifying each boundary names the existing integration or chaos tier that covers it

## 6. CI gating and final integration

- [x] 6.1 Add a dedicated CI laws job that installs Elan, caches `.elan`/`.lake` keyed by `lean-toolchain` and `mix.lock`, and runs `mix test.laws`; verify the workflow parses, the local equivalent passes, and a deliberately reverted proof fails (CI itself runs on push)
- [x] 6.2 Regenerate the coverage baseline and default-suite timing, and verify `mix test` still finishes within 600 seconds and `mix coveralls` reports at least 97% relevant-line coverage
- [x] 6.3 Run the full gates (`mix precommit`, `mix test.laws`, `mix quality.ci` with the recorded exclusions) and record the results in `docs/quality-baseline.md`
- [x] 6.4 Update `docs/quality-baseline.md`, the README testing section, and the Lynx guide with the final law inventory and tier commands, and verify the documented commands match the implemented aliases

## Workflow follow-up

- Archive the change after the project's review requirements are satisfied.
- Verify the archived specs and the law inventory still match the implemented commands.
