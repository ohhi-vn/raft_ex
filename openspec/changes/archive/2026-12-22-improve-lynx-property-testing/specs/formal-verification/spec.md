# Spec Delta

## ADDED Requirements

### Requirement: Laws are cross-checked by seeded property fuzzing

Selected laws SHALL be exercised from ordinary ExUnit property tests that generate inputs satisfying `requires`, call the law function, and fail on an `ensures` violation. Runs SHALL be seeded, bounded, and replayable from the reported seed, and failures SHALL shrink to a minimal input retained as a regression case.

#### Scenario: Replay by seed

- **WHEN** a property run finds a violating input
- **THEN** it reports the seed and the shrunk input, and re-running with that seed reproduces the same failure

#### Scenario: Bounded in the default suite

- **WHEN** property tests run in the default suite
- **THEN** each property runs at most its configured case count and the suite stays within its time budget

#### Scenario: Regression retained

- **WHEN** a violation is fixed
- **THEN** the shrunk input runs as a deterministic regression test without relying on a new random draw

### Requirement: Laws tier is area-scoped and cached

The laws tier SHALL provide documented per-area aliases, reuse the Lynx verification cache for unchanged law groups, and document the parallelism controls plus recorded cold and warm timings.

#### Scenario: Area-scoped run

- **WHEN** a per-area alias is invoked
- **THEN** only that area's law files run and their results are reported separately from other areas

#### Scenario: Warm run reuses the cache

- **WHEN** no law or dependency changed and the tier runs again
- **THEN** unchanged groups report cached results and the warm wall time is below the recorded cold time

#### Scenario: Resource controls documented

- **WHEN** a developer tunes the laws tier
- **THEN** `LYNX_JOBS`, `LEAN_NUM_THREADS`, and `LYNX_CACHE` are documented with their effects

### Requirement: Boundary inventory stays current

Every recorded verification boundary SHALL either be a passing law or keep a measured reason naming the blocking Lean feature and the test tier covering it, and the law inventory SHALL list every law group with the command that runs it.

#### Scenario: Boundary converted or justified

- **WHEN** the boundary inventory is reviewed
- **THEN** each entry is either a passing law or has a current measured reason and a named covering tier

#### Scenario: Inventory matches the suite

- **WHEN** a law group is added or removed
- **THEN** the guide's inventory and the runnable aliases match the files under `test/laws/`
