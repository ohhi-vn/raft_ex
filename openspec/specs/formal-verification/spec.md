# formal-verification Specification

## Purpose

Kernel-checked formal verification for RaftEx: correctness properties stated as Elixir laws, proven in Lean, human-reviewed, and executed as a dedicated deterministic test tier.

## Requirements

### Requirement: Reviewed laws define correctness properties

Every law SHALL state its assumptions (`requires`) and expected outcome (`ensures`) as plain Elixir predicates, be named and grouped by the behavior it verifies, and be reviewed by a human before its proof is accepted.

#### Scenario: Law reviewed before its proof merges

- **WHEN** a law group adds a law
- **THEN** the change records the reviewed `requires`/`ensures` pair and the rationale for the property

#### Scenario: Vacuous assumptions rejected

- **WHEN** `requires` is so strong that the property can only hold vacuously, excluding every non-trivial input
- **THEN** review rejects the law and it is restated to cover meaningful inputs

### Requirement: Only kernel-checked proofs count as verified

A law SHALL be considered verified only when Lean's kernel accepts its proof without `sorry` or axioms beyond Lean's standard `propext`, `Classical.choice`, and `Quot.sound`; a rejected or incomplete proof SHALL fail the law group.

#### Scenario: Incomplete proof fails

- **WHEN** a proof contains `sorry`, an extra axiom, or is missing
- **THEN** the law group fails and names the unproven law

#### Scenario: Kernel rejection is a failure

- **WHEN** Lean rejects a proof
- **THEN** the law is reported failed with its goal, never skipped, pending, or treated as passed

### Requirement: Laws cover every test area with documented boundaries

Law groups SHALL exist in each test area where properties are expressible - domain consensus logic, persistence formats and recovery, and app/server behavior - and areas that cannot be modeled SHALL be documented with the reason and the test tier that covers them instead.

#### Scenario: Area has laws or a documented boundary

- **WHEN** a test area is assessed for formal verification
- **THEN** it has at least one law group or a recorded boundary naming why formal verification does not apply and which example, integration, or chaos tier covers it

#### Scenario: Unmodelable runtime behavior is explicit

- **WHEN** behavior involves sockets, ports, external I/O, or wall-clock timers that Lynx cannot model
- **THEN** the boundary document names it and the corresponding integration or chaos scenario remains the evidence for it

#### Scenario: New core logic is not silently unverified

- **WHEN** a change adds a pure core function or state transition
- **THEN** the law inventory records either a law covering it or a reason none was added

### Requirement: Laws run as a separate deterministic tier

Laws SHALL be tagged `:laws`, excluded from the default `mix test` run, runnable explicitly through a documented alias, and executed by CI; law runs SHALL be deterministic and independent of wall-clock time or external services.

#### Scenario: Default run excludes laws

- **WHEN** `mix test` runs with no include flags
- **THEN** no law group runs and no Lean toolchain is required

#### Scenario: Explicit laws run

- **WHEN** the documented laws alias or include flag is invoked
- **THEN** all law groups run and their results are reported separately from the default test count

#### Scenario: CI gates on laws

- **WHEN** CI runs the test workflow
- **THEN** the laws tier runs and a failed proof fails the pipeline

#### Scenario: Missing toolchain is loud

- **WHEN** the laws tier runs without Lean available
- **THEN** it fails with an actionable message instead of passing or silently skipping

### Requirement: Laws serve as regression evidence

A law that exposes a defect SHALL remain in the suite as the regression proof, and its fix SHALL make the reviewed law pass without weakening `requires`/`ensures` or adding unproven assumptions.

#### Scenario: Defect fixed test-first

- **WHEN** a law fails against current code and the failure is a real defect
- **THEN** the law is kept, the smallest fix is applied, and the proof passes

#### Scenario: Weakening is a specification change, not a fix

- **WHEN** a proof only succeeds after changing `requires` or `ensures`
- **THEN** the change is reviewed as a specification change rather than a bug fix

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
