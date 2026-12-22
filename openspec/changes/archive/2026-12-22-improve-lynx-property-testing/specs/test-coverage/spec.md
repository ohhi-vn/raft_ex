# Spec Delta

## ADDED Requirements

### Requirement: Property fuzzing is seeded and bounded

Property-based tests SHALL run with an explicit seed, a fixed maximum case count, and bounded generation with no unbounded filtering; failures SHALL report the seed and shrunk input and SHALL be retained as deterministic regression tests.

#### Scenario: Seed printed and replayable

- **WHEN** a property test fails
- **THEN** it prints the seed and the shrunk input, and re-running with that seed reproduces the failure

#### Scenario: Generation cannot hang

- **WHEN** a generator would require unbounded filtering or cannot produce an input within its budget
- **THEN** the property fails or is skipped with a recorded reason instead of hanging

#### Scenario: Default-suite budget preserved

- **WHEN** property tests run as part of `mix test`
- **THEN** their bounded case counts keep the run within the 600 second budget

#### Scenario: Regression retained

- **WHEN** a failing property case is fixed
- **THEN** the shrunk input is kept as a deterministic regression test
