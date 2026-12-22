# Spec Delta

## MODIFIED Requirements

### Requirement: Tiered execution and default-suite budget

New tests SHALL be classified so the default `mix test` run contains only
fast deterministic cases, while heavy multi-node, multi-host, and soak cases -
including formal-verification laws - run only under opt-in tags
(`:distributed`, `:multi_host`, `:faults`, `:chaos`, `:laws`). The default run
SHALL finish within 600 seconds on the reference machine, and the way to run
each tier SHALL be documented.

#### Scenario: Default run excludes heavy tiers

- **WHEN** `mix test` is run with no include flags
- **THEN** `:distributed`, `:multi_host`, `:faults`, and `:laws` cases are
  excluded and the run completes within 600 seconds

#### Scenario: Opt-in tier runnable explicitly

- **WHEN** the documented include flag for a tier is supplied
- **THEN** that tier's cases run and their results are reported separately
  from the default count
