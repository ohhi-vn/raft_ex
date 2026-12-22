defmodule RaftEx.Property.RegressionTest do
  @moduledoc """
  Deterministic regressions for counterexamples found by property fuzzing.

  The first case came from a deliberately weakened `Range` law (claiming
  `start + 1` is in the range) fuzzed with `PROPERTY_SEED=42`; it shrank to
  `start = 0, span = 0`. A singleton range contains its bound and not its
  neighbour, so the weakened claim was false exactly there.
  """

  use ExUnit.Case, async: true

  alias RaftEx.Domain.Range

  test "singleton range regression from weakened-law fuzzing" do
    assert Range.new(0, 0) == {0, 0}
    assert Range.in?(0, Range.new(0, 0))
    refute Range.in?(1, Range.new(0, 0))
  end
end
