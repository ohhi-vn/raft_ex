defmodule RaftEx.Laws.SmokeTest do
  @moduledoc """
  End-to-end smoke law: proves that the laws tier runs and the kernel accepts
  a proof. Also documents the minimal shape of a law group.
  """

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

defmodule RaftEx.Property.SmokeTest do
  @moduledoc """
  Smoke property: generated inputs are validated through a law function, so
  the same reviewed `requires`/`ensures` pair that Lean proves also runs on
  concrete values without Lean.
  """

  use RaftEx.PropertyCase

  alias RaftEx.Laws.Domain.RangeTest

  property "an ordered generated range satisfies its law" do
    check all(
            start <- integer(),
            span <- non_negative_integer(),
            property_options()
          ) do
      assert RangeTest.new_contains_bounds(start, start + span)
    end
  end
end
