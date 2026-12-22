defmodule RaftEx.Laws.Infra.Persistence.LogWalCodecTest do
  @moduledoc """
  Laws for WAL recovery ranges.

  Record recovery itself reads file descriptors and decodes external terms,
  and segment/snapshot serialization needs bitvector reasoning, so those are
  recorded as boundaries in `guides/formal-verification.md` and stay covered
  by the persistence fault-injection suite.
  """

  use RaftEx.LawCase

  alias RaftEx.Infra.Persistence.LogWal.Codec

  laws "wal recovered range" do
    cutoff_impls Enumerable, except: [List]

    law empty_range(),
      ensures: Codec.recovered_range([]) == {0, 0, []},
      proof: ~LEAN"""
      simp [«empty_range:ensures/0», Elixir.RaftEx.Infra.Persistence.LogWal.Codec.«recovered_range/1»]
      """
  end
end

defmodule RaftEx.Property.Infra.Persistence.LogWalCodecTest do
  use RaftEx.PropertyCase

  alias RaftEx.Laws.Infra.Persistence.LogWalCodecTest, as: Laws

  property "an empty recovery yields an empty range" do
    check all(_ <- constant(:ok), property_options()) do
      assert Laws.empty_range()
    end
  end
end
