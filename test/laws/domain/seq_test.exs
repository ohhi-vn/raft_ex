defmodule RaftEx.Laws.Domain.SeqTest do
  @moduledoc """
  Laws for the sparse sequence: appending an index makes it the last element,
  and appending at or below the last element is a no-op.
  """

  use RaftEx.LawCase

  alias RaftEx.Domain.Seq

  laws "seq append" do
    cutoff_impls Enumerable, except: [List]

    law append_to_empty_sets_last(idx),
      requires: is_integer(idx),
      ensures: Seq.last(Seq.append(idx, [])) == idx,
      proof: ~LEAN"""
      simp [«append_to_empty_sets_last:requires/1»] at requires
      cases idx <;> simp at requires
      simp [«append_to_empty_sets_last:ensures/1», Elixir.RaftEx.Domain.Seq.«append/2»,
        Elixir.RaftEx.Domain.Seq.«last/1»]
      """

    law append_above_last_sets_last(idx, last),
      requires: is_integer(idx) and is_integer(last) and idx > last,
      ensures: Seq.last(Seq.append(idx, [last])) == idx,
      proof: ~LEAN"""
      simp [«append_above_last_sets_last:requires/2»] at requires
      cases idx <;> simp at requires
      cases last <;> simp at requires
      simp [«append_above_last_sets_last:ensures/2», Elixir.RaftEx.Domain.Seq.«append/2»,
        Elixir.RaftEx.Domain.Seq.«last/1», *]
      """
  end
end
