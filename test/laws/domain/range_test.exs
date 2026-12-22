defmodule RaftEx.Laws.Domain.RangeTest do
  @moduledoc """
  Laws for inclusive integer ranges: construction, membership, and the
  nil/empty boundary.
  """

  use RaftEx.LawCase

  alias RaftEx.Domain.Range

  laws "range construction and membership" do
    cutoff_impls Enumerable, except: [List]

    law new_contains_bounds(start, ending),
      requires: is_integer(start) and is_integer(ending) and start <= ending,
      ensures:
        Range.in?(start, Range.new(start, ending)) and
          Range.in?(ending, Range.new(start, ending)),
      proof: ~LEAN"""
      simp [«new_contains_bounds:requires/2»] at requires
      cases start <;> simp at requires
      cases ending <;> simp at requires
      simp [«new_contains_bounds:ensures/2», Elixir.RaftEx.Domain.Range.«new/2»,
        Elixir.RaftEx.Domain.Range.«in?/2», *]
      """

    law invalid_bounds_are_nil(start, ending),
      requires: is_integer(start) and is_integer(ending) and start > ending,
      ensures: Range.new(start, ending) == nil,
      proof: ~LEAN"""
      simp [«invalid_bounds_are_nil:requires/2»] at requires
      cases start <;> simp at requires
      cases ending <;> simp at requires
      simp [«invalid_bounds_are_nil:ensures/2», Elixir.RaftEx.Domain.Range.«new/2», *]
      """

    law overlap_commutes(a, b, c, d),
      requires: is_integer(a) and is_integer(b) and is_integer(c) and is_integer(d),
      ensures: Range.overlap({a, b}, {c, d}) == Range.overlap({c, d}, {a, b}),
      proof: ~LEAN"""
      simp [«overlap_commutes:requires/4»] at requires
      cases a <;> simp at requires
      cases b <;> simp at requires
      cases c <;> simp at requires
      cases d <;> simp at requires
      rename_i d
      rename_i c
      rename_i b
      rename_i a
      simp [«overlap_commutes:ensures/4», Elixir.RaftEx.Domain.Range.«overlap/2»,
        Elixir.RaftEx.Domain.Range.«new/2», Erlang.erlang.«==/2_self»,
        Lynx.Except.ok_bind]
      rw [Int.max_comm a c, Int.min_comm b d]
      by_cases h : max c a ≤ min d b <;>
        simp [h, Lynx.Except.ok_bind, Erlang.erlang.«==/2_self»]
      """

    law add_nil_left(range),
      ensures: Range.add(nil, range) == range,
      proof: ~LEAN"""
      simp [«add_nil_left:ensures/1», Elixir.RaftEx.Domain.Range.«add/2»,
        Erlang.erlang.«==/2_self»]
      """

    law add_same_is_idempotent(start, ending),
      requires: is_integer(start) and is_integer(ending) and start <= ending,
      ensures: Range.add({start, ending}, {start, ending}) == {start, ending},
      proof: ~LEAN"""
      simp [«add_same_is_idempotent:requires/2»] at requires
      cases start <;> simp at requires
      cases ending <;> simp at requires
      rename_i ending
      rename_i start
      have hle : start ≤ ending + 1 := by omega
      simp [«add_same_is_idempotent:ensures/2», Elixir.RaftEx.Domain.Range.«add/2»,
        Int.min_def, Int.max_def, hle, *]
      """
  end
end
