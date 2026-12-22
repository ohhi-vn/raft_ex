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

    law in_nil_is_false(idx),
      ensures: Range.in?(idx, nil) == false,
      proof: ~LEAN"""
      simp [«in_nil_is_false:ensures/1», Elixir.RaftEx.Domain.Range.«in?/2»,
        Erlang.erlang.«==/2_self»]
      """

    law size_nil_zero(),
      ensures: Range.size(nil) == 0,
      proof: ~LEAN"""
      simp [«size_nil_zero:ensures/0», Elixir.RaftEx.Domain.Range.«size/1»,
        Erlang.erlang.«==/2_self»]
      """

    law subtract_self_is_empty(start, ending),
      requires: is_integer(start) and is_integer(ending) and start <= ending,
      ensures: Range.subtract({start, ending}, {start, ending}) == [],
      proof: ~LEAN"""
      simp [«subtract_self_is_empty:requires/2»] at requires
      cases start <;> simp at requires
      cases ending <;> simp at requires
      rename_i ending
      rename_i start
      have hstart : ¬ start ≤ start - 1 := by omega
      have hending : ¬ ending + 1 ≤ ending := by omega
      simp [«subtract_self_is_empty:ensures/2», Elixir.RaftEx.Domain.Range.«subtract/2»,
        Elixir.RaftEx.Domain.Range.«overlap/2», Elixir.RaftEx.Domain.Range.«new/2»,
        Int.min_def, Int.max_def, hstart, hending, *]
      refine ⟨8, fun depth le => ?_⟩
      simp [Enum.«reject/2», Enum.«reject_list/2», Elixir.RaftEx.Domain.Range.«-subtract/2-fun-0-/1», Lynx.Except.ok_bind,
        Elixir.Enumerable.List.«reduce/3», Erlang.erlang.«==/2_self», Erlang.erlang.«element/2»]
      """
  end
end

defmodule RaftEx.Property.Domain.RangeTest do
  use RaftEx.PropertyCase

  alias RaftEx.Laws.Domain.RangeTest, as: Laws

  property "new/2 contains its bounds" do
    check all(start <- integer(), span <- non_negative_integer(), property_options()) do
      assert Laws.new_contains_bounds(start, start + span)
    end
  end

  property "invalid bounds are nil" do
    check all(start <- integer(), gap <- positive_integer(), property_options()) do
      assert Laws.invalid_bounds_are_nil(start, start - gap)
    end
  end

  property "overlap/2 commutes" do
    check all(
            a <- integer(),
            b <- integer(),
            c <- integer(),
            d <- integer(),
            property_options()
          ) do
      assert Laws.overlap_commutes(a, b, c, d)
    end
  end

  property "add/2 is idempotent on valid ranges" do
    check all(start <- integer(), span <- non_negative_integer(), property_options()) do
      assert Laws.add_same_is_idempotent(start, start + span)
    end
  end

  property "add(nil, range) is the identity" do
    check all(range <- term(), property_options()) do
      assert Laws.add_nil_left(range)
    end
  end
end
