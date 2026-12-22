defmodule RaftEx.Laws.Domain.LruCacheTest do
  @moduledoc """
  Laws for the list-backed LRU cache: construction invariants, fetching a
  value at the head, inserting then fetching, and evicting after insert.

  `insert/3` and `evict/2` take handler callbacks, so their proofs refine the
  higher-order embedding to a call depth before reducing the stdlib helpers.
  """

  use RaftEx.LawCase

  alias RaftEx.Domain.LruCache

  laws "lru cache pure surface" do
    cutoff_impls Enumerable, except: [List]

    law new_has_size_zero(max_size),
      ensures: LruCache.size(LruCache.new(max_size, nil)) == 0,
      proof: ~LEAN"""
      have lengthNil : Erlang.erlang.«length/1» Lynx.Term.nil = Except.ok (Lynx.Term.integer 0) := rfl
      simp [«new_has_size_zero:ensures/1», Elixir.RaftEx.Domain.LruCache.«size/1»,
        Elixir.RaftEx.Domain.LruCache.«new/2», Lynx.Term.getMapKeys_map,
        Lynx.Term.mapLookup_cons, lengthNil,
        Erlang.erlang.«==/2_self»]
      """

    law new_has_max_size(max_size),
      ensures: LruCache.max_size(LruCache.new(max_size, nil)) == max_size,
      proof: ~LEAN"""
      simp [«new_has_max_size:ensures/1», Elixir.RaftEx.Domain.LruCache.«max_size/1»,
        Elixir.RaftEx.Domain.LruCache.«new/2», Lynx.Term.getMapKeys_map,
        Lynx.Term.mapLookup_cons]
      """

    law fetch_head_returns_value(key, value, max_size),
      ensures:
        elem(
          LruCache.fetch(key, %LruCache{items: [{key, value}], max_size: max_size, handler: nil}),
          1
        ) == value,
      proof: ~LEAN"""
      simp [«fetch_head_returns_value:ensures/3», Elixir.RaftEx.Domain.LruCache.«fetch/2»,
        Erlang.lists.«keytake/3», Erlang.lists.«keytake/4», Erlang.erlang.«element/2»,
        Erlang.erlang.«==/2_self», Lynx.Except.ok_bind, Lynx.Term.getMapKeys_map,
        Lynx.Term.mapLookup_cons]
      """

    law insert_then_fetch(max_size, value),
      requires: is_integer(max_size) and max_size > 0,
      ensures:
        elem(
          LruCache.fetch(0, LruCache.insert(0, value, LruCache.new(max_size, nil))),
          1
        ) == value,
      proof: ~LEAN"""
      simp [«insert_then_fetch:requires/2»] at requires
      cases max_size <;> simp at requires
      rename_i maxSize
      have lengthNil : Erlang.erlang.«length/1» Lynx.Term.nil = Except.ok (Lynx.Term.integer 0) := rfl
      have hne : (0 : Int) ≠ maxSize := by omega
      simp [«insert_then_fetch:ensures/2», Elixir.RaftEx.Domain.LruCache.«fetch/2»,
        Elixir.RaftEx.Domain.LruCache.«insert/3», Elixir.RaftEx.Domain.LruCache.«new/2»,
        Lynx.Term.getMapKeys_map, Lynx.Term.mapLookup_cons, *]
      refine ⟨8, fun depth le => ?_⟩
      have reverseNil :
          Erlang.lists.«reverse/2» Lynx.Term.nil Lynx.Term.nil = Except.ok Lynx.Term.nil := by
        simpa using Erlang.lists.«reverse/2_lists» ([] : List Lynx.Term) ([] : List Lynx.Term)
      simp [Enum.«reverse/1», lengthNil, hne, reverseNil, Erlang.maps.«update/3»,
        Lynx.Term.mapLookup_cons, Lynx.Term.getMapKeys_mapPut, Erlang.erlang.«element/2»,
        Erlang.erlang.«==/2_self»]
      """

    law evict_after_insert_returns_entry(max_size, value),
      requires: is_integer(max_size) and max_size > 0,
      ensures:
        elem(LruCache.evict(0, LruCache.insert(0, value, LruCache.new(max_size, nil))), 0) ==
          {0, value},
      proof: ~LEAN"""
      simp [«evict_after_insert_returns_entry:requires/2»] at requires
      cases max_size <;> simp at requires
      rename_i maxSize
      have lengthNil : Erlang.erlang.«length/1» Lynx.Term.nil = Except.ok (Lynx.Term.integer 0) := rfl
      have hne : (0 : Int) ≠ maxSize := by omega
      simp [«evict_after_insert_returns_entry:ensures/2», Elixir.RaftEx.Domain.LruCache.«evict/2»,
        Elixir.RaftEx.Domain.LruCache.«insert/3», Elixir.RaftEx.Domain.LruCache.«new/2»,
        Lynx.Term.getMapKeys_map, Lynx.Term.mapLookup_cons, lengthNil, hne,
        Erlang.maps.«update/3», Lynx.Term.getMapKeys_mapPut, Erlang.lists.«keytake/3»,
        Erlang.lists.«keytake/4», Erlang.erlang.«element/2», Erlang.erlang.«==/2_self», *]
      refine ⟨8, fun depth le => ?_⟩
      have reverseNil :
          Erlang.lists.«reverse/2» Lynx.Term.nil Lynx.Term.nil = Except.ok Lynx.Term.nil := by
        simpa using Erlang.lists.«reverse/2_lists» ([] : List Lynx.Term) ([] : List Lynx.Term)
      simp [Enum.«reverse/1», lengthNil, hne, reverseNil, Erlang.maps.«update/3»,
        Lynx.Term.mapLookup_cons, Lynx.Term.getMapKeys_mapPut, Erlang.erlang.«element/2»,
        Erlang.erlang.«==/2_self», List.«keytake/3», Erlang.lists.«keytake/3»,
        Erlang.lists.«keytake/4», Erlang.lists.«reverse/2_lists», Erlang.erlang.«and/2»,
        Lynx.Except.tryWith]
      """
  end
end

defmodule RaftEx.Property.Domain.LruCacheTest do
  use RaftEx.PropertyCase

  alias RaftEx.Laws.Domain.LruCacheTest, as: Laws

  property "a new cache has size zero" do
    check all(max_size <- term(), property_options()) do
      assert Laws.new_has_size_zero(max_size)
    end
  end

  property "a new cache keeps its max size" do
    check all(max_size <- term(), property_options()) do
      assert Laws.new_has_max_size(max_size)
    end
  end

  property "fetching the head returns its value" do
    check all(
            key <- term(),
            value <- term(),
            max_size <- term(),
            property_options()
          ) do
      assert Laws.fetch_head_returns_value(key, value, max_size)
    end
  end
end
