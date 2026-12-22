defmodule RaftEx.Laws.Domain.LruCacheTest do
  @moduledoc """
  Laws for the pure, non-callback surface of the list-backed LRU cache:
  construction invariants and fetching a value that is already at the head.

  `insert/3` and `evict/2` take handler callbacks and recurse through stdlib
  helpers, so they are recorded as a boundary in
  `guides/formal-verification.md` and remain covered by
  `test/domain/lru_cache_test.exs`.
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
  end
end
