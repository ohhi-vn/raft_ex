defmodule RaftEx.Laws.Domain.ConnTest do
  @moduledoc """
  Laws for the plug connection context: assigns round-trip and the halt/status
  fields are set by their functions.
  """

  use RaftEx.LawCase

  alias RaftEx.Domain.Conn

  laws "conn" do
    cutoff_impls Enumerable, except: [List]

    law assign_then_get(key, value),
      ensures: Conn.get_assign(Conn.assign(%Conn{}, key, value), key) == value,
      proof: ~LEAN"""
      simp [«assign_then_get:ensures/2», Elixir.RaftEx.Domain.Conn.«assign/3»,
        Elixir.RaftEx.Domain.Conn.«get_assign/3», Elixir.RaftEx.Domain.Conn.«get_assign/2», Erlang.maps.«put/3», Erlang.maps.«update/3», Elixir.Map.«get/3»,
        Lynx.Term.getMapKeys_map, Lynx.Term.mapLookup_cons, Lynx.Term.mapLookup_mapPut]
      """

    law assign_overwrites(key, first, second),
      ensures:
        Conn.get_assign(Conn.assign(Conn.assign(%Conn{}, key, first), key, second), key) ==
          second,
      proof: ~LEAN"""
      simp [«assign_overwrites:ensures/3», Elixir.RaftEx.Domain.Conn.«assign/3»,
        Elixir.RaftEx.Domain.Conn.«get_assign/3», Elixir.RaftEx.Domain.Conn.«get_assign/2», Erlang.maps.«put/3», Erlang.maps.«update/3», Elixir.Map.«get/3»,
        Lynx.Term.getMapKeys_map, Lynx.Term.mapLookup_cons, Lynx.Term.mapLookup_mapPut]
      """

    law halt_marks_halted(),
      ensures: Conn.halt(%Conn{}).halted == true,
      proof: ~LEAN"""
      simp [«halt_marks_halted:ensures/0», Elixir.RaftEx.Domain.Conn.«halt/1»,
        Erlang.maps.«update/3», Lynx.Term.getMapKeys_map, Lynx.Term.mapLookup_cons,
        Lynx.Term.getMapKeys_mapPut]
      """

    law put_status_roundtrip(status),
      ensures: Conn.put_status(%Conn{}, status).status == status,
      proof: ~LEAN"""
      simp [«put_status_roundtrip:ensures/1», Elixir.RaftEx.Domain.Conn.«put_status/2»,
        Erlang.maps.«update/3», Lynx.Term.getMapKeys_map, Lynx.Term.mapLookup_cons,
        Lynx.Term.getMapKeys_mapPut]
      """
  end
end
