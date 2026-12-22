defmodule RaftEx.Laws.Domain.UtilsTest do
  @moduledoc """
  Laws for the pure server-id helpers in `RaftEx.Domain.Utils`.
  """

  use RaftEx.LawCase

  alias RaftEx.Domain.Utils

  laws "utils server ids" do
    cutoff_impls Enumerable, except: [List]

    law local_name_of_atom(name),
      requires: is_atom(name),
      ensures: Utils.ra_server_id_to_local_name(name) == name,
      proof: ~LEAN"""
      simp [«local_name_of_atom:requires/1»] at requires
      cases name <;> simp at requires
      simp [«local_name_of_atom:ensures/1»,
        Elixir.RaftEx.Domain.Utils.«ra_server_id_to_local_name/1»,
        Erlang.erlang.«==/2_self»]
      """

    law local_name_of_pair(name, node),
      requires: is_atom(name) and is_atom(node),
      ensures: Utils.ra_server_id_to_local_name({name, node}) == name,
      proof: ~LEAN"""
      simp [«local_name_of_pair:requires/2»] at requires
      cases name <;> simp at requires
      cases node <;> simp at requires
      rename_i node
      rename_i name
      simp [«local_name_of_pair:ensures/2»,
        Elixir.RaftEx.Domain.Utils.«ra_server_id_to_local_name/1»,
        Erlang.erlang.«==/2_self»]
      """
  end
end
