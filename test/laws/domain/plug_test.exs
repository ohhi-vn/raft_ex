defmodule RaftEx.Laws.Domain.PlugTest do
  @moduledoc """
  Laws for the plug contract helpers: `init/1` is the identity.
  """

  use RaftEx.LawCase

  alias RaftEx.Domain.Plug

  laws "plug" do
    cutoff_impls Enumerable, except: [List]

    law init_is_identity(opts),
      ensures: Plug.init(opts) == opts,
      proof: ~LEAN"""
      simp [«init_is_identity:ensures/1», Elixir.RaftEx.Domain.Plug.«init/1»,
        Erlang.erlang.«==/2_self»]
      """
  end
end
