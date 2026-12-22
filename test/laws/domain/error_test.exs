defmodule RaftEx.Laws.Domain.ErrorTest do
  @moduledoc """
  Laws for the normalized error contract: successes pass through untouched,
  already-staged errors are idempotent, and unstaged errors gain the caller's
  stage.
  """

  use RaftEx.LawCase

  alias RaftEx.Error

  laws "error wrapping" do
    cutoff_impls Enumerable, except: [List]

    law ok_passthrough(stage),
      ensures: Error.wrap(stage, :ok) == :ok,
      proof: ~LEAN"""
      simp [«ok_passthrough:ensures/1», Elixir.RaftEx.Error.«wrap/2»,
        Erlang.erlang.«==/2_self»]
      """

    law ok_tuple_passthrough(stage, value),
      ensures: Error.wrap(stage, {:ok, value}) == {:ok, value},
      proof: ~LEAN"""
      simp [«ok_tuple_passthrough:ensures/2», Elixir.RaftEx.Error.«wrap/2»,
        Erlang.erlang.«==/2_self»]
      """

    law staged_error_is_idempotent(stage),
      ensures:
        Error.wrap(stage, Error.wrap(:wal_append, {:error, :timeout})) ==
          Error.wrap(:wal_append, {:error, :timeout}),
      proof: ~LEAN"""
      simp [«staged_error_is_idempotent:ensures/1», Elixir.RaftEx.Error.«wrap/2»,
        Erlang.erlang.«==/2_self»]
      """

    law unstaged_error_gains_stage(stage),
      ensures: Error.wrap(stage, {:error, :timeout}) == {:error, {stage, :timeout}},
      proof: ~LEAN"""
      simp [«unstaged_error_gains_stage:ensures/1», Elixir.RaftEx.Error.«wrap/2»,
        Erlang.erlang.«==/2_self»]
      """
  end
end
