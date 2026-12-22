defmodule RaftEx.Laws.Domain.MachineSimpleTest do
  @moduledoc """
  Laws for `RaftEx.Domain.Machine.Simple`: applying a command runs the user
  function on the previous state and returns the new state.
  """

  use RaftEx.LawCase

  alias RaftEx.Domain.Machine.Simple

  def add(cmd, state), do: state + cmd

  laws "simple machine" do
    cutoff_impls Enumerable, except: [List]

    law apply_runs_function(cmd, state),
      requires: is_integer(cmd) and is_integer(state),
      ensures:
        elem(elem(Simple.apply(%{}, cmd, {:simple, &add/2, state}), 0), 2) ==
          state + cmd,
      proof: ~LEAN"""
      refine ⟨1, fun depth le => ?_⟩
      cases cmd <;> try simp [Erlang.erlang.«is_integer/1»] at requires
      cases state <;> try simp [Erlang.erlang.«is_integer/1»] at requires
      rename_i stateInt
      rename_i cmdInt
      simp [«apply_runs_function:ensures/2», Elixir.RaftEx.Domain.Machine.Simple.«apply/3»,
        «add/2», Erlang.erlang.«element/2», Erlang.erlang.«==/2_self»,
        «apply_runs_function:requires/2», Erlang.erlang.«is_integer/1», Lynx.Except.andAlso, *]
      all_goals
        exfalso
        simpa [«apply_runs_function:requires/2», Erlang.erlang.«is_integer/1»,
          Lynx.Except.andAlso] using requires
      """
  end
end

defmodule RaftEx.Property.Domain.MachineSimpleTest do
  use RaftEx.PropertyCase

  alias RaftEx.Laws.Domain.MachineSimpleTest, as: Laws

  property "apply runs the stored function and returns the new state" do
    check all(cmd <- integer(), state <- integer(), property_options()) do
      assert Laws.apply_runs_function(cmd, state)
    end
  end
end
