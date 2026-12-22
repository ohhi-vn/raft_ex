defmodule RaftEx.Laws.Domain.LeakyIntegratorTest do
  @moduledoc """
  Laws for the leaky integrator: a fresh integrator reads zero before any
  update.
  """

  use RaftEx.LawCase

  alias RaftEx.Domain.LeakyIntegrator

  laws "leaky integrator" do
    cutoff &:math.exp/1
    cutoff_impls Enumerable, except: [List]

    law new_reads_zero(decay, timestamp),
      requires: is_integer(decay) and decay > 0 and is_integer(timestamp),
      ensures: LeakyIntegrator.read(timestamp, LeakyIntegrator.new(decay)) == 0.0,
      proof: ~LEAN"""
      simp [«new_reads_zero:requires/2»] at requires
      cases decay <;> simp at requires
      cases timestamp <;> simp at requires
      rename_i timestamp
      rename_i decay
      simp [«new_reads_zero:ensures/2», Elixir.RaftEx.Domain.LeakyIntegrator.«read/2»,
        Elixir.RaftEx.Domain.LeakyIntegrator.«new/1», Lynx.Term.getMapKeys_map,
        Lynx.Term.mapLookup_cons, Erlang.erlang.«==/2_self», *]
      """
  end
end
