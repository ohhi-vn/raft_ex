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

    law reset_reads_zero(decay, timestamp),
      requires: is_integer(decay) and decay > 0 and is_integer(timestamp),
      ensures:
        LeakyIntegrator.read(timestamp, LeakyIntegrator.reset(LeakyIntegrator.new(decay))) == 0.0,
      proof: ~LEAN"""
      simp [«reset_reads_zero:requires/2»] at requires
      cases decay <;> simp at requires
      cases timestamp <;> simp at requires
      rename_i timestamp
      rename_i decay
      simp [«reset_reads_zero:ensures/2», Elixir.RaftEx.Domain.LeakyIntegrator.«read/2»,
        Elixir.RaftEx.Domain.LeakyIntegrator.«reset/1», Elixir.RaftEx.Domain.LeakyIntegrator.«new/1»,
        Lynx.Term.getMapKeys_map, Lynx.Term.mapLookup_cons, Erlang.erlang.«==/2_self»,
        Erlang.maps.«update/3», *]
      """
  end
end

defmodule RaftEx.Property.Domain.LeakyIntegratorTest do
  use RaftEx.PropertyCase

  alias RaftEx.Laws.Domain.LeakyIntegratorTest, as: Laws

  property "a fresh integrator reads zero" do
    check all(
            decay <- positive_integer(),
            timestamp <- integer(),
            property_options()
          ) do
      assert Laws.new_reads_zero(decay, timestamp)
    end
  end
end
