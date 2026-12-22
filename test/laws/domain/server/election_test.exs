defmodule RaftEx.Laws.Domain.Server.ElectionTest do
  @moduledoc """
  Laws for election quorum arithmetic: a quorum is a strict majority, and
  with no rejected votes the two- and three-argument win checks agree.
  """

  use RaftEx.LawCase

  alias RaftEx.Domain.Server.Election

  laws "election quorum arithmetic" do
    cutoff_impls Enumerable, except: [List]

    law votes_needed_is_strict_majority(total),
      requires: is_integer(total) and total >= 0,
      ensures: Election.votes_needed(total) * 2 > total,
      proof: ~LEAN"""
      simp [«votes_needed_is_strict_majority:requires/1»] at requires
      cases total <;> simp at requires
      rename_i a
      simp [«votes_needed_is_strict_majority:ensures/1»,
        Elixir.RaftEx.Domain.Server.Election.«votes_needed/1»]
      have hnonneg : 0 ≤ a := requires
      have hdiv : a.tdiv 2 = a / 2 := by
        rw [Int.tdiv_eq_ediv]
        simp [hnonneg]
      rw [hdiv]
      have hlt : a / 2 < a / 2 + 1 := by omega
      exact (Int.ediv_lt_iff_lt_mul (a := a) (b := a / 2 + 1) (c := 2) (by decide)).mp hlt
      """

    law no_rejections_keeps_two_argument_check(received, total),
      requires: is_integer(received) and is_integer(total) and total >= 1 and received <= total,
      ensures:
        Election.can_still_win?(received, total, 0) ==
          Election.can_still_win?(received, total),
      proof: ~LEAN"""
      simp [«no_rejections_keeps_two_argument_check:requires/2»] at requires
      cases received <;> simp at requires
      rename_i receivedInt
      cases total <;> simp at requires
      rename_i totalInt
      obtain ⟨totalGe, receivedLe⟩ := requires
      have totalNonneg : 0 ≤ totalInt := by omega
      have hdiv : totalInt.tdiv 2 = totalInt / 2 := by
        rw [Int.tdiv_eq_ediv]
        simp [totalNonneg]
      have hmod := Int.mul_ediv_add_emod totalInt 2
      have hmodNonneg : 0 ≤ totalInt % 2 := Int.emod_nonneg totalInt (by decide)
      have hmodLt : totalInt % 2 < 2 := Int.emod_lt_of_pos totalInt (by decide)
      have neededLe : totalInt.tdiv 2 + 1 ≤ totalInt := by omega
      have hmax : max (totalInt - receivedInt) 0 = totalInt - receivedInt := by
        rw [Int.max_def]
        split
        · omega
        · rfl
      have hsum : receivedInt + (totalInt - receivedInt) = totalInt := by omega
      have hcond : totalInt.tdiv 2 + 1 ≤ receivedInt + (totalInt - receivedInt) := by
        rw [hsum]
        exact neededLe
      simp [«no_rejections_keeps_two_argument_check:ensures/2»,
        Elixir.RaftEx.Domain.Server.Election.«can_still_win?/2»,
        Elixir.RaftEx.Domain.Server.Election.«can_still_win?/3»,
        Elixir.RaftEx.Domain.Server.Election.«votes_needed/1»]
      split <;> simp [Erlang.erlang.«==/2_self», hmax, hcond]
      """
  end
end

defmodule RaftEx.Property.Domain.Server.ElectionTest do
  use RaftEx.PropertyCase

  alias RaftEx.Laws.Domain.Server.ElectionTest, as: Laws

  property "votes_needed/1 is a strict majority" do
    check all(total <- non_negative_integer(), property_options()) do
      assert Laws.votes_needed_is_strict_majority(total)
    end
  end

  property "no rejections keeps the two-argument win check" do
    check all(
            total <- positive_integer(),
            received <- integer(0..total),
            property_options()
          ) do
      assert Laws.no_rejections_keeps_two_argument_check(received, total)
    end
  end
end
