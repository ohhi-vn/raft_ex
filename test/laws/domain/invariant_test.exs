defmodule RaftEx.Laws.Domain.InvariantTest do
  @moduledoc """
  Laws for the five persistence/recovery index invariants: each violation is
  rejected by `check/1` with its documented reason, even when every earlier
  ordering holds.

  The reverse direction (a fully valid index set returns `:ok`) needs
  reasoning about the checker's nested conditionals across a disjunction and
  is recorded as a boundary in `guides/formal-verification.md`; the ExUnit
  suite covers it.
  """

  use RaftEx.LawCase

  alias RaftEx.Domain.Invariant

  def indices(si, wpi, lli, ci, la) do
    %{
      snapshot_index: si,
      wal_persisted_index: wpi,
      log_last_index: lli,
      commit_index: ci,
      last_applied: la
    }
  end

  laws "persistence index invariants" do
    cutoff_impls Enumerable, except: [List]

    law snapshot_after_wal_is_rejected(si, wpi, lli, ci, la),
      requires:
        is_integer(si) and is_integer(wpi) and is_integer(lli) and is_integer(ci) and
          is_integer(la) and si > wpi,
      ensures:
        Invariant.check(indices(si, wpi, lli, ci, la)) ==
          {:error, {:snapshot_after_wal, si, wpi}},
      proof: ~LEAN"""
      simp [«snapshot_after_wal_is_rejected:requires/5»] at requires
      cases si <;> simp at requires
      cases wpi <;> simp at requires
      cases lli <;> simp at requires
      cases ci <;> simp at requires
      cases la <;> simp at requires
      simp [«snapshot_after_wal_is_rejected:ensures/5», «indices/5»,
        Elixir.RaftEx.Domain.Invariant.«check/1», Elixir.Map.«get/3»,
        Lynx.Term.getMapKeys_map, Lynx.Term.mapLookup_cons, *]
      """

    law wal_after_log_is_rejected(si, wpi, lli, ci, la),
      requires:
        is_integer(si) and is_integer(wpi) and is_integer(lli) and is_integer(ci) and
          is_integer(la) and si <= wpi and wpi > lli,
      ensures:
        Invariant.check(indices(si, wpi, lli, ci, la)) ==
          {:error, {:wal_after_log, wpi, lli}},
      proof: ~LEAN"""
      simp [«wal_after_log_is_rejected:requires/5»] at requires
      cases si <;> simp at requires
      cases wpi <;> simp at requires
      cases lli <;> simp at requires
      cases ci <;> simp at requires
      cases la <;> simp at requires
      rename_i la
      rename_i ci
      rename_i lli
      rename_i wpi
      rename_i si
      obtain ⟨siLeWpi, lliLtWpi⟩ := requires
      have h1 : ¬ wpi < si := by omega
      have h2 : lli < wpi := by omega
      simp [«wal_after_log_is_rejected:ensures/5», «indices/5»,
        Elixir.RaftEx.Domain.Invariant.«check/1», Elixir.Map.«get/3»,
        Lynx.Term.getMapKeys_map, Lynx.Term.mapLookup_cons, h1, h2]
      """

    law commit_after_log_is_rejected(si, wpi, lli, ci, la),
      requires:
        is_integer(si) and is_integer(wpi) and is_integer(lli) and is_integer(ci) and
          is_integer(la) and si <= wpi and wpi <= lli and ci > lli,
      ensures:
        Invariant.check(indices(si, wpi, lli, ci, la)) ==
          {:error, {:commit_after_log, ci, lli}},
      proof: ~LEAN"""
      simp [«commit_after_log_is_rejected:requires/5»] at requires
      cases si <;> simp at requires
      cases wpi <;> simp at requires
      cases lli <;> simp at requires
      cases ci <;> simp at requires
      cases la <;> simp at requires
      rename_i la
      rename_i ci
      rename_i lli
      rename_i wpi
      rename_i si
      obtain ⟨⟨siLeWpi, wpiLeLli⟩, lliLtCi⟩ := requires
      have h1 : ¬ wpi < si := by omega
      have h2 : ¬ lli < wpi := by omega
      have h3 : lli < ci := by omega
      simp [«commit_after_log_is_rejected:ensures/5», «indices/5»,
        Elixir.RaftEx.Domain.Invariant.«check/1», Elixir.Map.«get/3»,
        Lynx.Term.getMapKeys_map, Lynx.Term.mapLookup_cons, h1, h2, h3]
      """

    law applied_after_commit_is_rejected(si, wpi, lli, ci, la),
      requires:
        is_integer(si) and is_integer(wpi) and is_integer(lli) and is_integer(ci) and
          is_integer(la) and si <= wpi and wpi <= lli and ci <= lli and la > ci,
      ensures:
        Invariant.check(indices(si, wpi, lli, ci, la)) ==
          {:error, {:applied_after_commit, la, ci}},
      proof: ~LEAN"""
      simp [«applied_after_commit_is_rejected:requires/5»] at requires
      cases si <;> simp at requires
      cases wpi <;> simp at requires
      cases lli <;> simp at requires
      cases ci <;> simp at requires
      cases la <;> simp at requires
      rename_i la
      rename_i ci
      rename_i lli
      rename_i wpi
      rename_i si
      obtain ⟨⟨⟨siLeWpi, wpiLeLli⟩, ciLeLli⟩, ciLtLa⟩ := requires
      have h1 : ¬ wpi < si := by omega
      have h2 : ¬ lli < wpi := by omega
      have h3 : ¬ lli < ci := by omega
      have h4 : ci < la := by omega
      simp [«applied_after_commit_is_rejected:ensures/5», «indices/5»,
        Elixir.RaftEx.Domain.Invariant.«check/1», Elixir.Map.«get/3»,
        Lynx.Term.getMapKeys_map, Lynx.Term.mapLookup_cons, h1, h2, h3, h4]
      """

    law snapshot_after_applied_is_rejected(si, wpi, lli, ci, la),
      requires:
        is_integer(si) and is_integer(wpi) and is_integer(lli) and is_integer(ci) and
          is_integer(la) and si <= wpi and wpi <= lli and ci <= lli and la <= ci and
          si > 0 and si > la,
      ensures:
        Invariant.check(indices(si, wpi, lli, ci, la)) ==
          {:error, {:snapshot_after_applied, si, la}},
      proof: ~LEAN"""
      simp [«snapshot_after_applied_is_rejected:requires/5»] at requires
      cases si <;> simp at requires
      cases wpi <;> simp at requires
      cases lli <;> simp at requires
      cases ci <;> simp at requires
      cases la <;> simp at requires
      rename_i la
      rename_i ci
      rename_i lli
      rename_i wpi
      rename_i si
      obtain ⟨⟨⟨⟨⟨siLeWpi, wpiLeLli⟩, ciLeLli⟩, laLeCi⟩, siPos⟩, laLtSi⟩ := requires
      have h1 : ¬ wpi < si := by omega
      have h2 : ¬ lli < wpi := by omega
      have h3 : ¬ lli < ci := by omega
      have h4 : ¬ ci < la := by omega
      have h5 : 0 < si := by omega
      have h6 : la < si := by omega
      simp [«snapshot_after_applied_is_rejected:ensures/5», «indices/5»,
        Elixir.RaftEx.Domain.Invariant.«check/1», Elixir.Map.«get/3»,
        Lynx.Term.getMapKeys_map, Lynx.Term.mapLookup_cons, h1, h2, h3, h4, h5, h6]
      """

    law valid_indices_pass(si, wpi, lli, ci, la),
      requires:
        is_integer(si) and si >= 0 and is_integer(wpi) and wpi >= 0 and
          is_integer(lli) and lli >= 0 and is_integer(ci) and ci >= 0 and
          is_integer(la) and la >= 0 and si <= wpi and wpi <= lli and ci <= lli and
          la <= ci and (si == 0 or si <= la),
      ensures: Invariant.check(indices(si, wpi, lli, ci, la)) == :ok,
      proof: ~LEAN"""
      simp [«valid_indices_pass:requires/5»] at requires
      cases si <;> simp at requires
      cases wpi <;> simp at requires
      cases lli <;> simp at requires
      cases ci <;> simp at requires
      cases la <;> simp at requires
      rename_i la
      rename_i ci
      rename_i lli
      rename_i wpi
      rename_i si
      rcases requires with ⟨⟨⟨⟨⟨⟨⟨⟨⟨_, _⟩, _⟩, _⟩, _⟩, siLeWpi⟩, wpiLeLli⟩, ciLeLli⟩, laLeCi⟩, snapshotOk⟩
      have h1 : ¬ wpi < si := by omega
      have h2 : ¬ lli < wpi := by omega
      have h3 : ¬ lli < ci := by omega
      have h4 : ¬ ci < la := by omega
      by_cases hsi : 0 < si
      · have hla : ¬ la < si := by
          rcases snapshotOk with hzero | ⟨_, siLeLa⟩ <;> omega
        simp [«valid_indices_pass:ensures/5», «indices/5»,
          Elixir.RaftEx.Domain.Invariant.«check/1», Elixir.Map.«get/3»,
          Lynx.Term.getMapKeys_map, Lynx.Term.mapLookup_cons, h1, h2, h3, h4, hsi, hla]
      · simp [«valid_indices_pass:ensures/5», «indices/5»,
          Elixir.RaftEx.Domain.Invariant.«check/1», Elixir.Map.«get/3»,
          Lynx.Term.getMapKeys_map, Lynx.Term.mapLookup_cons, h1, h2, h3, h4, hsi]
      """
  end
end
