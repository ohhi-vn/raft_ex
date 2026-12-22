defmodule RaftEx.Laws.SmokeTest do
  @moduledoc """
  End-to-end smoke law: proves that the laws tier runs and the kernel accepts
  a proof. Also documents the minimal shape of a law group.
  """

  use RaftEx.LawCase

  def identity(value), do: value

  laws "identity" do
    law identity_returns_input(value),
      ensures: identity(value) == value,
      proof: ~LEAN"""
      simp [«identity_returns_input:ensures/1», «identity/1»]
      """
  end
end
