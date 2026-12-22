defmodule RaftEx.Laws.Domain.Server.CommitTest do
  @moduledoc """
  Laws for the pure partial-read transform in `RaftEx.Domain.Server.Commit`.

  `advance_commit_index/2` is recorded as a boundary in
  `guides/formal-verification.md`: it updates ETS-backed metrics, so Lynx
  embeds it concurrently and the law becomes a `Lynx.concurrent` statement
  whose symbolic inputs need a full runtime invariant proof. Its behavior
  stays covered by `test/domain/server/commit_test.exs`.
  """

  use RaftEx.LawCase

  alias RaftEx.Domain.Server.Commit

  laws "partial read transform" do
    cutoff_impls Enumerable, except: [List]

    law plain_command_passthrough(idx, term),
      ensures: Commit.transform_for_partial_read(idx, term, :plain) == :plain,
      proof: ~LEAN"""
      simp [«plain_command_passthrough:ensures/2»,
        Elixir.RaftEx.Domain.Server.Commit.«transform_for_partial_read/3»]
      """

    law user_command_unwrapped(idx, term, command),
      ensures:
        Commit.transform_for_partial_read(idx, term, {:"$usr", [], command, []}) == command,
      proof: ~LEAN"""
      simp [«user_command_unwrapped:ensures/3»,
        Elixir.RaftEx.Domain.Server.Commit.«transform_for_partial_read/3»]
      """
  end
end

defmodule RaftEx.Property.Domain.Server.CommitTest do
  use RaftEx.PropertyCase

  alias RaftEx.Laws.Domain.Server.CommitTest, as: Laws

  property "plain commands pass through the partial-read transform" do
    check all(idx <- term(), term <- term(), property_options()) do
      assert Laws.plain_command_passthrough(idx, term)
    end
  end

  property "user commands are unwrapped by the partial-read transform" do
    check all(idx <- term(), term <- term(), command <- term(), property_options()) do
      assert Laws.user_command_unwrapped(idx, term, command)
    end
  end
end
