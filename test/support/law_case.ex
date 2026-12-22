defmodule RaftEx.LawCase do
  @moduledoc """
  Shared ExUnit setup for Lynx law groups.

  Law groups are formal-verification tests: they are tagged `:laws`, excluded
  from the default suite, and run serially because each group may spawn a Lean
  elaboration process.
  """

  @law_timeout 600_000

  defmacro __using__(_opts) do
    quote do
      use ExUnit.Case, async: false
      use Lynx.Case

      @moduletag :laws
      @moduletag timeout: unquote(@law_timeout)

      setup_all do
        if System.find_executable("lake") == nil do
          raise """
          Lean toolchain not found: `lake` is not on PATH.

          Install Elan (https://github.com/leanprover/elan), then run
          `lake --version` from the project root. The required Lean version is
          pinned in lean-toolchain and installed by Elan on first use.
          """
        end

        :ok
      end
    end
  end
end
