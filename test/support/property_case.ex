defmodule RaftEx.PropertyCase do
  @moduledoc """
  Shared setup for property tests that fuzz Lynx laws.

  Property tests run in the default suite and do not need Lean: they call the
  ordinary Elixir functions that `Lynx.Case` generates for each law, which
  validate `requires` and `ensures` on concrete inputs.

  The seed is the ExUnit run seed by default (so `mix test --seed N` replays a
  run), or `PROPERTY_SEED` when set to replay one property. Each property is
  bounded by `:max_runs` (100 unless overridden with
  `use RaftEx.PropertyCase, max_runs: N`).
  """

  @max_runs 100

  defmacro __using__(opts) do
    max_runs = Keyword.get(opts, :max_runs, @max_runs)

    quote do
      use ExUnit.Case, async: true
      use ExUnitProperties

      @property_max_runs unquote(max_runs)

      def property_seed do
        case System.get_env("PROPERTY_SEED") do
          nil -> ExUnit.configuration()[:seed]
          value -> String.to_integer(value)
        end
      end

      def property_options(extra \\ []) do
        Keyword.merge([initial_seed: property_seed(), max_runs: @property_max_runs], extra)
      end
    end
  end
end
