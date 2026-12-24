defmodule Endurant.CronExpression do
  @moduledoc false

  @type t :: %__MODULE__{
          seconds: :any | MapSet.t(non_neg_integer()),
          minutes: :any | MapSet.t(non_neg_integer()),
          hours: :any | MapSet.t(non_neg_integer()),
          day_of_month: :any | MapSet.t(pos_integer()),
          month: :any | MapSet.t(pos_integer()),
          day_of_week: :any | MapSet.t(non_neg_integer())
        }

  @enforce_keys [:seconds, :minutes, :hours, :day_of_month, :month, :day_of_week]
  defstruct [:seconds, :minutes, :hours, :day_of_month, :month, :day_of_week]

  # February 29 can be eight years apart across a non-leap century.
  @search_years 8

  @spec parse(String.t()) :: {:ok, t()} | {:error, :invalid_cron_expression}
  def parse(expr) when is_binary(expr) do
    fields =
      expr
      |> String.trim()
      |> String.split(~r/\s+/, trim: true)

    with {:ok, second, minute, hour, day_of_month, month, day_of_week} <-
           normalize_fields(fields),
         {:ok, seconds} <- parse_field(second, 0, 59, :seconds),
         {:ok, minutes} <- parse_field(minute, 0, 59, :minutes),
         {:ok, hours} <- parse_field(hour, 0, 23, :hours),
         {:ok, day_of_month_values} <- parse_field(day_of_month, 1, 31, :day_of_month),
         {:ok, month_values} <- parse_field(month, 1, 12, :month),
         {:ok, day_of_week_values} <- parse_field(day_of_week, 0, 7, :day_of_week) do
      {:ok,
       %__MODULE__{
         seconds: seconds,
         minutes: minutes,
         hours: hours,
         day_of_month: day_of_month_values,
         month: month_values,
         day_of_week: normalize_day_of_week(day_of_week_values)
       }}
    else
      _ -> {:error, :invalid_cron_expression}
    end
  end

  def parse(_expr), do: {:error, :invalid_cron_expression}

  @spec next_after(t(), DateTime.t(), String.t()) :: {:ok, DateTime.t()} | {:error, term()}
  def next_after(%__MODULE__{} = expr, %DateTime{} = after_utc, timezone)
      when is_binary(timezone) do
    with {:ok, local} <- DateTime.shift_zone(after_utc, timezone) do
      candidate =
        local |> DateTime.to_naive() |> NaiveDateTime.truncate(:second) |> NaiveDateTime.add(1)

      find_next(expr, candidate, local.year + @search_years, timezone, after_utc)
    end
  end

  def next_after(%__MODULE__{}, %DateTime{}, _timezone), do: {:error, :invalid_timezone}

  @spec normalize_fields([String.t()]) ::
          {:ok, String.t(), String.t(), String.t(), String.t(), String.t(), String.t()}
          | :error
  defp normalize_fields([minute, hour, day_of_month, month, day_of_week]) do
    {:ok, "0", minute, hour, day_of_month, month, day_of_week}
  end

  defp normalize_fields([second, minute, hour, day_of_month, month, day_of_week]) do
    {:ok, second, minute, hour, day_of_month, month, day_of_week}
  end

  defp normalize_fields(_fields), do: :error

  @spec parse_field(String.t(), integer(), integer(), atom()) ::
          {:ok, :any | MapSet.t(integer())} | :error
  defp parse_field("*", _min, _max, _kind), do: {:ok, :any}

  defp parse_field(value, min, max, kind) do
    tokens = String.split(value, ",")

    if length(tokens) > 1 and Enum.any?(tokens, &String.contains?(&1, "*")) do
      :error
    else
      Enum.reduce_while(tokens, {:ok, MapSet.new()}, fn token, {:ok, set} ->
        case parse_token(token, min, max) do
          {:ok, values} ->
            {:cont, {:ok, Enum.reduce(values, set, &MapSet.put(&2, normalize_value(&1, kind)))}}

          :error ->
            {:halt, :error}
        end
      end)
    end
  end

  defp parse_token(token, min, max) do
    case Regex.run(~r/^(\d+)-(\d+)(?:\/(\d+))?$/, token, capture: :all_but_first) do
      [first, last] ->
        parse_range(first, last, "1", min, max)

      [first, last, step] ->
        parse_range(first, last, step, min, max)

      nil ->
        case token do
          "*/" <> step -> parse_range(min, max, step, min, max)
          n -> parse_range(n, n, "1", min, max)
        end
    end
  end

  defp parse_range(first, last, step, min, max) do
    with {a, ""} when a >= min and a <= max <- Integer.parse(to_string(first)),
         {b, ""} when b >= a and b <= max <- Integer.parse(to_string(last)),
         {n, ""} when n > 0 <- Integer.parse(step) do
      {:ok, a..b//n}
    else
      _ -> :error
    end
  end

  @spec normalize_value(integer(), atom()) :: integer()
  defp normalize_value(7, :day_of_week), do: 0
  defp normalize_value(value, _kind), do: value

  @spec normalize_day_of_week(:any | MapSet.t(integer())) :: :any | MapSet.t(integer())
  defp normalize_day_of_week(:any), do: :any
  defp normalize_day_of_week(values), do: values

  defp find_next(_expr, %{year: year}, last_year, _zone, _after_utc) when year > last_year,
    do: {:error, :no_next_time}

  defp find_next(expr, dt, last_year, zone, after_utc) do
    date = NaiveDateTime.to_date(dt)
    next = fn candidate -> find_next(expr, candidate, last_year, zone, after_utc) end

    cond do
      not matches_field?(expr.month, dt.month) ->
        next.(date |> Date.end_of_month() |> Date.add(1) |> NaiveDateTime.new!(~T[00:00:00]))

      not day_matches?(expr, dt) ->
        next.(date |> Date.add(1) |> NaiveDateTime.new!(~T[00:00:00]))

      not matches_field?(expr.hours, dt.hour) ->
        next.(
          NaiveDateTime.add(
            dt,
            (next_delta(expr.hours, dt.hour, 24) * 60 - dt.minute) * 60 - dt.second
          )
        )

      not matches_field?(expr.minutes, dt.minute) ->
        next.(NaiveDateTime.add(dt, next_delta(expr.minutes, dt.minute, 60) * 60 - dt.second))

      not matches_field?(expr.seconds, dt.second) ->
        next.(NaiveDateTime.add(dt, next_delta(expr.seconds, dt.second, 60)))

      true ->
        case DateTime.from_naive(dt, zone) do
          {:ok, time} ->
            DateTime.shift_zone(time, "Etc/UTC")

          {:ambiguous, first, _second} ->
            if DateTime.compare(first, after_utc) == :gt do
              DateTime.shift_zone(first, "Etc/UTC")
            else
              next.(NaiveDateTime.add(dt, 1))
            end

          {:gap, _before, first_valid} ->
            next.(DateTime.to_naive(first_valid))

          {:error, reason} ->
            {:error, reason}
        end
    end
  end

  defp next_delta(values, current, modulus) do
    Enum.min(Enum.filter(values, &(&1 > current)), fn -> modulus end) - current
  end

  defp day_matches?(expr, dt) do
    dom_match = matches_field?(expr.day_of_month, dt.day)
    dow_match = matches_field?(expr.day_of_week, day_of_week(dt))
    dom_restricted? = expr.day_of_month != :any
    dow_restricted? = expr.day_of_week != :any

    cond do
      dom_restricted? and dow_restricted? -> dom_match or dow_match
      true -> dom_match and dow_match
    end
  end

  @spec day_of_week(NaiveDateTime.t()) :: non_neg_integer()
  defp day_of_week(%NaiveDateTime{} = dt) do
    dt
    |> NaiveDateTime.to_date()
    |> Date.day_of_week()
    |> rem(7)
  end

  @spec matches_field?(:any | MapSet.t(integer()), integer()) :: boolean()
  defp matches_field?(:any, _value), do: true
  defp matches_field?(set, value), do: MapSet.member?(set, value)
end
