defmodule Endurant.SerializationError do
  @moduledoc """
  Raised when a value that Endurant must persist cannot be stored as JSON.

  Task results are stored as JSON and read back from storage on replay. A
  value that JSON cannot represent (a tuple, a PID, a struct without a
  `Jason.Encoder` implementation, ...) cannot be replayed, so the task fails
  instead of returning it. This failure is not retried: the task body would
  produce the same kind of value again.
  """

  defexception [:message]
end

defmodule Endurant.Serialization do
  @moduledoc false

  @doc """
  Returns `value` exactly as it will look after being stored and read back.

  Workflow code must see the same value on the first run and on every replay,
  so values that are persisted as JSON are converted before they are handed
  back: atom keys and atom values become strings, `DateTime`s become ISO 8601
  strings, and so on. `nil`, booleans, numbers, strings, lists and maps with
  string keys are unchanged.
  """
  @spec json_roundtrip!(term(), String.t()) :: term()
  def json_roundtrip!(value, context) when is_binary(context) do
    value
    |> Jason.encode!()
    |> Jason.decode!()
  rescue
    error in [Protocol.UndefinedError, Jason.EncodeError] ->
      raise Endurant.SerializationError,
        message:
          "#{context} cannot be stored as JSON: #{Exception.message(error)}. " <>
            "Return maps, lists, strings, numbers, booleans or nil " <>
            "(tuples, PIDs, references, functions and structs without a " <>
            "Jason.Encoder implementation are not supported)."
  end
end

defmodule Endurant.Serialization.Fingerprint do
  @moduledoc false

  # A stable hash of a value, used to notice when replay calls a step with
  # different input than the first run did. Maps compare by content, atom keys
  # and values compare equal to strings (as they would after a JSON round
  # trip), and values that have no stable identity (PIDs, references,
  # functions) are ignored.

  @spec fingerprint(term()) :: String.t()
  def fingerprint(value) do
    :sha256
    |> :crypto.hash(encode(value))
    |> binary_part(0, 16)
    |> Base.encode16(case: :lower)
  end

  defp encode(nil), do: "n"
  defp encode(true), do: "t"
  defp encode(false), do: "f"
  defp encode(value) when is_atom(value), do: encode(Atom.to_string(value))
  defp encode(value) when is_integer(value), do: ["i", Integer.to_string(value), ";"]
  defp encode(value) when is_float(value), do: ["d", Float.to_string(value), ";"]

  defp encode(value) when is_binary(value),
    do: ["s", Integer.to_string(byte_size(value)), ":", value]

  defp encode(value) when is_list(value), do: ["l", encode_list(value), "e"]

  defp encode(value) when is_tuple(value),
    do: ["u", Enum.map(Tuple.to_list(value), &encode/1), "e"]

  defp encode(%module{} = struct) do
    case Jason.encode(struct) do
      {:ok, json} -> encode(Jason.decode!(json))
      {:error, _} -> ["S", inspect(module), encode(Map.from_struct(struct))]
    end
  rescue
    Protocol.UndefinedError -> ["S", inspect(module), encode(Map.from_struct(struct))]
  end

  defp encode(value) when is_map(value) do
    entries =
      value
      |> Enum.map(fn {key, val} -> {IO.iodata_to_binary(encode(key)), encode(val)} end)
      |> Enum.sort_by(&elem(&1, 0))
      |> Enum.map(fn {key, val} -> [key, val] end)

    ["m", entries, "e"]
  end

  defp encode(_opaque), do: "x"

  # Handles improper lists as well.
  defp encode_list([]), do: []
  defp encode_list([head | tail]) when is_list(tail), do: [encode(head) | encode_list(tail)]
  defp encode_list([head | tail]), do: [encode(head), "|", encode(tail)]
end
