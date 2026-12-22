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
