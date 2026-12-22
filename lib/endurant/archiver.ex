defmodule Endurant.Archiver do
  @moduledoc false

  @type archive_batch_item :: %{
          required(:execution) => map(),
          required(:events) => [map()]
        }

  @callback init(endurant_migration_version :: non_neg_integer(), opts :: keyword()) ::
              :ok | {:error, term()}

  @doc """
  Archives a batch with at-least-once delivery. A crash before Endurant records
  delivery can repeat a successful callback. Backends must handle duplicates
  idempotently, for example by deduplicating on execution ID.
  """
  @callback archive(
              batch :: [archive_batch_item()],
              endurant_migration_version :: non_neg_integer(),
              opts :: keyword()
            ) ::
              :ok | {:error, term()}
end
