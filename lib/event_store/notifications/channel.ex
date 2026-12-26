defmodule EventStore.Notifications.Channel do
  @moduledoc false

  def deleted_stream(schema) when byte_size(schema) <= 47,
    do: schema <> ".deleted_streams"

  def deleted_stream(schema), do: schema <> ".delete"
end
