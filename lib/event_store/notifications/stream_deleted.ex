defmodule EventStore.Notifications.StreamDeleted do
  @moduledoc """
  A notification, received from PostgreSQL's `LISTEN/NOTIFY` mechanism, that a stream has been
  hard deleted.

  The payload is the deleted stream's ID.
  """

  alias EventStore.Notifications.StreamDeleted

  defstruct [:stream_id]

  def new(payload) do
    {stream_id, ""} = Integer.parse(payload)

    %StreamDeleted{stream_id: stream_id}
  end
end
