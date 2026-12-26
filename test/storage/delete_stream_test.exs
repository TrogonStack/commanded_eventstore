defmodule EventStore.Storage.DeleteStreamTest do
  use EventStore.StorageCase

  alias EventStore.{EventFactory, Storage, UUID}

  test "hard delete retains the three-argument Storage API", %{conn: conn, schema: schema} do
    stream_uuid = UUID.uuid4()

    assert :ok = TestEventStore.append_to_stream(stream_uuid, 0, EventFactory.create_events(1))
    assert {:ok, %{stream_id: stream_id}} = TestEventStore.stream_info(stream_uuid)

    assert {:ok, :ok} =
             Postgrex.transaction(conn, fn transaction ->
               Postgrex.query!(
                 transaction,
                 "SET LOCAL eventstore.enable_hard_deletes TO 'on'",
                 []
               )

               Storage.hard_delete_stream(transaction, stream_id, schema: schema)
             end)

    assert {:error, :stream_not_found} =
             TestEventStore.read_stream_forward(stream_uuid, 0, 1)
  end
end
