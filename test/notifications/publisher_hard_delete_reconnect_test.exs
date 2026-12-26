defmodule EventStore.Notifications.PublisherHardDeleteReconnectTest do
  use EventStore.StorageCase

  import EventStore.PublisherHelpers

  alias EventStore.{ListenerHelpers, TcpProxy, UUID, Wait}
  alias EventStore.Notifications.Publisher
  alias TestEventStore, as: EventStore

  @store :publisher_hard_delete_reconnect_store
  @publisher Module.concat([@store, Publisher])

  setup %{config: config, conn: conn} do
    proxy =
      start_supervised!(
        {TcpProxy, {Keyword.fetch!(config, :hostname), Keyword.fetch!(config, :port)}}
      )

    application_name = ListenerHelpers.unique_application_name("publisher_hard_delete_reconnect")

    start_supervised!(
      {TestEventStore,
       name: @store,
       enable_hard_deletes: true,
       session_mode_pool: [
         port: TcpProxy.port(proxy),
         idle_interval: 100,
         parameters: [application_name: application_name]
       ]}
    )

    ListenerHelpers.await_listening(conn, application_name)
    wait_until_publishing(@store, TestEventStore)

    [proxy: proxy, application_name: application_name]
  end

  test "lost delete notification during reconnect does not publish cached events", %{
    conn: conn,
    proxy: proxy,
    application_name: application_name
  } do
    deleted = UUID.uuid4()
    other = UUID.uuid4()

    all_collector = start_collector("$all", @store)
    deleted_collector = start_collector(deleted, @store)
    held = hold_broadcast_of("$all", "hold", @store)

    :ok = :sys.suspend(@publisher)
    append(other, ["hold"])
    append(deleted, ["d1"])
    append(other, ["last"])
    :ok = :sys.resume(@publisher)

    assert_receive {:holding, ^held, publisher}, 5_000

    :ok = TcpProxy.blackhole(proxy)
    terminate_listener(conn, application_name)

    :ok = EventStore.delete_stream(deleted, :any_version, :hard, name: @store)

    :ok = TcpProxy.forward(proxy)

    Wait.until(10_000, fn ->
      assert %Postgrex.Result{rows: [[true]]} =
               Postgrex.query!(
                 conn,
                 "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = $1 AND state = 'idle')",
                 [application_name]
               )
    end)

    send(publisher, {:release, held})

    await_last(all_collector, [other])
    :sys.get_state(@publisher)

    assert deleted_collector |> received_events() |> labels() == []
    assert all_collector |> received_events() |> labels() == ["hold", "last"]
  end

  defp terminate_listener(conn, application_name) do
    %Postgrex.Result{rows: rows} =
      Postgrex.query!(
        conn,
        "SELECT pid FROM pg_stat_activity WHERE application_name = $1",
        [application_name]
      )

    assert rows != []

    for [pid] <- rows do
      assert %Postgrex.Result{rows: [[true]]} =
               Postgrex.query!(conn, "SELECT pg_terminate_backend($1)", [pid])
    end

    Wait.until(fn ->
      assert %Postgrex.Result{rows: [[false]]} =
               Postgrex.query!(
                 conn,
                 "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = $1)",
                 [application_name]
               )
    end)
  end
end
