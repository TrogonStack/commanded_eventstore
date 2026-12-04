defmodule EventStore.Subscriptions.SubscriptionCatchUpBackoffTest do
  use EventStore.StorageCase

  import ExUnit.CaptureLog

  alias EventStore.{EventFactory, Storage, UUID}
  alias EventStore.Storage.Lock
  alias EventStore.Subscriptions.{SubscriptionFsm, SubscriptionState}

  setup context do
    stream_uuid = UUID.uuid4()
    subscription_name = UUID.uuid4()

    {:ok, %Storage.Subscription{subscription_id: subscription_id}} =
      Storage.subscribe_to_stream(context.conn, stream_uuid, subscription_name,
        schema: context.schema
      )

    {:ok, %Lock.Lease{token: fencing_token}} =
      Lock.claim_subscription_lock(context.conn, subscription_id, schema: context.schema)

    on_exit(fn ->
      :ok = Lock.unlock(context.conn, subscription_id, schema: context.schema)
    end)

    [
      stream_uuid: stream_uuid,
      subscription_name: subscription_name,
      subscription_id: subscription_id,
      fencing_token: fencing_token
    ]
  end

  describe "the delay between failed catch up reads" do
    test "arms the retry for the whole computed delay", context do
      fsm =
        fsm(context, state: :request_catch_up, schema: "no_such_schema", retry_interval: 5_000)

      # The fifth failed read waits 1 600ms
      fifth = fail_again(SubscriptionFsm.catch_up(fsm), 4)

      assert %SubscriptionFsm{data: %SubscriptionState{retry_timer_ref: ref}} = fifth
      remaining = Process.read_timer(ref)
      assert is_integer(remaining) and remaining > 1_000
      Process.cancel_timer(ref)
    end

    test "keeps doubling beyond the fifth failure up to the retry interval", context do
      fsm =
        fsm(context, state: :request_catch_up, schema: "no_such_schema", retry_interval: 60_000)

      {delays, last} =
        Enum.map_reduce(1..8, nil, fn attempt, current ->
          log =
            capture_log([level: :warning], fn ->
              send(self(), {:failed, next_failure(fsm, current)})
            end)

          assert_received {:failed, failed}
          [_, delay] = Regex.run(~r/retrying in (\d+)ms/, log)
          {{attempt, String.to_integer(delay)}, failed}
        end)

      assert delays == [
               {1, 100},
               {2, 200},
               {3, 400},
               {4, 800},
               {5, 1_600},
               {6, 3_200},
               {7, 6_400},
               {8, 12_800}
             ]

      %SubscriptionFsm{data: %SubscriptionState{retry_timer_ref: ref}} = last
      remaining = Process.read_timer(ref)
      assert is_integer(remaining) and remaining > 6_400
      Process.cancel_timer(ref)
    end

    test "arms a non-zero retry when the pool is starved", context do
      %{conn: conn} = context

      fsm = fsm(context, state: :request_catch_up, retry_interval: 5_000, query_timeout: 100)
      test_pid = self()

      holder =
        Task.async(fn ->
          Postgrex.transaction(conn, fn _held ->
            send(test_pid, :connection_held)
            receive do: (:release -> :ok)
          end)
        end)

      assert_receive :connection_held, 5_000

      assert %SubscriptionFsm{data: %SubscriptionState{retry_timer_ref: ref}} =
               SubscriptionFsm.catch_up(fsm)

      remaining = Process.read_timer(ref)
      assert is_integer(remaining) and remaining > 20
      Process.cancel_timer(ref)

      send(holder.pid, :release)
      assert {:ok, :ok} = Task.await(holder)
    end
  end

  describe "the failure count after a catch up read succeeds" do
    test "resets when it finds no events while more are known to exist", context do
      :ok = TestEventStore.append_to_stream(context.stream_uuid, 0, EventFactory.create_events(3))

      failed = failing_fsm(context)
      %SubscriptionFsm{data: %SubscriptionState{retry_timer_ref: ref}} = failed
      assert %SubscriptionState{retry_attempt: 1} = failed.data

      # Everything stored was sent, but more was received: last_sent != last_received
      recovered =
        failed |> recover_schema(context) |> put_data(last_sent: 3, last_ack: 3, last_received: 5)

      assert %SubscriptionFsm{state: :request_catch_up, data: %SubscriptionState{} = data} =
               SubscriptionFsm.retry_catch_up(recovered, ref)

      assert data.retry_attempt == 0
    end

    test "resets when events were delivered but acknowledgements are still awaited", context do
      :ok = TestEventStore.append_to_stream(context.stream_uuid, 0, EventFactory.create_events(3))

      failed = failing_fsm(context, buffer_size: 1)
      %SubscriptionFsm{data: %SubscriptionState{retry_timer_ref: ref}} = failed

      assert %SubscriptionFsm{state: :catching_up, data: %SubscriptionState{} = data} =
               failed |> recover_schema(context) |> SubscriptionFsm.retry_catch_up(ref)

      assert data.queue_size > 0
      assert data.retry_attempt == 0
    end
  end

  defp next_failure(fsm, nil), do: SubscriptionFsm.catch_up(fsm)

  defp next_failure(
         _fsm,
         %SubscriptionFsm{data: %SubscriptionState{retry_timer_ref: ref}} = failed
       ) do
    SubscriptionFsm.retry_catch_up(failed, ref)
  end

  defp fail_again(fsm, 0), do: fsm

  defp fail_again(%SubscriptionFsm{data: %SubscriptionState{retry_timer_ref: ref}} = fsm, times) do
    fsm |> SubscriptionFsm.retry_catch_up(ref) |> fail_again(times - 1)
  end

  defp failing_fsm(context, opts \\ []) do
    context
    |> fsm(state: :request_catch_up, schema: "no_such_schema", retry_interval: 60_000)
    |> SubscriptionFsm.connect_subscriber(self(),
      buffer_size: Keyword.get(opts, :buffer_size, 10)
    )
    |> SubscriptionFsm.catch_up()
  end

  defp recover_schema(%SubscriptionFsm{} = fsm, context),
    do: put_data(fsm, schema: context.schema)

  defp put_data(%SubscriptionFsm{data: %SubscriptionState{} = data} = fsm, fields),
    do: %SubscriptionFsm{fsm | data: struct!(data, fields)}

  defp fsm(context, overrides) do
    data = %SubscriptionState{
      conn: context.conn,
      schema: Keyword.get(overrides, :schema, context.schema),
      stream_uuid: context.stream_uuid,
      subscription_name: context.subscription_name,
      subscription_id: context.subscription_id,
      fencing_token: context.fencing_token,
      last_ack: 0,
      checkpoints_pending: 0,
      checkpoint_after: 0,
      checkpoint_threshold: 100,
      retry_interval: Keyword.get(overrides, :retry_interval, 60_000),
      query_timeout: Keyword.get(overrides, :query_timeout, 15_000),
      event_store: TestEventStore,
      serializer: context.serializer,
      correlation_id_type: context.correlation_id_type,
      causation_id_type: context.causation_id_type,
      max_size: 1_000,
      last_received: 0,
      last_sent: 0,
      transient: false
    }

    %SubscriptionFsm{state: Keyword.get(overrides, :state, :subscribed), data: data}
  end
end
