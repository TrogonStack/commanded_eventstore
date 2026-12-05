defmodule EventStore.Subscriptions.SubscriptionCatchUpTest do
  use EventStore.StorageCase

  alias EventStore.{EventFactory, RecordedEvent, UUID, Wait}
  alias EventStore.Subscriptions.Subscription
  alias EventStore.Subscriptions.Supervisor, as: SubscriptionsSupervisor
  alias TestEventStore, as: EventStore

  @listening_catch_up {SubscriptionsSupervisor, :catch_up, 1}

  describe "catch-up subscription" do
    test "should receive all existing events" do
      restart_event_store_with_config(enable_hard_deletes: false)

      subscription_name = UUID.uuid4()

      stream1_uuid = UUID.uuid4()
      stream2_uuid = UUID.uuid4()
      stream3_uuid = UUID.uuid4()
      stream4_uuid = UUID.uuid4()

      append_to_stream(stream1_uuid, 10)
      append_to_stream(stream2_uuid, 10)
      append_to_stream(stream3_uuid, 10)
      append_to_stream(stream4_uuid, 10)

      {:ok, subscription} = subscribe_to_all_streams(subscription_name, self(), buffer_size: 10)

      append_to_stream(stream1_uuid, 10, 10)

      receive_and_ack(subscription, stream1_uuid, 1)
      receive_and_ack(subscription, stream2_uuid, 11)
      receive_and_ack(subscription, stream3_uuid, 21)
      receive_and_ack(subscription, stream4_uuid, 31)

      append_to_stream(stream1_uuid, 10, 20)

      receive_and_ack(subscription, stream1_uuid, 41)
      receive_and_ack(subscription, stream1_uuid, 51)

      refute_receive {:events, _events}

      append_to_stream(stream1_uuid, 10, 30)
      receive_and_ack(subscription, stream1_uuid, 61)

      refute_receive {:events, _events}
    end

    test "should keep catching up when the checkpoint timer fires with events in-flight" do
      subscription_name = UUID.uuid4()

      stream1_uuid = UUID.uuid4()
      stream2_uuid = UUID.uuid4()
      stream3_uuid = UUID.uuid4()
      stream4_uuid = UUID.uuid4()

      append_to_stream(stream1_uuid, 10)
      append_to_stream(stream2_uuid, 10)
      append_to_stream(stream3_uuid, 10)

      {:ok, subscription} =
        subscribe_to_all_streams(subscription_name, self(),
          buffer_size: 1,
          max_size: 10,
          checkpoint_after: 25,
          checkpoint_threshold: 100
        )

      # Acknowledging the first event arms the checkpoint timer
      receive_and_ack_one(subscription, stream1_uuid, 1)

      # An event appended while catching up is tracked as received, but not sent
      append_to_stream(stream4_uuid, 1)

      # Let the checkpoint timer fire while the read batch is still being drained
      Process.sleep(100)

      for event_number <- 2..10, do: receive_and_ack_one(subscription, stream1_uuid, event_number)

      append_to_stream(stream4_uuid, 1, 1)

      for event_number <- 11..20,
          do: receive_and_ack_one(subscription, stream2_uuid, event_number)

      for event_number <- 21..30,
          do: receive_and_ack_one(subscription, stream3_uuid, event_number)

      for event_number <- 31..32,
          do: receive_and_ack_one(subscription, stream4_uuid, event_number)

      refute_receive {:events, _events}
    end

    test "should receive events from soft deleted streams" do
      restart_event_store_with_config(enable_hard_deletes: false)

      subscription_name = UUID.uuid4()

      stream1_uuid = UUID.uuid4()
      stream2_uuid = UUID.uuid4()
      stream3_uuid = UUID.uuid4()
      stream4_uuid = UUID.uuid4()

      append_to_stream(stream1_uuid, 10)
      append_to_stream(stream2_uuid, 10)
      append_to_stream(stream3_uuid, 10)
      append_to_stream(stream4_uuid, 10)

      :ok = EventStore.delete_stream(stream2_uuid, 10, :soft)

      {:ok, subscription} = subscribe_to_all_streams(subscription_name, self(), buffer_size: 10)

      append_to_stream(stream1_uuid, 10, 10)

      receive_and_ack(subscription, stream1_uuid, 1)
      receive_and_ack(subscription, stream2_uuid, 11)
      receive_and_ack(subscription, stream3_uuid, 21)
      receive_and_ack(subscription, stream4_uuid, 31)

      append_to_stream(stream1_uuid, 10, 20)

      receive_and_ack(subscription, stream1_uuid, 41)
      receive_and_ack(subscription, stream1_uuid, 51)

      refute_receive {:events, _events}

      append_to_stream(stream1_uuid, 10, 30)
      receive_and_ack(subscription, stream1_uuid, 61)

      refute_receive {:events, _events}
    end

    test "should skip events from hard deleted streams" do
      restart_event_store_with_config(enable_hard_deletes: true)

      subscription_name = UUID.uuid4()

      stream1_uuid = UUID.uuid4()
      stream2_uuid = UUID.uuid4()
      stream3_uuid = UUID.uuid4()
      stream4_uuid = UUID.uuid4()

      append_to_stream(stream1_uuid, 10)
      append_to_stream(stream2_uuid, 10)
      append_to_stream(stream3_uuid, 10)
      append_to_stream(stream4_uuid, 10)

      :ok = EventStore.delete_stream(stream2_uuid, 10, :hard)

      {:ok, subscription} = subscribe_to_all_streams(subscription_name, self(), buffer_size: 10)

      append_to_stream(stream1_uuid, 10, 10)

      receive_and_ack(subscription, stream1_uuid, 1)
      receive_and_ack(subscription, stream3_uuid, 21)
      receive_and_ack(subscription, stream4_uuid, 31)

      append_to_stream(stream1_uuid, 10, 20)

      receive_and_ack(subscription, stream1_uuid, 41)
      receive_and_ack(subscription, stream1_uuid, 51)

      refute_receive {:events, _events}

      append_to_stream(stream1_uuid, 10, 30)

      receive_and_ack(subscription, stream1_uuid, 61)

      refute_receive {:events, _events}
    end
  end

  describe "hard deleted latest event received while waiting for acks" do
    setup do
      restart_event_store_with_config(enable_hard_deletes: true)
    end

    test "should settle as subscribed once acked when the subscription was at max capacity" do
      stream1_uuid = UUID.uuid4()
      stream2_uuid = UUID.uuid4()
      stream3_uuid = UUID.uuid4()

      {:ok, subscription} =
        subscribe_to_all_streams(UUID.uuid4(), self(), buffer_size: 1, max_size: 1)

      append_to_stream(stream1_uuid, 1)
      assert_receive {:events, [%RecordedEvent{event_number: 1} = first]}

      append_to_stream(stream2_uuid, 1)
      wait_until(fn -> fsm(subscription).state == :max_capacity end)

      # Only recorded as received, since the subscription is at capacity.
      append_to_stream(stream3_uuid, 1)
      wait_until(fn -> fsm(subscription).data.last_received == 3 end)

      :ok = EventStore.delete_stream(stream3_uuid, 1, :hard)

      :ok = Subscription.ack(subscription, first)
      assert_receive {:events, [%RecordedEvent{event_number: 2} = second]}
      :ok = Subscription.ack(subscription, second)

      wait_until(fn -> fsm(subscription).state == :subscribed end)

      append_to_stream(stream1_uuid, 1, 1)
      assert_receive {:events, [%RecordedEvent{event_number: 4}]}
    end
  end

  describe "hard deleted latest event received while catching up" do
    setup do
      restart_event_store_with_config(enable_hard_deletes: true)
    end

    test "should settle as subscribed once acked" do
      for _ <- 1..3, do: append_to_stream(UUID.uuid4(), 1)

      {:ok, subscription} =
        EventStore.subscribe_to_all_streams(UUID.uuid4(), self(),
          buffer_size: 1,
          start_from: 0
        )

      assert_receive {:events, [%RecordedEvent{event_number: 1} = first]}
      wait_until(fn -> fsm(subscription).state == :catching_up end)

      # Only recorded as received, since the subscription is still catching up.
      deleted_uuid = UUID.uuid4()
      append_to_stream(deleted_uuid, 1)
      wait_until(fn -> fsm(subscription).data.last_received == 4 end)

      :ok = EventStore.delete_stream(deleted_uuid, 1, :hard)

      :ok = Subscription.ack(subscription, first)

      for number <- 2..3 do
        assert_receive {:events, [%RecordedEvent{event_number: ^number} = event]}
        :ok = Subscription.ack(subscription, event)
      end

      wait_until(fn -> fsm(subscription).state == :subscribed end)

      append_to_stream(UUID.uuid4(), 1)
      assert_receive {:events, [%RecordedEvent{event_number: 5}]}
    end
  end

  defp fsm(subscription) do
    %Subscription{subscription: fsm} = :sys.get_state(subscription)
    fsm
  end

  defp wait_until(fun, attempts \\ 100) do
    cond do
      fun.() ->
        :ok

      attempts == 0 ->
        flunk("condition was not met in time")

      true ->
        Process.sleep(20)
        wait_until(fun, attempts - 1)
    end
  end

  defp assert_last_ack(subscription, expected_ack) do
    last_seen = Subscription.last_seen(subscription)

    assert last_seen == expected_ack
  end

  defp append_to_stream(stream_uuid, event_count, expected_version \\ 0) do
    events = EventFactory.create_events(event_count)

    :ok = EventStore.append_to_stream(stream_uuid, expected_version, events)
  end

  # Subscribe to all streams and wait for the subscription to be subscribed.
  defp subscribe_to_all_streams(subscription_name, subscriber, opts) do
    {:ok, subscription} = EventStore.subscribe_to_all_streams(subscription_name, subscriber, opts)

    assert_receive {:subscribed, ^subscription}

    {:ok, subscription}
  end

  def receive_and_ack(subscription, expected_stream_uuid, expected_intial_event_number) do
    assert_receive {:events, received_events}
    assert length(received_events) == 10

    received_events
    |> Enum.with_index(expected_intial_event_number)
    |> Enum.each(fn {event, expected_event_number} ->
      %RecordedEvent{event_number: event_number} = event

      assert event_number == expected_event_number
      assert event.stream_uuid == expected_stream_uuid
    end)

    :ok = Subscription.ack(subscription, received_events)

    assert_last_ack(subscription, expected_intial_event_number + 9)
  end

  defp receive_and_ack_one(subscription, expected_stream_uuid, expected_event_number) do
    assert_receive {:events, [%RecordedEvent{} = event]}

    assert event.event_number == expected_event_number
    assert event.stream_uuid == expected_stream_uuid

    :ok = Subscription.ack(subscription, event)
  end

  # Once listening, the restarted listener asks every subscription to catch up. A subscription
  # started before then would get that request in the middle of the test.
  defp restart_event_store_with_config(config) do
    stop_supervised!(TestEventStore)

    :erlang.trace_pattern(@listening_catch_up, true, [:call_count])

    try do
      start_supervised!({TestEventStore, config})

      Wait.until(5_000, fn ->
        assert {:call_count, count} = :erlang.trace_info(@listening_catch_up, :call_count)
        assert count > 0
      end)
    after
      :erlang.trace_pattern(@listening_catch_up, false, [:call_count])
    end

    :ok
  end
end
