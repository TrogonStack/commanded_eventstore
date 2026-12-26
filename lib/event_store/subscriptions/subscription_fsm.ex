defmodule EventStore.Subscriptions.SubscriptionFsm do
  @moduledoc false

  alias EventStore.{AdvisoryLocks, PubSub, RecordedEvent, Storage, Telemetry}
  alias EventStore.Streams.Stream
  alias EventStore.Subscriptions.{SubscriptionState, Subscriber}

  require Logger

  defstruct state: :initial, data: %SubscriptionState{}

  def new(stream_uuid, subscription_name, opts) do
    %__MODULE__{
      data: %SubscriptionState{
        conn: Keyword.fetch!(opts, :conn),
        event_store: Keyword.fetch!(opts, :event_store),
        stream_uuid: stream_uuid,
        subscription_name: subscription_name,
        serializer: Keyword.fetch!(opts, :serializer),
        schema: Keyword.fetch!(opts, :schema),
        correlation_id_type: Keyword.get(opts, :correlation_id_type, "uuid"),
        causation_id_type: Keyword.get(opts, :causation_id_type, "uuid"),
        start_from: opts[:start_from] || 0,
        mapper: opts[:mapper],
        selector: opts[:selector],
        partition_by: opts[:partition_by],
        buffer_size: opts[:buffer_size] || 1,
        buffer_flush_after: opts[:buffer_flush_after] || 0,
        checkpoint_after: opts[:checkpoint_after] || 0,
        checkpoint_threshold: opts[:checkpoint_threshold] || 1,
        retry_interval: Keyword.fetch!(opts, :retry_interval),
        query_timeout: opts[:query_timeout] || 15_000,
        checkout_opts: Keyword.get(opts, :checkout_opts, []),
        telemetry_metadata: Keyword.get(opts, :telemetry_metadata, %{}),
        max_size: opts[:max_size] || 1_000,
        transient: Keyword.get(opts, :transient, false)
      }
    }
  end

  # The main flow between states in this finite state machine is:
  #
  #   initial -> request_catch_up -> catching_up -> subscribed
  #

  def subscribe(
        %__MODULE__{
          state: :initial,
          data: %SubscriptionState{transient: true} = data
        } = fsm
      ) do
    data = SubscriptionState.reset_event_tracking(data)

    with :ok <- subscribe_to_events(data) do
      last_seen = data.start_from

      data = %SubscriptionState{
        data
        | last_received: last_seen,
          last_sent: last_seen,
          last_ack: last_seen
      }

      notify_subscribed(data)

      %__MODULE__{fsm | state: :request_catch_up, data: data}
    else
      _ ->
        # Failed to subscribe to stream, retry after delay
        %__MODULE__{fsm | state: :initial, data: data}
    end
  end

  def subscribe(%__MODULE__{state: :initial, data: %SubscriptionState{} = data} = fsm) do
    data = SubscriptionState.reset_event_tracking(data)

    with {:ok, subscription} <- create_subscription(data),
         {:ok, %AdvisoryLocks.Lease{} = lease} <-
           try_acquire_subscription_lock(data, subscription),
         :ok <- subscribe_to_events(data) do
      %Storage.Subscription{subscription_id: subscription_id} = subscription
      %AdvisoryLocks.Lease{ref: lock_ref, token: token, last_seen: last_seen} = lease

      last_seen = last_seen || 0

      data = %SubscriptionState{
        data
        | subscription_id: subscription_id,
          lock_ref: lock_ref,
          fencing_token: token,
          last_received: last_seen,
          last_sent: last_seen,
          last_ack: last_seen
      }

      notify_subscribed(data)

      %__MODULE__{fsm | state: :request_catch_up, data: data}
    else
      _ ->
        # Failed to subscribe to stream, retry after delay
        %__MODULE__{fsm | state: :initial, data: data}
    end
  end

  # Attempt to subscribe
  def subscribe(%__MODULE__{state: :disconnected, data: %SubscriptionState{} = data} = fsm) do
    with {:ok, subscription} <- create_subscription(data),
         {:ok, %AdvisoryLocks.Lease{} = lease} <-
           try_acquire_subscription_lock(data, subscription) do
      %Storage.Subscription{subscription_id: subscription_id} = subscription
      %AdvisoryLocks.Lease{ref: lock_ref, token: token, last_seen: last_seen} = lease

      last_ack = last_seen || 0
      %SubscriptionState{last_received: last_received} = data

      data = %SubscriptionState{
        data
        | subscription_id: subscription_id,
          lock_ref: lock_ref,
          fencing_token: token,
          last_received: max(last_received, last_ack),
          last_sent: last_ack,
          last_ack: last_ack
      }

      %__MODULE__{fsm | state: :request_catch_up, data: data}
    else
      _ ->
        %__MODULE__{fsm | state: :disconnected, data: data}
    end
  end

  def subscribe(%__MODULE__{data: %SubscriptionState{}} = fsm), do: fsm

  def catch_up(%__MODULE__{state: :request_catch_up, data: %SubscriptionState{} = data} = fsm) do
    catch_up_from_stream(fsm, data)
  end

  def catch_up(%__MODULE__{state: :subscribed, data: %SubscriptionState{} = data} = fsm) do
    %__MODULE__{fsm | state: :request_catch_up, data: data}
  end

  # A catch-up request is a reason to try again now rather than wait out a failed read's retry.
  def catch_up(
        %__MODULE__{state: :catching_up, data: %SubscriptionState{retry_timer_ref: ref} = data} =
          fsm
      )
      when is_reference(ref) do
    catch_up_from_stream(fsm, cancel_retry(data))
  end

  def catch_up(%__MODULE__{data: %SubscriptionState{}} = fsm), do: fsm

  # A retry already in the mailbox when an early read armed the next one must not start a second retry.
  def retry_catch_up(
        %__MODULE__{state: :catching_up, data: %SubscriptionState{retry_timer_ref: ref} = data} =
          fsm,
        ref
      )
      when is_reference(ref) do
    catch_up_from_stream(fsm, %SubscriptionState{data | retry_timer_ref: nil})
  end

  def retry_catch_up(%__MODULE__{} = fsm, _ref), do: fsm

  def ack(
        %__MODULE__{state: :request_catch_up, data: %SubscriptionState{} = data} = fsm,
        ack,
        subscriber
      ) do
    with {:ok, data} <- ack_events(data, ack, subscriber) do
      catch_up_from_stream(fsm, data)
    else
      reply -> {reply, fsm}
    end
  end

  # A failed read already has a retry pending, so an ack must not start another one.
  def ack(
        %__MODULE__{state: :catching_up, data: %SubscriptionState{retry_timer_ref: ref} = data} =
          fsm,
        ack,
        subscriber
      )
      when is_reference(ref) do
    with {:ok, data} <- ack_events(data, ack, subscriber) do
      %__MODULE__{fsm | state: :catching_up, data: data}
    else
      reply -> {reply, fsm}
    end
  end

  def ack(
        %__MODULE__{state: :catching_up, data: %SubscriptionState{} = data} = fsm,
        ack,
        subscriber
      ) do
    with {:ok, data} <- ack_events(data, ack, subscriber) do
      catch_up_from_stream(fsm, data)
    else
      reply -> {reply, fsm}
    end
  end

  def ack(
        %__MODULE__{state: :subscribed, data: %SubscriptionState{} = data} = fsm,
        ack,
        subscriber
      ) do
    with {:ok, data} <- ack_events(data, ack, subscriber) do
      %__MODULE__{fsm | state: :subscribed, data: data}
    else
      reply -> {reply, fsm}
    end
  end

  def ack(
        %__MODULE__{state: :max_capacity, data: %SubscriptionState{} = data} = fsm,
        ack,
        subscriber
      ) do
    with {:ok, data} <- ack_events(data, ack, subscriber) do
      if empty_queue?(data) do
        # No further pending events so catch up with any unseen.
        %__MODULE__{fsm | state: :request_catch_up, data: data}
      else
        # Pending events remain, wait until subscriber ack's.
        data = restart_timers_for_pending_partitions(data)
        %__MODULE__{fsm | state: :max_capacity, data: data}
      end
    else
      reply -> {reply, fsm}
    end
  end

  def ack(%__MODULE__{data: %SubscriptionState{} = data} = fsm, ack, subscriber_pid) do
    %SubscriptionState{subscribers: subscribers} = data

    case subscriber_by_pid(subscribers, subscriber_pid) do
      {:ok, subscriber} ->
        subscriber = Subscriber.discard_superseded(subscriber, ack)
        subscribers = Map.put(subscribers, subscriber_pid, subscriber)

        %__MODULE__{fsm | data: %SubscriptionState{data | subscribers: subscribers}}

      {:error, :unknown_subscriber} ->
        fsm
    end
  end

  def checkpoint(%__MODULE__{state: :request_catch_up, data: %SubscriptionState{} = data} = fsm) do
    %__MODULE__{fsm | state: :request_catch_up, data: persist_checkpoint(data)}
  end

  def checkpoint(%__MODULE__{state: :catching_up, data: %SubscriptionState{} = data} = fsm) do
    %__MODULE__{fsm | state: :catching_up, data: persist_checkpoint(data)}
  end

  def checkpoint(%__MODULE__{state: :subscribed, data: %SubscriptionState{} = data} = fsm) do
    %__MODULE__{fsm | state: :subscribed, data: persist_checkpoint(data)}
  end

  def checkpoint(%__MODULE__{state: :max_capacity, data: %SubscriptionState{} = data} = fsm) do
    %__MODULE__{fsm | state: :max_capacity, data: persist_checkpoint(data)}
  end

  def checkpoint(%__MODULE__{data: %SubscriptionState{}} = fsm), do: fsm

  # A subscription creates its own row when it subscribes, so deleting that row is the
  # subscription's to do as well.
  def delete(%__MODULE__{data: %SubscriptionState{} = data} = fsm) do
    %SubscriptionState{conn: conn, stream_uuid: stream_uuid, subscription_name: subscription_name} =
      data

    reply =
      Storage.Subscription.delete_subscription(
        conn,
        stream_uuid,
        subscription_name,
        query_opts(data)
      )

    case reply do
      # Nothing can remain pending once the row is gone, because a checkpoint has nothing left to
      # be written to. A row that is still there keeps whatever was pending for it.
      :ok ->
        {:ok,
         %__MODULE__{
           fsm
           | data: %SubscriptionState{data | checkpoints_pending: 0, checkpoint_unwritten: false}
         }}

      {:error, _error} ->
        {reply, fsm}
    end
  end

  # Notify events when subscribed
  def notify_events(
        %__MODULE__{state: :subscribed, data: %SubscriptionState{} = data} = fsm,
        events
      ) do
    %SubscriptionState{last_received: last_received} = data

    expected_event = last_received + 1

    case first_event_number(events) do
      past when past < expected_event ->
        Logger.debug(describe(data) <> " received past event(s), ignoring")

        # Ignore already seen events
        %__MODULE__{fsm | state: :subscribed, data: data}

      future when future > expected_event ->
        Logger.debug(describe(data) <> " received unexpected event(s), requesting catch up")

        # Missed event(s), request catch-up with any unseen events from storage
        %__MODULE__{fsm | state: :request_catch_up, data: data}

      ^expected_event ->
        Logger.debug(describe(data) <> " is enqueueing #{length(events)} event(s)")

        # Subscriber is up-to-date, so enqueue events to send
        data =
          data
          |> enqueue_events(events)
          |> notify_subscribers()

        if over_capacity?(data) do
          # Too many pending events, must wait for these to be processed.
          %__MODULE__{fsm | state: :max_capacity, data: data}
        else
          # Remain subscribed, waiting for subscriber to ack already sent events.
          %__MODULE__{fsm | state: :subscribed, data: data}
        end
    end
  end

  # While a failed read has a retry pending, new events are only recorded: the retry reads them,
  # so a busy stream cannot turn every notification into another failing read.
  # Ignore notify events unless subscribed
  def notify_events(%__MODULE__{data: %SubscriptionState{} = data} = fsm, events) do
    %__MODULE__{fsm | data: track_last_received(data, events)}
  end

  def flush_buffer(
        %__MODULE__{data: %SubscriptionState{buffer_timers: buffer_timers}} = fsm,
        partition_key,
        timer_ref
      )
      when is_reference(timer_ref) do
    case Map.fetch(buffer_timers, partition_key) do
      {:ok, ^timer_ref} -> flush_current_buffer(fsm, partition_key)
      _ -> fsm
    end
  end

  defp flush_current_buffer(
         %__MODULE__{state: state, data: %SubscriptionState{} = data} = fsm,
         partition_key
       )
       when state in [:subscribed, :max_capacity] do
    data =
      data
      |> clear_partition_timer(partition_key)
      |> flush_partition_on_timeout(partition_key)

    %__MODULE__{fsm | data: data}
  end

  defp flush_current_buffer(%__MODULE__{data: %SubscriptionState{} = data} = fsm, partition_key) do
    %__MODULE__{fsm | data: clear_partition_timer(data, partition_key)}
  end

  def connect_subscriber(
        %__MODULE__{state: state, data: %SubscriptionState{} = data} = fsm,
        subscriber,
        opts
      ) do
    data =
      data
      |> monitor_subscriber(subscriber, opts)
      |> notify_subscribers()

    unless state == :initial do
      notify_subscribed(subscriber)
    end

    %__MODULE__{fsm | data: data}
  end

  def disconnect(
        %__MODULE__{data: %SubscriptionState{lock_ref: lock_ref} = data} = fsm,
        lock_ref
      ) do
    data =
      %SubscriptionState{data | lock_ref: nil, fencing_token: nil}
      |> SubscriptionState.reset_event_tracking()
      |> purge_in_flight_events()
      # A retry left over from before the lock was lost would hold back acks after reconnecting.
      |> cancel_retry()
      |> reset_retry_attempt()

    %__MODULE__{fsm | state: :disconnected, data: data}
  end

  def disconnect(%__MODULE__{} = fsm, _lock_ref), do: fsm

  def unsubscribe(
        %__MODULE__{state: :unsubscribed, data: %SubscriptionState{}} = fsm,
        _subscriber
      ) do
    fsm
  end

  def unsubscribe(%__MODULE__{data: %SubscriptionState{} = data} = fsm, pid) do
    data =
      data
      |> remove_subscriber(pid)
      |> notify_subscribers()

    case has_subscribers?(data) do
      true ->
        %__MODULE__{fsm | data: data}

      false ->
        %__MODULE__{fsm | state: :unsubscribed, data: persist_checkpoint(data)}
    end
  end

  defp create_subscription(%SubscriptionState{} = data) do
    %SubscriptionState{
      conn: conn,
      start_from: start_from,
      stream_uuid: stream_uuid,
      subscription_name: subscription_name
    } = data

    Storage.Subscription.subscribe_to_stream(
      conn,
      stream_uuid,
      subscription_name,
      start_from,
      query_opts(data)
    )
  end

  defp try_acquire_subscription_lock(
         %SubscriptionState{} = data,
         %Storage.Subscription{} = subscription
       ) do
    %Storage.Subscription{subscription_id: subscription_id} = subscription
    %SubscriptionState{event_store: event_store, query_timeout: timeout} = data

    server = Module.concat(event_store, AdvisoryLocks)

    AdvisoryLocks.try_subscription_lock(server, subscription_id, timeout)
  end

  defp subscribe_to_events(%SubscriptionState{} = data) do
    %SubscriptionState{event_store: event_store, stream_uuid: stream_uuid} = data

    PubSub.subscribe(event_store, stream_uuid)
  end

  defp monitor_subscriber(%SubscriptionState{} = data, pid, opts) when is_pid(pid) do
    %SubscriptionState{subscribers: subscribers, buffer_size: buffer_size} = data

    subscriber = %Subscriber{
      pid: pid,
      ref: Process.monitor(pid),
      buffer_size: Keyword.get(opts, :buffer_size, buffer_size)
    }

    %SubscriptionState{data | subscribers: Map.put(subscribers, pid, subscriber)}
  end

  defp remove_subscriber(%SubscriptionState{subscribers: subscribers} = data, subscriber_pid)
       when is_pid(subscriber_pid) do
    case subscriber_by_pid(subscribers, subscriber_pid) do
      {:ok, %Subscriber{} = subscriber} ->
        %Subscriber{in_flight: in_flight} = subscriber

        # Prepend in-flight events sent to the removed subscriber back into the
        # pending queue so they can be sent to another available subscriber.

        data =
          in_flight
          |> Enum.sort_by(fn %RecordedEvent{event_number: event_number} -> -event_number end)
          |> Enum.reduce(data, fn event, data -> enqueue_event(data, event, &:queue.in_r/2) end)
          |> SubscriptionState.track_in_flight(in_flight)

        %SubscriptionState{data | subscribers: Map.delete(subscribers, subscriber_pid)}

      {:error, :unknown_subscriber} ->
        data
    end
  end

  defp has_subscribers?(%SubscriptionState{subscribers: subscribers}), do: subscribers != %{}

  # Notify all connected subscribers that this subscription has successfully subscribed.
  defp notify_subscribed(%SubscriptionState{subscribers: subscribers}) do
    for {pid, _subscriber} <- subscribers do
      notify_subscribed(pid)
    end

    :ok
  end

  defp notify_subscribed(subscriber) when is_pid(subscriber) do
    send(subscriber, {:subscribed, self()})
  end

  defp track_last_received(%SubscriptionState{} = data, events) when is_list(events) do
    track_last_received(data, last_event_number(events))
  end

  defp track_last_received(%SubscriptionState{} = data, event_number)
       when is_number(event_number) do
    %SubscriptionState{last_received: last_received} = data

    %SubscriptionState{data | last_received: max(last_received, event_number)}
  end

  defp track_sent(%SubscriptionState{} = data, event_number) do
    data
    |> SubscriptionState.track_last_sent(event_number)
    |> SubscriptionState.track_in_flight(event_number)
  end

  defp first_event_number([%RecordedEvent{event_number: event_number} | _]), do: event_number

  defp last_event_number([%RecordedEvent{event_number: event_number}]), do: event_number
  defp last_event_number([_event | events]), do: last_event_number(events)

  defp catch_up_from_stream(
         %__MODULE__{} = fsm,
         %SubscriptionState{queue_size: 0} = data
       ) do
    %SubscriptionState{last_sent: last_sent, last_received: last_received} = data

    case read_stream_forward(data) do
      {:ok, []} ->
        data = reset_retry_attempt(data)

        # An empty read means nothing at or before the latest received event is left to deliver:
        # event numbers are committed in order, so a received event that cannot be read was
        # hard deleted. Reading again would only loop until another event is appended.
        data = %SubscriptionState{data | last_sent: max(last_sent, last_received)}

        %__MODULE__{fsm | state: :subscribed, data: data}

      {:ok, events} ->
        data = reset_retry_attempt(data)

        data = data |> enqueue_events(events) |> notify_subscribers()

        if empty_queue?(data) do
          # Request next batch of events
          %__MODULE__{fsm | state: :request_catch_up, data: data}
        else
          # Wait until subscribers have ack'd in-flight events
          %__MODULE__{fsm | state: :catching_up, data: data}
        end

      {:error, :stream_deleted} ->
        # Don't allow subscriptions to deleted streams to receive any events
        %__MODULE__{fsm | state: :unsubscribed, data: data}

      {:error, :stream_not_found} ->
        data = reset_retry_attempt(data)

        # Allow subscriptions to streams which don't yet exist, but might be created later
        %__MODULE__{fsm | state: :subscribed, data: data}

      {:error, error} ->
        delay = retry_delay(data)

        Logger.warning(
          describe(data) <>
            " failed to catch up, retrying in #{delay}ms due to: " <> inspect(error)
        )

        # A failed read says nothing about the stream, so read again shortly
        data = %SubscriptionState{data | retry_attempt: data.retry_attempt + 1}

        %__MODULE__{fsm | state: :catching_up, data: schedule_retry(data, delay)}
    end
  end

  defp catch_up_from_stream(%__MODULE__{} = fsm, %SubscriptionState{} = data) do
    %__MODULE__{fsm | state: :catching_up, data: data}
  end

  @initial_retry_delay 100

  defp retry_delay(%SubscriptionState{retry_interval: retry_interval, retry_attempt: attempt}) do
    # Cap the exponent so a long outage never builds a huge number
    min(retry_interval, @initial_retry_delay * Integer.pow(2, min(attempt, 30)))
  end

  defp schedule_retry(%SubscriptionState{} = data, delay) do
    data = cancel_retry(data)

    retry_timer_ref = :erlang.start_timer(delay, self(), :retry_catch_up)

    %SubscriptionState{data | retry_timer_ref: retry_timer_ref}
  end

  defp reset_retry_attempt(%SubscriptionState{} = data),
    do: %SubscriptionState{data | retry_attempt: 0}

  defp cancel_retry(%SubscriptionState{retry_timer_ref: nil} = data), do: data

  defp cancel_retry(%SubscriptionState{retry_timer_ref: retry_timer_ref} = data) do
    Process.cancel_timer(retry_timer_ref)

    %SubscriptionState{data | retry_timer_ref: nil}
  end

  defp read_stream_forward(%SubscriptionState{} = data) do
    %SubscriptionState{
      conn: conn,
      serializer: serializer,
      stream_uuid: stream_uuid,
      last_sent: last_sent,
      max_size: max_size,
      correlation_id_type: correlation_id_type,
      causation_id_type: causation_id_type
    } = data

    Stream.read_stream_forward(
      conn,
      stream_uuid,
      last_sent + 1,
      max_size,
      query_opts(data,
        serializer: serializer,
        correlation_id_type: correlation_id_type,
        causation_id_type: causation_id_type
      )
    )
  end

  defp enqueue_events(%SubscriptionState{} = data, []), do: data

  defp enqueue_events(%SubscriptionState{} = data, [event | events]) do
    %SubscriptionState{acknowledged_event_numbers: acknowledged_event_numbers} = data
    %RecordedEvent{event_number: event_number} = event

    data =
      if selected?(event, data) do
        # Unfiltered event, enqueue to send to a subscriber
        enqueue_event(data, event)
      else
        # Filtered event, don't send to subscriber, but track it as ack'd.
        %SubscriptionState{
          data
          | acknowledged_event_numbers: MapSet.put(acknowledged_event_numbers, event_number)
        }
        |> track_sent(event_number)
      end

    data
    |> track_last_received(event_number)
    |> enqueue_events(events)
  end

  defp enqueue_event(%SubscriptionState{} = data, event, enqueue \\ &:queue.in/2) do
    %SubscriptionState{partitions: partitions, queue_size: queue_size} = data

    partition_key = partition_key(data, event)
    is_new_partition = not Map.has_key?(partitions, partition_key)

    partitions =
      partitions
      |> Map.put_new(partition_key, :queue.new())
      |> Map.update!(partition_key, fn pending_events -> enqueue.(event, pending_events) end)

    data = %SubscriptionState{data | partitions: partitions, queue_size: queue_size + 1}

    if is_new_partition do
      maybe_start_partition_timer(data, partition_key)
    else
      data
    end
  end

  def partition_key(%SubscriptionState{partition_by: nil}, %RecordedEvent{}), do: nil

  def partition_key(%SubscriptionState{partition_by: partition_by}, %RecordedEvent{} = event)
      when is_function(partition_by, 1),
      do: partition_by.(event)

  # Attempt to notify subscribers with any pending events. Partitions are
  # selected by peeking at the event number of their queue to ensure earlier
  # events are sent first.
  defp notify_subscribers(%SubscriptionState{partitions: partitions} = data) do
    partitions
    |> Enum.sort_by(fn {_partition_key, pending_events} -> peek_event_number(pending_events) end)
    |> Enum.reduce(data, fn {partition_key, _pending_events}, data ->
      notify_partition_subscriber(data, partition_key)
    end)
    |> checkpoint_acknowledged()
  end

  defp peek_event_number(pending_events) do
    case :queue.peek(pending_events) do
      {:value, %RecordedEvent{event_number: event_number}} -> event_number
      :empty -> nil
    end
  end

  defp notify_partition_subscriber(
         %SubscriptionState{} = data,
         partition_key,
         events_to_send \\ []
       ) do
    %SubscriptionState{
      partitions: partitions,
      subscribers: subscribers,
      queue_size: queue_size
    } = data

    with pending_events when not is_nil(pending_events) <- Map.get(partitions, partition_key),
         {{:value, event}, pending_events} <- :queue.out(pending_events),
         {:ok, subscriber} <- next_available_subscriber(data, partition_key) do
      %RecordedEvent{event_number: event_number} = event
      %Subscriber{pid: subscriber_pid} = subscriber

      subscriber = Subscriber.track_in_flight(subscriber, event, partition_key)

      {partitions, partition_emptied} =
        case :queue.is_empty(pending_events) do
          true -> {Map.delete(partitions, partition_key), true}
          false -> {Map.put(partitions, partition_key, pending_events), false}
        end

      data =
        %SubscriptionState{
          data
          | partitions: partitions,
            subscribers: Map.put(subscribers, subscriber_pid, subscriber),
            queue_size: max(queue_size - 1, 0)
        }
        |> track_sent(event_number)

      data = if partition_emptied, do: cancel_partition_timer(data, partition_key), else: data

      notify_partition_subscriber(data, partition_key, [{subscriber_pid, event} | events_to_send])
    else
      _ ->
        # No further queued event or available subscriber, send ready events to
        # subscribers then stop notifying.
        send_queued_events(events_to_send, data)
    end
  end

  # Send events to the subscriber
  defp send_queued_events([], data), do: data

  defp send_queued_events(events_to_send, data) do
    events_to_send
    |> Enum.group_by(fn {pid, _event} -> pid end, fn {_pid, event} -> event end)
    |> Enum.each(fn {pid, events} ->
      mapped_events = events |> Enum.reverse() |> map(data)

      send(pid, {:events, mapped_events})
    end)

    data
  end

  # Select the next available subscriber based upon their partition key, buffer
  # size and number of currently in-flight events.
  #
  # Uses a round robin strategy for balancing events between subscribers.
  #
  # Events will be distributed to subscribers based upon their partition key
  # when a `partition_by/1` function is provided. This is used to guarantee
  # ordering of events for each partition.
  defp next_available_subscriber(%SubscriptionState{} = data, partition_key) do
    %SubscriptionState{subscribers: subscribers} = data

    partition_subscriber =
      Enum.find(subscribers, fn {_pid, subscriber} ->
        Subscriber.in_partition?(subscriber, partition_key)
      end)

    subscribers =
      case partition_subscriber do
        nil -> subscribers
        subscriber -> [subscriber]
      end

    subscribers
    |> Enum.sort_by(fn {_pid, %Subscriber{last_sent: last_sent}} -> last_sent end)
    |> Enum.find(fn {_pid, subscriber} -> Subscriber.available?(subscriber) end)
    |> case do
      nil -> {:error, :no_available_subscriber}
      {_pid, subscriber} -> {:ok, subscriber}
    end
  end

  defp selected?(event, %SubscriptionState{selector: selector}) when is_function(selector, 1),
    do: selector.(event)

  defp selected?(_event, %SubscriptionState{}), do: true

  defp map(events, %SubscriptionState{mapper: mapper}) when is_function(mapper, 1),
    do: Enum.map(events, mapper)

  defp map(events, _mapper), do: events

  defp ack_events(%SubscriptionState{} = data, ack, subscriber_pid) do
    %SubscriptionState{
      subscribers: subscribers,
      acknowledged_event_numbers: acknowledged_event_numbers
    } = data

    with {:ok, subscriber} <- subscriber_by_pid(subscribers, subscriber_pid),
         {:ok, subscriber, acknowledged_events} <- Subscriber.acknowledge(subscriber, ack) do
      acknowledged_event_numbers =
        acknowledged_events
        |> Enum.map(& &1.event_number)
        |> Enum.reduce(acknowledged_event_numbers, &MapSet.put(&2, &1))

      data =
        %SubscriptionState{
          data
          | subscribers: Map.put(subscribers, subscriber_pid, subscriber),
            acknowledged_event_numbers: acknowledged_event_numbers
        }
        |> notify_subscribers()

      {:ok, data}
    end
  end

  defp subscriber_by_pid(subscribers, subscriber_pid) do
    case Map.get(subscribers, subscriber_pid) do
      %Subscriber{} = subscriber -> {:ok, subscriber}
      nil -> {:error, :unknown_subscriber}
    end
  end

  defp checkpoint_acknowledged(data, persist \\ false)

  defp checkpoint_acknowledged(%SubscriptionState{in_flight_event_numbers: []} = data, persist) do
    if persist, do: maybe_persist_checkpoint(data), else: data
  end

  defp checkpoint_acknowledged(%SubscriptionState{} = data, persist) do
    %SubscriptionState{
      acknowledged_event_numbers: acknowledged_event_numbers,
      checkpoints_pending: checkpoints_pending,
      in_flight_event_numbers: [ack | in_flight_event_numbers]
    } = data

    if MapSet.member?(acknowledged_event_numbers, ack) do
      %SubscriptionState{
        data
        | acknowledged_event_numbers: MapSet.delete(acknowledged_event_numbers, ack),
          in_flight_event_numbers: in_flight_event_numbers,
          checkpoints_pending: checkpoints_pending + 1,
          last_ack: ack
      }
      |> checkpoint_acknowledged(true)
    else
      if persist, do: maybe_persist_checkpoint(data), else: data
    end
  end

  defp maybe_persist_checkpoint(%SubscriptionState{transient: true} = data) do
    %SubscriptionState{data | checkpoints_pending: 0, checkpoint_unwritten: false}
  end

  defp maybe_persist_checkpoint(%SubscriptionState{transient: false} = data) do
    %SubscriptionState{
      checkpoint_after: checkpoint_after,
      checkpoints_pending: checkpoints_pending,
      checkpoint_threshold: checkpoint_threshold
    } = data

    cond do
      checkpoints_pending >= checkpoint_threshold ->
        persist_checkpoint(data)

      checkpoint_after > 0 ->
        schedule_checkpoint(data, checkpoint_after)

      true ->
        data
    end
  end

  defp schedule_checkpoint(%SubscriptionState{} = data, delay) do
    %SubscriptionState{checkpoint_timer_ref: checkpoint_timer_ref} = data

    if checkpoint_timer_ref, do: Process.cancel_timer(checkpoint_timer_ref)

    checkpoint_timer_ref = Process.send_after(self(), :checkpoint, delay)

    %SubscriptionState{data | checkpoint_timer_ref: checkpoint_timer_ref}
  end

  defp persist_checkpoint(%SubscriptionState{transient: true} = data) do
    %SubscriptionState{data | checkpoints_pending: 0, checkpoint_unwritten: false}
  end

  defp persist_checkpoint(%SubscriptionState{transient: false} = data) do
    %SubscriptionState{
      fencing_token: fencing_token,
      checkpoints_pending: checkpoints_pending,
      checkpoint_unwritten: checkpoint_unwritten
    } = data

    if (checkpoints_pending > 0 or checkpoint_unwritten) and fencing_token != nil do
      write_checkpoint(data)
    else
      %SubscriptionState{data | checkpoints_pending: 0, checkpoint_unwritten: false}
    end
  end

  defp write_checkpoint(%SubscriptionState{} = data) do
    %SubscriptionState{
      conn: conn,
      stream_uuid: stream_uuid,
      subscription_name: subscription_name,
      fencing_token: fencing_token,
      lock_ref: lock_ref,
      last_ack: last_ack,
      telemetry_metadata: telemetry_metadata
    } = data

    metadata =
      Map.merge(telemetry_metadata, %{
        stream_uuid: stream_uuid,
        subscription_name: subscription_name,
        last_seen: last_ack
      })

    result =
      Telemetry.span(:subscription_checkpoint, metadata, fn ->
        Storage.Subscription.ack_last_seen_event(
          conn,
          fencing_token,
          last_ack,
          query_opts(data)
        )
      end)

    # Reaching no row means the subscription being checkpointed has been deleted. Subscribing
    # again would recreate it at the position the delete removed, so the subscription stops
    # instead and leaves its subscribers to subscribe from wherever the delete left them.
    case result do
      :ok ->
        %SubscriptionState{data | checkpoints_pending: 0, checkpoint_unwritten: false}

      {:error, :subscription_not_found} ->
        send(self(), {:checkpoint_failed, :subscription_not_found})

        %SubscriptionState{data | checkpoints_pending: 0, checkpoint_unwritten: false}

      {:error, :fenced} ->
        send(self(), {:fenced, lock_ref})

        %SubscriptionState{data | checkpoints_pending: 0, checkpoint_unwritten: false}

      # The position is still unwritten, so it is tried again even if no further ack arrives. A
      # subscription that writes on every ack has no interval of its own, and waits as long as it
      # would to retry subscribing against the same database. Acks count towards the threshold
      # again from this attempt, so a database that keeps failing is not tried on every ack.
      {:error, _error} ->
        %SubscriptionState{data | checkpoints_pending: 0, checkpoint_unwritten: true}
        |> schedule_checkpoint(checkpoint_retry_delay(data))
    end
  end

  defp checkpoint_retry_delay(%SubscriptionState{checkpoint_after: checkpoint_after})
       when checkpoint_after > 0,
       do: checkpoint_after

  defp checkpoint_retry_delay(%SubscriptionState{retry_interval: retry_interval}),
    do: retry_interval

  # Purge all subscriber in-flight events and subscription event queue.
  defp purge_in_flight_events(%SubscriptionState{} = data) do
    %SubscriptionState{subscribers: subscribers} = data

    subscribers =
      Enum.reduce(subscribers, %{}, fn {pid, subscriber}, acc ->
        Map.put(acc, pid, Subscriber.reset_in_flight(subscriber))
      end)

    %SubscriptionState{data | subscribers: subscribers}
  end

  defp empty_queue?(%SubscriptionState{queue_size: 0}), do: true
  defp empty_queue?(%SubscriptionState{}), do: false

  defp over_capacity?(%SubscriptionState{queue_size: queue_size, max_size: max_size}),
    do: queue_size >= max_size

  defp maybe_start_partition_timer(
         %SubscriptionState{buffer_flush_after: 0} = data,
         _partition_key
       ),
       do: data

  defp maybe_start_partition_timer(%SubscriptionState{} = data, partition_key) do
    %SubscriptionState{buffer_flush_after: buffer_flush_after, buffer_timers: buffer_timers} =
      data

    if Map.has_key?(buffer_timers, partition_key) do
      data
    else
      timer_ref = :erlang.start_timer(buffer_flush_after, self(), {:flush_buffer, partition_key})
      %SubscriptionState{data | buffer_timers: Map.put(buffer_timers, partition_key, timer_ref)}
    end
  end

  defp cancel_partition_timer(%SubscriptionState{} = data, partition_key) do
    %SubscriptionState{buffer_timers: buffer_timers} = data

    case Map.get(buffer_timers, partition_key) do
      nil ->
        data

      timer_ref ->
        Process.cancel_timer(timer_ref)
        %SubscriptionState{data | buffer_timers: Map.delete(buffer_timers, partition_key)}
    end
  end

  defp clear_partition_timer(%SubscriptionState{} = data, partition_key) do
    %SubscriptionState{buffer_timers: buffer_timers} = data
    %SubscriptionState{data | buffer_timers: Map.delete(buffer_timers, partition_key)}
  end

  defp restart_timers_for_pending_partitions(%SubscriptionState{} = data) do
    %SubscriptionState{partitions: partitions} = data

    Enum.reduce(partitions, data, fn {partition_key, _pending_events}, acc ->
      maybe_start_partition_timer(acc, partition_key)
    end)
  end

  defp flush_partition_on_timeout(%SubscriptionState{} = data, partition_key) do
    %SubscriptionState{partitions: partitions} = data

    case Map.get(partitions, partition_key) do
      nil ->
        data

      _pending_events ->
        data = notify_partition_subscriber(data, partition_key)

        case Map.get(data.partitions, partition_key) do
          nil -> data
          _remaining_events -> maybe_start_partition_timer(data, partition_key)
        end
    end
  end

  defp query_opts(%SubscriptionState{} = data, opts \\ []) do
    %SubscriptionState{checkout_opts: checkout_opts, query_timeout: query_timeout, schema: schema} =
      data

    Keyword.merge(checkout_opts, [schema: schema, timeout: query_timeout] ++ opts)
  end

  defp describe(%SubscriptionState{stream_uuid: stream_uuid, subscription_name: name}),
    do: "Subscription #{inspect(name)}@#{inspect(stream_uuid)}"
end
