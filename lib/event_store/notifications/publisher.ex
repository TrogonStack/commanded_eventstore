defmodule EventStore.Notifications.Publisher do
  @moduledoc """
  A GenStage consumer which subscribes to a `EventStore.Notifications.Listener` and receives
  `EventStore.Notifications.Notification` events, reading the corresponding range of events from
  storage, deserializing them, and broadcasting them to PubSub subscribers for the relevant storage
  stream.

  Each append produces two notifications: one for its stream and one for `$all`. Rather than
  reading each notification's range with its own query, the publisher reads the `$all` stream
  ahead and serves notifications from the events it has already read:

    * A `$all` notification which is not covered by the most recent reads causes the `$all`
      stream to be read, in one query, from where the previous read ended through the end of the
      notification and on to any events committed since (at least 1,000 events). The
      notifications which follow are then served without querying the database. `$all` stream
      versions are allocated while holding a lock on the `$all` stream row until the transaction
      commits, so the committed events contain no gaps.

    * A stream's notification is only read when the stream has subscribers. Its events are taken
      from the same `$all` reads and numbered by their stream version. When they are not covered,
      the `$all` stream is read ahead once more.

    * When the reads cannot serve a notification (e.g. after the publisher starts, or when a read
      fails) its range is read from its own stream, as before.

    * When a `$all` notification does not start after the previous one ended, the event store has
      been reset while the publisher was running, and the recent reads are forgotten.

    * Stores which allow hard deletes read each notification from storage when publishing it, so
      events removed after a read ahead cannot be published from that read.

  Each topic is still sent exactly one broadcast per notification, containing only the
  notification's range, in the order the notifications are received. A persistent subscription
  which has caught up from storage ignores a broadcast starting with an event it has already
  seen, so a broadcast must never extend beyond its notification's range.
  """

  use GenStage

  require Logger

  alias EventStore.{PubSub, RecordedEvent, Storage}
  alias EventStore.Notifications.{Notification, StreamDeleted}

  @all_stream "$all"
  @read_ahead 1_000

  defmodule State do
    defstruct [
      :conn,
      :event_store,
      :query_timeout,
      :schema,
      :serializer,
      :subscribe_to,
      :last_all_stream_version,
      # The end of the most recent `$all` notification
      :last_all_notified,
      checkout_opts: [],
      enable_hard_deletes: false,
      correlation_id_type: "uuid",
      causation_id_type: "uuid",
      # Events from the two most recent `$all` stream reads, indexed by `$all` position and by
      # `{stream_id, stream_version}`, so a notification looks up only its own range
      recent_reads: {%{}, %{}}
    ]

    def new(opts) do
      %State{
        conn: Keyword.fetch!(opts, :conn),
        event_store: Keyword.fetch!(opts, :event_store),
        query_timeout: Keyword.fetch!(opts, :query_timeout),
        schema: Keyword.fetch!(opts, :schema),
        serializer: Keyword.fetch!(opts, :serializer),
        subscribe_to: Keyword.fetch!(opts, :subscribe_to),
        enable_hard_deletes: Keyword.get(opts, :enable_hard_deletes, false),
        checkout_opts: Keyword.get(opts, :checkout_opts, []),
        correlation_id_type: Keyword.get(opts, :correlation_id_type, "uuid"),
        causation_id_type: Keyword.get(opts, :causation_id_type, "uuid")
      }
    end
  end

  def start_link(opts) do
    {start_opts, reader_opts} =
      Keyword.split(opts, [:name, :timeout, :debug, :spawn_opt, :hibernate_after])

    state = State.new(reader_opts)

    GenStage.start_link(__MODULE__, state, start_opts)
  end

  # Starts a permanent subscription to the listener producer stage which will
  # automatically start requesting items.
  def init(%State{} = state) do
    %State{subscribe_to: subscribe_to} = state

    {:consumer, state, [subscribe_to: [{subscribe_to, max_demand: 1}]]}
  end

  # Fetch events from storage and pass onwards to subscribers
  def handle_events(notifications, _from, state) do
    state =
      Enum.reduce(notifications, state, fn
        %StreamDeleted{} = deleted, state ->
          forget_deleted(deleted, state)

        %Notification{} = notification, state ->
          publish(notification, track_all_stream(notification, state))
      end)

    {:noreply, [], state}
  end

  # The events of a hard deleted stream which have already been read are not published. They are
  # kept in the recent reads as deleted, rather than removed, so the notifications covering them
  # are served without reading again.
  defp forget_deleted(%StreamDeleted{stream_id: stream_id}, %State{} = state) do
    %State{recent_reads: {latest, previous}} = state

    forget = fn index ->
      Map.new(index, fn
        {key, %RecordedEvent{stream_id: ^stream_id}} -> {key, :deleted}
        entry -> entry
      end)
    end

    %State{state | recent_reads: {forget.(latest), forget.(previous)}}
  end

  # `$all` notifications arrive in order, each starting after the previous one ended. One which
  # does not means the event store was reset (e.g. its tables truncated and reinitialised) while
  # the publisher was running: the `$all` stream's numbering restarted, and the recent reads hold
  # events which no longer exist under those numbers, so they are forgotten.
  defp track_all_stream(%Notification{stream_uuid: @all_stream} = notification, %State{} = state) do
    %Notification{from_stream_version: from, to_stream_version: to} = notification
    %State{last_all_notified: last} = state

    state =
      if is_integer(last) and from <= last do
        %State{state | last_all_stream_version: nil, recent_reads: {%{}, %{}}}
      else
        state
      end

    %State{state | last_all_notified: to}
  end

  defp track_all_stream(%Notification{}, %State{} = state), do: state

  # Always publish to the `$all` stream, but only publish to a single stream when it has subscribers.
  defp publish(%Notification{stream_uuid: stream_uuid} = notification, %State{} = state) do
    %State{event_store: event_store} = state

    if stream_uuid == @all_stream or PubSub.subscribed?(event_store, stream_uuid) do
      if state.enable_hard_deletes do
        publish_current(notification, state)
      else
        publish_notification(notification, state)
      end
    else
      state
    end
  end

  defp publish_current(%Notification{} = notification, %State{} = state) do
    %State{event_store: event_store} = state

    with {stream_uuid, events} <- read_events(notification, state) do
      if events != [] do
        prepared = PubSub.prepare_events(event_store, stream_uuid, events)

        if prepared.deliveries != [] do
          send_current(notification, prepared, state)
        end
      end
    end

    state
  end

  defp send_current(%Notification{} = notification, prepared, %State{} = state) do
    %Notification{
      stream_id: stream_id,
      from_stream_version: from,
      to_stream_version: to
    } = notification

    %State{conn: conn, schema: schema, query_timeout: query_timeout, checkout_opts: checkout_opts} =
      state

    opts = Keyword.merge(checkout_opts, schema: schema, timeout: query_timeout)

    try do
      case Postgrex.transaction(
             conn,
             fn transaction ->
               case Storage.lock_existing_stream_versions(
                      transaction,
                      stream_id,
                      from,
                      to,
                      opts
                    ) do
                 {:ok, versions} -> PubSub.send_prepared_events(prepared, versions)
                 {:error, error} -> Postgrex.rollback(transaction, error)
               end
             end,
             Keyword.delete(opts, :schema)
           ) do
        {:ok, :ok} ->
          :ok

        {:error, error} ->
          Logger.error(
            "EventStore notifications failed to validate events due to: " <> inspect(error)
          )
      end
    catch
      :exit, error ->
        Logger.error(
          "EventStore notifications failed to validate events due to: " <> inspect(error)
        )
    end
  end

  # Publish the notification's range from the recent reads, reading the `$all` stream ahead when
  # they don't cover it, otherwise read the range from its own stream.
  defp publish_notification(%Notification{} = notification, %State{} = state) do
    %Notification{stream_uuid: stream_uuid} = notification
    %State{event_store: event_store} = state

    case recent_events(notification, state) do
      {:ok, events} ->
        broadcast(event_store, stream_uuid, events)

        state

      :error ->
        state = read_ahead(notification, state)

        case recent_events(notification, state) do
          {:ok, events} ->
            broadcast(event_store, stream_uuid, events)

          :error ->
            with {stream_uuid, events} <- read_events(notification, state) do
              broadcast(event_store, stream_uuid, events)
            end
        end

        state
    end
  end

  # Read the `$all` stream from where the previous read ended (or from the notification's start
  # when there is a gap or nothing has been read yet). A single stream's notification does not
  # include the position of its events in the `$all` stream, so it can only read ahead from an
  # earlier read.
  defp read_ahead(%Notification{stream_uuid: @all_stream} = notification, %State{} = state) do
    %Notification{from_stream_version: from, to_stream_version: to} = notification
    %State{last_all_stream_version: last} = state

    cond do
      is_integer(last) and to <= last -> state
      is_integer(last) and from <= last + 1 -> read_all_stream(state, last + 1, to)
      true -> read_all_stream(state, from, to)
    end
  end

  defp read_ahead(%Notification{}, %State{last_all_stream_version: last} = state)
       when is_integer(last),
       do: read_all_stream(state, last + 1, last + 1)

  defp read_ahead(%Notification{}, %State{} = state), do: state

  # Read the `$all` stream from `from` through `to`, and on to any events committed since, in a
  # single query reading at least `@read_ahead` events.
  defp read_all_stream(%State{} = state, from, to) do
    notification = %Notification{
      stream_uuid: @all_stream,
      stream_id: 0,
      from_stream_version: from,
      to_stream_version: max(to, from + @read_ahead - 1)
    }

    case read_recorded_events(notification, state) do
      {:ok, recorded_events} ->
        case deserialize_prefix(recorded_events, state) do
          [] -> state
          events -> cache_read(state, events)
        end

      nil ->
        state
    end
  end

  defp cache_read(%State{} = state, events) do
    %State{recent_reads: {latest, _previous}} = state
    %RecordedEvent{event_number: last} = List.last(events)

    index =
      Enum.reduce(events, %{}, fn %RecordedEvent{} = event, index ->
        %RecordedEvent{
          event_number: event_number,
          stream_id: stream_id,
          stream_version: stream_version
        } = event

        index
        |> Map.put(event_number, event)
        |> Map.put({stream_id, stream_version}, event)
      end)

    %State{state | last_all_stream_version: last, recent_reads: {index, latest}}
  end

  # An event the read ahead cannot deserialize (e.g. of a type this node cannot load) ends the
  # events which are kept. The notifications covered by them are served from the read, and the
  # notification of the event itself reads its own range, failing as it would without a read
  # ahead, after the events before it have been broadcast.
  defp deserialize_prefix(recorded_events, %State{serializer: serializer}) do
    recorded_events
    |> Enum.reduce_while([], fn recorded_event, events ->
      try do
        {:cont, [RecordedEvent.deserialize(recorded_event, serializer) | events]}
      rescue
        error ->
          Logger.warning(
            "EventStore notifications failed to read ahead past event " <>
              "#{recorded_event.event_number} due to: " <>
              Exception.format(:error, error, __STACKTRACE__)
          )

          {:halt, events}
      end
    end)
    |> Enum.reverse()
  end

  # The notification's range taken from the two most recent reads, numbered as a read of its
  # stream would number them (by position for the `$all` stream, otherwise by stream version).
  defp recent_events(%Notification{} = notification, %State{} = state) do
    %Notification{
      stream_uuid: stream_uuid,
      stream_id: stream_id,
      from_stream_version: from,
      to_stream_version: to
    } = notification

    %State{recent_reads: {latest, previous}} = state

    events =
      Enum.reduce_while(from..to//1, [], fn version, events ->
        case lookup(latest, previous, cache_key(stream_uuid, stream_id, version)) do
          {:ok, :deleted} -> {:cont, events}
          {:ok, event} -> {:cont, [event | events]}
          :error -> {:halt, :error}
        end
      end)

    cond do
      events == :error ->
        :error

      stream_uuid == @all_stream ->
        {:ok, Enum.reverse(events)}

      true ->
        {:ok, events |> Enum.reverse() |> Enum.map(&%{&1 | event_number: &1.stream_version})}
    end
  end

  # `$all` events are cached by position. A stream's events are cached by stream id and version,
  # because a stream deleted and created again under the same UUID restarts at version 1.
  defp cache_key(@all_stream, _stream_id, version), do: version
  defp cache_key(_stream_uuid, stream_id, version), do: {stream_id, version}

  defp lookup(latest, previous, key) do
    with :error <- Map.fetch(latest, key), do: Map.fetch(previous, key)
  end

  defp read_events(
         %Notification{
           stream_uuid: stream_uuid,
           from_stream_version: from,
           to_stream_version: to
         } = notification,
         %State{} = state
       ) do
    with {:ok, recorded_events} <- read_recorded_events(notification, state) do
      %State{serializer: serializer} = state

      events =
        recorded_events
        |> Enum.filter(&(&1.event_number >= from and &1.event_number <= to))
        |> deserialize_recorded_events(serializer)

      {stream_uuid, events}
    end
  end

  defp read_recorded_events(%Notification{} = notification, %State{} = state) do
    %Notification{
      stream_id: stream_id,
      from_stream_version: from_stream_version,
      to_stream_version: to_stream_version
    } = notification

    %State{
      conn: conn,
      query_timeout: query_timeout,
      checkout_opts: checkout_opts,
      schema: schema,
      correlation_id_type: correlation_id_type,
      causation_id_type: causation_id_type
    } = state

    count = to_stream_version - from_stream_version + 1

    try do
      opts =
        Keyword.merge(checkout_opts,
          schema: schema,
          timeout: query_timeout,
          correlation_id_type: correlation_id_type,
          causation_id_type: causation_id_type
        )

      case Storage.read_stream_forward(conn, stream_id, from_stream_version, count, opts) do
        {:ok, events} ->
          {:ok, events}

        {:error, error} ->
          Logger.error(
            "EventStore notifications failed to read events due to: " <> inspect(error)
          )

          nil
      end
    catch
      :exit, ex ->
        Logger.error("EventStore notifications failed to read events due to: " <> inspect(ex))
        nil
    end
  end

  defp deserialize_recorded_events(recorded_events, serializer) do
    Enum.map(recorded_events, &RecordedEvent.deserialize(&1, serializer))
  end

  defp broadcast(event_store, stream_uuid, events) do
    PubSub.broadcast(event_store, stream_uuid, {:events, events})
  end
end
