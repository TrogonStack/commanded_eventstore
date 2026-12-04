defmodule EventStore.Notifications.PublisherReadAheadTest do
  use EventStore.StorageCase

  import EventStore.PublisherHelpers

  alias EventStore.{Storage, UUID}
  alias EventStore.Notifications.Publisher

  @publisher Module.concat([TestEventStore, Publisher])
  @read_ahead 1_000

  setup do
    wait_until_publishing()
  end

  describe "the reads made to publish an append" do
    test "ask for at least the read ahead count" do
      all = start_collector("$all")
      trace_reads()

      stream_uuid = UUID.uuid4()
      append(stream_uuid, ["1"])
      await_last(all, [stream_uuid], "1")

      reads = traced_reads()

      assert [_ | _] = reads
      assert Enum.all?(reads, fn {_stream_id, _from, count} -> count >= @read_ahead end)
    end

    test "do not read ahead of a notification the last read already passed" do
      all = start_collector("$all")
      last = last_read()

      replace_reads(&%{&1 | last_all_stream_version: last + 10_000})
      trace_reads()

      stream_uuid = UUID.uuid4()
      append(stream_uuid, ["1"])
      await_last(all, [stream_uuid], "1")

      # Only the notification's own range is read
      assert traced_reads() == [{0, last + 1, 1}]
    end

    test "continue from the end of the last read when a notification overlaps it" do
      all = start_collector("$all")
      last = last_read()

      :ok = :sys.suspend(@publisher)

      stream_uuid = UUID.uuid4()
      append(stream_uuid, ["1", "2", "3"])

      replace_reads(&%{&1 | last_all_stream_version: last + 2})
      trace_reads()

      :ok = :sys.resume(@publisher)
      await_last(all, [stream_uuid], "3")

      assert [{0, from, @read_ahead} | _] = traced_reads()
      assert from == last + 3
    end

    test "start at the notification when it begins beyond the end of the last read" do
      all = start_collector("$all")
      last = last_read()

      replace_reads(&%{&1 | last_all_stream_version: 0})
      trace_reads()

      stream_uuid = UUID.uuid4()
      append(stream_uuid, ["1", "2"])
      await_last(all, [stream_uuid], "2")

      assert [{0, from, @read_ahead} | _] = traced_reads()
      assert from == last + 1
    end
  end

  describe "the reads made to publish an append to a subscribed stream" do
    test "read the `$all` stream rather than the stream itself" do
      stream_uuid = UUID.uuid4()
      all = start_collector("$all")
      stream = start_collector(stream_uuid)
      last = last_read()
      trace_reads()

      append(stream_uuid, ["1"])
      await_last(all, [stream_uuid], "1")
      await_last(stream, [stream_uuid], "1")

      assert traced_reads() == [{0, last + 1, @read_ahead}]
    end
  end

  describe "the reads made to publish a notification spanning two reads" do
    test "are served from both without reading the notification's range again" do
      stream_uuid = UUID.uuid4()
      unsubscribed_stream = UUID.uuid4()
      all = start_collector("$all")
      stream = start_collector(stream_uuid)
      last = last_read()

      :ok = :sys.suspend(@publisher)

      append(stream_uuid, ["1"])
      append(unsubscribed_stream, Enum.map(1..1_500, &to_string/1))
      append(unsubscribed_stream, ["last"])

      trace_reads()
      :ok = :sys.resume(@publisher)

      await_last(all, [unsubscribed_stream])
      await_last(stream, [stream_uuid], "1")

      # The batch spans the first read, which ends part way through it, and the second
      assert traced_reads() == [
               {0, last + 1, @read_ahead},
               {0, last + 1 + @read_ahead, @read_ahead}
             ]
    end
  end

  defp last_read, do: :sys.get_state(@publisher).state.last_all_stream_version

  defp replace_reads(fun),
    do: :sys.replace_state(@publisher, fn stage -> %{stage | state: fun.(stage.state)} end)

  # The reads the publisher makes of storage as `{stream_id, from, count}`.
  defp trace_reads do
    publisher = Process.whereis(@publisher)

    :erlang.trace_pattern({Storage, :read_stream_forward, 5}, true, [:local])
    :erlang.trace(publisher, true, [:call, {:tracer, self()}])

    on_exit(fn ->
      :erlang.trace_pattern({Storage, :read_stream_forward, 5}, false, [:local])
    end)
  end

  defp traced_reads(acc \\ []) do
    # Wait for the publisher to finish its current notifications
    _ = :sys.get_state(@publisher)

    receive do
      {:trace, _pid, :call, {Storage, :read_stream_forward, [_conn, id, from, count, _opts]}} ->
        traced_reads([{id, from, count} | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end
end
