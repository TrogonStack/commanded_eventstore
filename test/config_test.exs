defmodule EventStore.ConfigTest do
  use ExUnit.Case

  alias EventStore.Config

  test "rejects schema names that exceed the deleted streams channel limit" do
    schema = String.duplicate("x", 48)

    assert_raise ArgumentError, "schema name cannot exceed 47 bytes", fn ->
      Config.parse(schema: schema)
    end
  end

  test "rejects schema names longer than the events notification channel allows" do
    schema = String.duplicate("x", 57)

    assert_raise ArgumentError, "schema name cannot exceed 56 bytes", fn ->
      Config.parse(schema: schema)
    end
  end

  test "resolves notification channels from the configured schema" do
    default_channels =
      Config.parse([]) |> Keyword.take([:events_channel, :deleted_stream_channel])

    assert Keyword.equal?(default_channels,
             events_channel: "public.events",
             deleted_stream_channel: "public.deleted_streams"
           )

    schema = String.duplicate("x", 56)

    long_channels =
      Config.parse(schema: schema) |> Keyword.take([:events_channel, :deleted_stream_channel])

    assert Keyword.equal?(long_channels,
             events_channel: schema <> ".events",
             deleted_stream_channel: schema <> ".delete"
           )
  end

  test "parse keys" do
    config = [
      username: "postgres",
      hostname: "localhost",
      database: "eventstore_test",
      password: "postgres",
      schema: "example",
      timeout: 120_000,
      pool: EventStore.Config.get_pool()
    ]

    assert_parsed_config(config,
      enable_hard_deletes: false,
      column_data_type: "bytea",
      correlation_id_type: "uuid",
      causation_id_type: "uuid",
      pool: EventStore.Config.get_pool(),
      timeout: 120_000,
      schema: "example",
      password: "postgres",
      database: "eventstore_test",
      hostname: "localhost",
      username: "postgres"
    )
  end

  test "parse socket" do
    config = [
      username: "postgres",
      socket: "/path/to/socket",
      database: "eventstore_test",
      password: "postgres",
      timeout: 120_000,
      pool: EventStore.Config.get_pool()
    ]

    assert_parsed_config(config,
      pool: EventStore.Config.get_pool(),
      enable_hard_deletes: false,
      column_data_type: "bytea",
      correlation_id_type: "uuid",
      causation_id_type: "uuid",
      schema: "public",
      timeout: 120_000,
      password: "postgres",
      database: "eventstore_test",
      socket: "/path/to/socket",
      username: "postgres"
    )
  end

  test "parse `:shared_connection_pool`" do
    config = [
      username: "postgres",
      database: "eventstore_test",
      password: "postgres",
      shared_connection_pool: :shared_pool
    ]

    assert_parsed_config(config,
      enable_hard_deletes: false,
      column_data_type: "bytea",
      correlation_id_type: "uuid",
      causation_id_type: "uuid",
      schema: "public",
      timeout: 15_000,
      pool: EventStore.Config.get_pool(),
      shared_connection_pool: :shared_pool,
      password: "postgres",
      database: "eventstore_test",
      username: "postgres"
    )
  end

  test "parse socket_dir" do
    config = [
      username: "postgres",
      socket_dir: "/path/to/socket_dir",
      database: "eventstore_test",
      password: "postgres",
      timeout: 120_000,
      pool: EventStore.Config.get_pool()
    ]

    assert_parsed_config(config,
      enable_hard_deletes: false,
      column_data_type: "bytea",
      correlation_id_type: "uuid",
      causation_id_type: "uuid",
      schema: "public",
      pool: EventStore.Config.get_pool(),
      timeout: 120_000,
      password: "postgres",
      database: "eventstore_test",
      socket_dir: "/path/to/socket_dir",
      username: "postgres"
    )
  end

  test "parse url" do
    config = [url: "postgres://username:password@localhost/database"]

    assert_parsed_config(config,
      enable_hard_deletes: false,
      column_data_type: "bytea",
      correlation_id_type: "uuid",
      causation_id_type: "uuid",
      schema: "public",
      timeout: 15_000,
      pool: EventStore.Config.get_pool(),
      username: "username",
      password: "password",
      database: "database",
      hostname: "localhost"
    )
  end

  test "parse url with encoded hash in password" do
    config = [url: "postgres://username:password%23with_hash@localhost/database"]

    assert_parsed_config(config,
      enable_hard_deletes: false,
      column_data_type: "bytea",
      correlation_id_type: "uuid",
      causation_id_type: "uuid",
      schema: "public",
      timeout: 15_000,
      pool: EventStore.Config.get_pool(),
      username: "username",
      password: "password#with_hash",
      database: "database",
      hostname: "localhost"
    )
  end

  test "parse session_mode_url" do
    config = [session_mode_url: "postgres://username:password@localhost/database"]

    assert_parsed_config(config,
      enable_hard_deletes: false,
      column_data_type: "bytea",
      correlation_id_type: "uuid",
      causation_id_type: "uuid",
      schema: "public",
      timeout: 15_000,
      pool: DBConnection.ConnectionPool,
      session_mode_pool: [
        username: "username",
        password: "password",
        database: "database",
        hostname: "localhost"
      ]
    )
  end

  test "passes parent config options to session mode pool config" do
    config = [
      ssl: true,
      ssl_opts: [cacertfile: ~c"/etc/ssl/certs/db.ca-certificate.crt", verify: :verify_peer],
      prepare: :unnamed,
      session_mode_url: "postgres://username:password@localhost/database"
    ]

    session_mode_pool_config =
      Config.parse(config) |> Config.postgrex_notifications_opts(:name) |> Enum.sort()

    assert session_mode_pool_config == [
             auto_reconnect: true,
             backoff_type: :exp,
             database: "database",
             hostname: "localhost",
             name: :name,
             password: "password",
             pool: DBConnection.ConnectionPool,
             pool_size: 1,
             prepare: :unnamed,
             ssl: true,
             ssl_opts: [
               cacertfile: ~c"/etc/ssl/certs/db.ca-certificate.crt",
               verify: :verify_peer
             ],
             sync_connect: false,
             timeout: 15000,
             username: "username"
           ]
  end

  describe "connection pool options" do
    setup do
      config =
        Config.parse(
          url: "postgres://username:password@localhost/database",
          checkout_retries: 5,
          idle_limit: 2,
          max_lifetime: 480_000..540_000
        )

      [config: config]
    end

    test "main pool accepts every option", %{config: config} do
      opts = Config.postgrex_opts(config, :name)

      assert opts[:checkout_retries] == 5
      assert opts[:idle_limit] == 2
      assert opts[:max_lifetime] == 480_000..540_000
    end

    test "connections other than the main pool are never recycled", %{config: config} do
      for opts <- [
            Config.default_postgrex_opts(config),
            Config.advisory_locks_postgrex_opts(config),
            Config.postgrex_notifications_opts(config, :name)
          ] do
        assert opts[:checkout_retries] == 5
        assert opts[:idle_limit] == 2
        refute Keyword.has_key?(opts, :max_lifetime)
      end
    end
  end

  describe "notifications connection" do
    test "does not inherit the keepalive interval of the session mode pool" do
      config =
        Config.parse(
          url: "postgres://username:password@localhost/database",
          session_mode_pool: [idle_interval: 100]
        )

      assert Config.advisory_locks_postgrex_opts(config)[:idle_interval] == 100
      refute Keyword.has_key?(Config.postgrex_notifications_opts(config, :name), :idle_interval)
    end
  end

  describe "add connection listener" do
    test "adds the listener as a `{name, node}` tuple" do
      opts = Config.add_connection_listener([], :listener)

      assert opts[:connection_listeners] == [{:listener, node()}]
    end

    test "keeps configured listeners" do
      opts = Config.add_connection_listener([connection_listeners: [:configured]], :listener)

      assert opts[:connection_listeners] == [{:listener, node()}, :configured]
    end

    test "keeps the tag of configured tagged listeners" do
      opts =
        Config.add_connection_listener([connection_listeners: {[:configured], :tag}], :listener)

      assert opts[:connection_listeners] == {[{:listener, node()}, :configured], :tag}
    end
  end

  test "parse url with query parameters" do
    config = [
      url: "postgres://username:password@localhost/database?ssl=true&pool_size=5&timeout=120000"
    ]

    assert_parsed_config(config,
      enable_hard_deletes: false,
      column_data_type: "bytea",
      correlation_id_type: "uuid",
      causation_id_type: "uuid",
      schema: "public",
      pool: EventStore.Config.get_pool(),
      username: "username",
      password: "password",
      database: "database",
      hostname: "localhost",
      timeout: 120_000,
      pool_size: 5,
      ssl: true
    )
  end

  test "parse database url from environment variable" do
    set_envs(%{"ES_URL" => "postgres://username:password@localhost/database"})

    config = [url: {:system, "ES_URL"}]

    assert_parsed_config(config,
      enable_hard_deletes: false,
      column_data_type: "bytea",
      correlation_id_type: "uuid",
      causation_id_type: "uuid",
      schema: "public",
      timeout: 15_000,
      pool: EventStore.Config.get_pool(),
      username: "username",
      password: "password",
      database: "database",
      hostname: "localhost"
    )
  end

  test "fetch database settings from environment variables" do
    set_envs(%{
      "ES_USERNAME" => "username",
      "ES_PASSWORD" => "password",
      "ES_DATABASE" => "database",
      "ES_HOSTNAME" => "hostname",
      "ES_PORT" => "5432",
      "ES_TIMEOUT" => "120000"
    })

    config = [
      username: {:system, "ES_USERNAME"},
      password: {:system, "ES_PASSWORD"},
      database: {:system, "ES_DATABASE"},
      hostname: {:system, "ES_HOSTNAME"},
      port: {:system, "ES_PORT"},
      timeout: {:system, "ES_TIMEOUT"}
    ]

    assert_parsed_config(config,
      enable_hard_deletes: false,
      column_data_type: "bytea",
      correlation_id_type: "uuid",
      causation_id_type: "uuid",
      schema: "public",
      pool: EventStore.Config.get_pool(),
      timeout: 120_000,
      port: 5432,
      hostname: "hostname",
      database: "database",
      password: "password",
      username: "username"
    )
  end

  test "support default value when env variable not set" do
    config = [username: {:system, "ES_USERNAME", "default_username"}]

    assert_parsed_config(config,
      pool: EventStore.Config.get_pool(),
      username: "default_username",
      column_data_type: "bytea",
      correlation_id_type: "uuid",
      causation_id_type: "uuid",
      enable_hard_deletes: false,
      schema: "public",
      timeout: 15_000
    )
  end

  describe "setting application parameters" do
    setup do
      postgrex_config = TestEventStore.config()
      conn = start_supervised!({Postgrex, postgrex_config})

      [conn: conn]
    end

    test "successfully connects with the application name setup", %{conn: conn} do
      start_supervised!(
        {TestEventStore, name: :app_name_test, parameters: [application_name: "event_store_test"]}
      )

      result =
        Postgrex.query!(
          conn,
          """
          SELECT application_name
          FROM pg_stat_activity
          WHERE application_name = 'event_store_test'
          """,
          []
        )

      assert result.num_rows > 1
    end

    test "default connections do not have application name setup", %{conn: conn} do
      result =
        Postgrex.query!(
          conn,
          """
          SELECT application_name
          FROM pg_stat_activity
          WHERE application_name = 'event_store_test'
          """,
          []
        )

      assert result.num_rows == 0
    end
  end

  defp assert_parsed_config(config, expected) do
    parsed = Config.parse(config)
    schema = Keyword.fetch!(expected, :schema)

    expected =
      Keyword.merge(expected,
        events_channel: schema <> ".events",
        deleted_stream_channel: schema <> ".deleted_streams"
      )

    assert Keyword.equal?(parsed, expected)
  end

  defp set_envs(envs) do
    for {key, value} <- envs do
      System.put_env(key, value)
    end

    on_exit(fn ->
      for {key, _value} <- envs do
        System.delete_env(key)
      end
    end)
  end
end
