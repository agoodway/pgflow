defmodule PgFlow.Signal.NotifyConnectionOptsTest do
  use ExUnit.Case, async: true

  alias PgFlow.Signal.Notify

  defmodule StubRepo do
    @moduledoc false

    def config do
      Process.get(:stub_repo_config, [])
    end
  end

  defp put_repo_config(config) do
    Process.put(:stub_repo_config, config)
    StubRepo
  end

  describe "connection_opts/2 without :notify_url" do
    test "uses repo config when notify_url is omitted, nil, or empty string" do
      repo =
        put_repo_config(
          url:
            "postgres://url_user:url_pass@url-host.example.com:5432/url_db?ssl=true&pool_size=25",
          hostname: "direct-repo-host.example.com",
          ssl_opts: [verify: :verify_none],
          socket_options: [:inet6],
          parameters: [application_name: "pgflow_test"],
          pool: DBConnection.ConnectionPool,
          pool_size: 10,
          prepare: :unnamed
        )

      for opts <- [
            Notify.connection_opts(repo),
            Notify.connection_opts(repo, nil),
            Notify.connection_opts(repo, "")
          ] do
        assert opts[:hostname] == "direct-repo-host.example.com"
        assert opts[:port] == 5432
        assert opts[:database] == "url_db"
        assert opts[:username] == "url_user"
        assert opts[:password] == "url_pass"
        assert opts[:ssl] == true
        assert opts[:ssl_opts] == [verify: :verify_none]
        assert opts[:socket_options] == [:inet6]
        assert opts[:parameters] == [application_name: "pgflow_test"]
        assert opts[:auto_reconnect] == true

        refute Keyword.has_key?(opts, :pool)
        refute Keyword.has_key?(opts, :pool_size)
        refute Keyword.has_key?(opts, :prepare)
      end
    end
  end

  describe "connection_opts/2 with :notify_url" do
    test "overrides repo :url and direct target keys while preserving TLS and socket settings" do
      repo =
        put_repo_config(
          url:
            "postgres://pool_user:pool_pass@ep-cool-pooler.us-east-2.aws.neon.tech:6543/pool_db?pgbouncer=true&pool_size=20",
          hostname: "ep-cool-pooler.us-east-2.aws.neon.tech",
          port: 6543,
          database: "pool_db",
          username: "pool_user",
          password: "pool_pass",
          ssl: true,
          ssl_opts: [verify: :verify_none],
          socket_options: [:inet6],
          socket_dir: "/var/run/postgresql",
          socket: "/tmp/.s.PGSQL.5432",
          parameters: [application_name: "goodbase"],
          pool: DBConnection.ConnectionPool,
          pool_size: 10,
          prepare: :unnamed
        )

      opts =
        Notify.connection_opts(
          repo,
          "postgres://direct_user:direct_pass@ep-cool.us-east-2.aws.neon.tech:5432/direct_db"
        )

      assert opts[:hostname] == "ep-cool.us-east-2.aws.neon.tech"
      assert opts[:port] == 5432
      assert opts[:database] == "direct_db"
      assert opts[:username] == "direct_user"
      assert opts[:password] == "direct_pass"

      assert opts[:ssl] == true
      assert opts[:ssl_opts] == [verify: :verify_none]
      assert opts[:socket_options] == [:inet6]
      assert opts[:socket_dir] == "/var/run/postgresql"
      assert opts[:socket] == "/tmp/.s.PGSQL.5432"
      assert opts[:parameters] == [application_name: "goodbase"]
      assert opts[:auto_reconnect] == true

      refute Keyword.has_key?(opts, :pool)
      refute Keyword.has_key?(opts, :pool_size)
      refute Keyword.has_key?(opts, :prepare)
      refute Keyword.has_key?(opts, :pgbouncer)
    end

    test "does not inherit pooled port when notify_url omits port" do
      repo =
        put_repo_config(
          hostname: "pgbouncer.internal",
          port: 6543,
          database: "pooled_db",
          username: "pooled_user",
          password: "pooled_pass",
          ssl: true
        )

      opts =
        Notify.connection_opts(
          repo,
          "postgres://direct_user:direct_pass@pg-direct.internal/direct_db"
        )

      assert opts[:hostname] == "pg-direct.internal"
      assert opts[:database] == "direct_db"
      assert opts[:username] == "direct_user"
      assert opts[:password] == "direct_pass"
      assert opts[:ssl] == true
      assert opts[:auto_reconnect] == true
      refute Keyword.has_key?(opts, :port)
    end

    test "inherits :ssl from repo :url when repo has no direct :ssl key" do
      repo =
        put_repo_config(
          url: "postgres://pool_user:pool_pass@pooler.example.com:6543/mydb?ssl=true",
          prepare: :unnamed
        )

      opts =
        Notify.connection_opts(repo, "postgres://direct_user:direct_pass@direct.example.com/mydb")

      assert opts[:hostname] == "direct.example.com"
      assert opts[:ssl] == true
      refute Keyword.has_key?(opts, :port)
      refute Keyword.has_key?(opts, :prepare)
    end

    test "allows notify_url query parameters to override repo :ssl" do
      repo_ssl_disabled =
        put_repo_config(
          hostname: "pooler.example.com",
          database: "mydb",
          ssl: false
        )

      opts_enabled =
        Notify.connection_opts(
          repo_ssl_disabled,
          "postgres://direct_user:direct_pass@direct.example.com/mydb?ssl=true"
        )

      assert opts_enabled[:ssl] == true

      repo_ssl_enabled =
        put_repo_config(
          hostname: "pooler.example.com",
          database: "mydb",
          ssl: true
        )

      opts_disabled =
        Notify.connection_opts(
          repo_ssl_enabled,
          "postgres://direct_user:direct_pass@direct.example.com/mydb?ssl=false"
        )

      assert opts_disabled[:ssl] == false
    end

    test "preserves keyword-list :ssl options from repo when notify_url specifies ssl=true" do
      ssl_config = [verify: :verify_none]

      repo =
        put_repo_config(
          hostname: "pooler.example.com",
          database: "mydb",
          ssl: ssl_config
        )

      opts =
        Notify.connection_opts(
          repo,
          "postgres://direct_user:direct_pass@direct.example.com/mydb?ssl=true"
        )

      assert opts[:ssl] == ssl_config
    end

    test "drops pool/repo-only keys and preserves auto_reconnect even if present in notify_url query" do
      repo =
        put_repo_config(
          hostname: "pooler.example.com",
          database: "mydb",
          pool: DBConnection.ConnectionPool,
          pool_size: 15,
          prepare: :unnamed
        )

      opts =
        Notify.connection_opts(
          repo,
          "postgres://direct_user:direct_pass@direct.example.com/mydb?pool_size=5&prepare=unnamed&auto_reconnect=false"
        )

      assert opts[:hostname] == "direct.example.com"
      assert opts[:auto_reconnect] == true
      refute Keyword.has_key?(opts, :pool)
      refute Keyword.has_key?(opts, :pool_size)
      refute Keyword.has_key?(opts, :prepare)
    end
  end
end
