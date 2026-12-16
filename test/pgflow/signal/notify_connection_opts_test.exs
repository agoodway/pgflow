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
          hostname: "repo-host.example.com",
          port: 5432,
          database: "repo_db",
          username: "repo_user",
          password: "repo_pass",
          ssl: true,
          ssl_opts: [verify: :verify_none],
          socket_options: [:inet6],
          socket_dir: "/var/run/postgresql",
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
        assert opts[:hostname] == "repo-host.example.com"
        assert opts[:port] == 5432
        assert opts[:database] == "repo_db"
        assert opts[:username] == "repo_user"
        assert opts[:password] == "repo_pass"
        assert opts[:socket_dir] == "/var/run/postgresql"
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
    test "replaces every repo target key while preserving TLS and socket options" do
      repo =
        put_repo_config(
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
      assert opts[:parameters] == [application_name: "goodbase"]
      assert opts[:auto_reconnect] == true

      refute Keyword.has_key?(opts, :pool)
      refute Keyword.has_key?(opts, :pool_size)
      refute Keyword.has_key?(opts, :prepare)

      # Postgrex prefers these over :hostname, so keeping them would ignore the URL.
      refute Keyword.has_key?(opts, :socket_dir)
      refute Keyword.has_key?(opts, :socket)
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

    test "drops the repo's TLS server name so Postgrex derives it from notify_url" do
      tls = [verify: :verify_peer, server_name_indication: ~c"pooler.example.com"]

      for key <- [:ssl, :ssl_opts] do
        repo = put_repo_config([{key, tls}])
        opts = Notify.connection_opts(repo, "postgres://u:p@direct.example.com/mydb")

        assert opts[key] == [verify: :verify_peer]
      end
    end

    test "keeps a disabled TLS server name" do
      tls = [verify: :verify_none, server_name_indication: :disable]
      repo = put_repo_config(ssl: tls)

      assert Notify.connection_opts(repo, "postgres://u:p@direct.example.com/mydb")[:ssl] == tls
    end

    test "raises when sslmode asks for TLS that would not be used" do
      for config <- [[], [ssl: false]], mode <- ["require", "verify-ca", "verify-full"] do
        repo = put_repo_config(config)

        error =
          assert_raise ArgumentError, ~r/ssl=true/, fn ->
            Notify.connection_opts(
              repo,
              "postgres://u:s3cret@direct.example.com/mydb?sslmode=#{mode}"
            )
          end

        refute error.message =~ "s3cret"
      end
    end

    test "accepts sslmode when TLS is enabled by the repo or the URL" do
      url = "postgres://u:p@direct.example.com/mydb?sslmode=require"

      assert Notify.connection_opts(put_repo_config(ssl: true), url)[:ssl] == true
      assert Notify.connection_opts(put_repo_config([]), url <> "&ssl=true")[:ssl] == true
    end

    test "raises without exposing credentials when the URL is malformed" do
      repo = put_repo_config([])

      for url <- [
            "postgres://u:s3cret@direct.example.com",
            "postgres://u:s3cret#x@direct.example.com/mydb",
            "postgres://u:s3cret@direct.example.com/mydb?pool_size=abc"
          ] do
        error =
          assert_raise ArgumentError, ~r/invalid :notify_url/, fn ->
            Notify.connection_opts(repo, url)
          end

        refute error.message =~ "s3cret"
      end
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

    test "ignores notify_url query parameters that are not connection settings" do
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
          "postgres://direct_user:direct_pass@direct.example.com/mydb?pool_size=5&prepare=unnamed&auto_reconnect=false&connect_timeout=10&channel_binding=require&name=x"
        )

      assert opts[:hostname] == "direct.example.com"
      assert opts[:auto_reconnect] == true
      refute Keyword.has_key?(opts, :pool)
      refute Keyword.has_key?(opts, :pool_size)
      refute Keyword.has_key?(opts, :prepare)

      for key <- [:connect_timeout, :channel_binding, :name, :scheme] do
        refute Keyword.has_key?(opts, key)
      end
    end
  end
end
