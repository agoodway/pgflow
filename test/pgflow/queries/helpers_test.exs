defmodule PgFlow.Queries.HelpersTest do
  use ExUnit.Case, async: true

  alias PgFlow.Queries.Helpers

  describe "cast_uuid/1 and optional_uuid/1" do
    test "cast valid UUIDs and reject invalid values" do
      uuid = Ecto.UUID.generate()

      assert {:ok, ^uuid} = Helpers.cast_uuid(uuid)
      assert {:error, :invalid_id} = Helpers.cast_uuid("not-a-uuid")
      assert {:ok, nil} = Helpers.optional_uuid(nil)
      assert {:ok, ^uuid} = Helpers.optional_uuid(uuid)
    end
  end

  describe "positive_limit/2" do
    test "accepts positive limits and falls back to the supplied default" do
      assert Helpers.positive_limit([limit: 25], 50) == 25
      assert Helpers.positive_limit([limit: 0], 50) == 50
      assert Helpers.positive_limit([limit: -1], 50) == 50
      assert Helpers.positive_limit([limit: "25"], 50) == 50
      assert Helpers.positive_limit([], 50) == 50
    end
  end

  describe "cast_flow_slug/1" do
    test "normalizes atom and string slugs and rejects other values" do
      assert {:ok, "my_flow"} = Helpers.cast_flow_slug(:my_flow)
      assert {:ok, "my_flow"} = Helpers.cast_flow_slug("my_flow")
      assert {:error, :invalid_flow_slug} = Helpers.cast_flow_slug(123)
    end

    test "rejects nil, true, and false instead of coercing them via is_atom/1" do
      assert {:error, :invalid_flow_slug} = Helpers.cast_flow_slug(nil)
      assert {:error, :invalid_flow_slug} = Helpers.cast_flow_slug(true)
      assert {:error, :invalid_flow_slug} = Helpers.cast_flow_slug(false)
    end
  end

  describe "uuid_prefix_bounds/1" do
    test "parses exact canonical and compact UUIDs case-insensitively" do
      uuid = "0198f38e-c50b-73ce-91be-734b712ae391"

      assert {:exact, ^uuid} = Helpers.uuid_prefix_bounds(uuid)
      assert {:exact, ^uuid} = Helpers.uuid_prefix_bounds("  #{String.upcase(uuid)}  ")
      assert {:exact, ^uuid} = Helpers.uuid_prefix_bounds(String.replace(uuid, "-", ""))
    end

    test "expands hyphenated and compact hex prefixes into inclusive UUID bounds" do
      assert {:range, "a1b2c3d4-0000-0000-0000-000000000000",
              "a1b2c3d4-ffff-ffff-ffff-ffffffffffff"} =
               Helpers.uuid_prefix_bounds("A1B2C3D4")

      assert {:range, "a1b2c3d4-0000-0000-0000-000000000000",
              "a1b2c3d4-ffff-ffff-ffff-ffffffffffff"} =
               Helpers.uuid_prefix_bounds("a1b2c3d4-")

      assert {:range, "a1b2c3d4-e5f6-0000-0000-000000000000",
              "a1b2c3d4-e5f6-ffff-ffff-ffffffffffff"} =
               Helpers.uuid_prefix_bounds("a1b2c3d4-e5f6")

      assert {:range, "a1b2c3d4-e500-0000-0000-000000000000",
              "a1b2c3d4-e5ff-ffff-ffff-ffffffffffff"} =
               Helpers.uuid_prefix_bounds("a1b2c3d4e5")
    end

    test "rejects blank, non-hex, overlong, misplaced-hyphen, and non-binary inputs" do
      for invalid <- [
            nil,
            123,
            "",
            "   ",
            "-",
            "zzzz",
            "a1b2-c3",
            "dead-beef",
            String.duplicate("a", 33),
            "0198f38e-c50b-73ce-91be-734b712ae3910"
          ] do
        assert :error = Helpers.uuid_prefix_bounds(invalid),
               "expected :error for #{inspect(invalid)}"
      end
    end
  end

  describe "escape_like/1" do
    test "escapes backslash, percent, and underscore metacharacters" do
      assert Helpers.escape_like("100% of my_flow\\step") == "100\\% of my\\_flow\\\\step"
      assert Helpers.escape_like("plain text") == "plain text"
    end
  end
end
