defmodule ExIceberg.Rest.CatalogTest do
  use ExUnit.Case, async: true

  alias ExIceberg.Rest.Catalog
  alias ExIceberg.{TableIdent, Types}

  describe "new/2" do
    test "creates a catalog with basic config" do
      config = %{uri: "http://localhost:8181"}
      catalog = Catalog.new("test", config)

      assert %Catalog{} = catalog
      assert catalog.name == "test"
      assert catalog.config.uri == "http://localhost:8181"
      assert is_reference(catalog.nif_catalog_resource)
    end

    test "inspecting the catalog or its config does not disclose authentication secrets" do
      catalog =
        Catalog.new("private", %{
          uri: "https://catalog.example",
          credential: "client:private-secret",
          token: "private-token"
        })

      for value <- [catalog, catalog.config] do
        output = inspect(value)
        assert output =~ "https://catalog.example"
        refute output =~ "private-secret"
        refute output =~ "private-token"
      end
    end

    test "creates a catalog with OAuth2 config" do
      config = %{
        uri: "http://localhost:8181",
        credential: "user:pass",
        oauth2_server_uri: "http://localhost:8080/token",
        scope: "catalog"
      }

      catalog = Catalog.new("oauth_test", config)

      assert %Catalog{} = catalog
      assert catalog.name == "oauth_test"
      assert catalog.config.uri == "http://localhost:8181"
      assert catalog.config.credential == "user:pass"
      assert catalog.config.oauth2_server_uri == "http://localhost:8080/token"
      assert catalog.config.scope == "catalog"
      assert is_reference(catalog.nif_catalog_resource)
    end
  end

  describe "create_table/4" do
    test "reports the invalid type and its path before connecting to the catalog" do
      catalog = Catalog.new("offline", %{uri: "http://127.0.0.1:0"})
      ident = TableIdent.from_string("ns.events")

      for {type, path, kind} <- [
            {Types.map(:unknown, :int), "data.key", "unknown"},
            {Types.map(:uuid, Types.list(:unknown)), "data.value.element", "unknown"},
            {Types.struct([Types.field("price", Types.decimal(4, 5))]), "data.price", "decimal"},
            {Types.list(Types.decimal(39, 0)), "data.element", "decimal"},
            {Types.list(Types.fixed(0)), "data.element", "fixed"}
          ] do
        fields = [Types.field("id", :long), Types.field("data", type)]
        assert {:error, ^catalog, reason} = Catalog.create_table(catalog, ident, fields)
        assert reason =~ path
        assert reason =~ kind
      end
    end
  end

  describe "rename_table/3" do
    setup do
      config = %{uri: "http://localhost:8181"}
      catalog = Catalog.new("test", config)
      {:ok, catalog: catalog}
    end

    test "returns error tuple when catalog is offline", %{catalog: catalog} do
      src_ident = TableIdent.from_string("namespace.old_table")
      dest_ident = TableIdent.from_string("namespace.new_table")

      result = Catalog.rename_table(catalog, src_ident, dest_ident)

      assert {:error, ^catalog, reason} = result
      assert is_binary(reason)
      assert String.contains?(reason, "Failed to rename table")
    end

    test "validates function signature", %{catalog: catalog} do
      # Test that the function accepts the correct parameters
      assert function_exported?(Catalog, :rename_table, 3)

      # Test parameter structure with structured identifiers
      src_ident = TableIdent.from_string("ns1.table1")
      dest_ident = TableIdent.from_string("ns2.table2")

      result = Catalog.rename_table(catalog, src_ident, dest_ident)
      assert match?({:error, _, _}, result)
    end
  end
end
