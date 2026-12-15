defmodule ExIceberg.Rest.CatalogIntegrationTest do
  use ExUnit.Case, async: true
  alias ExIceberg.Rest.Catalog
  alias ExIceberg.{NamespaceIdent, Table, TableIdent, Types}
  alias ExIceberg.Table.{ManifestsTable, MetadataTable, SnapshotsTable}

  @moduletag :integration

  defmodule SimpleSchema do
    use ExIceberg.Schema

    schema "simple_table" do
      field(:id, :long, required: true)
      field(:name, :string)
    end
  end

  defmodule PrimitiveTypesSchema do
    use ExIceberg.Schema

    schema "all_primitives" do
      field(:id, :long, required: true)
      field(:active, :boolean)
      field(:age, :int)
      field(:score, :float)
      field(:rating, :double)
      field(:name, :string)
      field(:user_id, :uuid)
      field(:birth_date, :date)
      field(:created_at, :timestamp)
      field(:data, :binary)
    end
  end

  defmodule ParametricTypesSchema do
    use ExIceberg.Schema

    schema "parametric_types" do
      field(:id, :long, required: true)
      field(:price, ExIceberg.Types.decimal(10, 2))
      field(:hash, ExIceberg.Types.fixed(32))
    end
  end

  defmodule ComplexTypesSchema do
    use ExIceberg.Schema

    schema "complex_types" do
      field(:id, :long, required: true)
      field(:tags, ExIceberg.Types.list(:string, element_required: true))
      field(:metadata, ExIceberg.Types.map(:string, :string, value_required: false))
      field(:flags, Types.list(:boolean))
      field(:scores, Types.map(:string, :double))
      field(:item, Types.struct([Types.field("date", :date)]))

      field(
        :address,
        ExIceberg.Types.struct([
          ExIceberg.Types.field("street", :string),
          ExIceberg.Types.field("city", :string),
          ExIceberg.Types.field("zip", :int)
        ])
      )
    end
  end

  @api "http://127.0.0.1:8181/api"
  @uri "#{@api}/catalog"
  @token_url "#{@uri}/v1/oauth/tokens"
  @scope "PRINCIPAL_ROLE:ALL"
  @credential "root:ex_iceberg_test"

  setup_all do
    response =
      Req.post!(@token_url,
        auth: {:basic, @credential},
        form: [grant_type: "client_credentials", scope: @scope]
      )

    assert %Req.Response{status: 200, body: %{"access_token" => token}} = response
    http = Req.new(base_url: @api, auth: {:bearer, token}, retry: false)
    warehouse = unique_name("ex_iceberg")
    location = "file:///tmp/#{warehouse}/"
    path = "/management/v1/catalogs/#{warehouse}"

    catalog = %{
      name: warehouse,
      type: "INTERNAL",
      properties: %{
        "default-base-location" => location,
        # A rename changes the namespace, not the location of the existing files.
        "polaris.config.allow.unstructured.table.location" => "true"
      },
      storageConfigInfo: %{storageType: "FILE", allowedLocations: [location]}
    }

    assert %{status: 201} =
             Req.post!(http, url: "/management/v1/catalogs", json: %{catalog: catalog})

    on_exit(fn -> assert %{status: 204} = Req.delete!(http, url: path) end)

    assert %{status: 201} =
             Req.put!(http,
               url: "#{path}/catalog-roles/catalog_admin/grants",
               json: %{grant: %{type: "catalog", privilege: "CATALOG_MANAGE_CONTENT"}}
             )

    config = %{
      uri: @uri,
      warehouse: warehouse,
      credential: @credential,
      oauth2_server_uri: @token_url,
      scope: @scope
    }

    [
      catalog: Catalog.new("polaris", config),
      config: config,
      http: http,
      token: token,
      location: location
    ]
  end

  defp unique_name(prefix), do: prefix <> "_" <> Base.encode16(:crypto.strong_rand_bytes(8))

  defp namespace_path(warehouse, namespace) do
    "/catalog/v1/#{warehouse}/namespaces/#{Enum.join(namespace.parts, "%1F")}"
  end

  defp create_namespace(%{catalog: catalog, http: http} = ctx, parent \\ nil) do
    name = unique_name("ns")
    namespace = NamespaceIdent.new(if parent, do: "#{parent}.#{name}", else: name)
    assert {:ok, ^catalog, ^namespace} = Catalog.create_namespace(catalog, namespace)
    path = namespace_path(ctx.config.warehouse, namespace)

    # Use the server's current names, including tables renamed before an assertion failed.
    on_exit(fn ->
      assert %{status: 200, body: %{"identifiers" => tables}} =
               Req.get!(http, url: "#{path}/tables")

      for %{"name" => table} <- tables do
        assert %{status: 204} = Req.delete!(http, url: "#{path}/tables/#{table}")
      end

      assert %{status: 204} = Req.delete!(http, url: path)
    end)

    namespace
  end

  defp setup_table(ctx) do
    namespace = create_namespace(ctx)
    [namespace: namespace, ident: TableIdent.new(namespace, SimpleSchema.__table_name__())]
  end

  defp create_table(catalog, ident, properties \\ %{}) do
    assert {:ok, ^catalog, %Table{} = table} =
             SimpleSchema.create_table(catalog, ident, properties)

    table
  end

  defp load_metadata(catalog, ident) do
    assert {:ok, ^catalog, %Table{} = table} = Catalog.load_table(catalog, ident)
    Table.metadata(table)
  end

  describe "authentication" do
    test "client credentials and a bearer token see the same namespaces", ctx do
      namespace = create_namespace(ctx)
      config = %{uri: @uri, warehouse: ctx.config.warehouse, token: ctx.token}
      reader = Catalog.new("token", config)

      assert {:ok, ^reader, namespaces} = Catalog.list_namespaces(reader)
      assert namespace in namespaces
    end

    test "rejects a wrong client secret at the real token endpoint", ctx do
      catalog = Catalog.new("invalid", %{ctx.config | credential: "root:wrong"})

      assert {:error, ^catalog, reason} = Catalog.list_namespaces(catalog)
      assert reason =~ ~r/401|invalid_client|unauthorized/i
    end

    test "an invalid bearer token is not interpreted as an absent table", ctx do
      namespace = create_namespace(ctx)
      ident = TableIdent.new(namespace, "private_table")
      create_table(ctx.catalog, ident)

      catalog =
        Catalog.new("invalid", %{uri: @uri, warehouse: ctx.config.warehouse, token: "invalid"})

      assert {:error, ^catalog, _} = Catalog.table_exists?(catalog, ident)
      assert {:error, ^catalog, _} = Catalog.drop_table(catalog, ident)
      assert {:ok, _, true} = Catalog.table_exists?(ctx.catalog, ident)
    end
  end

  describe "namespaces" do
    test "lists only top-level namespaces and preserves nested identifiers", ctx do
      parent = create_namespace(ctx)
      child = create_namespace(ctx, parent)
      assert {:ok, _, namespaces} = Catalog.list_namespaces(ctx.catalog)
      assert parent in namespaces
      refute child in namespaces

      ident = TableIdent.new(child, "events")
      original = create_table(ctx.catalog, ident)
      assert load_metadata(ctx.catalog, ident) == Table.metadata(original)

      assert {:ok, _, false} =
               Catalog.table_exists?(ctx.catalog, TableIdent.new(parent, "events"))
    end

    test "duplicate creation fails without replacing the namespace", %{catalog: catalog} = ctx do
      namespace = create_namespace(ctx)
      assert {:error, ^catalog, reason} = Catalog.create_namespace(catalog, namespace)
      assert reason =~ ~r/409|conflict|already exists/i

      assert {:ok, ^catalog, namespaces} = Catalog.list_namespaces(catalog)
      assert Enum.count(namespaces, &(&1 == namespace)) == 1
    end

    test "cannot create a table in a missing namespace", %{catalog: catalog} do
      namespace = NamespaceIdent.new(unique_name("missing"))
      ident = TableIdent.new(namespace, "events")

      assert {:error, ^catalog, reason} = SimpleSchema.create_table(catalog, ident)
      assert reason =~ "Failed to create table"
      assert {:ok, ^catalog, false} = Catalog.table_exists?(catalog, ident)
      assert {:ok, ^catalog, namespaces} = Catalog.list_namespaces(catalog)
      refute namespace in namespaces
    end
  end

  describe "table lifecycle" do
    setup :setup_table

    test "persists schema, properties and identity through rename, then drops the table",
         %{catalog: catalog, ident: ident} = ctx do
      assert {:ok, ^catalog, false} = Catalog.table_exists?(catalog, ident)
      table = create_table(catalog, ident, %{"owner" => "analytics"})
      assert {:ok, ^catalog, true} = Catalog.table_exists?(catalog, ident)
      metadata = load_metadata(catalog, ident)

      assert %{
               "table_uuid" => uuid,
               "format_version" => 2,
               "schema_id" => 0,
               "location" => location,
               "properties" => %{"owner" => "analytics"},
               "fields" => [
                 %{"id" => 1, "name" => "id", "required" => true, "type" => id_type},
                 %{"id" => 2, "name" => "name", "required" => false, "type" => name_type}
               ]
             } = metadata

      assert id_type =~ "Long"
      assert name_type =~ "String"
      assert String.starts_with?(location, ctx.location)
      assert metadata == Table.metadata_ref(table)
      renamed = TableIdent.new(ident.namespace, "renamed")

      assert {:ok, ^catalog, %{"renamed" => message}} =
               Catalog.rename_table(catalog, ident, renamed)

      assert message == "#{ident} -> #{renamed}"
      assert {:ok, ^catalog, false} = Catalog.table_exists?(catalog, ident)
      assert {:error, ^catalog, _} = Catalog.load_table(catalog, ident)
      assert {:ok, ^catalog, true} = Catalog.table_exists?(catalog, renamed)
      assert {:ok, ^catalog, loaded} = Catalog.load_table(catalog, renamed)
      assert Table.metadata(loaded) == metadata

      inspection = Table.inspect(loaded)
      assert %{"table_uuid" => ^uuid, "location" => ^location} = MetadataTable.info(inspection)
      assert %SnapshotsTable{table_metadata: ^metadata} = MetadataTable.snapshots(inspection)
      assert %ManifestsTable{table_metadata: ^metadata} = MetadataTable.manifests(inspection)

      assert {:ok, ^catalog, ^renamed} = Catalog.drop_table(catalog, renamed)
      assert {:ok, ^catalog, false} = Catalog.table_exists?(catalog, renamed)
      assert {:error, ^catalog, _} = Catalog.load_table(catalog, renamed)
      assert {:error, ^catalog, reason} = Catalog.drop_table(catalog, renamed)
      assert reason =~ "Failed to drop table"
    end

    test "duplicate create cannot overwrite the original schema or properties", ctx do
      %{catalog: catalog, ident: ident} = ctx
      before = create_table(catalog, ident, %{"owner" => "original"}) |> Table.metadata()

      assert {:error, ^catalog, reason} =
               PrimitiveTypesSchema.create_table(catalog, ident, %{"owner" => "replacement"})

      assert reason =~ ~r/409|conflict|already exists/i
      assert load_metadata(catalog, ident) == before
    end

    test "moving a table to another namespace preserves its identity", ctx do
      %{catalog: catalog, ident: source} = ctx
      destination = TableIdent.new(create_namespace(ctx), source.name)
      metadata = create_table(catalog, source) |> Table.metadata()
      assert {:ok, ^catalog, false} = Catalog.table_exists?(catalog, destination)
      assert {:ok, ^catalog, _} = Catalog.rename_table(catalog, source, destination)
      assert {:ok, ^catalog, false} = Catalog.table_exists?(catalog, source)
      assert load_metadata(catalog, destination) == metadata
    end

    test "a conflicting move leaves both same-named tables unchanged", ctx do
      %{catalog: catalog, ident: source} = ctx
      destination = TableIdent.new(create_namespace(ctx), source.name)
      first = create_table(catalog, source) |> Table.metadata()
      second = create_table(catalog, destination) |> Table.metadata()
      refute first["table_uuid"] == second["table_uuid"]

      assert {:error, ^catalog, reason} = Catalog.rename_table(catalog, source, destination)
      assert reason =~ "TableAlreadyExists"
      assert load_metadata(catalog, source) == first
      assert load_metadata(catalog, destination) == second
      assert {:ok, ^catalog, ^source} = Catalog.drop_table(catalog, source)
      assert load_metadata(catalog, destination) == second
    end

    test "a failed move to a missing namespace preserves the source", ctx do
      %{catalog: catalog, ident: source} = ctx
      destination = TableIdent.new(NamespaceIdent.new(unique_name("missing")), source.name)
      metadata = create_table(catalog, source) |> Table.metadata()

      assert {:error, ^catalog, reason} = Catalog.rename_table(catalog, source, destination)
      assert reason =~ "TableNotFound"
      assert load_metadata(catalog, source) == metadata
      assert {:ok, ^catalog, false} = Catalog.table_exists?(catalog, destination)
    end

    test "another client sees a new identity and schema after drop and recreate", ctx do
      %{catalog: catalog, ident: ident} = ctx

      reader =
        Catalog.new("reader", %{uri: @uri, warehouse: ctx.config.warehouse, token: ctx.token})

      create_table(catalog, ident, %{"owner" => "original"})
      original = load_metadata(reader, ident)

      assert {:ok, ^catalog, ^ident} = Catalog.drop_table(catalog, ident)
      assert {:ok, ^reader, false} = Catalog.table_exists?(reader, ident)
      assert {:ok, ^catalog, _} = ParametricTypesSchema.create_table(catalog, ident)

      replacement = load_metadata(reader, ident)
      refute replacement["table_uuid"] == original["table_uuid"]
      refute Map.has_key?(replacement["properties"], "owner")
      assert Enum.map(replacement["fields"], & &1["name"]) == ["id", "price", "hash"]
    end

    test "loading a missing table fails", %{catalog: catalog, ident: ident} do
      assert {:ok, ^catalog, false} = Catalog.table_exists?(catalog, ident)
      assert {:error, ^catalog, reason} = Catalog.load_table(catalog, ident)
      assert reason =~ "Failed to load table"
    end

    test "renaming a missing table does not create the destination", ctx do
      %{catalog: catalog, ident: ident} = ctx
      destination = TableIdent.new(ident.namespace, "destination")

      assert {:error, ^catalog, reason} = Catalog.rename_table(catalog, ident, destination)
      assert reason =~ "Failed to rename table"
      assert {:ok, ^catalog, false} = Catalog.table_exists?(catalog, destination)
    end

    test "invalidation reveals a property commit made by a different client", ctx do
      %{catalog: catalog, ident: ident} = ctx
      table = create_table(catalog, ident, %{"revision" => "one"})
      cached = Table.metadata(table)
      path = namespace_path(ctx.config.warehouse, ident.namespace)

      assert %{status: 200} =
               Req.post!(ctx.http,
                 url: "#{path}/tables/#{ident.name}",
                 json: %{
                   requirements: [%{type: "assert-table-uuid", uuid: cached["table_uuid"]}],
                   updates: [%{action: "set-properties", updates: %{revision: "two"}}]
                 }
               )

      fresh = load_metadata(catalog, ident)
      assert fresh["properties"]["revision"] == "two"
      assert Table.metadata_ref(table)["properties"]["revision"] == "one"
      assert :ok = Table.invalidate_cache(table)
      assert Table.metadata(table) == fresh
    end

    test "a dropped table cannot be read again after invalidating its cache", ctx do
      table = create_table(ctx.catalog, ctx.ident)
      cached = Table.metadata(table)
      assert {:ok, _, _} = Catalog.drop_table(ctx.catalog, ctx.ident)
      assert Table.metadata(table) == cached
      assert :ok = Table.invalidate_cache(table)
      assert_raise RuntimeError, ~r/Failed to load table/, fn -> Table.metadata(table) end
    end
  end

  describe "schema round trips" do
    setup :setup_table

    defp persisted_fields(ctx, schema) do
      ident = TableIdent.new(ctx.namespace, schema.__table_name__())
      assert {:ok, _, _} = schema.create_table(ctx.catalog, ident)
      Map.new(rest_fields(ctx, ident), &{&1["name"], &1["type"]})
    end

    defp rest_fields(ctx, ident) do
      metadata = load_metadata(ctx.catalog, ident)
      path = namespace_path(ctx.config.warehouse, ctx.namespace)

      assert %{status: 200, body: %{"metadata" => iceberg}} =
               Req.get!(ctx.http, url: "#{path}/tables/#{ident.name}")

      assert iceberg["table-uuid"] == metadata["table_uuid"]
      [%{"fields" => fields}] = iceberg["schemas"]
      assert Enum.map(fields, & &1["name"]) == Enum.map(metadata["fields"], & &1["name"])
      fields
    end

    test "stores all supported primitive types", ctx do
      assert persisted_fields(ctx, PrimitiveTypesSchema) == %{
               "id" => "long",
               "active" => "boolean",
               "age" => "int",
               "score" => "float",
               "rating" => "double",
               "name" => "string",
               "user_id" => "uuid",
               "birth_date" => "date",
               "created_at" => "timestamp",
               "data" => "binary"
             }
    end

    test "preserves decimal precision and scale and fixed width", ctx do
      assert %{"price" => "decimal(10, 2)", "hash" => "fixed[32]"} =
               persisted_fields(ctx, ParametricTypesSchema)
    end

    test "preserves nested types and requiredness", ctx do
      assert %{
               "tags" => %{"type" => "list", "element" => "string", "element-required" => true},
               "metadata" => %{
                 "type" => "map",
                 "key" => "string",
                 "value" => "string",
                 "value-required" => false
               },
               "flags" => %{"type" => "list", "element" => "boolean", "element-required" => false},
               "scores" => %{
                 "type" => "map",
                 "key" => "string",
                 "value" => "double",
                 "value-required" => false
               },
               "item" => %{
                 "type" => "struct",
                 "fields" => [%{"name" => "date", "type" => "date", "required" => false}]
               },
               "address" => %{
                 "type" => "struct",
                 "fields" => [
                   %{"name" => "street", "type" => "string"},
                   %{"name" => "city", "type" => "string"},
                   %{"name" => "zip", "type" => "int"}
                 ]
               }
             } = persisted_fields(ctx, ComplexTypesSchema)
    end

    test "preserves parameters and requiredness in nested map keys and values", ctx do
      key = Types.struct([Types.field("hash", Types.fixed(16), required: true)])
      value = Types.list(Types.decimal(12, 3), element_required: false)
      field = Types.field("prices", Types.map(key, value, value_required: true), required: true)

      assert {:ok, _, _} = Catalog.create_table(ctx.catalog, ctx.ident, [field])

      assert [
               %{
                 "name" => "prices",
                 "required" => true,
                 "type" => %{
                   "type" => "map",
                   "key" => %{
                     "type" => "struct",
                     "fields" => [%{"name" => "hash", "type" => "fixed[16]", "required" => true}]
                   },
                   "value-required" => true,
                   "value" => %{
                     "type" => "list",
                     "element-required" => false,
                     "element" => "decimal(12, 3)"
                   }
                 }
               }
             ] = rest_fields(ctx, ctx.ident)
    end

    test "accepts eight nested containers", ctx do
      type = Enum.reduce(1..8, :uuid, fn _, type -> Types.list(type) end)
      fields = [Types.field("data", type)]
      assert {:ok, _, _} = Catalog.create_table(ctx.catalog, ctx.ident, fields)
      assert [%{"type" => stored}] = rest_fields(ctx, ctx.ident)
      assert get_in(stored, List.duplicate("element", 8)) == "uuid"
    end

    test "unsupported types and excessive nesting leave no table", ctx do
      too_deep = Enum.reduce(1..8, Types.map(:long, :int), fn _, type -> Types.list(type) end)

      for {type, path, kind} <- [
            {Types.list(Types.map(:string, :unknown)), "data.element.value", "unknown"},
            {too_deep, "data" <> String.duplicate(".element", 8), "map"}
          ] do
        fields = [Types.field("data", type)]
        assert {:error, _, reason} = Catalog.create_table(ctx.catalog, ctx.ident, fields)
        assert reason =~ path
        assert reason =~ kind
        assert {:ok, _, false} = Catalog.table_exists?(ctx.catalog, ctx.ident)
      end
    end
  end

  describe "connection failures" do
    setup do
      # A closed loopback port avoids relying on DNS or an external server.
      catalog = Catalog.new("offline", %{uri: "http://127.0.0.1:0", warehouse: "offline"})
      [offline: catalog, ident: TableIdent.from_string("offline.events")]
    end

    test "listing namespaces returns an error", %{offline: catalog} do
      assert {:error, ^catalog, reason} = Catalog.list_namespaces(catalog)
      assert reason =~ "Failed to list namespaces"
    end

    test "creating a namespace returns an error", %{offline: catalog, ident: ident} do
      assert {:error, ^catalog, reason} = Catalog.create_namespace(catalog, ident.namespace)
      assert reason =~ "Failed to create namespace"
    end

    test "checking existence does not return false on a transport error", ctx do
      assert {:error, _, reason} = Catalog.table_exists?(ctx.offline, ctx.ident)
      assert reason =~ "Failed to check table existence"
    end

    test "creating a table returns an error", ctx do
      assert {:error, _, reason} = SimpleSchema.create_table(ctx.offline, ctx.ident)
      assert reason =~ "Failed to create table"
    end

    test "OAuth2 cannot connect to an unavailable catalog", %{config: config} do
      catalog = Catalog.new("offline", %{config | uri: "http://127.0.0.1:0"})
      assert {:error, ^catalog, reason} = Catalog.list_namespaces(catalog)
      assert reason =~ "Failed to list namespaces"
    end
  end
end
