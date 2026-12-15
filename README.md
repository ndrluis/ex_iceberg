# ExIceberg

**ExIceberg** is an Elixir library for interacting with [Apache Iceberg](https://iceberg.apache.org/) REST catalogs. Built on top of [iceberg-rust](https://github.com/apache/iceberg-rust) with native Rust NIFs for high performance.

## Features

- **REST Catalog Support** - Connect to Iceberg REST catalogs with OAuth2 authentication
- **Schema Definition** - Ecto-inspired API for defining table schemas
- **Cross-Platform** - Precompiled binaries for major platforms (no Rust toolchain required)
- **High Performance** - Native Rust implementation via NIFs

## Installation

ExIceberg requires Elixir 1.18 or later. CI tests Elixir 1.18 on Erlang/OTP 27,
1.19 on OTP 28, and 1.20 on OTP 29.

Add `ex_iceberg` to your `mix.exs` dependencies:

```elixir
def deps do
  [
    {:ex_iceberg, "~> 0.4.0"}
  ]
end
```

## Usage

### Basic REST Catalog Operations

```elixir
# Configure catalog
config = %{
  uri: "http://localhost:8181/api/catalog",
  warehouse: "my_warehouse",
  token: System.fetch_env!("POLARIS_TOKEN")
}

# Create catalog instance
catalog = ExIceberg.Rest.Catalog.new("my_catalog", config)

# List namespaces
{:ok, catalog, namespaces} = ExIceberg.Rest.Catalog.list_namespaces(catalog)

# Create namespace
namespace = ExIceberg.NamespaceIdent.new("my_namespace")
{:ok, catalog, _} = ExIceberg.Rest.Catalog.create_namespace(catalog, namespace)

# Check if table exists
table = ExIceberg.TableIdent.new(namespace, "my_table")
{:ok, catalog, exists?} = ExIceberg.Rest.Catalog.table_exists?(catalog, table)
```

### Nested table fields

`ExIceberg.Schema` and `ExIceberg.Rest.Catalog.create_table/4` accept up to eight
nested lists, maps or structs per field path. The table itself does not count.
Map keys and values can both be nested. Keys are always required; fields,
list elements and map values are optional unless marked otherwise.

```elixir
alias ExIceberg.Types

prices = Types.map(:uuid, Types.list(Types.decimal(12, 3), element_required: true),
  value_required: true
)

fields = [Types.field("prices", prices, required: true)]
{:ok, catalog, table} = ExIceberg.Rest.Catalog.create_table(catalog, table, fields)
```

At any depth, supported leaf types are `:boolean`, `:int`, `:long`, `:float`,
`:double`, `:string`, `:uuid`, `:date`, `:timestamp`, `:binary`, `Types.decimal/2`
(precision 1–38, scale 0–precision) and `Types.fixed/1` (length 1–2,147,483,647).
An unsupported type or excessive nesting returns `{:error, catalog, reason}`
before contacting the catalog. The reason identifies the type and its path,
for example `prices.value.element`.

### OAuth2 Authentication

```elixir
config = %{
  uri: "http://localhost:8181/api/catalog",
  warehouse: "my_warehouse",
  credential: "client_id:client_secret",
  oauth2_server_uri: "http://localhost:8181/api/catalog/v1/oauth/tokens",
  scope: "PRINCIPAL_ROLE:ALL"
}

catalog = ExIceberg.Rest.Catalog.new("my_catalog", config)
```

## Development

### Prerequisites

- Elixir and Erlang/OTP (see `.tool-versions` for the development versions)
- Rust 1.95+ for local compilation. Use the version in `rust-toolchain.toml` with rustup to avoid [NIF loading failures on macOS 27](https://github.com/rust-lang/rust/issues/157750).
- Docker (for integration tests)

### Setup

```bash
# Install dependencies
mix deps.get

# Build from source when working from a Git checkout
export EX_ICEBERG_BUILD=true
mix compile

# Run tests
mix test

# Run integration tests (requires Docker Compose v2)
docker compose up -d --wait
mix test.integration
docker compose down
```

The integration suite creates a temporary catalog in Apache Polaris on `127.0.0.1:8181`
and removes it after the run. Polaris uses its built-in OAuth2 server, an in-memory
metastore and container-local files. This setup is for testing only. In the examples
above, `warehouse` is the name of an existing Polaris catalog.

### Force Local Compilation

If you need to compile from source instead of using precompiled binaries:

```bash
EX_ICEBERG_BUILD=true mix compile
```

## Contributing

1. Fork the repository
2. Create a feature branch
3. Add tests for your changes
4. Ensure all tests pass
5. Submit a pull request

## License

This project is licensed under the [Apache License 2.0](https://github.com/ndrluis/ex_iceberg/blob/main/LICENSE).

## Acknowledgments

- Built on [iceberg-rust](https://github.com/apache/iceberg-rust) - The official Rust implementation of Apache Iceberg
- Inspired by [Ecto](https://github.com/elixir-ecto/ecto) - For the schema definition API
- Uses [Rustler](https://github.com/rusterlium/rustler) - For seamless Elixir/Rust integration
- Integration tests use [Apache Polaris](https://polaris.apache.org/), an Iceberg REST catalog.
