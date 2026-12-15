# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed

* Preserve nested field types, parameters and requiredness when creating tables. Unsupported types and nesting beyond eight levels now return an error with the field path instead of silently using `string` (#59).

## [0.4.0]

### Added

* Add Table module with metadata access and inspection capabilities
* Add MetadataTable module for table inspection (snapshots, manifests)
* Add SnapshotsTable and ManifestsTable modules for metadata inspection
* Add load_table functionality to REST catalog returning Table instances
* Add rename_table functionality to REST catalog for table renaming and namespace migration
* Add NamespaceIdent and TableIdent structured identifiers following iceberg-rust patterns
  * Support hierarchical namespaces (e.g., "level1.level2.level3")

### Changed

* **BREAKING**: Require Elixir 1.18 or later. Drop support for 1.16 and 1.17 and add CI coverage for 1.19 and 1.20.
* Remove Req and Plug from runtime dependencies.
* Update iceberg-rust to 0.11.0. Building from source now requires Rust 1.95 or later.
* Improve Rust code idiomaticity by refactoring build_config() method to use pattern matching instead of if-else chains
* **BREAKING**: All catalog functions now require structured identifiers (NamespaceIdent/TableIdent) instead of strings
  * `create_namespace/3` now requires NamespaceIdent instead of string
  * `table_exists?/2`, `drop_table/2`, `load_table/2` now require TableIdent instead of namespace + table_name
  * `create_table/4` now requires TableIdent instead of namespace + table_name
  * `rename_table/3` now requires two TableIdent structs instead of separate namespace + table_name parameters

### Fixed

* Fix HTTPS to HTTP conversion issue when connecting to production Iceberg clusters with Keycloak authentication
* Fix OAuth2 authentication missing content-type header issue

### Security

* Update native dependencies to address security advisories in TLS, HTTP, JSON and compression libraries.
* Use Rustls with the system trust store for catalog HTTPS requests.
* Omit OAuth2 credentials and bearer tokens when inspecting a catalog or its configuration.

## [0.3.0]

### Added

* Minimal implementation for REST Catalog using Iceberg Rust
  * list_namespaces
  * create_namespace
  * table_exists?
  * drop_table
  * create_table
* Schema implementation based on Ecto Schema style

### Changed

* Rewritten to use iceberg-rust

### Removed

* Elixir implementation to connect with Rest Catalog.

## [0.2.0]

Official first release

## [0.1.0]

First release (retired)
