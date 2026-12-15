defmodule ExIceberg.Rest.CatalogConfig do
  @moduledoc """
  Connection settings for an Iceberg REST catalog.

  Pass a map with the catalog `:uri` and `:warehouse` to `ExIceberg.Rest.Catalog.new/2`.
  For authentication, supply a bearer `:token` or OAuth2 `:credential` and `:oauth2_server_uri`.
  """

  @derive {Inspect, except: [:token, :credential]}
  defstruct [
    :uri,
    :warehouse,
    :token,
    :credential,
    :oauth2_server_uri,
    :scope,
    :audience,
    :resource
  ]

  @type t :: %__MODULE__{
          uri: String.t(),
          warehouse: String.t() | nil,
          token: String.t() | nil,
          credential: String.t() | nil,
          oauth2_server_uri: String.t() | nil,
          scope: String.t() | nil,
          audience: String.t() | nil,
          resource: String.t() | nil
        }
end
