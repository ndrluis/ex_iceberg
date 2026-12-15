use rustler::{Atom, NifStruct, NifTaggedEnum, ResourceArc};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::runtime::Runtime;

use iceberg::table::Table;
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use iceberg_catalog_rest::{RestCatalog, RestCatalogBuilder};
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;

use crate::atoms;
use crate::table::SmartTableResource;
use crate::types::{table_schema, ElixirNamespaceIdent, ElixirTableIdent, IcebergField};

impl From<ElixirNamespaceIdent> for NamespaceIdent {
    fn from(elixir_ns: ElixirNamespaceIdent) -> Self {
        NamespaceIdent::from_vec(elixir_ns.parts).expect("Invalid namespace")
    }
}

impl From<NamespaceIdent> for ElixirNamespaceIdent {
    fn from(ns: NamespaceIdent) -> Self {
        ElixirNamespaceIdent { parts: ns.inner() }
    }
}

impl From<ElixirTableIdent> for TableIdent {
    fn from(elixir_table: ElixirTableIdent) -> Self {
        TableIdent::new(elixir_table.namespace.into(), elixir_table.name)
    }
}

impl From<TableIdent> for ElixirTableIdent {
    fn from(table: TableIdent) -> Self {
        ElixirTableIdent {
            namespace: table.namespace().clone().into(),
            name: table.name().to_string(),
        }
    }
}

pub struct RestCatalogResource {
    props: HashMap<String, String>,
    runtime: Runtime,
}

#[rustler::resource_impl]
impl rustler::Resource for RestCatalogResource {}

impl RestCatalogResource {
    pub fn new(uri: String, warehouse: Option<String>, mut props: HashMap<String, String>) -> Self {
        props.insert("uri".to_string(), uri);
        if let Some(warehouse) = warehouse {
            props.insert("warehouse".to_string(), warehouse);
        }

        Self {
            props,
            runtime: Runtime::new().unwrap(),
        }
    }

    pub async fn get_catalog(&self) -> iceberg::Result<RestCatalog> {
        RestCatalogBuilder::default()
            .with_storage_factory(Arc::new(OpenDalResolvingStorageFactory::new()))
            .load("ex_iceberg", self.props.clone())
            .await
    }

    pub(crate) fn load_table(&self, ident: &TableIdent) -> iceberg::Result<Table> {
        self.runtime.block_on(async {
            let catalog = self.get_catalog().await?;
            catalog.load_table(ident).await
        })
    }
}

#[derive(NifStruct)]
#[module = "ExIceberg.Rest.CatalogConfig"]
struct CatalogConfig {
    uri: String,
    warehouse: Option<String>,
    token: Option<String>,
    credential: Option<String>,
    oauth2_server_uri: Option<String>,
    scope: Option<String>,
    audience: Option<String>,
    resource: Option<String>,
}

#[derive(NifTaggedEnum)]
enum TableResult {
    Ok(ResourceArc<SmartTableResource>),
    Error(String),
}

#[rustler::nif]
pub fn rest_catalog_new(config: CatalogConfig) -> (Atom, ResourceArc<RestCatalogResource>) {
    let mut props = HashMap::new();

    if let Some(credential) = config.credential {
        props.insert("credential".to_string(), credential);
    }

    if let Some(oauth2_server_uri) = config.oauth2_server_uri {
        props.insert("oauth2-server-uri".to_string(), oauth2_server_uri);
    }

    if let Some(scope) = config.scope {
        props.insert("scope".to_string(), scope);
    }

    if let Some(token) = config.token {
        props.insert("token".to_string(), token);
    }

    if let Some(audience) = config.audience {
        props.insert("audience".to_string(), audience);
    }

    if let Some(resource) = config.resource {
        props.insert("resource".to_string(), resource);
    }

    let catalog_resource = RestCatalogResource::new(config.uri, config.warehouse, props);

    (atoms::ok(), ResourceArc::new(catalog_resource))
}

#[rustler::nif]
pub fn rest_catalog_list_namespaces(
    catalog_resource: ResourceArc<RestCatalogResource>,
) -> (Atom, Vec<ElixirNamespaceIdent>) {
    let result = catalog_resource.runtime.block_on(async {
        let catalog = catalog_resource.get_catalog().await?;
        catalog.list_namespaces(None).await
    });

    match result {
        Ok(namespaces) => {
            let elixir_namespaces: Vec<ElixirNamespaceIdent> =
                namespaces.into_iter().map(|ns| ns.into()).collect();
            (atoms::ok(), elixir_namespaces)
        }
        Err(e) => {
            let error_msg = format!("Failed to list namespaces: {}", e);
            (
                atoms::error(),
                vec![ElixirNamespaceIdent {
                    parts: vec![error_msg],
                }],
            )
        }
    }
}

#[rustler::nif]
pub fn rest_catalog_create_namespace(
    catalog_resource: ResourceArc<RestCatalogResource>,
    namespace: ElixirNamespaceIdent,
    properties: HashMap<String, String>,
) -> (Atom, ElixirNamespaceIdent) {
    let namespace_ident: NamespaceIdent = namespace.into();

    let result = catalog_resource.runtime.block_on(async {
        let catalog = catalog_resource.get_catalog().await?;
        catalog.create_namespace(&namespace_ident, properties).await
    });

    match result {
        Ok(namespace_obj) => {
            let elixir_namespace: ElixirNamespaceIdent = namespace_obj.name().clone().into();
            (atoms::ok(), elixir_namespace)
        }
        Err(e) => {
            let error_namespace = ElixirNamespaceIdent {
                parts: vec![format!("Failed to create namespace: {}", e)],
            };
            (atoms::error(), error_namespace)
        }
    }
}

#[rustler::nif]
pub fn rest_catalog_table_exists(
    catalog_resource: ResourceArc<RestCatalogResource>,
    table_ident: ElixirTableIdent,
) -> (Atom, bool) {
    let table_ident: TableIdent = table_ident.into();

    let result = catalog_resource.runtime.block_on(async {
        let catalog = catalog_resource.get_catalog().await?;
        catalog.table_exists(&table_ident).await
    });

    match result {
        Ok(exists) => (atoms::ok(), exists),
        Err(_) => (atoms::error(), false),
    }
}

#[rustler::nif]
pub fn rest_catalog_drop_table(
    catalog_resource: ResourceArc<RestCatalogResource>,
    table_ident: ElixirTableIdent,
) -> (Atom, ElixirTableIdent) {
    let table_ident_rust: TableIdent = table_ident.clone().into();

    let result = catalog_resource.runtime.block_on(async {
        let catalog = catalog_resource.get_catalog().await?;
        catalog.drop_table(&table_ident_rust).await
    });

    match result {
        Ok(()) => (atoms::ok(), table_ident),
        Err(e) => {
            let error_table = ElixirTableIdent {
                namespace: ElixirNamespaceIdent {
                    parts: vec![format!("Failed to drop table: {}", e)],
                },
                name: "error".to_string(),
            };
            (atoms::error(), error_table)
        }
    }
}

#[rustler::nif]
pub fn rest_catalog_create_table(
    catalog_resource: ResourceArc<RestCatalogResource>,
    table_ident: ElixirTableIdent,
    fields: Vec<IcebergField<'_>>,
    properties: HashMap<String, String>,
) -> TableResult {
    let table_schema = match table_schema(fields) {
        Ok(schema) => schema,
        Err(reason) => return TableResult::Error(format!("Failed to create table: {reason}")),
    };
    let table_ident: TableIdent = table_ident.into();
    let table_creation = TableCreation::builder()
        .name(table_ident.name.clone())
        .schema(table_schema)
        .properties(properties)
        .build();

    let result = catalog_resource.runtime.block_on(async {
        let catalog = catalog_resource.get_catalog().await?;
        catalog
            .create_table(table_ident.namespace(), table_creation)
            .await
    });

    match result {
        Ok(_) => TableResult::Ok(ResourceArc::new(SmartTableResource::new(
            catalog_resource,
            table_ident,
        ))),
        Err(e) => TableResult::Error(format!("Failed to create table: {}", e)),
    }
}

#[rustler::nif]
pub fn rest_catalog_load_table(
    catalog_resource: ResourceArc<RestCatalogResource>,
    table_ident: ElixirTableIdent,
) -> TableResult {
    let table_ident = table_ident.into();

    match catalog_resource.load_table(&table_ident) {
        Ok(_) => TableResult::Ok(ResourceArc::new(SmartTableResource::new(
            catalog_resource,
            table_ident,
        ))),
        Err(e) => TableResult::Error(format!("Failed to load table: {}", e)),
    }
}

#[rustler::nif]
pub fn rest_catalog_rename_table(
    catalog_resource: ResourceArc<RestCatalogResource>,
    src_table_ident: ElixirTableIdent,
    dest_table_ident: ElixirTableIdent,
) -> (Atom, HashMap<String, String>) {
    let src_table_ident_rust: TableIdent = src_table_ident.clone().into();
    let dest_table_ident_rust: TableIdent = dest_table_ident.clone().into();

    let result = catalog_resource.runtime.block_on(async {
        let catalog = catalog_resource.get_catalog().await?;
        catalog
            .rename_table(&src_table_ident_rust, &dest_table_ident_rust)
            .await
    });

    match result {
        Ok(()) => {
            let mut response = HashMap::new();
            let src_full_name = format!(
                "{}.{}",
                src_table_ident.namespace.parts.join("."),
                src_table_ident.name
            );
            let dest_full_name = format!(
                "{}.{}",
                dest_table_ident.namespace.parts.join("."),
                dest_table_ident.name
            );
            response.insert(
                "renamed".to_string(),
                format!("{} -> {}", src_full_name, dest_full_name),
            );
            (atoms::ok(), response)
        }
        Err(e) => {
            let mut error_response = HashMap::new();
            error_response.insert(
                "error".to_string(),
                format!("Failed to rename table: {}", e),
            );
            (atoms::error(), error_response)
        }
    }
}
