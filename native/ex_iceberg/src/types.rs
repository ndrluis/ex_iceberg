use iceberg::spec::{
    ListType, MapType, NestedField, NestedFieldRef, PrimitiveType, Schema, StructType, Type,
};
use rustler::{NifStruct, NifTaggedEnum, Term};

const MAX_NESTING: usize = 8;

// Decode one level at a time so even unknown types have a path and nesting is
// bounded before Rustler descends into the next level.
#[derive(NifStruct)]
#[rustler(decode)]
#[module = "ExIceberg.Types.Field"]
pub struct IcebergField<'env> {
    name: &'env str,
    field_type: Term<'env>,
    required: bool,
}

#[derive(NifTaggedEnum)]
#[rustler(decode)]
enum IcebergFieldType<'env> {
    Boolean,
    Int,
    Long,
    Float,
    Double,
    String,
    Uuid,
    Date,
    Timestamp,
    Binary,
    Decimal {
        precision: u32,
        scale: u32,
    },
    Fixed {
        length: u32,
    },
    List {
        element_type: Term<'env>,
        element_required: bool,
    },
    Map {
        key_type: Term<'env>,
        value_type: Term<'env>,
        value_required: bool,
    },
    Struct {
        fields: Vec<IcebergField<'env>>,
    },
}

pub fn table_schema(fields: Vec<IcebergField<'_>>) -> Result<Schema, String> {
    let fields = SchemaConverter::default().fields(fields)?;
    Schema::builder()
        .with_fields(fields)
        .build()
        .map_err(|e| e.to_string())
}

#[derive(Default)]
struct SchemaConverter<'env> {
    last_id: i32,
    path: Vec<&'env str>,
}

impl<'env> SchemaConverter<'env> {
    fn fields(&mut self, fields: Vec<IcebergField<'env>>) -> Result<Vec<NestedFieldRef>, String> {
        fields
            .into_iter()
            .map(|field| self.field(field.name, field.field_type, field.required))
            .collect()
    }

    fn field(
        &mut self,
        name: &'env str,
        term: Term<'env>,
        required: bool,
    ) -> Result<NestedFieldRef, String> {
        self.last_id += 1;
        let id = self.last_id;
        self.path.push(name);
        let field_type = self.field_type(term)?;
        self.path.pop();
        Ok(NestedField::new(id, name, field_type, required).into())
    }

    fn check_depth(&self, kind: &str) -> Result<(), String> {
        if self.path.len() > MAX_NESTING {
            return Err(format!(
                "Unsupported {kind} at {}: maximum nesting depth is {MAX_NESTING}",
                self.path.join(".")
            ));
        }
        Ok(())
    }

    fn field_type(&mut self, term: Term<'env>) -> Result<Type, String> {
        let invalid = || {
            format!(
                "Invalid or unsupported type {term:?} at {}",
                self.path.join(".")
            )
        };
        let field_type = term.decode().map_err(|_| invalid())?;
        Ok(match field_type {
            IcebergFieldType::Boolean => Type::Primitive(PrimitiveType::Boolean),
            IcebergFieldType::Int => Type::Primitive(PrimitiveType::Int),
            IcebergFieldType::Long => Type::Primitive(PrimitiveType::Long),
            IcebergFieldType::Float => Type::Primitive(PrimitiveType::Float),
            IcebergFieldType::Double => Type::Primitive(PrimitiveType::Double),
            IcebergFieldType::String => Type::Primitive(PrimitiveType::String),
            IcebergFieldType::Uuid => Type::Primitive(PrimitiveType::Uuid),
            IcebergFieldType::Date => Type::Primitive(PrimitiveType::Date),
            IcebergFieldType::Timestamp => Type::Primitive(PrimitiveType::Timestamp),
            IcebergFieldType::Binary => Type::Primitive(PrimitiveType::Binary),
            IcebergFieldType::Decimal { precision, scale } => {
                if scale > precision {
                    return Err(invalid());
                }
                Type::decimal(precision, scale).map_err(|_| invalid())?
            }
            IcebergFieldType::Fixed { length } => {
                if length == 0 || length > i32::MAX as u32 {
                    return Err(invalid());
                }
                Type::Primitive(PrimitiveType::Fixed(length.into()))
            }
            IcebergFieldType::List {
                element_type,
                element_required,
            } => {
                self.check_depth("list")?;
                Type::List(ListType {
                    element_field: self.field("element", element_type, element_required)?,
                })
            }
            IcebergFieldType::Map {
                key_type,
                value_type,
                value_required,
            } => {
                self.check_depth("map")?;
                Type::Map(MapType {
                    key_field: self.field("key", key_type, true)?,
                    value_field: self.field("value", value_type, value_required)?,
                })
            }
            IcebergFieldType::Struct { fields } => {
                self.check_depth("struct")?;
                Type::Struct(StructType::new(self.fields(fields)?))
            }
        })
    }
}

#[derive(Debug, Clone, NifStruct)]
#[module = "ExIceberg.NamespaceIdent"]
pub struct ElixirNamespaceIdent {
    pub parts: Vec<String>,
}

#[derive(Debug, Clone, NifStruct)]
#[module = "ExIceberg.TableIdent"]
pub struct ElixirTableIdent {
    pub namespace: ElixirNamespaceIdent,
    pub name: String,
}
