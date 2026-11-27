#[derive(Debug, PartialEq)]
pub enum Error {
    Unsupported(String),
    Sql(String),
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Value {
    Null,
    Integer(i64),
    Text(String),
}

pub type Rows = Vec<Vec<Value>>;

mod memory;
mod parser;
pub use memory::Database;
