#[derive(Debug, PartialEq)]
pub enum Error {
    Unsupported(String),
    Sql(String),
}

#[derive(Debug, PartialEq)]
pub enum Value {
    Null,
    Integer(i64),
    Text(String),
}

pub type Rows = Vec<Vec<Value>>;

#[derive(Default)]
pub struct Database;

impl Database {
    pub fn execute(&mut self, _sql: &str) -> Result<Option<Rows>, Error> {
        Err(Error::Unsupported("SQL executor pending".into()))
    }
}
