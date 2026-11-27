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

#[derive(Debug, PartialEq)]
pub struct QueryResult {
    pub columns: usize,
    pub rows: Rows,
}

mod memory;
mod parser;
pub use memory::Database;

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn failed_insert_preserves_the_table() {
        let mut db = Database::default();
        db.execute("create table t(x integer)").unwrap();
        assert!(matches!(
            db.execute("insert into t values (1), (2,3)"),
            Err(Error::Sql(_))
        ));
        assert!(matches!(
            db.execute("insert into t values (4); select 5"),
            Err(Error::Unsupported(_))
        ));
        assert!(
            db.execute("select x from t")
                .unwrap()
                .unwrap()
                .rows
                .is_empty()
        );
        assert!(matches!(db.execute("select y from t"), Err(Error::Sql(_))));
    }

    #[test]
    fn aggregate_filters_precede_accumulation() {
        let mut db = Database::default();
        db.execute("create table t(x)").unwrap();
        db.execute("insert into t values(null),(1),(1),(2)")
            .unwrap();
        let query = "select count(*), sum(distinct q.x), min(x), max(x) from t q where q.x < 2";
        assert_eq!(
            db.execute(query).unwrap().unwrap().rows,
            vec![vec![
                Value::Integer(2),
                Value::Integer(1),
                Value::Integer(1),
                Value::Integer(1)
            ]]
        );
        assert!(matches!(
            db.execute("select count(max(x)) from t"),
            Err(Error::Sql(_))
        ));
    }
}
