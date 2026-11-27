#[derive(Debug, PartialEq)]
pub enum Error {
    Unavailable,
    Uncertain,
    Conflict,
    Aborted,
    Storage(String),
    Unsupported(String),
    Sql(String),
}

mod value;
pub use value::{Real, Value};

pub type Rows = Vec<Vec<Value>>;

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct QueryResult {
    pub columns: usize,
    pub rows: Rows,
}

mod cluster;
mod cluster_log;
mod index;
mod memory;
mod parser;
pub use parser::split_statements;
pub mod raft;
mod row_store;
pub mod simulation;
mod storage;
mod transaction;
pub use memory::Database;
pub use transaction::{Engine, Session};

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn grouped_join_preserves_qualifiers_and_duplicate_numeric_matches() {
        let mut db = Database::default();
        db.execute("create table a(x)").unwrap();
        db.execute("create table b(y)").unwrap();
        db.execute("insert into a values(0),(2),(null)").unwrap();
        db.execute("insert into b values(-0.0),(2.0),(2),(null)")
            .unwrap();
        let r = db
            .execute(
                "select a.x, count(b.y) from (a left join b on a.x=b.y) group by a.x order by a.x",
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            r.rows,
            vec![
                vec![Value::Null, Value::Integer(0)],
                vec![Value::Integer(0), Value::Integer(1)],
                vec![Value::Integer(2), Value::Integer(2)]
            ]
        );
    }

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
    fn duplicate_key_rolls_back_the_whole_insert() {
        let mut db = Database::default();
        db.execute("create table t(id INTEGER PRIMARY KEY, name VARCHAR(8))")
            .unwrap();
        db.execute("insert into t values(4,'a')").unwrap();
        assert!(matches!(
            db.execute("insert into t values(null,'b'),(4,'c')"),
            Err(Error::Sql(_))
        ));
        db.execute("insert into t(name) values('d'),('e')").unwrap();
        let rows = db
            .execute("select id from t order by id")
            .unwrap()
            .unwrap()
            .rows;
        assert_eq!(
            rows,
            vec![
                vec![Value::Integer(4)],
                vec![Value::Integer(5)],
                vec![Value::Integer(6)]
            ]
        );
    }

    #[test]
    fn unique_indexes_check_existing_and_staged_rows() {
        let mut db = Database::default();
        db.execute("create table t(a integer,b text)").unwrap();
        db.execute("insert into t values(1,'x'),(1,'y'),(1,null)")
            .unwrap();
        assert!(matches!(
            db.execute("create unique index idx on t(a)"),
            Err(Error::Sql(_))
        ));
        db.execute("create unique index idx on t(a desc,b)")
            .unwrap();
        assert!(matches!(
            db.execute("insert into t values(2,'z'),(1,'x')"),
            Err(Error::Sql(_))
        ));
        db.execute("insert into t values(2,'z'),(1,null)").unwrap();
        assert!(matches!(
            db.execute("insert into t select * from t"),
            Err(Error::Sql(_))
        ));
        assert_eq!(
            db.execute("select count(*) from t").unwrap().unwrap().rows,
            vec![vec![Value::Integer(5)]]
        );
        db.execute("drop table t").unwrap();
        db.execute("create table idx(c)").unwrap();
    }

    #[test]
    fn delete_preserves_indexes_and_aborts_on_predicate_error() {
        let mut db = Database::default();
        db.execute("create table t(id integer primary key, x integer)")
            .unwrap();
        db.execute("insert into t values (1,1),(2,2),(3,3),(4,'text')")
            .unwrap();
        db.execute("create unique index ix on t(x)").unwrap();
        assert!(matches!(
            db.execute("delete from t where x+0>0"),
            Err(Error::Unsupported(_))
        ));
        db.execute("delete from t where id in (1,3)").unwrap();
        db.execute("insert into t values (3,3)").unwrap();
        let rows = db
            .execute("select id from t where x=2")
            .unwrap()
            .unwrap()
            .rows;
        assert_eq!(rows, vec![vec![Value::Integer(2)]]);
        assert!(matches!(
            db.execute("insert into t values(7,2)"),
            Err(Error::Sql(_))
        ));
        db.execute("delete from t").unwrap();
        db.execute("insert into t values (2,2)").unwrap();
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
