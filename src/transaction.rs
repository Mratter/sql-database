use crate::memory::RowDelta;
use crate::parser::{Statement, parse_params};
use crate::storage::{Deltas, Files, Run, Store, merge_rows};
use crate::{Database, Error, QueryResult};
use std::collections::BTreeMap;
use std::{
    io,
    path::Path,
    sync::{Arc, Mutex},
};

#[derive(Default)]
struct Committed {
    db: Database,
    epoch: u64,
    schema_versions: BTreeMap<String, u64>,
    store: Option<Store<Files>>,
    unavailable: bool,
    compact_at: u64,
}

#[derive(Clone, Default)]
pub struct Engine(Arc<Mutex<Committed>>, Option<crate::cluster::Endpoint>);

pub(crate) type Observations = Vec<(Statement, Option<QueryResult>, usize)>;

pub(crate) fn certify(
    mut latest: Database,
    observations: &Observations,
) -> Result<Database, Error> {
    for (statement, rows, count) in observations {
        let observed = latest
            .execute_statement(statement.clone())
            .map_err(|_| Error::Conflict)?;
        if observed.as_ref() != rows.as_ref() || latest.affected != *count {
            return Err(Error::Conflict);
        }
    }
    Ok(latest)
}

struct Transaction {
    epoch: u64,
    base: Database,
    working: Database,
    serializable: bool,
    schema_write: bool,
    observations: Observations,
    failed: bool,
}

pub struct Session {
    engine: Engine,
    tx: Option<Transaction>,
    pub affected: usize,
    planner: crate::memory::PlannerOptions,
    temps: BTreeMap<String, Arc<crate::memory::Table>>,
}

impl Engine {
    pub(crate) fn snapshot_data(&self) -> String {
        let db = self.0.lock().unwrap();
        serde_json::to_string(&db.db.tables).unwrap()
    }
    pub(crate) fn from_snapshot(data: &str) -> Self {
        let mut db = Database::default();
        db.tables = serde_json::from_str(data).unwrap();
        for table in db.tables.values_mut() {
            Arc::make_mut(table).rebuild().unwrap();
        }
        Self(
            Arc::new(Mutex::new(Committed {
                db,
                ..Default::default()
            })),
            None,
        )
    }
    pub fn open(dir: &Path) -> io::Result<Self> {
        let disk = Files::open(dir)?;
        let pager = crate::row_store::Pager::open(dir)?;
        let (store, db) = Store::open_paged(disk, Some(pager))?;
        Ok(Self(
            Arc::new(Mutex::new(Committed {
                db,
                store: Some(store),
                ..Default::default()
            })),
            None,
        ))
    }
    pub fn cluster(dir: &Path, node: usize, ports: Vec<u16>) -> io::Result<Self> {
        Ok(Self(
            Default::default(),
            Some(crate::cluster::Endpoint::start(dir, node, ports)?),
        ))
    }
    pub fn session(&self) -> Session {
        Session {
            engine: self.clone(),
            tx: None,
            affected: 0,
            planner: Default::default(),
            temps: Default::default(),
        }
    }
    fn begin(&self, serializable: bool) -> Result<Transaction, Error> {
        let (epoch, db) = if let Some(cluster) = &self.1 {
            cluster.snapshot()?
        } else {
            let c = self.0.lock().unwrap();
            if c.unavailable {
                return Err(Error::Storage("database needs recovery".into()));
            }
            (c.epoch, c.db.clone())
        };
        Ok(Transaction {
            epoch,
            base: db.clone(),
            working: db,
            serializable,
            schema_write: false,
            observations: Vec::new(),
            failed: false,
        })
    }
    fn publish(&self, tx: Transaction) -> Result<(), Error> {
        let mut c = self.0.lock().unwrap();
        if c.unavailable {
            return Err(Error::Storage("database needs recovery".into()));
        }
        let mut run = Run::new();
        for (name, t) in &tx.working.tables {
            if tx
                .base
                .tables
                .get(name)
                .is_none_or(|old| !Arc::ptr_eq(old, t))
            {
                run.insert(name.clone(), Some(t.clone()));
            }
        }
        for name in tx.base.tables.keys() {
            if !tx.working.tables.contains_key(name) {
                run.insert(name.clone(), None);
            }
        }
        if run.is_empty() {
            return Ok(());
        }
        let stale = self.1.is_none() && c.epoch != tx.epoch;
        if stale
            && (tx.schema_write
                || run
                    .keys()
                    .any(|n| c.schema_versions.get(n).is_some_and(|e| *e > tx.epoch)))
        {
            return Err(Error::Conflict);
        }
        let mut deltas = if !tx.schema_write && (stale || c.store.is_some() || self.1.is_some()) {
            Some(
                run.keys()
                    .map(|name| {
                        let delta =
                            RowDelta::between(&tx.base.tables[name], &tx.working.tables[name])?;
                        Ok::<_, Error>((name.clone(), delta))
                    })
                    .collect::<Result<Deltas, _>>()?,
            )
        } else {
            None
        };
        if let Some(cluster) = &self.1 {
            drop(c);
            let payload = match &deltas {
                Some(d) => serde_json::to_string(&("rows-v1", d)),
                None => serde_json::to_string(&run),
            }
            .map_err(|e| Error::Storage(e.to_string()))?;
            let trace = (tx.serializable
                && !tx.observations.is_empty()
                && tx.working.temps.is_empty()
                && tx.base.temps.is_empty())
            .then_some(tx.observations);
            return cluster.publish(tx.epoch, payload, !tx.serializable, trace);
        }
        if stale {
            run = merge_rows(&c.db, deltas.as_ref().unwrap()).map_err(|_| Error::Conflict)?;
        }
        if stale && tx.serializable {
            if tx.observations.is_empty() {
                return Err(Error::Conflict);
            }
            // Certify the transaction at this commit position, including negative
            // predicate reads. The original write versions were checked above.
            let mut replay = c.db.clone();
            replay.temps = tx.base.temps.clone();
            let replay = certify(replay, &tx.observations)?;
            let mut certified = Deltas::new();
            for (name, changed) in &mut run {
                let table = &replay.tables[name];
                certified.insert(name.clone(), RowDelta::between(&c.db.tables[name], table)?);
                *changed = Some(table.clone());
            }
            deltas = Some(certified);
        }
        let compact = c
            .store
            .as_ref()
            .is_some_and(|store| store.len() >= 8 * 1024 * 1024 && store.len() > c.compact_at);
        if compact {
            let snapshot = c.db.clone();
            let store = c.store.as_mut().unwrap();
            if let Err(e) = store.checkpoint(&snapshot) {
                c.unavailable = true;
                return Err(Error::Storage(e.to_string()));
            }
            c.compact_at = store.len().saturating_mul(2);
        }
        let write = match &mut c.store {
            Some(store) => match &deltas {
                Some(deltas) => store.write(
                    &serde_json::to_vec(&("rows-v1", deltas))
                        .map_err(|e| Error::Storage(e.to_string()))?,
                    false,
                ),
                None => store.commit(&run),
            },
            None => Ok(()),
        };
        if let Err(e) = write {
            c.unavailable = true;
            return Err(Error::Storage(e.to_string()));
        }
        let epoch = c.epoch + 1;
        for (name, t) in run {
            if tx.schema_write {
                c.schema_versions.insert(name.clone(), epoch);
            }
            if let Some(t) = t {
                c.db.tables.insert(name, t);
            } else {
                c.db.tables.remove(&name);
            }
        }
        c.epoch += 1;
        Ok(())
    }
}

impl Session {
    fn begin(&self, serializable: bool) -> Result<Transaction, Error> {
        let mut tx = self.engine.begin(serializable)?;
        tx.base.temps = self.temps.clone();
        tx.working.temps = self.temps.clone();
        Ok(tx)
    }
    fn commit(&mut self, tx: Transaction) -> Result<(), Error> {
        let temps = tx.working.temps.clone();
        self.engine.publish(tx)?;
        self.temps = temps;
        Ok(())
    }

    pub fn status(&self) -> u8 {
        match &self.tx {
            None => b'I',
            Some(t) if t.failed => b'E',
            Some(_) => b'T',
        }
    }
    pub fn mark_failed(&mut self) {
        if let Some(t) = &mut self.tx {
            t.failed = true;
        }
    }

    pub fn execute(&mut self, sql: &str) -> Result<Option<QueryResult>, Error> {
        self.execute_params(sql, &[])
    }
    pub fn describe(
        &self,
        sql: &str,
        params: &[crate::Value],
    ) -> Result<Vec<(String, u32)>, Error> {
        let stmt = parse_params(sql, params)?;
        if !matches!(
            stmt,
            Statement::Select { .. }
                | Statement::Explain(..)
                | Statement::Compound(..)
                | Statement::Derived(..)
                | Statement::Rename(..)
        ) {
            return Ok(vec![]);
        }
        if let Some(tx) = &self.tx {
            tx.working.describe(&stmt)
        } else if let Some(cluster) = &self.engine.1 {
            let mut db = cluster.snapshot()?.1;
            db.temps = self.temps.clone();
            db.describe(&stmt)
        } else {
            let mut db = self.engine.0.lock().unwrap().db.clone();
            db.temps = self.temps.clone();
            db.describe(&stmt)
        }
    }
    pub fn execute_params(
        &mut self,
        sql: &str,
        params: &[crate::Value],
    ) -> Result<Option<QueryResult>, Error> {
        self.affected = 0;
        let result = parse_params(sql, params).and_then(|stmt| self.run(stmt));
        if result.is_err() {
            self.mark_failed();
        }
        result
    }
    fn run(&mut self, stmt: Statement) -> Result<Option<QueryResult>, Error> {
        match stmt {
            Statement::Rollback => {
                self.tx = None;
                Ok(None)
            }
            Statement::Commit => {
                if let Some(tx) = self.tx.take()
                    && !tx.failed
                {
                    self.commit(tx)?;
                }
                Ok(None)
            }
            _ if self.tx.as_ref().is_some_and(|t| t.failed) => Err(Error::Aborted),
            Statement::PlannerSetting(name, enabled) => {
                match name.as_str() {
                    "enable_hashjoin" => self.planner.hash_join = enabled,
                    "enable_join_reordering" => self.planner.join_order = enabled,
                    "enable_indexscan" => self.planner.index_scan = enabled,
                    _ => unreachable!(),
                }
                Ok(None)
            }
            Statement::Begin(serializable) => {
                if self.tx.is_some() {
                    return Err(Error::Sql("transaction already active".into()));
                }
                self.tx = Some(self.begin(serializable)?);
                Ok(None)
            }
            stmt => {
                let auto = self.tx.is_none();
                if auto {
                    self.tx = Some(self.begin(true)?);
                }
                let tx = self.tx.as_mut().unwrap();
                tx.working.planner = self.planner;
                tx.schema_write |= matches!(
                    stmt,
                    Statement::Create(..)
                        | Statement::View(..)
                        | Statement::DropView(..)
                        | Statement::Drop(..)
                        | Statement::CreateTrigger(..)
                        | Statement::DropTrigger(..)
                        | Statement::CreateIndex { .. }
                        | Statement::Reindex(..)
                        | Statement::DropIndex(..)
                );
                let writes_rows = matches!(
                    stmt,
                    Statement::Insert(..)
                        | Statement::Replace(..)
                        | Statement::Update(..)
                        | Statement::Delete(..)
                );
                let observe = (tx.serializable && !tx.schema_write && (!auto || writes_rows))
                    .then(|| stmt.clone());
                let result = tx.working.execute_statement(stmt);
                if let (Some(stmt), Ok(rows)) = (observe, &result) {
                    tx.observations
                        .push((stmt, rows.clone(), tx.working.affected));
                }
                self.affected = tx.working.affected;
                if auto {
                    let tx = self.tx.take().unwrap();
                    if result.is_ok() {
                        self.commit(tx)?;
                    }
                }
                result
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Value;
    fn count(s: &mut Session, table: &str) -> i64 {
        let rows = s
            .execute(&format!("select count(*) from {table} where x>0"))
            .unwrap()
            .unwrap()
            .rows;
        let Value::Integer(n) = rows[0][0] else {
            panic!()
        };
        n
    }
    #[test]
    fn dirty_reads_phantoms_nonrepeatable_reads_and_lost_updates() {
        let engine = Engine::default();
        let (mut a, mut b) = (engine.session(), engine.session());
        a.execute("create table t(x integer primary key)").unwrap();
        a.execute("begin isolation level repeatable read").unwrap();
        b.execute("begin").unwrap();
        b.execute("insert into t values(1)").unwrap();
        assert_eq!(count(&mut a, "t"), 0);
        b.execute("commit").unwrap();
        assert_eq!(count(&mut a, "t"), 0);
        a.execute("insert into t values(1)").unwrap();
        assert_eq!(a.execute("commit"), Err(Error::Conflict));
        a.execute("begin").unwrap();
        b.execute("update t set x=0").unwrap();
        assert_eq!(count(&mut a, "t"), 1);
        a.execute("rollback").unwrap();
        assert_eq!(count(&mut a, "t"), 0);
    }
    #[test]
    fn snapshot_writers_merge_disjoint_rows_and_detect_aba() {
        let engine = Engine::default();
        let (mut a, mut b) = (engine.session(), engine.session());
        a.execute("create table t(id integer primary key, v integer)")
            .unwrap();
        a.execute("insert into t values(1,0),(2,0)").unwrap();
        a.execute("begin isolation level snapshot").unwrap();
        b.execute("update t set v=5 where id=2").unwrap();
        a.execute("update t set v=4 where id=1").unwrap();
        a.execute("commit").unwrap();
        assert_eq!(
            a.execute("select sum(v) from t").unwrap().unwrap().rows[0][0],
            Value::Integer(9)
        );
        a.execute("begin isolation level snapshot").unwrap();
        b.execute("update t set v=3 where id=1").unwrap();
        b.execute("update t set v=4 where id=1").unwrap();
        a.execute("delete from t where id=1").unwrap();
        assert_eq!(a.execute("commit"), Err(Error::Conflict));
    }
    #[test]
    fn serializable_certifies_disjoint_writes_and_rejects_predicate_phantoms() {
        let engine = Engine::default();
        let (mut a, mut b) = (engine.session(), engine.session());
        a.execute("create table t(k integer primary key, x integer)")
            .unwrap();
        a.execute("insert into t values(1,0),(2,0)").unwrap();
        a.execute("begin").unwrap();
        a.execute("update t set x=1 where k=1").unwrap();
        b.execute("update t set x=2 where k=2").unwrap();
        a.execute("commit").unwrap();
        a.execute("begin").unwrap();
        assert_eq!(count(&mut a, "t"), 2);
        b.execute("insert into t values(3,3)").unwrap();
        a.execute("update t set x=4 where k=1").unwrap();
        assert_eq!(a.execute("commit"), Err(Error::Conflict));
    }

    #[test]
    fn temporary_views_belong_to_one_session_and_rollback() {
        let e = Engine::default();
        let (mut a, mut b) = (e.session(), e.session());
        a.execute("create temporary view v as select 1 as x")
            .unwrap();
        assert!(b.execute("select * from v").is_err());
        a.execute("begin").unwrap();
        a.execute("drop view v").unwrap();
        a.execute("rollback").unwrap();
        assert_eq!(count(&mut a, "v"), 1);
    }

    #[test]
    fn serializable_prevents_cross_table_write_skew() {
        for (begin, conflict) in [("begin", true), ("begin isolation level snapshot", false)] {
            let engine = Engine::default();
            let (mut a, mut b) = (engine.session(), engine.session());
            for t in ["a", "b"] {
                a.execute(&format!("create table {t}(x)")).unwrap();
                a.execute(&format!("insert into {t} values(1)")).unwrap();
            }
            a.execute(begin).unwrap();
            b.execute(begin).unwrap();
            assert_eq!(count(&mut a, "b"), 1);
            assert_eq!(count(&mut b, "a"), 1);
            a.execute("delete from a").unwrap();
            b.execute("delete from b").unwrap();
            a.execute("commit").unwrap();
            assert_eq!(b.execute("commit") == Err(Error::Conflict), conflict);
        }
    }
    #[test]
    fn explain_reports_the_chosen_index_and_honours_session_controls() {
        let mut s = Engine::default().session();
        for sql in [
            "create table sales(region text, code integer)",
            "insert into sales values('east',1),('east',2),('east',3)",
            "create index by_region on sales(region)",
            "create index by_code on sales(code)",
        ] {
            s.execute(sql).unwrap();
        }
        let query = "explain select code from sales where region='east' and code=2";
        assert_eq!(
            s.execute(query).unwrap().unwrap().rows[0],
            vec![Value::Text("Index scan sales using by_code".into())]
        );
        s.execute("set enable_indexscan=off").unwrap();
        assert_eq!(
            s.execute(query).unwrap().unwrap().rows[0],
            vec![Value::Text("Table scan sales".into())]
        );
    }
    #[test]
    fn row_trigger_failure_discards_every_insert_in_the_statement() {
        let mut s = Engine::default().session();
        s.execute("create table t(v integer)").unwrap();
        s.execute("create trigger checked after insert on t begin select abs(new.v); end")
            .unwrap();
        s.execute("insert into t values(4)").unwrap();
        assert!(s.execute("insert into t values(5),(1 << 63)").is_err());
        assert_eq!(
            s.execute("select v from t").unwrap().unwrap().rows,
            vec![vec![Value::Integer(4)]]
        );
    }
    #[test]
    fn aborted_transaction_discards_earlier_writes() {
        let mut s = Engine::default().session();
        s.execute("begin").unwrap();
        s.execute("create table t(id integer primary key)").unwrap();
        assert!(s.execute("insert into t values(1),(1)").is_err());
        assert_eq!(s.execute("select 1"), Err(Error::Aborted));
        s.execute("commit").unwrap();
        assert!(s.execute("select * from t").is_err());
    }
}
