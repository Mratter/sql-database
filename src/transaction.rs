use crate::parser::{Statement, parse_params};
use crate::storage::{Files, Run, Store};
use crate::{Database, Error, QueryResult};
use std::{
    io,
    path::Path,
    sync::{Arc, Mutex},
};

#[derive(Default)]
struct Committed {
    db: Database,
    epoch: u64,
    store: Option<Store<Files>>,
    unavailable: bool,
    compact_at: u64,
}

#[derive(Clone, Default)]
pub struct Engine(Arc<Mutex<Committed>>, Option<crate::cluster::Endpoint>);

struct Transaction {
    epoch: u64,
    base: Database,
    working: Database,
    serializable: bool,
    schema_write: bool,
    failed: bool,
}

pub struct Session {
    engine: Engine,
    tx: Option<Transaction>,
    pub affected: usize,
    planner: crate::memory::PlannerOptions,
}

impl Engine {
    pub fn open(dir: &Path) -> io::Result<Self> {
        let (store, db) = Store::open(Files::open(dir)?)?;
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
        if let Some(cluster) = &self.1 {
            drop(c);
            return cluster.publish(tx.epoch, &run);
        }
        if c.epoch != tx.epoch {
            if tx.serializable || tx.schema_write {
                return Err(Error::Conflict);
            }
            for name in run.keys() {
                match (tx.base.tables.get(name), c.db.tables.get(name)) {
                    (Some(base), Some(now)) if Arc::ptr_eq(base, now) => (),
                    (None, None) => (),
                    _ => return Err(Error::Conflict),
                }
            }
        }
        let compact = c
            .store
            .as_ref()
            .is_some_and(|store| store.len() >= 8 * 1024 * 1024 && store.len() > c.compact_at);
        let snapshot = if compact {
            let mut all: Run =
                c.db.tables
                    .iter()
                    .map(|(n, t)| (n.clone(), Some(t.clone())))
                    .collect();
            all.extend(run.clone());
            all.retain(|_, t| t.is_some());
            Some(serde_json::to_vec(&all).map_err(|e| Error::Storage(e.to_string()))?)
        } else {
            None
        };
        let write = match (&mut c.store, snapshot) {
            (Some(store), Some(bytes)) => {
                let res = store.write(&bytes, true);
                c.compact_at = store.len().saturating_mul(2);
                res
            }
            (Some(store), None) => store.commit(&run),
            (None, _) => Ok(()),
        };
        if let Err(e) = write {
            c.unavailable = true;
            return Err(Error::Storage(e.to_string()));
        }
        for (name, t) in run {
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
            cluster.snapshot()?.1.describe(&stmt)
        } else {
            self.engine.0.lock().unwrap().db.describe(&stmt)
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
                    self.engine.publish(tx)?;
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
                self.tx = Some(self.engine.begin(serializable)?);
                Ok(None)
            }
            stmt => {
                let auto = self.tx.is_none();
                if auto {
                    self.tx = Some(self.engine.begin(true)?);
                }
                let tx = self.tx.as_mut().unwrap();
                tx.working.planner = self.planner;
                tx.schema_write |= matches!(
                    stmt,
                    Statement::Create(..)
                        | Statement::View(..)
                        | Statement::DropView(..)
                        | Statement::Drop(..)
                        | Statement::CreateIndex { .. }
                        | Statement::DropIndex(..)
                );
                let result = tx.working.execute_statement(stmt);
                self.affected = tx.working.affected;
                if auto {
                    let tx = self.tx.take().unwrap();
                    if result.is_ok() {
                        self.engine.publish(tx)?;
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
        a.execute("create table t(x)").unwrap();
        a.execute("begin isolation level repeatable read").unwrap();
        b.execute("begin").unwrap();
        b.execute("insert into t values(1)").unwrap();
        assert_eq!(count(&mut a, "t"), 0);
        b.execute("commit").unwrap();
        assert_eq!(count(&mut a, "t"), 0);
        a.execute("insert into t values(2)").unwrap();
        assert_eq!(a.execute("commit"), Err(Error::Conflict));
        a.execute("begin").unwrap();
        b.execute("update t set x=0").unwrap();
        assert_eq!(count(&mut a, "t"), 1);
        a.execute("rollback").unwrap();
        assert_eq!(count(&mut a, "t"), 0);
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
