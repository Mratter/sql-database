use crate::row_store::{Extent, Pager, RowStore};
use crate::{Error, Rows, Value};
use std::borrow::Cow;
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::sync::Arc;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum KeyPart {
    Asc(Value),
    Desc(Reverse<Value>),
}

impl KeyPart {
    fn new(value: Value, desc: bool) -> Self {
        if desc {
            Self::Desc(Reverse(value))
        } else {
            Self::Asc(value)
        }
    }
}

pub(super) type Entries = BTreeMap<Vec<KeyPart>, Vec<usize>>;
const LEAF_ROWS: usize = 128;

// Each immutable leaf holds sorted keys followed by their row positions. Only
// the bounds and extent handle survive eviction. Snapshots share these leaves.
struct Leaf {
    first: Vec<KeyPart>,
    last: Vec<KeyPart>,
    extent: Arc<Extent>,
    rows: usize,
}

#[derive(Clone, Default)]
pub(super) struct Contents {
    memory: Entries,
    leaves: Vec<Arc<Leaf>>,
    page_distinct: usize,
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(super) struct Index {
    pub columns: Vec<(usize, bool)>,
    pub unique: bool,
    #[serde(skip)]
    pub entries: Contents,
}

impl Index {
    pub fn stage(
        &self,
        rows: &Rows,
        start: usize,
        pager: Option<&Arc<Pager>>,
    ) -> Result<Entries, Error> {
        let mut added = Entries::new();
        for (offset, row) in rows.iter().enumerate() {
            self.add(&mut added, row, start + offset, pager)?;
        }
        Ok(added)
    }

    pub fn build(&mut self, rows: &RowStore) -> Result<(), Error> {
        self.entries = Contents::default();
        let pager = rows.pager();
        let mut batch = Entries::new();
        rows.visit(|id, row| {
            self.add(&mut batch, row, id, pager.as_ref())?;
            if pager.is_some() && (id + 1) % LEAF_ROWS == 0 {
                self.extend(std::mem::take(&mut batch), pager.as_ref())?;
            }
            Ok(())
        })?;
        self.extend(batch, pager.as_ref())
    }

    pub fn distinct_count(&self) -> usize {
        self.entries.memory.len() + self.entries.page_distinct
    }

    pub fn extend(&mut self, mut batch: Entries, pager: Option<&Arc<Pager>>) -> Result<(), Error> {
        let Some(pager) = pager else {
            for (key, mut ids) in batch {
                self.entries.memory.entry(key).or_default().append(&mut ids);
            }
            return Ok(());
        };
        let mut rows = Rows::new();
        self.entries.page_distinct += batch.len();
        // Pack successive one-row commits too. Old snapshots keep the old tail.
        if !batch.is_empty()
            && self
                .entries
                .leaves
                .last()
                .is_some_and(|leaf| leaf.rows < LEAF_ROWS)
        {
            let tail = self.entries.leaves.last().unwrap();
            let old = pager.load(&tail.extent)?;
            let mut merged = Entries::new();
            for row in old.iter() {
                merged
                    .entry(self.page_key(row))
                    .or_default()
                    .push(Self::position(row)?);
            }
            for (key, mut ids) in batch {
                merged.entry(key).or_default().append(&mut ids);
            }
            batch = merged;
            self.entries.leaves.pop();
        }
        for (key, ids) in batch {
            let values: Vec<_> = key
                .iter()
                .map(|part| match part {
                    KeyPart::Asc(value) | KeyPart::Desc(Reverse(value)) => value.clone(),
                })
                .collect();
            for id in ids {
                let mut row = values.clone();
                row.push(Value::Integer(id as i64));
                rows.push(row);
                if rows.len() == LEAF_ROWS {
                    self.seal(&rows, pager)?;
                    rows.clear();
                }
            }
        }
        if !rows.is_empty() {
            self.seal(&rows, pager)?;
        }
        Ok(())
    }

    fn page_key(&self, row: &[Value]) -> Vec<KeyPart> {
        self.columns
            .iter()
            .zip(row)
            .map(|((_, desc), v)| KeyPart::new(v.clone(), *desc))
            .collect()
    }

    fn seal(&mut self, rows: &Rows, pager: &Arc<Pager>) -> Result<(), Error> {
        let leaf = Leaf {
            first: self.page_key(&rows[0]),
            last: self.page_key(rows.last().unwrap()),
            extent: pager.store(rows)?,
            rows: rows.len(),
        };
        self.entries.leaves.push(Arc::new(leaf));
        Ok(())
    }

    fn ids(&self, key: &[KeyPart], pager: Option<&Arc<Pager>>) -> Result<Cow<'_, [usize]>, Error> {
        let Some(pager) = pager else {
            return Ok(Cow::Borrowed(
                self.entries.memory.get(key).map_or(&[], Vec::as_slice),
            ));
        };
        let mut ids = Vec::new();
        for leaf in &self.entries.leaves {
            if leaf.first.as_slice() <= key && key <= leaf.last.as_slice() {
                let rows = pager.load(&leaf.extent)?;
                for row in rows.iter() {
                    if key.iter().zip(row).all(|(part, v)| match part {
                        KeyPart::Asc(x) | KeyPart::Desc(Reverse(x)) => x == v,
                    }) {
                        ids.push(Self::position(row)?);
                    }
                }
            }
        }
        Ok(Cow::Owned(ids))
    }

    fn position(row: &[Value]) -> Result<usize, Error> {
        if let Some(Value::Integer(id)) = row.last()
            && let Ok(id) = usize::try_from(*id)
        {
            return Ok(id);
        }
        Err(Error::Storage("invalid index position".into()))
    }

    fn add(
        &self,
        entries: &mut Entries,
        row: &[Value],
        id: usize,
        pager: Option<&Arc<Pager>>,
    ) -> Result<(), Error> {
        let key: Vec<_> = self
            .columns
            .iter()
            .map(|(col, desc)| KeyPart::new(row[*col].clone(), *desc))
            .collect();
        if self.unique
            && self.columns.iter().all(|(col, _)| row[*col] != Value::Null)
            && (entries.contains_key(&key) || !self.ids(&key, pager)?.is_empty())
        {
            return Err(Error::Sql("duplicate unique index key".into()));
        }
        entries.entry(key).or_default().push(id);
        Ok(())
    }

    pub fn remap(&mut self, positions: &[Option<usize>]) {
        self.entries.memory.retain(|_, ids| {
            ids.retain_mut(|id| {
                if let Some(new) = positions[*id] {
                    *id = new;
                    true
                } else {
                    false
                }
            });
            !ids.is_empty()
        });
    }

    pub fn lookup(
        &self,
        column: usize,
        needle: &Value,
        pager: Option<&Arc<Pager>>,
    ) -> Option<Result<Cow<'_, [usize]>, Error>> {
        let [(slot, desc)] = self.columns.as_slice() else {
            return None;
        };
        if *slot != column {
            return None;
        }
        let key = [KeyPart::new(needle.clone(), *desc)];
        Some(self.ids(&key, pager))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn singleton_inserts_share_index_pages_and_keep_the_old_snapshot() {
        let dir =
            std::path::Path::new("target").join(format!("index-pages-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let pager = Pager::open(&dir).unwrap();
        let mut index = Index {
            columns: vec![(0, true)],
            unique: false,
            entries: Contents::default(),
        };
        let mut snapshot = index.clone();
        for id in 0..(2 * LEAF_ROWS + 1) {
            let row = vec![vec![Value::Integer((id % 3) as i64)]];
            index
                .extend(index.stage(&row, id, Some(&pager)).unwrap(), Some(&pager))
                .unwrap();
            if id == 4 {
                snapshot = index.clone();
            }
        }
        assert_eq!(index.entries.leaves.len(), 3);
        assert!(index.entries.memory.is_empty());
        for (view, expected) in [
            (&snapshot, vec![1, 4]),
            (&index, (1..2 * LEAF_ROWS + 1).step_by(3).collect()),
        ] {
            let ids = view
                .lookup(0, &Value::Integer(1), Some(&pager))
                .unwrap()
                .unwrap();
            assert_eq!(ids.as_ref(), expected.as_slice());
        }
        drop((index, snapshot, pager));
        std::fs::remove_file(dir.join("working.pages")).unwrap();
        std::fs::remove_dir(dir).unwrap();
    }
}
