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

// Each immutable leaf holds sorted keys followed by their row positions. Only
// the bounds and extent handle survive eviction. Snapshots share these leaves.
struct Leaf {
    first: Vec<KeyPart>,
    last: Vec<KeyPart>,
    extent: Arc<Extent>,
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
            if pager.is_some() && (id + 1) % 128 == 0 {
                self.extend(std::mem::take(&mut batch), pager.as_ref())?;
            }
            Ok(())
        })?;
        self.extend(batch, pager.as_ref())
    }

    pub fn distinct_count(&self) -> usize {
        self.entries.memory.len() + self.entries.page_distinct
    }

    pub fn extend(&mut self, batch: Entries, pager: Option<&Arc<Pager>>) -> Result<(), Error> {
        let Some(pager) = pager else {
            for (key, mut ids) in batch {
                self.entries.memory.entry(key).or_default().append(&mut ids);
            }
            return Ok(());
        };
        let mut rows = Rows::new();
        self.entries.page_distinct += batch.len();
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
                if rows.len() == 128 {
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
                        let Some(Value::Integer(id)) = row.last() else {
                            return Err(Error::Storage("invalid index position".into()));
                        };
                        ids.push(*id as usize);
                    }
                }
            }
        }
        Ok(Cow::Owned(ids))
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
