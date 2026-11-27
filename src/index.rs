use crate::{Error, Rows, Value};
use std::cmp::Reverse;
use std::collections::BTreeMap;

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

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(super) struct Index {
    pub columns: Vec<(usize, bool)>,
    pub unique: bool,
    #[serde(skip)]
    pub entries: Entries,
}

impl Index {
    pub fn stage(&self, rows: &Rows, start: usize) -> Result<Entries, Error> {
        let mut added = Entries::new();
        for (offset, row) in rows.iter().enumerate() {
            self.add(&mut added, row, start + offset, true)?;
        }
        Ok(added)
    }

    pub fn build(&self, rows: &crate::row_store::RowStore) -> Result<Entries, Error> {
        let mut entries = Entries::new();
        rows.visit(|id, row| self.add(&mut entries, row, id, false))?;
        Ok(entries)
    }

    fn add(
        &self,
        entries: &mut Entries,
        row: &[Value],
        id: usize,
        check_existing: bool,
    ) -> Result<(), Error> {
        let key: Vec<_> = self
            .columns
            .iter()
            .map(|(col, desc)| KeyPart::new(row[*col].clone(), *desc))
            .collect();
        if self.unique
            && self.columns.iter().all(|(col, _)| row[*col] != Value::Null)
            && (entries.contains_key(&key) || (check_existing && self.entries.contains_key(&key)))
        {
            return Err(Error::Sql("duplicate unique index key".into()));
        }
        entries.entry(key).or_default().push(id);
        Ok(())
    }

    pub fn remap(&mut self, positions: &[Option<usize>]) {
        self.entries.retain(|_, ids| {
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

    pub fn lookup(&self, column: usize, needle: &Value) -> Option<&[usize]> {
        let [(slot, desc)] = self.columns.as_slice() else {
            return None;
        };
        if *slot != column {
            return None;
        }
        let key = [KeyPart::new(needle.clone(), *desc)];
        Some(self.entries.get(key.as_slice()).map_or(&[], Vec::as_slice))
    }
}
