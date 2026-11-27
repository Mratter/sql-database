//! Immutable runs of row values. A snapshot owns the handles to its visible pages.
//! The backing file is reconstructed from the durable row runs at startup.
use crate::{Error, Rows, Value};
use serde::{Deserialize, Deserializer, Serialize, Serializer, ser::SerializeSeq};
use std::collections::{BTreeMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::{Arc, Mutex, Weak};

const ROWS_PER_PAGE: usize = 64;
const CACHE_BYTES: usize = 2 * 1024 * 1024;

fn storage(e: impl std::fmt::Display) -> Error {
    Error::Storage(e.to_string())
}

pub(crate) struct Pager(Mutex<Cache>);
struct Cache {
    file: File,
    end: u64,
    frames: VecDeque<(u64, usize, Arc<Rows>)>,
    bytes: usize,
    free: BTreeMap<usize, Vec<u64>>,
}
pub(crate) struct Extent {
    offset: u64,
    size: usize,
    owner: Weak<Pager>,
}
impl Drop for Extent {
    fn drop(&mut self) {
        if let Some(pager) = self.owner.upgrade() {
            let mut cache = pager.0.lock().unwrap();
            cache.free.entry(self.size).or_default().push(self.offset);
        }
    }
}
impl Pager {
    pub fn open(directory: &Path) -> std::io::Result<Arc<Self>> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(directory.join("working.pages"))?;
        Ok(Arc::new(Self(Mutex::new(Cache {
            file,
            end: 0,
            frames: VecDeque::new(),
            bytes: 0,
            free: BTreeMap::new(),
        }))))
    }
    pub(crate) fn store(self: &Arc<Self>, rows: &Rows) -> Result<Arc<Extent>, Error> {
        let data = serde_json::to_vec(rows).map_err(storage)?;
        let size = crate::storage::encoded_size(data.len());
        let mut cache = self.0.lock().unwrap();
        let offset = cache
            .free
            .get_mut(&size)
            .and_then(Vec::pop)
            .unwrap_or(cache.end);
        if let Some(i) = cache.frames.iter().position(|f| f.0 == offset) {
            cache.bytes -= cache.frames.remove(i).unwrap().1;
        }
        let bytes = crate::storage::pages(offset, &data, false);
        cache.file.seek(SeekFrom::Start(offset)).map_err(storage)?;
        cache.file.write_all(&bytes).map_err(storage)?;
        cache.end = cache.end.max(offset + bytes.len() as u64);
        Ok(Arc::new(Extent {
            offset,
            size,
            owner: Arc::downgrade(self),
        }))
    }
    pub(crate) fn load(&self, extent: &Extent) -> Result<Arc<Rows>, Error> {
        let mut cache = self.0.lock().unwrap();
        if let Some(i) = cache.frames.iter().position(|f| f.0 == extent.offset) {
            let frame = cache.frames.remove(i).unwrap();
            let rows = frame.2.clone();
            cache.frames.push_back(frame);
            return Ok(rows);
        }
        let mut bytes = vec![0; extent.size];
        cache
            .file
            .seek(SeekFrom::Start(extent.offset))
            .map_err(storage)?;
        cache.file.read_exact(&mut bytes).map_err(storage)?;
        let (payload, _) = crate::storage::decode(&bytes, extent.offset).map_err(storage)?;
        let rows: Arc<Rows> = Arc::new(serde_json::from_slice(&payload).map_err(storage)?);
        if extent.size <= CACHE_BYTES {
            while cache.bytes + extent.size > CACHE_BYTES {
                cache.bytes -= cache.frames.pop_front().unwrap().1;
            }
            cache
                .frames
                .push_back((extent.offset, extent.size, rows.clone()));
            cache.bytes += extent.size;
        }
        Ok(rows)
    }
}
#[derive(Clone)]
enum Page {
    Memory(Arc<Rows>),
    Disk(Arc<Extent>),
}
#[derive(Clone, Default)]
pub(crate) struct RowStore {
    pages: Vec<Page>,
    pager: Option<Arc<Pager>>,
    len: usize,
}
impl RowStore {
    pub(crate) fn pager(&self) -> Option<Arc<Pager>> {
        self.pager.clone()
    }
    pub fn attach(&mut self, pager: Arc<Pager>) -> Result<(), Error> {
        self.pager = Some(pager);
        for i in 0..self.pages.len() {
            self.seal(i)?;
        }
        Ok(())
    }
    fn seal(&mut self, i: usize) -> Result<(), Error> {
        if let (Some(pager), Page::Memory(rows)) = (&self.pager, &self.pages[i]) {
            self.pages[i] = Page::Disk(pager.store(rows)?);
        }
        Ok(())
    }
    fn page(&self, i: usize) -> Result<Arc<Rows>, Error> {
        match &self.pages[i] {
            Page::Memory(rows) => Ok(rows.clone()),
            Page::Disk(extent) => self.pager.as_ref().unwrap().load(extent),
        }
    }
    pub fn row(&self, i: usize) -> Result<Row, Error> {
        Ok(Row(self.page(i / ROWS_PER_PAGE)?, i % ROWS_PER_PAGE))
    }
    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    pub fn visit(
        &self,
        mut f: impl FnMut(usize, &Vec<Value>) -> Result<(), Error>,
    ) -> Result<(), Error> {
        for i in 0..self.pages.len() {
            let rows = self.page(i)?;
            for (j, row) in rows.iter().enumerate() {
                f(i * ROWS_PER_PAGE + j, row)?;
            }
        }
        Ok(())
    }
    pub fn replace(&mut self, i: usize, row: Vec<Value>) -> Result<(), Error> {
        let index = i / ROWS_PER_PAGE;
        if matches!(self.pages[index], Page::Disk(_)) {
            self.pages[index] = Page::Memory(self.page(index)?);
        }
        let Page::Memory(page) = &mut self.pages[index] else {
            unreachable!()
        };
        Arc::make_mut(page)[i % ROWS_PER_PAGE] = row;
        self.seal(index)
    }
    pub fn extend(&mut self, rows: impl IntoIterator<Item = Vec<Value>>) -> Result<(), Error> {
        let mut rows = rows.into_iter().peekable();
        while rows.peek().is_some() {
            let used = self.len % ROWS_PER_PAGE;
            let i = self.len / ROWS_PER_PAGE;
            if used == 0 {
                self.pages.push(Page::Memory(Arc::default()));
            } else if matches!(self.pages[i], Page::Disk(_)) {
                self.pages[i] = Page::Memory(self.page(i)?);
            }
            let Page::Memory(page) = &mut self.pages[i] else {
                unreachable!()
            };
            Arc::make_mut(page).extend(rows.by_ref().take(ROWS_PER_PAGE - used));
            self.len += page.len() - used;
            self.seal(i)?;
        }
        Ok(())
    }
    pub fn retain(&mut self, mut keep: impl FnMut(usize, &[Value]) -> bool) -> Result<(), Error> {
        let mut next = Self {
            pager: self.pager.clone(),
            ..Default::default()
        };
        for i in 0..self.pages.len() {
            let page = self.page(i)?;
            next.extend(
                page.iter()
                    .enumerate()
                    .filter_map(|(j, r)| keep(i * ROWS_PER_PAGE + j, r).then(|| r.clone())),
            )?;
        }
        *self = next;
        Ok(())
    }
}
pub(crate) struct Row(Arc<Rows>, usize);
impl std::ops::Deref for Row {
    type Target = Vec<Value>;
    fn deref(&self) -> &Self::Target {
        &self.0[self.1]
    }
}
impl Serialize for RowStore {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut seq = s.serialize_seq(Some(self.len))?;
        for i in 0..self.pages.len() {
            let rows = self
                .page(i)
                .map_err(|e| serde::ser::Error::custom(format!("{e:?}")))?;
            for row in rows.iter() {
                seq.serialize_element(row)?;
            }
        }
        seq.end()
    }
}
impl<'de> Deserialize<'de> for RowStore {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let rows = Rows::deserialize(d)?;
        let mut store = Self::default();
        store
            .extend(rows)
            .map_err(|e| serde::de::Error::custom(format!("{e:?}")))?;
        Ok(store)
    }
}
