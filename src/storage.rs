//! Each flush appends a sorted table run. A tombstone removes a table from older runs.
//! The WAL holds the exact pages to redo until the data file has reached stable storage.
use crate::Database;
use crate::memory::{RowDelta, Table};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Arc;

pub(crate) type Run = BTreeMap<String, Option<Arc<Table>>>;
pub(crate) type Deltas = BTreeMap<String, RowDelta>;

pub(crate) fn merge_rows(db: &Database, deltas: &Deltas) -> Result<Run, crate::Error> {
    let mut run = Run::new();
    for (name, delta) in deltas {
        let mut next = db
            .tables
            .get(name)
            .ok_or(crate::Error::Conflict)?
            .as_ref()
            .clone();
        delta.apply(&mut next)?;
        run.insert(name.clone(), Some(Arc::new(next)));
    }
    Ok(run)
}

const PAGE: usize = 4096;
const HEADER: usize = 24;
const CAPACITY: usize = PAGE - HEADER - 16;

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

pub(super) fn encoded_size(len: usize) -> usize {
    len.div_ceil(CAPACITY) * PAGE
}

pub(super) fn pages(start: u64, data: &[u8], replace: bool) -> Vec<u8> {
    let mut out = Vec::new();
    for (i, chunk) in data.chunks(CAPACITY).enumerate() {
        let mut page = [0; PAGE];
        page[..4].copy_from_slice(if replace { b"CHK1" } else { b"RUN1" });
        page[4..12].copy_from_slice(&start.to_le_bytes());
        page[12..16].copy_from_slice(&(i as u32).to_le_bytes());
        page[16..24].copy_from_slice(&(data.len() as u64).to_le_bytes());
        page[HEADER..HEADER + chunk.len()].copy_from_slice(chunk);
        let digest = md5::compute(&page[..PAGE - 16]);
        page[PAGE - 16..].copy_from_slice(&digest.0);
        out.extend_from_slice(&page);
    }
    out
}

fn page_count(page: &[u8]) -> io::Result<usize> {
    if page.len() < PAGE
        || !matches!(&page[..4], b"RUN1" | b"CHK1")
        || md5::compute(&page[..PAGE - 16]).0 != page[PAGE - 16..PAGE]
    {
        return Err(invalid("damaged run page"));
    }
    let len = u64::from_le_bytes(page[16..24].try_into().unwrap());
    usize::try_from(len)
        .ok()
        .filter(|n| *n > 0)
        .map(|n| n.div_ceil(CAPACITY))
        .ok_or_else(|| invalid("invalid run length"))
}

pub(super) fn decode(input: &[u8], start: u64) -> io::Result<(Vec<u8>, usize)> {
    let count = page_count(input)?;
    if count > input.len() / PAGE {
        return Err(invalid("incomplete run"));
    }
    let mut data = Vec::new();
    let size = u64::from_le_bytes(input[16..24].try_into().unwrap()) as usize;
    for (i, page) in input[..count * PAGE].chunks_exact(PAGE).enumerate() {
        if page[..4] != input[..4]
            || page_count(page)? != count
            || page[4..12] != start.to_le_bytes()
            || page[12..16] != (i as u32).to_le_bytes()
            || page[16..24] != input[16..24]
        {
            return Err(invalid("misplaced run page"));
        }
        let bytes = CAPACITY.min(size - data.len());
        data.extend_from_slice(&page[HEADER..HEADER + bytes]);
    }
    Ok((data, count * PAGE))
}

pub(crate) trait Disk {
    fn read(&mut self, wal: bool) -> io::Result<Vec<u8>>;
    fn len(&mut self, wal: bool) -> io::Result<u64> {
        Ok(self.read(wal)?.len() as u64)
    }
    fn range(&mut self, wal: bool, offset: u64, size: usize) -> io::Result<Vec<u8>> {
        self.read(wal)?
            .get(offset as usize..)
            .and_then(|s| s.get(..size))
            .map(<[u8]>::to_vec)
            .ok_or_else(|| invalid("incomplete stored range"))
    }
    fn write(&mut self, wal: bool, offset: u64, bytes: &[u8]) -> io::Result<()>;
    fn sync(&mut self, wal: bool) -> io::Result<()>;
    fn verify(&mut self, wal: bool, offset: u64, bytes: &[u8]) -> io::Result<()> {
        let stored = self.read(wal)?;
        if stored.get(offset as usize..) == Some(bytes) {
            Ok(())
        } else {
            Err(invalid("durable write verification failed"))
        }
    }
}

pub(crate) struct Files {
    directory: std::path::PathBuf,
    data: File,
    wal: File,
}

impl Files {
    pub fn open(dir: &Path) -> io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        let open = |name| {
            OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(dir.join(name))
        };
        let data = open("tables.pages")?;
        data.try_lock().map_err(io::Error::other)?;
        let wal = open("redo.wal")?;
        #[cfg(unix)]
        File::open(dir)?.sync_all()?;
        Ok(Self {
            data,
            wal,
            directory: dir.to_owned(),
        })
    }
    fn file(&mut self, wal: bool) -> &mut File {
        if wal { &mut self.wal } else { &mut self.data }
    }
}

impl Disk for Files {
    fn len(&mut self, wal: bool) -> io::Result<u64> {
        Ok(self.file(wal).metadata()?.len())
    }
    fn range(&mut self, wal: bool, offset: u64, size: usize) -> io::Result<Vec<u8>> {
        let file = self.file(wal);
        file.seek(SeekFrom::Start(offset))?;
        let mut data = vec![0; size];
        file.read_exact(&mut data)?;
        Ok(data)
    }

    fn read(&mut self, wal: bool) -> io::Result<Vec<u8>> {
        let file = self.file(wal);
        file.rewind()?;
        let mut bytes = vec![];
        file.read_to_end(&mut bytes)?;
        Ok(bytes)
    }
    fn write(&mut self, wal: bool, offset: u64, bytes: &[u8]) -> io::Result<()> {
        let file = self.file(wal);
        file.seek(SeekFrom::Start(offset))?;
        file.write_all(bytes)?;
        file.set_len(offset + bytes.len() as u64)
    }
    fn verify(&mut self, wal: bool, offset: u64, bytes: &[u8]) -> io::Result<()> {
        let file = self.file(wal);
        file.seek(SeekFrom::Start(offset))?;
        let mut buf = [0; PAGE];
        for chunk in bytes.chunks(PAGE) {
            file.read_exact(&mut buf[..chunk.len()])?;
            if chunk != &buf[..chunk.len()] {
                return Err(invalid("durable page verification failed"));
            }
        }
        if file.metadata()?.len() != offset + bytes.len() as u64 {
            return Err(invalid("unexpected durable file length"));
        }
        Ok(())
    }
    fn sync(&mut self, wal: bool) -> io::Result<()> {
        self.file(wal).sync_all()
    }
}

pub(crate) struct Store<D> {
    disk: D,
    end: u64,
    failed: bool,
}

impl<D: Disk> Store<D> {
    #[cfg(test)]
    pub fn open(disk: D) -> io::Result<(Self, Database)> {
        Self::open_paged(disk, None)
    }
    pub fn open_paged(
        disk: D,
        pager: Option<Arc<crate::row_store::Pager>>,
    ) -> io::Result<(Self, Database)> {
        let mut db = Database::default();
        db.pager = pager;
        let store = Self::recover(disk, |bytes| {
            // Legacy table runs are JSON objects. Row runs use a tagged array.
            let run: Run = if bytes.first() == Some(&b'[') {
                let (format, deltas): (String, Deltas) = serde_json::from_slice(bytes)?;
                if format != "rows-v1" {
                    return Err(invalid("unknown row run"));
                }
                for (name, delta) in deltas {
                    let table = db
                        .tables
                        .get_mut(&name)
                        .ok_or_else(|| invalid("row run for missing table"))?;
                    delta
                        .apply(Arc::make_mut(table))
                        .map_err(|e| invalid(&format!("invalid row run: {e:?}")))?;
                }
                return Ok(());
            } else {
                let mut run: Run = serde_json::from_slice(bytes)?;
                for table in run.values_mut().flatten() {
                    let table = Arc::make_mut(table);
                    if let Some(pager) = &db.pager {
                        table
                            .rows
                            .attach(pager.clone())
                            .map_err(|e| invalid(&format!("{e:?}")))?;
                    }
                    table
                        .rebuild()
                        .map_err(|e| invalid(&format!("invalid table: {e:?}")))?;
                }
                run
            };
            for (name, t) in run {
                if let Some(t) = t {
                    db.tables.insert(name, t);
                } else {
                    db.tables.remove(&name);
                }
            }
            Ok(())
        })?;
        Ok((store, db))
    }
    pub fn recover(
        mut disk: D,
        mut replay: impl FnMut(&[u8]) -> io::Result<()>,
    ) -> io::Result<Self> {
        let mut len = disk.len(false)?;
        let wal = disk.read(true)?;
        if wal.len() >= PAGE {
            let count = page_count(&wal)?;
            if count <= wal.len() / PAGE {
                let start = u64::from_le_bytes(wal[4..12].try_into().unwrap());
                let (_, size) = decode(&wal, start)?;
                if size != wal.len()
                    || start > len
                    || (&wal[..4] == b"CHK1" && start != 0)
                    || (&wal[..4] != b"CHK1" && len > start + size as u64)
                {
                    return Err(invalid("WAL does not cover the data tail"));
                }
                disk.write(false, start, &wal)?;
                disk.sync(false)?;
                disk.verify(false, start, &wal)?;
                len = start + size as u64;
            }
        }
        let mut at = 0;
        while at < len {
            let page = disk.range(false, at, PAGE)?;
            let size = page_count(&page)?
                .checked_mul(PAGE)
                .ok_or_else(|| invalid("invalid run size"))?;
            if size as u64 > len - at {
                return Err(invalid("incomplete run"));
            }
            let run = if size == PAGE {
                page
            } else {
                disk.range(false, at, size)?
            };
            let (bytes, size) = decode(&run, at)?;
            replay(&bytes)?;
            at += size as u64;
        }
        if !wal.is_empty() {
            disk.write(true, 0, &[])?;
            disk.sync(true)?;
        }
        Ok(Self {
            disk,
            end: at as u64,
            failed: false,
        })
    }
    pub fn len(&self) -> u64 {
        self.end
    }
    pub fn commit(&mut self, run: &Run) -> io::Result<()> {
        self.write(&serde_json::to_vec(run)?, false)
    }
    pub fn write(&mut self, data: &[u8], replace: bool) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::other("storage needs recovery"));
        }
        let start = if replace { 0 } else { self.end };
        let bytes = pages(start, data, replace);
        self.failed = true;
        self.disk.write(true, 0, &bytes)?;
        self.disk.sync(true)?;
        self.disk.verify(true, 0, &bytes)?;
        self.disk.write(false, start, &bytes)?;
        self.disk.sync(false)?;
        self.disk.verify(false, start, &bytes)?;
        self.disk.write(true, 0, &[])?;
        self.disk.sync(true)?;
        self.end = start + bytes.len() as u64;
        self.failed = false;
        Ok(())
    }
}

impl Store<Files> {
    pub fn checkpoint(&mut self, db: &Database) -> io::Result<()> {
        let path = self.disk.directory.join("checkpoint.next");
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&path)?;
        file.try_lock().map_err(io::Error::other)?;
        let mut end = 0;
        for (name, t) in &db.tables {
            t.checkpoint(name, |data| {
                let encoded = pages(end, &data, false);
                file.write_all(&encoded)?;
                end += encoded.len() as u64;
                Ok(())
            })?;
        }
        file.sync_all()?;
        file.rewind()?;
        let mut at = 0;
        while at < end {
            let mut head = [0u8; PAGE];
            file.read_exact(&mut head)?;
            let len = page_count(&head)?
                .checked_mul(PAGE)
                .ok_or_else(|| invalid("checkpoint length"))?;
            if len as u64 > end - at {
                return Err(invalid("damaged checkpoint size"));
            }
            let mut bytes = head.to_vec();
            bytes.resize(len, 0);
            file.read_exact(&mut bytes[PAGE..])?;
            decode(&bytes, at)?;
            at += len as u64;
        }
        std::fs::rename(path, self.disk.directory.join("tables.pages"))?;
        #[cfg(unix)]
        File::open(&self.disk.directory)?.sync_all()?;
        self.disk.data = file;
        self.end = end;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[derive(Default, Clone)]
    struct CrashDisk {
        stable: [Vec<u8>; 2],
        cache: [Vec<u8>; 2],
        calls: usize,
        fail: usize,
        tear: usize,
        corrupt: usize,
    }
    impl Disk for CrashDisk {
        fn read(&mut self, wal: bool) -> io::Result<Vec<u8>> {
            Ok(self.cache[wal as usize].clone())
        }
        fn write(&mut self, wal: bool, offset: u64, bytes: &[u8]) -> io::Result<()> {
            self.calls += 1;
            let slot = wal as usize;
            self.cache[slot].truncate(offset as usize);
            self.cache[slot].extend_from_slice(bytes);
            if self.calls == self.corrupt && !bytes.is_empty() {
                self.cache[slot][offset as usize] ^= 1;
            }
            if self.calls == self.fail {
                self.stable[slot].truncate(offset as usize);
                self.stable[slot].extend_from_slice(&bytes[..self.tear.min(bytes.len())]);
                return Err(io::Error::other("torn write"));
            }
            Ok(())
        }
        fn sync(&mut self, wal: bool) -> io::Result<()> {
            self.calls += 1;
            if self.calls == self.fail {
                return Err(io::Error::other("fsync failed"));
            }
            self.stable[wal as usize] = self.cache[wal as usize].clone();
            Ok(())
        }
    }
    #[test]
    fn row_runs_preserve_allocation_gaps_after_recovery() {
        let mut db = Database::default();
        db.execute("create table t(k integer primary key, v text)")
            .unwrap();
        db.execute("insert into t values(1,'a')").unwrap();
        let (mut store, _) = Store::open(CrashDisk::default()).unwrap();
        store
            .commit(&Run::from([("t".into(), Some(db.tables["t"].clone()))]))
            .unwrap();
        for writes in [
            vec![
                "insert into t values(2,'b'),(3,'c')",
                "delete from t where k=2",
            ],
            vec!["update t set v='updated' where k=3"],
        ] {
            let before = db.clone();
            for write in writes {
                db.execute(write).unwrap();
            }
            let delta = RowDelta::between(&before.tables["t"], &db.tables["t"]).unwrap();
            store
                .write(
                    &serde_json::to_vec(&("rows-v1", Deltas::from([("t".into(), delta)]))).unwrap(),
                    false,
                )
                .unwrap();
        }
        let (_, mut restored) = Store::open(store.disk).unwrap();
        assert_eq!(
            restored.execute("select * from t order by k"),
            db.execute("select * from t order by k")
        );
    }

    #[test]
    fn corrupt_checkpoint_write_replays_durable_wal() {
        let mut db = Database::default();
        db.execute("create table t(x)").unwrap();
        let initial = Run::from([("t".to_string(), Some(db.tables["t"].clone()))]);
        let (mut store, _) = Store::open(CrashDisk::default()).unwrap();
        for _ in 0..4 {
            store.commit(&initial).unwrap();
        }
        let checkpoint = serde_json::to_vec(&initial).unwrap();
        store.disk.corrupt = store.disk.calls + 3;
        assert!(store.write(&checkpoint, true).is_err());
        let mut disk = store.disk;
        disk.cache = disk.stable.clone();
        let (restored, mut db) = Store::open(disk).unwrap();
        assert_eq!(restored.len(), PAGE as u64);
        assert!(
            db.execute("select * from t")
                .unwrap()
                .unwrap()
                .rows
                .is_empty()
        );
    }
    #[test]
    fn crash_at_every_write_and_barrier() {
        let mut db = Database::default();
        db.execute("create table t(id integer primary key, v text)")
            .unwrap();
        db.execute("create unique index ix on t(v)").unwrap();
        let first = Run::from([("t".into(), Some(db.tables["t"].clone()))]);
        let (mut store, _) = Store::open(CrashDisk::default()).unwrap();
        store.commit(&first).unwrap();
        db.execute(&format!("insert into t values(1,'{}')", "x".repeat(6500)))
            .unwrap();
        let run = Run::from([("t".into(), Some(db.tables["t"].clone()))]);
        for fail in 1..=6 {
            for tear in [0, 9, PAGE - 1, PAGE, PAGE + 9, 2 * PAGE] {
                let mut disk = store.disk.clone();
                disk.calls = 0;
                disk.fail = fail;
                disk.tear = tear;
                let (mut trial, _) = Store::open(disk).unwrap();
                assert!(trial.commit(&run).is_err());
                assert!(trial.commit(&run).is_err());
                let mut crashed = trial.disk;
                crashed.cache = crashed.stable.clone();
                let (_, mut recovered) = Store::open(crashed).unwrap();
                let rows = recovered.execute("select id from t").unwrap().unwrap().rows;
                if fail >= 3 {
                    assert_eq!(rows.len(), 1);
                }
                if !rows.is_empty() {
                    assert!(
                        recovered
                            .execute("insert into t values(1,'other')")
                            .is_err()
                    );
                }
            }
        }
        store.disk.cache[0][77] ^= 1;
        assert!(Store::open(store.disk).is_err());
    }
}
