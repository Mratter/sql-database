//! Each flush appends a sorted table run. A tombstone removes a table from older runs.
//! The WAL holds the exact pages to redo until the data file has reached stable storage.
use crate::Database;
use crate::memory::Table;
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Arc;

pub(crate) type Run = BTreeMap<String, Option<Arc<Table>>>;
const PAGE: usize = 4096;
const HEADER: usize = 24;
const CAPACITY: usize = PAGE - HEADER - 16;

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn pages(start: u64, data: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    for (i, chunk) in data.chunks(CAPACITY).enumerate() {
        let mut page = [0; PAGE];
        page[..4].copy_from_slice(b"RUN1");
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
        || &page[..4] != b"RUN1"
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

fn decode(input: &[u8], start: u64) -> io::Result<(Run, usize)> {
    let count = page_count(input)?;
    if count > input.len() / PAGE {
        return Err(invalid("incomplete run"));
    }
    let mut data = Vec::new();
    let size = u64::from_le_bytes(input[16..24].try_into().unwrap()) as usize;
    for (i, page) in input[..count * PAGE].chunks_exact(PAGE).enumerate() {
        if page_count(page)? != count
            || page[4..12] != start.to_le_bytes()
            || page[12..16] != (i as u32).to_le_bytes()
            || page[16..24] != input[16..24]
        {
            return Err(invalid("misplaced run page"));
        }
        let bytes = CAPACITY.min(size - data.len());
        data.extend_from_slice(&page[HEADER..HEADER + bytes]);
    }
    let run = serde_json::from_slice(&data).map_err(io::Error::other)?;
    Ok((run, count * PAGE))
}

pub(crate) trait Disk {
    fn read(&mut self, wal: bool) -> io::Result<Vec<u8>>;
    fn write(&mut self, wal: bool, offset: u64, bytes: &[u8]) -> io::Result<()>;
    fn sync(&mut self, wal: bool) -> io::Result<()>;
}

pub(crate) struct Files {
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
        Ok(Self { data, wal })
    }
    fn file(&mut self, wal: bool) -> &mut File {
        if wal { &mut self.wal } else { &mut self.data }
    }
}

impl Disk for Files {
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
    pub fn open(mut disk: D) -> io::Result<(Self, Database)> {
        let mut data = disk.read(false)?;
        let wal = disk.read(true)?;
        if wal.len() >= PAGE {
            let count = page_count(&wal)?;
            if count <= wal.len() / PAGE {
                let start = u64::from_le_bytes(wal[4..12].try_into().unwrap());
                let (_, size) = decode(&wal, start)?;
                if size != wal.len()
                    || start > data.len() as u64
                    || data.len() as u64 > start + size as u64
                {
                    return Err(invalid("WAL does not cover the data tail"));
                }
                disk.write(false, start, &wal)?;
                disk.sync(false)?;
                data.truncate(start as usize);
                data.extend_from_slice(&wal);
            }
        }
        let mut db = Database::default();
        let mut at = 0;
        while at < data.len() {
            let (run, size) = decode(&data[at..], at as u64)?;
            for (name, table) in run {
                if let Some(t) = table {
                    db.tables.insert(name, t);
                } else {
                    db.tables.remove(&name);
                }
            }
            at += size;
        }
        for t in db.tables.values_mut() {
            Arc::make_mut(t)
                .rebuild()
                .map_err(|e| invalid(&format!("invalid stored table: {e:?}")))?;
        }
        if !wal.is_empty() {
            disk.write(true, 0, &[])?;
            disk.sync(true)?;
        }
        Ok((
            Self {
                disk,
                end: at as u64,
                failed: false,
            },
            db,
        ))
    }

    pub fn commit(&mut self, run: &Run) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::other("storage needs recovery"));
        }
        let bytes = pages(self.end, &serde_json::to_vec(run)?);
        self.failed = true;
        self.disk.write(true, 0, &bytes)?;
        self.disk.sync(true)?;
        self.disk.write(false, self.end, &bytes)?;
        self.disk.sync(false)?;
        self.disk.write(true, 0, &[])?;
        self.disk.sync(true)?;
        self.end += bytes.len() as u64;
        self.failed = false;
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
