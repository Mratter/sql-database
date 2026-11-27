//! Append a vote and its log suffix in one durable record before releasing any Raft reply.
use crate::raft::{Entry, HardState};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    fs::{File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::Path,
};

const HEADER: usize = 32;
pub(crate) struct Log<T> {
    file: File,
    stable: HardState<T>,
    end: u64,
}

impl<T: Clone + PartialEq + Serialize + DeserializeOwned> Log<T> {
    pub fn open(dir: &Path, id: usize, ports: &[u16]) -> io::Result<(Self, HardState<T>)> {
        std::fs::create_dir_all(dir)?;
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("raft.log"))?;
        file.try_lock().map_err(io::Error::other)?;
        #[cfg(unix)]
        File::open(dir)?.sync_all()?;
        let mut bytes = vec![];
        file.read_to_end(&mut bytes)?;
        let mut state = HardState::default();
        let mut at = 0;
        while bytes.len() - at >= HEADER {
            let header = &bytes[at..at + HEADER];
            if md5::compute(&header[..16]).0 != header[16..]
                || header[..8] != (at as u64).to_le_bytes()
            {
                return Err(io::Error::other("damaged Raft record header"));
            }
            let size = u64::from_le_bytes(header[8..16].try_into().unwrap());
            if size > (bytes.len() - at - HEADER).saturating_sub(16) as u64
                || bytes.len() - at < HEADER + 16
            {
                break;
            }
            let end = at + HEADER + size as usize;
            let data = &bytes[at + HEADER..end];
            if md5::compute(data).0 != bytes[end..end + 16] {
                return Err(io::Error::other("damaged Raft record"));
            }
            let (member, members, term, vote, keep, suffix): (
                usize,
                Vec<u16>,
                u64,
                Option<usize>,
                usize,
                Vec<Entry<T>>,
            ) = serde_json::from_slice(data)?;
            if member != id || members != ports || keep > state.log.len() || term < state.term {
                return Err(io::Error::other("invalid Raft membership or log sequence"));
            }
            state.term = term;
            state.vote = vote;
            state.log.truncate(keep);
            state.log.extend(suffix);
            at = end + 16;
        }
        if at != bytes.len() {
            file.set_len(at as u64)?;
            file.sync_all()?;
        }
        file.seek(SeekFrom::Start(at as u64))?;
        Ok((
            Self {
                file,
                stable: state.clone(),
                end: at as u64,
            },
            state,
        ))
    }
    pub fn persist(&mut self, id: usize, ports: &[u16], next: &HardState<T>) -> io::Result<()> {
        let keep = self
            .stable
            .log
            .iter()
            .zip(&next.log)
            .take_while(|(a, b)| a == b)
            .count();
        let data = serde_json::to_vec(&(id, ports, next.term, next.vote, keep, &next.log[keep..]))?;
        let mut record = self.end.to_le_bytes().to_vec();
        record.extend((data.len() as u64).to_le_bytes());
        record.extend(md5::compute(&record).0);
        record.extend_from_slice(&data);
        record.extend(md5::compute(&data).0);
        self.file.write_all(&record)?;
        self.file.sync_all()?;
        self.file.seek(SeekFrom::Start(self.end))?;
        let mut actual = vec![0; record.len()];
        self.file.read_exact(&mut actual)?;
        if actual != record {
            return Err(io::Error::other("Raft journal write failed verification"));
        }
        self.end += record.len() as u64;
        self.stable.log.truncate(keep);
        self.stable.log.extend_from_slice(&next.log[keep..]);
        self.stable.term = next.term;
        self.stable.vote = next.vote;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn recovery_keeps_acknowledged_vote_and_truncates_only_incomplete_tail() {
        let root = Path::new("target").join(format!(
            "journal-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let members = [100, 101, 102];
        let (mut log, mut hard) = Log::<String>::open(&root, 0, &members).unwrap();
        hard.term = 2;
        hard.vote = Some(1);
        hard.log.push(Entry {
            term: 2,
            request: Some("original".into()),
        });
        log.persist(0, &members, &hard).unwrap();
        let offset = log.end as usize;
        let old = hard.clone();
        hard.term = 3;
        hard.vote = Some(2);
        hard.log[0] = Entry {
            term: 3,
            request: Some("replacement".into()),
        };
        log.persist(0, &members, &hard).unwrap();
        drop(log);
        let path = root.join("raft.log");
        let bytes = std::fs::read(&path).unwrap();
        for end in [
            offset,
            offset + 1,
            offset + HEADER,
            bytes.len() - 1,
            bytes.len(),
        ] {
            std::fs::write(&path, &bytes[..end]).unwrap();
            let (_, recovered) = Log::<String>::open(&root, 0, &members).unwrap();
            assert_eq!(
                recovered,
                if end == bytes.len() {
                    hard.clone()
                } else {
                    old.clone()
                }
            );
        }
        let mut bad = bytes;
        bad[offset + HEADER] ^= 1;
        std::fs::write(&path, bad).unwrap();
        assert!(Log::<String>::open(&root, 0, &members).is_err());
        std::fs::remove_file(path).unwrap();
        std::fs::remove_dir(root).unwrap();
    }
}
