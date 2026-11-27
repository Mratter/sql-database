//! Append a vote and its log suffix in one durable record before releasing any Raft reply.
use crate::raft::{Entry, HardState};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    fs::{File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::Path,
};

const HEADER: usize = 32;
#[derive(Serialize, Deserialize)]
struct Checkpoint<T> {
    id: usize,
    ports: Vec<u16>,
    hard: HardState<T>,
}

pub(crate) struct Log<T> {
    directory: std::path::PathBuf,
    samples: Option<File>,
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
            if data.first() == Some(&b'{') {
                let saved: Checkpoint<T> = serde_json::from_slice(data)?;
                if at != 0
                    || saved.id != id
                    || saved.ports != ports
                    || saved.hard.snapshot.is_none()
                {
                    return Err(io::Error::other("invalid Raft checkpoint"));
                }
                state = saved.hard;
                at = end + 16;
                continue;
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
                directory: dir.to_owned(),
                samples: if std::env::var_os("SQLDB_MEASURE_SYNCS").is_some() {
                    Some(
                        OpenOptions::new()
                            .create(true)
                            .append(true)
                            .open(dir.join("journal.samples"))?,
                    )
                } else {
                    None
                },
                file,
                stable: state.clone(),
                end: at as u64,
            },
            state,
        ))
    }
    pub fn persist(&mut self, id: usize, ports: &[u16], next: &HardState<T>) -> io::Result<()> {
        if next.base() != self.stable.base() {
            let data = serde_json::to_vec(&Checkpoint {
                id,
                ports: ports.to_vec(),
                hard: next.clone(),
            })?;
            let path = self.directory.join("raft.next");
            let mut replacement = OpenOptions::new()
                .create(true)
                .truncate(true)
                .read(true)
                .write(true)
                .open(&path)?;
            replacement.try_lock().map_err(io::Error::other)?;
            let (size, _) = write_record(&mut replacement, 0, &data)?;
            std::fs::rename(path, self.directory.join("raft.log"))?;
            #[cfg(unix)]
            File::open(&self.directory)?.sync_all()?;
            self.file = replacement;
            self.stable = next.clone();
            self.end = size;
            return Ok(());
        }
        let keep = self
            .stable
            .log
            .iter()
            .zip(&next.log)
            .take_while(|(a, b)| a == b)
            .count();
        let data = serde_json::to_vec(&(id, ports, next.term, next.vote, keep, &next.log[keep..]))?;
        let (length, sync_us) = write_record(&mut self.file, self.end, &data)?;
        self.end += length;
        if let Some(f) = &mut self.samples {
            writeln!(f, "{} {} {}", next.log.len() - keep, length, sync_us)?;
        }
        self.stable.log.truncate(keep);
        self.stable.log.extend_from_slice(&next.log[keep..]);
        self.stable.term = next.term;
        self.stable.vote = next.vote;
        Ok(())
    }
}

fn write_record(file: &mut File, offset: u64, data: &[u8]) -> io::Result<(u64, u128)> {
    let mut record = offset.to_le_bytes().to_vec();
    record.extend((data.len() as u64).to_le_bytes());
    record.extend(md5::compute(&record).0);
    record.extend_from_slice(data);
    record.extend(md5::compute(data).0);
    file.write_all(&record)?;
    let start = std::time::Instant::now();
    file.sync_all()?;
    let sync_us = start.elapsed().as_micros();
    file.seek(SeekFrom::Start(offset))?;
    let mut actual = vec![0; record.len()];
    file.read_exact(&mut actual)?;
    if actual != record {
        return Err(io::Error::other("Raft journal write failed verification"));
    }
    Ok((record.len() as u64, sync_us))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn checkpoint_replaces_the_prefix_and_subsequent_entries_survive_restart() {
        let dir = Path::new("target").join(format!("raft-checkpoint-test-{}", std::process::id()));
        let ports = [101, 102, 103];
        let (mut disk, mut hard) = Log::<String>::open(&dir, 0, &ports).unwrap();
        hard.term = 1;
        hard.log.push(Entry {
            term: 1,
            request: Some("large".repeat(8192)),
            voters: None,
        });
        disk.persist(0, &ports, &hard).unwrap();
        let before = disk.end;
        let mut node = crate::raft::Node::new(0, 3, hard);
        node.commit = 1;
        node.compact(1, "application state".into());
        disk.persist(0, &ports, &node.hard).unwrap();
        assert!(disk.end < before);
        assert!(Log::<String>::open(&dir, 0, &ports).is_err());
        node.hard.log.push(Entry {
            term: 1,
            request: Some("suffix".into()),
            voters: None,
        });
        disk.persist(0, &ports, &node.hard).unwrap();
        drop(disk);
        let (disk, recovered) = Log::<String>::open(&dir, 0, &ports).unwrap();
        assert_eq!(node.hard, recovered);
        drop(disk);
        std::fs::remove_file(dir.join("raft.log")).unwrap();
        std::fs::remove_dir(dir).unwrap();
    }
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
            voters: None,
        });
        log.persist(0, &members, &hard).unwrap();
        let offset = log.end as usize;
        let old = hard.clone();
        hard.term = 3;
        hard.vote = Some(2);
        hard.log[0] = Entry {
            term: 3,
            request: Some("replacement".into()),
            voters: None,
        };
        // Both entries share this suffix record. A torn group recovers the
        // previous state, including its vote, without exposing either entry.
        hard.log.push(Entry {
            term: 3,
            request: Some("batched".into()),
            voters: None,
        });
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
