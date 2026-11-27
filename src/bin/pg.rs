//! Loopback PostgreSQL v3 endpoint. Lengths and field counts are checked before allocation.
use engine::{Engine, Error, Rows, Session, Value};
use std::{
    collections::HashMap,
    io::{self, Read, Write},
    net::{TcpListener, TcpStream},
};

const MAX: usize = 16 * 1024 * 1024;
type Fields = Vec<(String, u32)>;
type Failure = (&'static str, String);
type Result<T> = std::result::Result<T, Failure>;
fn protocol(s: &str) -> Failure {
    ("08P01", s.into())
}
fn database(e: Error) -> Failure {
    match e {
        Error::Unavailable => ("57P03", "this replica cannot serve a leader request".into()),
        Error::Uncertain => (
            "08007",
            "lost quorum or leadership; transaction outcome unknown".into(),
        ),
        Error::Aborted => ("25P02", "transaction aborted".into()),
        Error::Conflict => ("40001", "serialization failure".into()),
        Error::Storage(s) => ("58030", s),
        Error::Unsupported(s) => ("0A000", s),
        Error::Sql(s) => {
            let code = match s.as_str() {
                "duplicate primary key"
                | "duplicate unique index key"
                | "duplicate stored primary key" => "23505",
                "unknown table" => "42P01",
                "unknown column" => "42703",
                "ambiguous column" => "42702",
                "table already exists" => "42P07",
                _ => "42601",
            };
            (code, s)
        }
    }
}
fn ioerr(e: io::Error) -> Failure {
    ("08006", e.to_string())
}
struct Cursor<'a>(&'a [u8]);
impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (part, rest) = self
            .0
            .split_at_checked(n)
            .ok_or_else(|| protocol("short field"))?;
        self.0 = rest;
        Ok(part)
    }
    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn count(&mut self) -> Result<usize> {
        Ok(u16::from_be_bytes(self.take(2)?.try_into().unwrap()) as usize)
    }
    fn int(&mut self) -> Result<i32> {
        Ok(i32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn string(&mut self) -> Result<String> {
        let n = self
            .0
            .iter()
            .position(|b| *b == 0)
            .ok_or_else(|| protocol("unterminated string"))?;
        let s = std::str::from_utf8(self.take(n)?)
            .map_err(|_| protocol("invalid UTF-8"))?
            .to_owned();
        self.take(1)?;
        Ok(s)
    }
    fn formats(&mut self) -> Result<Vec<usize>> {
        (0..self.count()?).map(|_| self.count()).collect()
    }
    fn end(&self) -> Result<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(protocol("trailing message data"))
        }
    }
}
fn putstr(b: &mut Vec<u8>, s: &str) {
    b.extend(s.as_bytes());
    b.push(0);
}
fn send(s: &mut TcpStream, tag: u8, b: &[u8]) -> Result<()> {
    let len = i32::try_from(b.len() + 4).map_err(|_| protocol("response too large"))?;
    s.write_all(&[tag])
        .and_then(|_| s.write_all(&len.to_be_bytes()))
        .and_then(|_| s.write_all(b))
        .map_err(ioerr)
}
fn packet(s: &mut TcpStream) -> Result<Vec<u8>> {
    let mut len = [0; 4];
    s.read_exact(&mut len).map_err(ioerr)?;
    let size = u32::from_be_bytes(len) as usize;
    if !(4..=MAX).contains(&size) {
        return Err(protocol("invalid message length"));
    }
    let mut bytes = vec![0; size - 4];
    s.read_exact(&mut bytes).map_err(ioerr)?;
    Ok(bytes)
}
fn error(s: &mut TcpStream, (code, msg): Failure) -> Result<()> {
    let mut b = b"SERROR\0VERROR\0C".to_vec();
    putstr(&mut b, code);
    b.push(b'M');
    putstr(&mut b, &msg);
    b.push(0);
    send(s, b'E', &b)
}
fn formats(v: &[usize], count: usize) -> Result<Vec<usize>> {
    if v.iter().any(|x| *x > 1) {
        return Err(protocol("unknown format"));
    }
    match v {
        [] => Ok(vec![0; count]),
        [one] => Ok(vec![*one; count]),
        v if v.len() == count => Ok(v.to_vec()),
        _ => Err(protocol("format count mismatch")),
    }
}
fn input(oid: u32, b: &[u8], format: usize) -> Result<Value> {
    let bad = || ("22P02", "invalid parameter value".into());
    if format == 0 || matches!(oid, 0 | 25 | 1043) {
        let s = std::str::from_utf8(b).map_err(|_| bad())?;
        match oid {
            20 | 21 | 23 => Ok(Value::Integer(s.parse().map_err(|_| bad())?)),
            700 | 701 => Value::real(s.parse().map_err(|_| bad())?).map_err(database),
            0 | 25 | 1043 => Ok(Value::Text(s.into())),
            _ => Err(("0A000", format!("parameter OID {oid}"))),
        }
    } else {
        match oid {
            17 => Ok(Value::Blob(b.to_vec())),
            21 => Ok(Value::Integer(
                i16::from_be_bytes(b.try_into().map_err(|_| bad())?) as i64,
            )),
            23 => Ok(Value::Integer(
                i32::from_be_bytes(b.try_into().map_err(|_| bad())?) as i64,
            )),
            20 => Ok(Value::Integer(i64::from_be_bytes(
                b.try_into().map_err(|_| bad())?,
            ))),
            700 => Value::real(f32::from_be_bytes(b.try_into().map_err(|_| bad())?) as f64)
                .map_err(database),
            701 => {
                Value::real(f64::from_be_bytes(b.try_into().map_err(|_| bad())?)).map_err(database)
            }
            _ => Err(("0A000", format!("binary parameter OID {oid}"))),
        }
    }
}

fn description(s: &mut TcpStream, fields: &Fields, fmt: &[usize]) -> Result<()> {
    if fields.is_empty() {
        return send(s, b'n', &[]);
    }
    let mut b = (fields.len() as u16).to_be_bytes().to_vec();
    for ((name, oid), f) in fields.iter().zip(fmt) {
        putstr(&mut b, name);
        b.extend([0; 6]);
        b.extend(oid.to_be_bytes());
        let len: i16 = match oid {
            20 | 701 => 8,
            _ => -1,
        };
        b.extend(len.to_be_bytes());
        b.extend((-1i32).to_be_bytes());
        b.extend((*f as u16).to_be_bytes());
    }
    send(s, b'T', &b)
}
fn data(s: &mut TcpStream, row: &[Value], fields: &Fields, fmt: &[usize]) -> Result<()> {
    let mut b = (row.len() as u16).to_be_bytes().to_vec();
    for ((v, (_, oid)), f) in row.iter().zip(fields).zip(fmt) {
        let bytes = match v {
            Value::Null => {
                b.extend((-1i32).to_be_bytes());
                continue;
            }
            _ if *f == 1 && *oid == 20 => v.as_sql_integer().unwrap().to_be_bytes().to_vec(),
            _ if *f == 1 && *oid == 701 => v.as_sql_real().unwrap().to_be_bytes().to_vec(),
            Value::Integer(i) => i.to_string().into_bytes(),
            Value::Real(r) => r.sql_text().into_bytes(),
            Value::Text(t) => t.as_bytes().to_vec(),
            Value::Blob(bytes) if *f == 1 => bytes.clone(),
            Value::Blob(bytes) => format!(
                "\\x{}",
                bytes.iter().map(|b| format!("{b:02x}")).collect::<String>()
            )
            .into_bytes(),
        };
        b.extend((bytes.len() as i32).to_be_bytes());
        b.extend(bytes);
    }
    send(s, b'D', &b)
}

// Skip quoted strings, quoted identifiers and line comments when finding statement and parameter boundaries.
fn scan(sql: &str) -> (Vec<&str>, usize) {
    let b = sql.as_bytes();
    let (mut i, mut start, mut max) = (0, 0, 0);
    let mut parts = vec![];
    while i < b.len() {
        match b[i] {
            q @ (b'\'' | b'"') => {
                i += 1;
                while i < b.len() {
                    let c = b[i];
                    i += 1;
                    if c == q {
                        if b.get(i) == Some(&q) {
                            i += 1;
                        } else {
                            break;
                        }
                    }
                }
            }
            b'-' if b.get(i + 1) == Some(&b'-') => {
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
            }
            b';' => {
                if !sql[start..i].trim().is_empty() {
                    parts.push(sql[start..i].trim());
                }
                i += 1;
                start = i;
            }
            b'$' => {
                i += 1;
                let begin = i;
                while i < b.len() && b[i].is_ascii_digit() {
                    i += 1;
                }
                if begin < i {
                    max = max.max(sql[begin..i].parse().unwrap_or(usize::MAX));
                }
            }
            _ => i += 1,
        }
    }
    if !sql[start..].trim().is_empty() {
        parts.push(sql[start..].trim());
    }
    (parts, max)
}
#[derive(Clone)]
struct Prepared {
    sql: String,
    oids: Vec<u32>,
}
struct Portal {
    query: Prepared,
    params: Vec<Value>,
    fields: Fields,
    fmt: Vec<usize>,
    result: Option<(Rows, String)>,
    offset: usize,
}
fn template(oid: u32) -> Value {
    match oid {
        20 | 21 | 23 => Value::Integer(0),
        700 | 701 => Value::real(0.0).unwrap(),
        _ => Value::Text(String::new()),
    }
}
fn ready(s: &mut TcpStream, db: &Session) -> Result<()> {
    send(s, b'Z', &[db.status()])
}
fn execute(db: &mut Session, q: &str, p: &[Value]) -> Result<(Rows, String)> {
    let before = db.status();
    let result = db.execute_params(q, p).map_err(database)?;
    if let Some(result) = result {
        let n = result.rows.len();
        return Ok((result.rows, format!("SELECT {n}")));
    }
    let mut words = q.split_ascii_whitespace();
    let verb = words.next().unwrap_or("").to_ascii_uppercase();
    let tag = match verb.as_str() {
        "INSERT" => format!("INSERT 0 {}", db.affected),
        "UPDATE" | "DELETE" => format!("{verb} {}", db.affected),
        "CREATE" | "DROP" => format!("{verb} {}", words.next().unwrap_or("").to_ascii_uppercase()),
        "COMMIT" if before == b'E' => "ROLLBACK".into(),
        _ => verb,
    };
    Ok((vec![], tag))
}
fn complete(s: &mut TcpStream, tag: &str) -> Result<()> {
    let mut b = vec![];
    putstr(&mut b, tag);
    send(s, b'C', &b)
}
fn connection(mut s: TcpStream, engine: Engine) -> Result<()> {
    s.set_nodelay(true).map_err(ioerr)?;
    loop {
        let bytes = packet(&mut s)?;
        let mut c = Cursor(&bytes);
        match c.int()? {
            80877103 | 80877104 => {
                s.write_all(b"N").map_err(ioerr)?;
            }
            196608 => {
                while !c.string()?.is_empty() {
                    c.string()?;
                }
                c.end()?;
                break;
            }
            _ => return Err(protocol("unsupported startup protocol")),
        }
    }
    send(&mut s, b'R', &[0; 4])?;
    for (k, v) in [
        ("server_version", "16.0"),
        ("server_encoding", "UTF8"),
        ("client_encoding", "UTF8"),
        ("DateStyle", "ISO, MDY"),
        ("integer_datetimes", "on"),
        ("standard_conforming_strings", "on"),
        ("TimeZone", "UTC"),
    ] {
        let mut b = vec![];
        putstr(&mut b, k);
        putstr(&mut b, v);
        send(&mut s, b'S', &b)?;
    }
    let mut db = engine.session();
    ready(&mut s, &db)?;
    let mut stmts = HashMap::<String, Prepared>::new();
    let mut portals = HashMap::<String, Portal>::new();
    let mut ignore = false;
    let mut extended_tx = false;
    loop {
        let mut t = [0];
        if s.read(&mut t).map_err(ioerr)? == 0 {
            return Ok(());
        }
        let bytes = packet(&mut s)?;
        let mut c = Cursor(&bytes);
        if t[0] == b'X' {
            return Ok(());
        }
        if ignore && t[0] != b'S' {
            continue;
        }
        let result = (|| -> Result<()> {
            match t[0] {
                b'Q' => {
                    let sql = c.string()?;
                    c.end()?;
                    let (parts, _) = scan(&sql);
                    if parts.is_empty() {
                        send(&mut s, b'I', &[])?;
                    }
                    let implicit = parts.len() > 1
                        && db.status() == b'I'
                        && !parts.iter().any(|q| {
                            matches!(
                                q.split_whitespace()
                                    .next()
                                    .unwrap_or("")
                                    .to_ascii_lowercase()
                                    .as_str(),
                                "begin" | "start" | "commit" | "rollback"
                            )
                        });
                    if implicit {
                        db.execute("begin").map_err(database)?;
                    }
                    let batch = (|| {
                        for part in parts {
                            if part.eq_ignore_ascii_case("deallocate all") {
                                stmts.clear();
                                complete(&mut s, "DEALLOCATE ALL")?;
                                continue;
                            }
                            let fields = db.describe(part, &[]).map_err(database)?;
                            let (rows, tag) = execute(&mut db, part, &[])?;
                            let fmt = vec![0; fields.len()];
                            if !fields.is_empty() {
                                description(&mut s, &fields, &fmt)?;
                                for row in rows {
                                    data(&mut s, &row, &fields, &fmt)?;
                                }
                            }
                            complete(&mut s, &tag)?;
                        }
                        Ok(())
                    })();
                    if implicit {
                        db.execute(if batch.is_ok() { "commit" } else { "rollback" })
                            .map_err(database)?;
                    }
                    batch?;
                    ready(&mut s, &db)
                }
                b'P' => {
                    let name = c.string()?;
                    let sql = c.string()?;
                    let (parts, n) = scan(&sql);
                    if parts.len() != 1 || n > 65535 {
                        return Err(protocol("invalid prepared statement"));
                    }
                    let mut oids = (0..c.count()?)
                        .map(|_| c.int().map(|v| v as u32))
                        .collect::<Result<Vec<_>>>()?;
                    c.end()?;
                    if oids.len() > n {
                        return Err(protocol("too many parameter types"));
                    }
                    oids.resize(n, 0);
                    db.describe(&sql, &oids.iter().map(|t| template(*t)).collect::<Vec<_>>())
                        .map_err(database)?;
                    if !name.is_empty() && stmts.contains_key(&name) {
                        return Err(("42P05", "duplicate prepared statement".into()));
                    }
                    stmts.insert(name, Prepared { sql, oids });
                    send(&mut s, b'1', &[])
                }
                b'B' => {
                    let name = c.string()?;
                    let stmt = c.string()?;
                    let query = stmts
                        .get(&stmt)
                        .ok_or(("26000", "unknown prepared statement".into()))?
                        .clone();
                    let fmt = c.formats()?;
                    let n = c.count()?;
                    if n != query.oids.len() {
                        return Err(protocol("parameter count mismatch"));
                    }
                    let mut params = vec![];
                    for (f, oid) in formats(&fmt, n)?.iter().zip(&query.oids) {
                        let len = c.int()?;
                        params.push(if len == -1 {
                            Value::Null
                        } else if len < 0 {
                            return Err(protocol("negative parameter size"));
                        } else {
                            input(*oid, c.take(len as usize)?, *f)?
                        });
                    }
                    let fields = db
                        .describe(
                            &query.sql,
                            &query.oids.iter().map(|t| template(*t)).collect::<Vec<_>>(),
                        )
                        .map_err(database)?;
                    let fmt = formats(&c.formats()?, fields.len())?;
                    c.end()?;
                    if !name.is_empty() && portals.contains_key(&name) {
                        return Err(("42P03", "duplicate portal".into()));
                    }
                    portals.insert(
                        name,
                        Portal {
                            query,
                            params,
                            fields,
                            fmt,
                            result: None,
                            offset: 0,
                        },
                    );
                    send(&mut s, b'2', &[])
                }
                b'D' => {
                    let kind = c.byte()?;
                    let name = c.string()?;
                    c.end()?;
                    if kind == b'S' {
                        let p = stmts
                            .get(&name)
                            .ok_or(("26000", "unknown prepared statement".into()))?;
                        let mut b = (p.oids.len() as u16).to_be_bytes().to_vec();
                        for oid in &p.oids {
                            b.extend((if *oid == 0 { 25 } else { *oid }).to_be_bytes());
                        }
                        send(&mut s, b't', &b)?;
                        let fields = db
                            .describe(
                                &p.sql,
                                &p.oids.iter().map(|t| template(*t)).collect::<Vec<_>>(),
                            )
                            .map_err(database)?;
                        description(&mut s, &fields, &vec![0; fields.len()])
                    } else if kind == b'P' {
                        let p = portals
                            .get(&name)
                            .ok_or(("34000", "unknown portal".into()))?;
                        description(&mut s, &p.fields, &p.fmt)
                    } else {
                        Err(protocol("invalid describe target"))
                    }
                }
                b'E' => {
                    let name = c.string()?;
                    let max = c.int()?;
                    c.end()?;
                    if max < 0 {
                        return Err(protocol("negative row count"));
                    }
                    let p = portals
                        .get_mut(&name)
                        .ok_or(("34000", "unknown portal".into()))?;
                    if p.result.is_none() {
                        let verb = p
                            .query
                            .sql
                            .split_ascii_whitespace()
                            .next()
                            .unwrap_or("")
                            .to_ascii_lowercase();
                        if db.status() == b'I'
                            && !matches!(verb.as_str(), "begin" | "start" | "commit" | "rollback")
                        {
                            db.execute("begin").map_err(database)?;
                            extended_tx = true;
                        }
                        if matches!(verb.as_str(), "commit" | "rollback") {
                            extended_tx = false;
                        }
                        p.result = Some(execute(&mut db, &p.query.sql, &p.params)?);
                    }
                    let (rows, tag) = p.result.as_ref().unwrap();
                    let end = if max == 0 {
                        rows.len()
                    } else {
                        rows.len().min(p.offset + max as usize)
                    };
                    for row in &rows[p.offset..end] {
                        data(&mut s, row, &p.fields, &p.fmt)?;
                    }
                    p.offset = end;
                    if end < rows.len() {
                        send(&mut s, b's', &[])
                    } else {
                        complete(&mut s, tag)
                    }
                }
                b'C' => {
                    let kind = c.byte()?;
                    let name = c.string()?;
                    c.end()?;
                    match kind {
                        b'S' => {
                            stmts.remove(&name);
                        }
                        b'P' => {
                            portals.remove(&name);
                        }
                        _ => return Err(protocol("invalid close target")),
                    };
                    send(&mut s, b'3', &[])
                }
                b'S' => {
                    ignore = false;
                    if extended_tx {
                        extended_tx = false;
                        if let Err(e) = db.execute("commit") {
                            error(&mut s, database(e))?;
                        }
                    }
                    if db.status() == b'I' {
                        portals.clear();
                    }
                    ready(&mut s, &db)
                }
                b'H' => s.flush().map_err(ioerr),
                _ => Err(protocol("unknown frontend message")),
            }
        })();
        if let Err(e) = result {
            db.mark_failed();
            error(&mut s, e)?;
            if t[0] == b'Q' {
                ready(&mut s, &db)?;
            } else {
                ignore = true;
            }
        }
    }
}
fn main() -> io::Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let port: u16 = args
        .first()
        .map_or(Ok(0), |s| s.parse())
        .map_err(io::Error::other)?;
    let engine = if let [_, dir, flag, id, ports] = args.as_slice() {
        if flag != "--raft" {
            return Err(io::Error::other("expected --raft NODE PORT,PORT,PORT"));
        }
        Engine::cluster(
            std::path::Path::new(dir),
            id.parse().map_err(io::Error::other)?,
            ports
                .split(',')
                .map(str::parse)
                .collect::<std::result::Result<_, _>>()
                .map_err(io::Error::other)?,
        )?
    } else if args.len() > 2 {
        return Err(io::Error::other(
            "usage: pg PORT [DIR [--raft NODE PEER_PORTS]]",
        ));
    } else if let Some(dir) = args.get(1) {
        Engine::open(std::path::Path::new(dir))?
    } else {
        Engine::default()
    };
    let listener = TcpListener::bind(("127.0.0.1", port))?;
    println!("{}", listener.local_addr()?.port());
    for stream in listener.incoming() {
        let engine = engine.clone();
        let stream = stream?;
        std::thread::spawn(move || {
            let _ = connection(stream, engine);
        });
    }
    Ok(())
}
