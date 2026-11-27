use engine::{Database, Error, QueryResult, Value};
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;
use std::{fs, io, path::Path};

const DIALECTS: [&str; 3] = ["SQLite-applicable", "MySQL-only", "Other dialect guards"];

#[derive(Default)]
struct Counts {
    passed: usize,
    failed: usize,
    skipped: usize,
    reasons: BTreeMap<String, (usize, String)>,
}

impl Counts {
    fn report(&self) -> Json {
        json!({"total": self.passed+self.failed+self.skipped, "passed": self.passed,
               "failed": self.failed, "skipped": self.skipped, "reasons": self.reasons.iter()
               .map(|(reason,(count,first))| json!({"reason":reason,"count":count,"first":first})).collect::<Vec<_>>()})
    }

    fn add(&mut self, other: &Self) {
        self.passed += other.passed;
        self.failed += other.failed;
        self.skipped += other.skipped;
        for (why, (n, first)) in &other.reasons {
            self.reasons
                .entry(why.clone())
                .or_insert((0, first.clone()))
                .0 += n;
        }
    }
}

// The SQLite harness prints R through sqlite3_snprintf. Its fixed-point
// formatter keeps at most sixteen significant digits for large magnitudes.
fn fixed(value: f64) -> String {
    if value.abs() < 1e13 {
        return format!("{value:.3}");
    }
    let scientific = format!("{value:.15e}");
    let (mantissa, exp) = scientific.split_once('e').unwrap();
    let exp: usize = exp.parse().unwrap();
    let mut digits = mantissa.trim_start_matches('-').replace('.', "");
    let integer = exp + 1;
    let sign = if value.is_sign_negative() { "-" } else { "" };
    digits.extend(std::iter::repeat_n(
        '0',
        (integer + 3).saturating_sub(digits.len()),
    ));
    format!(
        "{sign}{}.{}",
        &digits[..integer],
        &digits[integer..integer + 3]
    )
}

fn render(v: &Value, ty: u8) -> String {
    match (v, ty) {
        (Value::Null, _) => "NULL".into(),
        (Value::Integer(i), b'R') => fixed(*i as f64),
        (Value::Integer(i), b'I') => (*i as i32).to_string(),
        (Value::Integer(i), _) => i.to_string(),
        (Value::Real(r), b'R') => fixed(r.get()),
        (Value::Real(r), b'I') => (r.get() as i64 as i32).to_string(),
        (Value::Real(r), _) => r.sql_text(),
        (Value::Blob(b), b'T') => {
            let bytes = b.split(|v| *v == 0).next().unwrap_or_default();
            if bytes.is_empty() {
                "(empty)".into()
            } else {
                bytes
                    .iter()
                    .map(|v| {
                        if (32..127).contains(v) {
                            *v as char
                        } else {
                            '@'
                        }
                    })
                    .collect()
            }
        }
        (Value::Blob(_), b'R') => fixed(v.as_sql_real().unwrap()),
        (Value::Blob(_), _) => (v.as_sql_integer().unwrap() as i32).to_string(),
        (Value::Text(t), b'T') if t.is_empty() => "(empty)".into(),
        (Value::Text(t), b'T') => t
            .bytes()
            .map(|b| {
                if (32..127).contains(&b) {
                    b as char
                } else {
                    '@'
                }
            })
            .collect(),
        (Value::Text(_), b'R') => fixed(v.as_sql_real().unwrap()),
        (Value::Text(_), _) => (v.as_sql_integer().unwrap() as i32).to_string(),
    }
}

fn digest(values: &[impl AsRef<str>]) -> String {
    let mut md5 = md5::Context::new();
    for v in values {
        md5.consume(v.as_ref());
        md5.consume(b"\n");
    }
    format!("{} values hashing to {:x}", values.len(), md5.finalize())
}

fn check_rows(result: QueryResult, types: &str, sort: &str, expected: &[&str]) -> bool {
    if result.columns != types.len() {
        return false;
    }
    let mut formatted = Vec::with_capacity(result.rows.len());
    for row in result.rows {
        if row.len() != types.len() {
            return false;
        }
        formatted.push(
            row.iter()
                .zip(types.bytes())
                .map(|(v, t)| render(v, t))
                .collect::<Vec<_>>(),
        );
    }
    if sort == "rowsort" {
        formatted.sort_unstable();
    }
    let mut values: Vec<_> = formatted.into_iter().flatten().collect();
    if sort == "valuesort" {
        values.sort_unstable();
    }
    if let Some(hash) = expected_hash(expected) {
        hash == digest(&values)
    } else {
        values == expected
    }
}

fn expected_hash<'a>(expected: &[&'a str]) -> Option<&'a str> {
    match expected {
        [line]
            if line
                .split_once(" values hashing to ")
                .is_some_and(|(n, h)| {
                    n.parse::<usize>().is_ok()
                        && h.len() == 32
                        && h.bytes().all(|c| c.is_ascii_hexdigit())
                }) =>
        {
            Some(line)
        }
        _ => None,
    }
}

fn run_file(path: &str, input: &str) -> Result<[Counts; 3], String> {
    let mut db = Database::default();
    let mut classes = [Counts::default(), Counts::default(), Counts::default()];
    let mut labels = BTreeMap::new();
    let mut halted = false;
    let mut invalid_setup = false;
    let mut lines = input.lines().enumerate().peekable();
    while let Some((number, mut header)) = lines.next() {
        if header.trim().is_empty() || header.starts_with('#') {
            continue;
        }
        let location = format!("{path}:{}", number + 1);
        let mut condition = None;
        let mut mysql_only = false;
        let fields = loop {
            let command = header.split('#').next().unwrap().trim();
            let parts: Vec<_> = command.split_ascii_whitespace().collect();
            match parts.as_slice() {
                ["onlyif", name] | ["skipif", name] => {
                    mysql_only |= parts[0] == "onlyif" && *name == "mysql";
                    if (*name == "sqlite") == (parts[0] == "skipif") {
                        condition = Some(command.to_owned());
                    }
                    header = lines.next().ok_or_else(|| location.clone())?.1;
                }
                _ => break parts,
            }
        };
        let (is_query, expects_error) = match fields.as_slice() {
            ["halt"] => {
                halted |= condition.is_none();
                continue;
            }
            ["hash-threshold", n] if n.parse::<usize>().is_ok() => continue,
            ["statement", outcome] if matches!(*outcome, "ok" | "error") => {
                (false, *outcome == "error")
            }
            ["query", types, rest @ ..]
                if types.bytes().all(|t| b"IRT".contains(&t))
                    && rest.len() <= 2
                    && rest
                        .first()
                        .is_none_or(|s| matches!(*s, "rowsort" | "valuesort" | "nosort")) =>
            {
                (true, false)
            }
            _ => return Err(format!("{location}: unknown record {header}")),
        };
        let body: Vec<_> = lines
            .by_ref()
            .map_while(|(_, line)| (!line.trim().is_empty()).then_some(line))
            .collect();
        let divider = body.iter().position(|s| *s == "----");
        if !is_query && divider.is_some() {
            return Err(format!("{location}: unexpected result section"));
        }
        let end = divider.unwrap_or(body.len());
        let expected = divider.map_or(&[][..], |i| &body[i + 1..]);
        if !halted && let Some(label) = fields.get(3) {
            let signature = expected_hash(expected)
                .map(str::to_owned)
                .unwrap_or_else(|| digest(expected));
            if labels
                .entry((*label).to_owned())
                .or_insert_with(|| signature.clone())
                != &signature
            {
                return Err(format!(
                    "{location}: inconsistent expected values for label {label}"
                ));
            }
        }
        let skipped = if halted {
            Some("after halt".into())
        } else {
            condition
        };
        let class = if skipped.is_none() {
            0
        } else if mysql_only {
            1
        } else {
            2
        };
        let counts = &mut classes[class];
        let mut failed = false;
        let reason = if let Some(why) = skipped {
            Some(why)
        } else if invalid_setup {
            Some("prior statement left database state unverified".into())
        } else {
            let sql = body[..end].join("\n");
            let outcome = if !is_query && sql.contains(';') {
                engine::split_statements(&sql)
                    .0
                    .into_iter()
                    .try_fold(None, |_, stmt| db.execute(stmt))
            } else {
                db.execute(&sql)
            };
            match outcome {
                Err(Error::Unsupported(why)) => {
                    invalid_setup = !is_query && !expects_error;
                    Some(why)
                }
                Err(Error::Sql(_)) if expects_error => None,
                Err(Error::Sql(why)) if is_query => {
                    failed = true;
                    Some(format!("query error: {why}"))
                }
                Ok(None) if !is_query && !expects_error => None,
                Ok(Some(rows)) if is_query => {
                    if check_rows(
                        rows,
                        fields[1],
                        fields.get(2).copied().unwrap_or("nosort"),
                        expected,
                    ) {
                        None
                    } else {
                        failed = true;
                        Some("query result mismatch".into())
                    }
                }
                _ => {
                    failed = true;
                    invalid_setup = !is_query;
                    Some("unexpected SQL outcome".into())
                }
            }
        };
        if let Some(why) = reason {
            counts.reasons.entry(why).or_insert((0, location)).0 += 1;
            if failed {
                counts.failed += 1;
            } else {
                counts.skipped += 1;
            }
        } else {
            counts.passed += 1;
        }
    }
    Ok(classes)
}

fn files(dir: &Path, found: &mut Vec<std::path::PathBuf>) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            files(&entry.path(), found)?;
        } else if entry.path().extension().is_some_and(|s| s == "test") {
            found.push(entry.path());
        }
    }
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = Path::new("vendor/corpus/test");
    // A focused replay prints the same per-record verdicts without replacing the campaign.
    if std::env::args().len() > 1 {
        let mut failures = 0;
        for rel in std::env::args().skip(1) {
            let source = fs::read_to_string(root.join(&rel))?;
            let counts = run_file(&rel, &source)?;
            println!("{rel} {}", counts[0].report());
            failures += counts[0].failed;
        }
        if failures > 0 {
            return Err("sqllogictest found mismatches".into());
        }
        return Ok(());
    }
    let mut paths = Vec::new();
    files(root, &mut paths)?;
    paths.sort();
    if paths.is_empty() {
        return Err("empty corpus".into());
    }
    let mut families = BTreeMap::<String, Counts>::new();
    let mut dialects: [Counts; 3] = Default::default();
    let mut per_file = BTreeMap::new();
    let mut total = Counts::default();
    let workers = std::thread::available_parallelism()?.get().min(4);
    let reports = std::thread::scope(|scope| -> Result<BTreeMap<String, [Counts; 3]>, String> {
        let mut handles = Vec::new();
        for worker in 0..workers {
            let batch = paths.iter().skip(worker).step_by(workers);
            handles.push(scope.spawn(move || -> Result<Vec<_>, String> {
                let mut reports = Vec::new();
                for path in batch {
                    let rel = path
                        .strip_prefix(root)
                        .unwrap()
                        .to_string_lossy()
                        .replace('\\', "/");
                    let source = fs::read_to_string(path).map_err(|e| format!("{rel}: {e}"))?;
                    let counts = run_file(&rel, &source)?;
                    reports.push((rel, counts));
                }
                Ok(reports)
            }));
        }
        let mut reports = BTreeMap::new();
        for handle in handles {
            reports.extend(handle.join().map_err(|_| "corpus worker panicked")??);
        }
        Ok(reports)
    })?;
    for (rel, classes) in reports {
        let mut counts = Counts::default();
        for (dialect, c) in dialects.iter_mut().zip(classes) {
            dialect.add(&c);
            counts.add(&c);
        }
        let family = if rel.starts_with("select") && !rel.contains('/') {
            "select"
        } else {
            rel.split('/').next().unwrap()
        };
        families.entry(family.to_string()).or_default().add(&counts);
        total.add(&counts);
        per_file.insert(rel, counts.report());
    }
    let mut summary = String::from(
        "| Records | Passed | Failed | Skipped | Total |\n| --- | ---: | ---: | ---: | ---: |\n",
    );
    for (name, c) in families
        .iter()
        .map(|(n, c)| (n.as_str(), c))
        .chain(DIALECTS.into_iter().zip(&dialects))
        .chain([("ALL", &total)])
    {
        use std::fmt::Write;
        writeln!(
            summary,
            "| {name} | {} | {} | {} | {} |",
            c.passed,
            c.failed,
            c.skipped,
            c.passed + c.failed + c.skipped
        )?;
    }
    print!("{summary}");
    let pin: Json = serde_json::from_str(include_str!("../../scripts/corpus.json"))?;
    let report = json!({"pin":pin,"total":total.report(),"dialects": DIALECTS.into_iter().zip(dialects.iter().map(Counts::report)).collect::<BTreeMap<_,_>>(),"families":families.iter().map(|(k,v)|(k.clone(),v.report())).collect::<BTreeMap<_,_>>(),"files":per_file});
    fs::create_dir_all("results")?;
    fs::write("results/sqllogictest.md", summary)?;
    fs::write(
        "results/sqllogictest.json",
        serde_json::to_string_pretty(&report)? + "\n",
    )?;
    if total.failed > 0 {
        return Err("sqllogictest found mismatches".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn sqlite_guards_partition_the_full_denominator() {
        let c=run_file("fixture","onlyif sqlite\nquery I\nselect 1\n----\n1\n\nonlyif mysql\nquery I\nselect 1\n----\n1\n\nonlyif oracle\nquery I\nselect 1\n----\n1\n").unwrap();
        assert_eq!((c[0].passed, c[1].skipped, c[2].skipped), (1, 1, 1));
    }
    #[test]
    fn counts_every_record_after_missing_setup() {
        let c = run_file("fixture","onlyif other\nquery I\nselect 1\n----\n1\n\nstatement ok\ncreate table t(x)\n\nstatement ok\ncreate trigger tr after insert on t begin update t set x=1; end\n\nquery I\nselect x from t\n----\n").unwrap();
        assert_eq!((c[0].passed, c[0].skipped, c[0].failed), (1, 2, 0));
        assert_eq!(c[2].skipped, 1);
    }
    #[test]
    fn ignores_foreign_halt_and_checks_width_on_empty_results() {
        let c=run_file("fixture","onlyif other\nhalt\n\nquery I\nselect 1 where 0\n----\n\nquery II\nselect 1 where 0\n----\n").unwrap();
        assert_eq!((c[0].passed, c[0].failed, c[0].skipped), (1, 1, 0));
    }

    #[test]
    fn renders_numeric_text_and_real_exponents() {
        let value = Value::Text(" -12.375e1suffix".into());
        assert_eq!(render(&value, b'I'), "-12");
        assert_eq!(render(&value, b'R'), "-123.750");
        assert_eq!(
            run_file("fixture", "query T\nselect 1e-5\n----\n1.0e-05\n").unwrap()[0].passed,
            1
        );
        assert_eq!(
            run_file("fixture", "query T\nselect 1e14\n----\n100000000000000.0\n").unwrap()[0]
                .passed,
            1
        );
    }

    #[test]
    fn compares_row_order_and_hashes() {
        assert_eq!(
            digest(&["1"]),
            "1 values hashing to b026324c6904b2a9cb4b88d6d61c81d1"
        );
        assert!(check_rows(
            QueryResult {
                columns: 1,
                rows: vec![vec![Value::Integer(2)], vec![Value::Integer(10)]]
            },
            "I",
            "rowsort",
            &["10", "2"],
        ));
    }
}
