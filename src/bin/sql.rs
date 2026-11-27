use engine::{Engine, Error, Value};
use serde_json::json;
use std::io::{self, BufRead};

// One SQL string per JSON line. A process owns one in-memory database.
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args_os().skip(1);
    let directory = match args.next() {
        Some(flag) if flag == "--wait-open" => {
            let mut signal = String::new();
            io::stdin().read_line(&mut signal)?;
            if signal.trim() != "open" {
                return Err("expected open signal".into());
            }
            Some(args.next().ok_or("missing database directory")?)
        }
        directory => directory,
    };
    let engine = match directory {
        Some(dir) => Engine::open(std::path::Path::new(&dir))?,
        None => Engine::default(),
    };
    let mut db = engine.session();
    for line in io::stdin().lock().lines() {
        let sql: String = serde_json::from_str(&line?)?;
        let value = match db.execute(&sql) {
            Ok(None) => json!({"ok":true}),
            Ok(Some(result)) => {
                json!({"rows":result.rows.into_iter().map(|row|row.into_iter().map(|v|match v {
                Value::Null=>serde_json::Value::Null,Value::Integer(i)=>json!(i),Value::Real(r)=>json!(r.get()),Value::Text(s)=>json!(s),Value::Blob(bytes)=>json!({"bytes":bytes}),
            }).collect::<Vec<_>>()).collect::<Vec<_>>()})
            }
            Err(Error::Sql(why)) => json!({"error":why}),
            Err(Error::Unavailable | Error::Uncertain) => json!({"error":"replica unavailable"}),
            Err(Error::Conflict) => json!({"error":"serialization failure"}),
            Err(Error::Aborted) => json!({"error":"transaction aborted"}),
            Err(Error::Storage(msg)) => json!({"error":msg}),
            Err(Error::Unsupported(why)) => json!({"unsupported":why}),
        };
        println!("{value}");
    }
    Ok(())
}
