use crate::parser::{Expr, Statement, parse, unsupported};
use crate::{Error, QueryResult, Rows, Value};
use std::collections::BTreeMap;

fn sql(message: &str) -> Error {
    Error::Sql(message.into())
}

#[derive(Default)]
struct Table {
    columns: Vec<(String, String)>,
    rows: Rows,
}

impl Table {
    fn slot(&self, name: &str) -> Result<usize, Error> {
        self.columns
            .iter()
            .position(|(n, _)| n == name)
            .ok_or_else(|| sql("unknown column"))
    }
}

// Binding resolves column names even when a scan will return no rows.
enum Bound {
    Value(Value),
    Slot(usize),
    In(Box<Bound>, Vec<Bound>),
    Unary(String, Box<Bound>),
    Binary(String, Box<Bound>, Box<Bound>),
    Between(Box<Bound>, Box<Bound>, Box<Bound>),
    IsNull(Box<Bound>, bool),
}

impl Expr {
    fn bind(self, t: &Table, qualifier: Option<&str>) -> Result<Bound, Error> {
        Ok(match self {
            Expr::Literal(v) => Bound::Value(v),
            Expr::Qualified(name, col) => {
                if Some(name.as_str()) != qualifier {
                    return Err(sql("unknown table qualifier"));
                }
                Bound::Slot(t.slot(&col)?)
            }
            Expr::In(v, list) => Bound::In(
                Box::new(v.bind(t, qualifier)?),
                list.into_iter()
                    .map(|e| e.bind(t, qualifier))
                    .collect::<Result<_, _>>()?,
            ),
            Expr::Column(c) => Bound::Slot(t.slot(&c)?),
            Expr::Unary(op, v) => Bound::Unary(op, Box::new(v.bind(t, qualifier)?)),
            Expr::Binary(op, l, r) => Bound::Binary(
                op,
                Box::new(l.bind(t, qualifier)?),
                Box::new(r.bind(t, qualifier)?),
            ),
            Expr::Between(v, l, r) => Bound::Between(
                Box::new(v.bind(t, qualifier)?),
                Box::new(l.bind(t, qualifier)?),
                Box::new(r.bind(t, qualifier)?),
            ),
            Expr::IsNull(v, neg) => Bound::IsNull(Box::new(v.bind(t, qualifier)?), neg),
        })
    }
}

fn truth(v: &Value) -> Result<Option<bool>, Error> {
    match v {
        Value::Null => Ok(None),
        Value::Integer(i) => Ok(Some(*i != 0)),
        _ => Err(unsupported("text used as a boolean")),
    }
}

fn logic(op: &str, l: &Value, r: &Value) -> Result<Value, Error> {
    let l = truth(l)?;
    let r = truth(r)?;
    let decisive = op == "or";
    let v = if l == Some(decisive) || r == Some(decisive) {
        Some(decisive)
    } else if l.is_none() || r.is_none() {
        None
    } else {
        Some(!decisive)
    };
    Ok(v.map_or(Value::Null, |b| Value::Integer(b as i64)))
}

fn binary(op: &str, l: Value, r: Value) -> Result<Value, Error> {
    if matches!(op, "and" | "or") {
        return logic(op, &l, &r);
    }
    if l == Value::Null || r == Value::Null {
        return Ok(Value::Null);
    }
    let cmp = match op {
        "=" | "==" => Some(l == r),
        "!=" | "<>" => Some(l != r),
        ">" => Some(l > r),
        "<" => Some(l < r),
        ">=" => Some(l >= r),
        "<=" => Some(l <= r),
        _ => None,
    };
    if let Some(b) = cmp {
        if std::mem::discriminant(&l) != std::mem::discriminant(&r) {
            return Err(unsupported("mixed-type comparison affinity"));
        }
        return Ok(Value::Integer(b as i64));
    }
    let (Value::Integer(a), Value::Integer(b)) = (l, r) else {
        return Err(unsupported("text arithmetic"));
    };
    let result = match op {
        "+" => a.checked_add(b),
        "-" => a.checked_sub(b),
        "*" => a.checked_mul(b),
        "/" | "%" if b == 0 => return Ok(Value::Null),
        "/" => a.checked_div(b),
        "%" => Some(a.wrapping_rem(b)),
        _ => unreachable!(),
    };
    result
        .map(Value::Integer)
        .ok_or_else(|| unsupported("real-valued overflow result"))
}

impl Bound {
    fn eval(&self, row: &[Value]) -> Result<Value, Error> {
        match self {
            Self::Value(v) => Ok(v.clone()),
            Self::In(v, list) => {
                let needle = v.eval(row)?;
                let mut result = Value::Integer(0);
                for item in list {
                    match binary("=", needle.clone(), item.eval(row)?)? {
                        Value::Integer(1) => return Ok(Value::Integer(1)),
                        Value::Null => result = Value::Null,
                        _ => {}
                    }
                }
                Ok(result)
            }
            Self::Slot(i) => Ok(row[*i].clone()),
            Self::Binary(op, l, r) => binary(op, l.eval(row)?, r.eval(row)?),
            Self::Unary(op, v) => {
                let v = v.eval(row)?;
                match op.as_str() {
                    "not" => Ok(truth(&v)?.map_or(Value::Null, |b| Value::Integer((!b) as i64))),
                    "-" => binary("-", Value::Integer(0), v),
                    "+" => Ok(v),
                    _ => unreachable!(),
                }
            }
            Self::IsNull(v, neg) => {
                Ok(Value::Integer(((v.eval(row)? == Value::Null) ^ neg) as i64))
            }
            Self::Between(v, l, r) => {
                let v = v.eval(row)?;
                binary(
                    "and",
                    binary(">=", v.clone(), l.eval(row)?)?,
                    binary("<=", v, r.eval(row)?)?,
                )
            }
        }
    }
}

fn store(ty: &str, v: Value) -> Result<Value, Error> {
    match (ty, v) {
        ("text" | "varchar", Value::Integer(i)) => Ok(Value::Text(i.to_string())),
        ("int" | "integer" | "numeric", Value::Text(s)) => {
            if let Ok(i) = s.trim().parse::<i64>() {
                Ok(Value::Integer(i))
            } else if s.trim().parse::<f64>().is_ok() {
                Err(unsupported("real-valued numeric affinity"))
            } else {
                Ok(Value::Text(s))
            }
        }
        ("real", Value::Integer(_) | Value::Text(_)) => Err(unsupported("real column affinity")),
        (_, v) => Ok(v),
    }
}

#[derive(Default)]
pub struct Database {
    tables: BTreeMap<String, Table>,
}

impl Database {
    pub fn execute(&mut self, query: &str) -> Result<Option<QueryResult>, Error> {
        let constant = Table::default();
        match parse(query)? {
            Statement::Create(name, columns) => {
                if self.tables.contains_key(&name) {
                    return Err(sql("table already exists"));
                }
                for (i, (name, _)) in columns.iter().enumerate() {
                    if columns[..i].iter().any(|(prev, _)| prev == name) {
                        return Err(sql("duplicate column"));
                    }
                }
                self.tables.insert(
                    name,
                    Table {
                        columns,
                        rows: vec![],
                    },
                );
            }
            Statement::Drop(name) => {
                self.tables
                    .remove(&name)
                    .ok_or_else(|| sql("unknown table"))?;
            }
            Statement::Insert(name, columns, exprs) => {
                let t = self
                    .tables
                    .get_mut(&name)
                    .ok_or_else(|| sql("unknown table"))?;
                let slots = match columns {
                    Some(cols) => cols
                        .iter()
                        .map(|c| t.slot(c))
                        .collect::<Result<Vec<_>, _>>()?,
                    None => (0..t.columns.len()).collect(),
                };
                if slots
                    .iter()
                    .enumerate()
                    .any(|(i, s)| slots[..i].contains(s))
                {
                    return Err(unsupported("repeated insert column"));
                }
                let mut rows = Vec::with_capacity(exprs.len());
                for values in exprs {
                    if values.len() != slots.len() {
                        return Err(sql("wrong number of values"));
                    }
                    let mut row = vec![Value::Null; t.columns.len()];
                    for (expr, slot) in values.into_iter().zip(&slots) {
                        row[*slot] =
                            store(&t.columns[*slot].1, expr.bind(&constant, None)?.eval(&[])?)?;
                    }
                    rows.push(row);
                }
                t.rows.extend(rows);
            }
            Statement::Select {
                distinct,
                columns,
                table,
                filter,
                order,
            } => {
                let qualifier = table
                    .as_ref()
                    .map(|(name, alias)| alias.as_ref().unwrap_or(name).as_str());
                let t = match &table {
                    Some((name, _)) => self.tables.get(name).ok_or_else(|| sql("unknown table"))?,
                    None => &constant,
                };
                let aliases: Vec<_> = columns
                    .iter()
                    .flatten()
                    .map(|(_, alias)| alias.clone())
                    .collect();
                let projection = match columns {
                    Some(exprs) => exprs
                        .into_iter()
                        .map(|(e, _)| e.bind(t, qualifier))
                        .collect::<Result<Vec<_>, _>>()?,
                    None if table.is_some() => (0..t.columns.len()).map(Bound::Slot).collect(),
                    None => return Err(sql("star requires a table")),
                };
                let filter = filter.map(|e| e.bind(t, qualifier)).transpose()?;
                let mut keys = vec![];
                for (expr, desc) in order {
                    let key = match expr {
                        Expr::Literal(Value::Integer(n))
                            if n > 0 && n as usize <= projection.len() =>
                        {
                            Ok(n as usize - 1)
                        }
                        Expr::Literal(Value::Integer(_)) => {
                            return Err(sql("order position out of range"));
                        }
                        Expr::Column(ref name)
                            if aliases.iter().any(|a| a.as_ref() == Some(name)) =>
                        {
                            Ok(aliases
                                .iter()
                                .position(|a| a.as_ref() == Some(name))
                                .unwrap())
                        }
                        expr => Err(expr.bind(t, qualifier)?),
                    };
                    keys.push((key, desc));
                }
                let one = [vec![]];
                let input = if table.is_some() {
                    t.rows.as_slice()
                } else {
                    &one
                };
                let mut result = vec![];
                let mut seen = std::collections::BTreeSet::new();
                for row in input {
                    if let Some(pred) = &filter {
                        if truth(&pred.eval(row)?)? != Some(true) {
                            continue;
                        }
                    }
                    let values = projection
                        .iter()
                        .map(|e| e.eval(row))
                        .collect::<Result<Vec<_>, _>>()?;
                    if distinct && !seen.insert(values.clone()) {
                        continue;
                    }
                    let sort_keys = keys
                        .iter()
                        .map(|(key, _)| match key {
                            Ok(i) => Ok(values[*i].clone()),
                            Err(expr) => expr.eval(row),
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    result.push((sort_keys, values));
                }
                if !keys.is_empty() {
                    result.sort_by(|(a, _), (b, _)| {
                        a.iter()
                            .zip(b)
                            .zip(&keys)
                            .map(|((a, b), (_, desc))| if *desc { b.cmp(a) } else { a.cmp(b) })
                            .find(|c| !c.is_eq())
                            .unwrap_or(std::cmp::Ordering::Equal)
                    });
                }
                return Ok(Some(QueryResult {
                    columns: projection.len(),
                    rows: result.into_iter().map(|(_, r)| r).collect(),
                }));
            }
        }
        Ok(None)
    }
}
