use crate::index::Index;
use crate::parser::{AggregateFn, Column, Expr, InsertSource, Statement, parse, unsupported};
use crate::{Error, QueryResult, Rows, Value};
use std::collections::{BTreeMap, BTreeSet};

fn sql(message: &str) -> Error {
    Error::Sql(message.into())
}

#[derive(Default)]
struct Table {
    columns: Vec<Column>,
    keys: BTreeSet<i64>,
    indexes: BTreeMap<String, Index>,
    rows: Rows,
}

impl Table {
    fn lookup(&self, filter: &Bound) -> Option<&[usize]> {
        let Bound::Binary(op, left, right) = filter else {
            return None;
        };
        if !matches!(op.as_str(), "=" | "==") {
            return None;
        }
        let (slot, value) = match (&**left, &**right) {
            (Bound::Slot(i), Bound::Value(v)) | (Bound::Value(v), Bound::Slot(i)) => (*i, v),
            _ => return None,
        };
        let ty = self.columns[slot].ty.as_str();
        let comparable = match value {
            Value::Integer(_) | Value::Real(_) => {
                matches!(ty, "integer" | "int" | "real" | "float" | "numeric")
            }
            Value::Text(_) => matches!(ty, "text" | "varchar"),
            Value::Null => false,
        };
        if !comparable {
            return None;
        }
        self.indexes
            .values()
            .find_map(|index| index.lookup(slot, value))
    }

    fn slot(&self, name: &str) -> Result<usize, Error> {
        self.columns
            .iter()
            .position(|col| col.name == name)
            .ok_or_else(|| sql("unknown column"))
    }
}

// Binding resolves column names even when a scan will return no rows.
enum Bound {
    Value(Value),
    Coalesce(Vec<Bound>),
    NullIf(Box<Bound>, Box<Bound>),
    Cast(Box<Bound>, String),
    Case(Option<Box<Bound>>, Vec<(Bound, Bound)>, Box<Bound>),
    Slot(usize),
    In(Box<Bound>, Vec<Bound>),
    Unary(String, Box<Bound>),
    Binary(String, Box<Bound>, Box<Bound>),
    Between(Box<Bound>, Box<Bound>, Box<Bound>),
    IsNull(Box<Bound>, bool),
}

enum OrderKey {
    Output(usize),
    Expression(Bound),
}

#[derive(Default)]
struct Binding {
    aggregates: Vec<Aggregate>,
    bare_column: bool,
}

struct Aggregate {
    function: AggregateFn,
    input: Bound,
    seen: Option<BTreeSet<Value>>,
    value: Value,
}

impl Aggregate {
    fn step(&mut self, row: &[Value]) -> Result<(), Error> {
        let next = self.input.eval(row)?;
        if next == Value::Null
            || self
                .seen
                .as_mut()
                .is_some_and(|seen| !seen.insert(next.clone()))
        {
            return Ok(());
        }
        self.value = match (&self.function, &self.value) {
            (AggregateFn::Count, Value::Integer(n)) => Value::Integer(n + 1),
            (AggregateFn::Sum, previous) => {
                let Value::Integer(n) = next else {
                    return Err(unsupported("SUM of non-integer input"));
                };
                let base = match previous {
                    Value::Integer(v) => *v,
                    _ => 0,
                };
                Value::Integer(
                    base.checked_add(n)
                        .ok_or_else(|| sql("integer overflow in SUM"))?,
                )
            }
            (AggregateFn::Min, v) if *v != Value::Null && v < &next => v.clone(),
            (AggregateFn::Max, v) if v > &next => v.clone(),
            _ => next,
        };
        Ok(())
    }
}

impl Expr {
    fn bind_scalar(self, t: &Table, qualifier: Option<&str>) -> Result<Bound, Error> {
        let mut binding = Binding::default();
        let bound = self.bind(t, qualifier, &mut binding)?;
        if !binding.aggregates.is_empty() {
            return Err(sql("aggregate in scalar expression"));
        }
        Ok(bound)
    }
    fn bind(
        self,
        t: &Table,
        qualifier: Option<&str>,
        binding: &mut Binding,
    ) -> Result<Bound, Error> {
        Ok(match self {
            Expr::Aggregate(function, distinct, arg) => {
                let input = arg.bind_scalar(t, qualifier)?;
                let slot = t.columns.len() + binding.aggregates.len();
                binding.aggregates.push(Aggregate {
                    function,
                    input,
                    seen: distinct.then(BTreeSet::new),
                    value: if matches!(function, AggregateFn::Count) {
                        Value::Integer(0)
                    } else {
                        Value::Null
                    },
                });
                Bound::Slot(slot)
            }
            Expr::Case(base, branches, fallback) => {
                let base = base
                    .map(|e| e.bind(t, qualifier, binding).map(Box::new))
                    .transpose()?;
                let branches = branches
                    .into_iter()
                    .map(|(test, value)| {
                        Ok((
                            test.bind(t, qualifier, binding)?,
                            value.bind(t, qualifier, binding)?,
                        ))
                    })
                    .collect::<Result<_, Error>>()?;
                Bound::Case(
                    base,
                    branches,
                    Box::new(fallback.bind(t, qualifier, binding)?),
                )
            }
            Expr::Coalesce(args) => Bound::Coalesce(
                args.into_iter()
                    .map(|e| e.bind(t, qualifier, binding))
                    .collect::<Result<_, _>>()?,
            ),
            Expr::Cast(v, ty) => Bound::Cast(Box::new(v.bind(t, qualifier, binding)?), ty),
            Expr::NullIf(a, b) => Bound::NullIf(
                Box::new(a.bind(t, qualifier, binding)?),
                Box::new(b.bind(t, qualifier, binding)?),
            ),
            Expr::Literal(v) => Bound::Value(v),
            Expr::Qualified(name, col) => {
                if Some(name.as_str()) != qualifier {
                    return Err(sql("unknown table qualifier"));
                }
                binding.bare_column = true;
                Bound::Slot(t.slot(&col)?)
            }
            Expr::In(v, list) => Bound::In(
                Box::new(v.bind(t, qualifier, binding)?),
                list.into_iter()
                    .map(|e| e.bind(t, qualifier, binding))
                    .collect::<Result<_, _>>()?,
            ),
            Expr::Column(c) => {
                binding.bare_column = true;
                Bound::Slot(t.slot(&c)?)
            }
            Expr::Unary(op, v) => Bound::Unary(op, Box::new(v.bind(t, qualifier, binding)?)),
            Expr::Binary(op, l, r) => Bound::Binary(
                op,
                Box::new(l.bind(t, qualifier, binding)?),
                Box::new(r.bind(t, qualifier, binding)?),
            ),
            Expr::Between(v, l, r) => Bound::Between(
                Box::new(v.bind(t, qualifier, binding)?),
                Box::new(l.bind(t, qualifier, binding)?),
                Box::new(r.bind(t, qualifier, binding)?),
            ),
            Expr::IsNull(v, neg) => Bound::IsNull(Box::new(v.bind(t, qualifier, binding)?), neg),
        })
    }
}

fn truth(v: &Value) -> Result<Option<bool>, Error> {
    match v {
        Value::Null => Ok(None),
        Value::Integer(i) => Ok(Some(*i != 0)),
        Value::Real(r) => Ok(Some(r.get() != 0.0)),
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
        if matches!(l, Value::Text(_)) != matches!(r, Value::Text(_)) {
            return Err(unsupported("mixed-type comparison affinity"));
        }
        return Ok(Value::Integer(b as i64));
    }
    if let (Value::Integer(a), Value::Integer(b)) = (&l, &r) {
        let result = match op {
            "+" => a.checked_add(*b),
            "-" => a.checked_sub(*b),
            "*" => a.checked_mul(*b),
            "/" | "%" if *b == 0 => return Ok(Value::Null),
            "/" => a.checked_div(*b),
            "%" => Some(a.wrapping_rem(*b)),
            _ => unreachable!(),
        };
        if let Some(i) = result {
            return Ok(Value::Integer(i));
        }
    }
    let (Some(a), Some(b)) = (l.number(), r.number()) else {
        return Err(unsupported("text arithmetic"));
    };
    Value::real(match op {
        "+" => a + b,
        "-" => a - b,
        "*" => a * b,
        "/" if b != 0.0 => a / b,
        "%" => {
            let as_int = |v: Value| match v {
                Value::Integer(i) => i,
                Value::Real(r) => r.get() as i64,
                _ => unreachable!(),
            };
            let divisor = as_int(r);
            if divisor == 0 {
                return Ok(Value::Null);
            }
            as_int(l).wrapping_rem(divisor) as f64
        }
        "/" => return Ok(Value::Null),
        _ => unreachable!(),
    })
}

impl Bound {
    fn eval(&self, row: &[Value]) -> Result<Value, Error> {
        match self {
            Self::Coalesce(args) => {
                for expr in args {
                    let v = expr.eval(row)?;
                    if v != Value::Null {
                        return Ok(v);
                    }
                }
                Ok(Value::Null)
            }
            Self::Case(base, branches, fallback) => {
                let base = base.as_ref().map(|e| e.eval(row)).transpose()?;
                for (test, v) in branches {
                    let t = test.eval(row)?;
                    let condition = match &base {
                        Some(b) => binary("=", b.clone(), t)?,
                        None => t,
                    };
                    if truth(&condition)? == Some(true) {
                        return v.eval(row);
                    }
                }
                fallback.eval(row)
            }
            Self::NullIf(a, b) => {
                let value = a.eval(row)?;
                if value == b.eval(row)? {
                    Ok(Value::Null)
                } else {
                    Ok(value)
                }
            }
            Self::Cast(v, ty) => {
                let value = v.eval(row)?;
                match (ty.as_str(), value) {
                    (_, Value::Null) => Ok(Value::Null),
                    ("int" | "integer", v) => Ok(Value::Integer(v.as_sql_integer().unwrap())),
                    ("real" | "float", v) => Value::real(v.as_sql_real().unwrap()),
                    ("text", Value::Integer(i)) => Ok(Value::Text(i.to_string())),
                    ("text", Value::Real(r)) => Ok(Value::Text(r.sql_text())),
                    ("text", v) => Ok(v),
                    _ => unreachable!(),
                }
            }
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
        ("text" | "varchar", Value::Real(r)) => Ok(Value::Text(r.sql_text())),
        ("int" | "integer" | "numeric", Value::Real(r)) => {
            let n = r.get();
            if n.fract() == 0.0 && (i64::MIN as f64..-(i64::MIN as f64)).contains(&n) {
                Ok(Value::Integer(n as i64))
            } else {
                Ok(Value::Real(r))
            }
        }
        ("int" | "integer" | "numeric", Value::Text(s)) => {
            if let Ok(i) = s.trim().parse::<i64>() {
                Ok(Value::Integer(i))
            } else if s.trim().parse::<f64>().is_ok() {
                Err(unsupported("real-valued numeric affinity"))
            } else {
                Ok(Value::Text(s))
            }
        }
        ("real" | "float", Value::Integer(i)) => Value::real(i as f64),
        ("real" | "float", Value::Text(_)) => Err(unsupported("real column affinity")),
        (_, v) => Ok(v),
    }
}

#[derive(Default)]
pub struct Database {
    tables: BTreeMap<String, Table>,
}

impl Database {
    fn name_taken(&self, name: &str) -> bool {
        self.tables.contains_key(name) || self.tables.values().any(|t| t.indexes.contains_key(name))
    }

    pub fn execute(&mut self, query: &str) -> Result<Option<QueryResult>, Error> {
        self.execute_statement(parse(query)?)
    }

    fn execute_statement(&mut self, stmt: Statement) -> Result<Option<QueryResult>, Error> {
        let constant = Table::default();
        match stmt {
            Statement::Create(name, columns) => {
                if self.name_taken(&name) {
                    return Err(sql("table already exists"));
                }
                if columns.iter().filter(|c| c.primary_key).count() > 1 {
                    return Err(sql("multiple primary keys"));
                }
                for (i, col) in columns.iter().enumerate() {
                    if columns[..i].iter().any(|prev| prev.name == col.name) {
                        return Err(sql("duplicate column"));
                    }
                }
                self.tables.insert(
                    name,
                    Table {
                        columns,
                        ..Table::default()
                    },
                );
            }
            Statement::Delete(name, filter) => {
                let table = self
                    .tables
                    .get_mut(&name)
                    .ok_or_else(|| sql("unknown table"))?;
                let predicate = filter
                    .map(|e| e.bind_scalar(table, Some(&name)))
                    .transpose()?;
                let mut positions = Vec::with_capacity(table.rows.len());
                let mut next = 0;
                for row in &table.rows {
                    let remove = match &predicate {
                        Some(p) => truth(&p.eval(row)?)? == Some(true),
                        None => true,
                    };
                    if remove {
                        positions.push(None);
                    } else {
                        positions.push(Some(next));
                        next += 1;
                    }
                }
                if next < table.rows.len() {
                    let pk = table.columns.iter().position(|c| c.primary_key);
                    let mut keep = positions.iter();
                    table.rows.retain(|row| {
                        if keep.next().unwrap().is_some() {
                            return true;
                        }
                        if let Some(slot) = pk
                            && let Value::Integer(id) = row[slot]
                        {
                            table.keys.remove(&id);
                        }
                        false
                    });
                    for index in table.indexes.values_mut() {
                        index.remap(&positions);
                    }
                }
            }
            Statement::Drop(name, if_exists) => {
                if self.tables.remove(&name).is_none() && !if_exists {
                    return Err(sql("unknown table"));
                }
            }
            Statement::CreateIndex {
                name,
                table,
                unique,
                columns,
            } => {
                if self.name_taken(&name) {
                    return Err(sql("schema name already exists"));
                }
                let t = self
                    .tables
                    .get_mut(&table)
                    .ok_or_else(|| sql("unknown table"))?;
                let specs = columns
                    .into_iter()
                    .map(|(name, desc)| Ok((t.slot(&name)?, desc)))
                    .collect::<Result<_, Error>>()?;
                let mut index = Index {
                    columns: specs,
                    unique,
                    entries: BTreeMap::new(),
                };
                index.entries = index.stage(&t.rows, 0)?;
                t.indexes.insert(name, index);
            }
            Statement::DropIndex(name, if_exists) => {
                if !self
                    .tables
                    .values_mut()
                    .any(|t| t.indexes.remove(&name).is_some())
                    && !if_exists
                {
                    return Err(sql("unknown index"));
                }
            }
            Statement::Insert(name, columns, source) => {
                let values = match source {
                    InsertSource::Select(stmt) => {
                        self.execute_statement(*stmt)?.expect("SELECT returns rows")
                    }
                    InsertSource::Values(exprs) => {
                        let rows = exprs
                            .into_iter()
                            .map(|row| {
                                row.into_iter()
                                    .map(|e| e.bind_scalar(&constant, None)?.eval(&[]))
                                    .collect::<Result<_, _>>()
                            })
                            .collect::<Result<Rows, _>>()?;
                        QueryResult {
                            columns: rows[0].len(),
                            rows,
                        }
                    }
                };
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
                if values.columns != slots.len() {
                    return Err(sql("wrong number of values"));
                }
                let mut rows = Vec::with_capacity(values.rows.len());
                let key_column = t.columns.iter().position(|c| c.primary_key);
                let mut new_keys = BTreeSet::new();
                for values in values.rows {
                    if values.len() != slots.len() {
                        return Err(sql("wrong number of values"));
                    }
                    let mut row = vec![Value::Null; t.columns.len()];
                    for (value, slot) in values.into_iter().zip(&slots) {
                        row[*slot] = store(&t.columns[*slot].ty, value)?;
                    }
                    if let Some(slot) = key_column {
                        let id = match row[slot] {
                            Value::Integer(i) => i,
                            Value::Null => {
                                let max = t.keys.last().max(new_keys.last()).copied().unwrap_or(0);
                                max.checked_add(1).ok_or_else(|| {
                                    unsupported("rowid allocation at maximum integer")
                                })?
                            }
                            _ => return Err(sql("integer primary key requires an integer")),
                        };
                        if t.keys.contains(&id) || !new_keys.insert(id) {
                            return Err(sql("duplicate primary key"));
                        }
                        row[slot] = Value::Integer(id);
                    }
                    rows.push(row);
                }
                let mut staged = Vec::new();
                for index in t.indexes.values_mut() {
                    let entries = index.stage(&rows, t.rows.len())?;
                    staged.push((index, entries));
                }
                for (index, entries) in staged {
                    for (key, mut ids) in entries {
                        index.entries.entry(key).or_default().append(&mut ids);
                    }
                }
                t.keys.append(&mut new_keys);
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
                let mut binding = Binding::default();
                let projection = match columns {
                    Some(exprs) => exprs
                        .into_iter()
                        .map(|(e, _)| e.bind(t, qualifier, &mut binding))
                        .collect::<Result<Vec<_>, _>>()?,
                    None if table.is_some() => (0..t.columns.len()).map(Bound::Slot).collect(),
                    None => return Err(sql("star requires a table")),
                };
                let filter = filter.map(|e| e.bind_scalar(t, qualifier)).transpose()?;
                let mut keys = vec![];
                let aggregate_query = !binding.aggregates.is_empty();
                for (expr, desc) in order {
                    let key = match expr {
                        Expr::Literal(Value::Integer(n))
                            if n > 0 && n as usize <= projection.len() =>
                        {
                            OrderKey::Output(n as usize - 1)
                        }
                        Expr::Literal(Value::Integer(_)) => {
                            return Err(sql("order position out of range"));
                        }
                        Expr::Column(name) => {
                            match aliases.iter().position(|a| a.as_ref() == Some(&name)) {
                                Some(i) => OrderKey::Output(i),
                                None => OrderKey::Expression(Expr::Column(name).bind(
                                    t,
                                    qualifier,
                                    &mut binding,
                                )?),
                            }
                        }
                        expr => OrderKey::Expression(expr.bind(t, qualifier, &mut binding)?),
                    };
                    keys.push((key, desc));
                }
                if !aggregate_query && !binding.aggregates.is_empty() {
                    return Err(unsupported("aggregate in ORDER BY only"));
                }
                if aggregate_query && binding.bare_column {
                    return Err(unsupported("bare column in aggregate query"));
                }
                let one = [vec![]];
                let input = if table.is_some() {
                    t.rows.as_slice()
                } else {
                    &one
                };
                let mut matches = Vec::new();
                let candidates = filter.as_ref().and_then(|p| t.lookup(p));
                let scan: Box<dyn Iterator<Item = &Vec<Value>>> = match candidates {
                    Some(ids) => Box::new(ids.iter().map(|id| &t.rows[*id])),
                    None => Box::new(input.iter()),
                };
                for row in scan {
                    if let Some(pred) = &filter
                        && truth(&pred.eval(row)?)? != Some(true)
                    {
                        continue;
                    }
                    if aggregate_query {
                        for agg in &mut binding.aggregates {
                            agg.step(row)?;
                        }
                    } else {
                        matches.push(row);
                    }
                }
                let aggregate_row;
                if aggregate_query {
                    let mut values = vec![Value::Null; t.columns.len()];
                    values.extend(binding.aggregates.into_iter().map(|agg| agg.value));
                    aggregate_row = values;
                    matches.push(&aggregate_row);
                }
                let mut result = vec![];
                let mut seen = BTreeSet::new();
                for row in matches {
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
                            OrderKey::Output(i) => Ok(values[*i].clone()),
                            OrderKey::Expression(expr) => expr.eval(row),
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
