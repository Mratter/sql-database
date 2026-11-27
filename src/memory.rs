use crate::index::Index;
use crate::parser::{AggregateFn, Column, Expr, InsertSource, Join, Statement, parse, unsupported};
use crate::row_store::{Pager, RowStore};
use crate::{Error, QueryResult, Rows, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

fn sql(message: &str) -> Error {
    Error::Sql(message.into())
}

#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct Table {
    #[serde(default)]
    view: Option<Box<Statement>>,
    columns: Vec<Column>,
    #[serde(skip)]
    qualifiers: Vec<String>,
    #[serde(skip)]
    keys: BTreeSet<i64>,
    indexes: BTreeMap<String, Index>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    triggers: BTreeMap<String, crate::parser::Trigger>,
    pub(crate) rows: RowStore,
    #[serde(default)]
    row_ids: Vec<u64>,
    #[serde(default)]
    versions: Vec<u64>,
    #[serde(default)]
    next_id: u64,
}

#[derive(Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct RowDelta {
    // Stable identity, version observed at BEGIN, replacement version and values.
    edits: Vec<(u64, u64, Option<(u64, Vec<Value>)>)>,
    inserts: Vec<(u64, u64, Vec<Value>)>,
    allocated: u64,
}

impl RowDelta {
    pub(crate) fn between(base: &Table, working: &Table) -> Result<Self, Error> {
        let mut delta = Self {
            allocated: working.next_id - base.next_id,
            ..Default::default()
        };
        let mut after = 0;
        for (before, &id) in base.row_ids.iter().enumerate() {
            if working.row_ids.get(after) == Some(&id) {
                if working.versions[after] != base.versions[before] {
                    delta.edits.push((
                        id,
                        base.versions[before],
                        Some((working.versions[after], working.rows.row(after)?.clone())),
                    ));
                }
                after += 1;
            } else {
                delta.edits.push((id, base.versions[before], None));
            }
        }
        for i in after..working.rows.len() {
            delta.inserts.push((
                working.row_ids[i] - base.next_id,
                working.versions[i],
                working.rows.row(i)?.clone(),
            ));
        }
        Ok(delta)
    }

    pub(crate) fn apply(&self, table: &mut Table) -> Result<(), Error> {
        let mut deleted = BTreeSet::new();
        for (id, expected, edit) in &self.edits {
            let i = table
                .row_ids
                .binary_search(id)
                .map_err(|_| Error::Conflict)?;
            if table.versions[i] != *expected {
                return Err(Error::Conflict);
            }
            if let Some((version, row)) = edit {
                table.versions[i] = *version;
                table.rows.replace(i, row.clone())?;
            } else {
                deleted.insert(i);
            }
        }
        if !deleted.is_empty() {
            table.rows.retain(|i, _| !deleted.contains(&i))?;
            let mut i = 0;
            table.row_ids.retain(|_| {
                i += 1;
                !deleted.contains(&(i - 1))
            });
            let mut i = 0;
            table.versions.retain(|_| {
                i += 1;
                !deleted.contains(&(i - 1))
            });
        }
        let first = table.next_id;
        table.next_id = first
            .checked_add(self.allocated)
            .ok_or_else(|| sql("row id exhausted"))?;
        for (offset, version, _) in &self.inserts {
            if *offset >= self.allocated {
                return Err(sql("invalid row allocation"));
            }
            table.row_ids.push(first + offset);
            table.versions.push(*version);
        }
        let added: Rows = self.inserts.iter().map(|(_, _, row)| row.clone()).collect();
        if self.edits.is_empty() {
            if added.iter().any(|row| row.len() != table.columns.len()) {
                return Err(sql("invalid row width"));
            }
            if let Some(k) = table.columns.iter().position(|c| c.primary_key) {
                for row in &added {
                    let Value::Integer(id) = row[k] else {
                        return Err(sql("invalid primary key"));
                    };
                    if !table.keys.insert(id) {
                        return Err(sql("duplicate primary key"));
                    }
                }
            }
            for index in table.indexes.values_mut() {
                let pager = table.rows.pager();
                index.extend(
                    index.stage(&added, table.rows.len(), pager.as_ref())?,
                    pager.as_ref(),
                )?;
            }
            return table.rows.extend(added);
        }
        table.rows.extend(added)?;
        table.rebuild()
    }
}

impl Table {
    pub(crate) fn checkpoint(
        &self,
        name: &str,
        mut emit: impl FnMut(Vec<u8>) -> std::io::Result<()>,
    ) -> std::io::Result<()> {
        let schema = Self {
            columns: self.columns.clone(),
            view: self.view.clone(),
            triggers: self.triggers.clone(),
            indexes: self
                .indexes
                .iter()
                .map(|(name, index)| {
                    (
                        name.clone(),
                        Index {
                            columns: index.columns.clone(),
                            unique: index.unique,
                            entries: Default::default(),
                        },
                    )
                })
                .collect(),
            ..Default::default()
        };
        emit(serde_json::to_vec(&BTreeMap::from([(name, Some(schema))]))?)?;
        let mut first = 0;
        for start in (0..self.rows.len()).step_by(64) {
            let end = (start + 64).min(self.rows.len());
            let next = self.row_ids.get(end).copied().unwrap_or(self.next_id);
            let mut delta = RowDelta {
                allocated: next - first,
                ..Default::default()
            };
            for i in start..end {
                let row = self
                    .rows
                    .row(i)
                    .map_err(|e| std::io::Error::other(format!("{e:?}")))?;
                delta
                    .inserts
                    .push((self.row_ids[i] - first, self.versions[i], row.clone()));
            }
            emit(serde_json::to_vec(&(
                "rows-v1",
                BTreeMap::from([(name, delta)]),
            ))?)?;
            first = next;
        }
        if self.rows.is_empty() && self.next_id > 0 {
            let delta = RowDelta {
                allocated: self.next_id,
                ..Default::default()
            };
            emit(serde_json::to_vec(&(
                "rows-v1",
                BTreeMap::from([(name, delta)]),
            ))?)?;
        }
        Ok(())
    }
    pub(crate) fn rebuild(&mut self) -> Result<(), Error> {
        if self
            .indexes
            .values()
            .any(|idx| idx.columns.iter().any(|(i, _)| *i >= self.columns.len()))
        {
            return Err(sql("invalid stored row or index width"));
        }
        if self.row_ids.is_empty() && !self.rows.is_empty() && self.next_id == 0 {
            self.allocate_ids(self.rows.len())?;
        }
        if self.rows.len() != self.row_ids.len()
            || self.rows.len() != self.versions.len()
            || self.row_ids.windows(2).any(|p| p[0] >= p[1])
            || self.row_ids.last().is_some_and(|id| *id >= self.next_id)
        {
            return Err(sql("invalid stored row identities"));
        }
        self.rows.visit(|_, row| {
            if row.len() == self.columns.len() {
                Ok(())
            } else {
                Err(sql("invalid stored row width"))
            }
        })?;
        self.keys.clear();
        if let Some(slot) = self.columns.iter().position(|c| c.primary_key) {
            self.rows.visit(|_, row| {
                let Some(Value::Integer(id)) = row.get(slot) else {
                    return Err(sql("invalid stored primary key"));
                };
                if !self.keys.insert(*id) {
                    return Err(sql("duplicate stored primary key"));
                }
                Ok(())
            })?;
        }
        for index in self.indexes.values_mut() {
            index.build(&self.rows)?;
        }
        Ok(())
    }

    fn allocate_ids(&mut self, n: usize) -> Result<(), Error> {
        let end = self
            .next_id
            .checked_add(n as u64)
            .ok_or_else(|| sql("row id exhausted"))?;
        self.row_ids.extend(self.next_id..end);
        self.versions.resize(self.row_ids.len(), 0);
        self.next_id = end;
        Ok(())
    }
    fn distinct_count(&self, column: usize) -> usize {
        self.indexes
            .values()
            .find_map(|index| {
                (index.columns.len() == 1 && index.columns[0].0 == column)
                    .then_some(index.distinct_count())
            })
            .unwrap_or(1)
            .max(1)
    }

    fn lookup(
        &self,
        filter: &Bound,
        start: usize,
    ) -> Result<Option<(&str, std::borrow::Cow<'_, [usize]>)>, Error> {
        let Bound::Binary(op, left, right) = filter else {
            return Ok(None);
        };
        if op == "and" {
            return Ok([self.lookup(left, start)?, self.lookup(right, start)?]
                .into_iter()
                .flatten()
                .min_by_key(|(_, ids)| ids.len()));
        }
        if !matches!(op.as_str(), "=" | "==") {
            return Ok(None);
        }
        let (slot, value) = match (&**left, &**right) {
            (Bound::Slot(i), Bound::Value(v)) | (Bound::Value(v), Bound::Slot(i)) => (*i, v),
            _ => return Ok(None),
        };
        let Some(slot) = slot.checked_sub(start) else {
            return Ok(None);
        };
        let Some(column) = self.columns.get(slot) else {
            return Ok(None);
        };
        let ty = column.ty.as_str();
        let comparable = match value {
            Value::Integer(_) | Value::Real(_) => {
                matches!(ty, "integer" | "int" | "real" | "float" | "numeric")
            }
            Value::Text(_) => matches!(ty, "text" | "varchar"),
            Value::Null | Value::Blob(_) => false,
        };
        if !comparable {
            return Ok(None);
        }
        self.indexes
            .iter()
            .find_map(|(name, index)| {
                index
                    .lookup(slot, value, self.rows.pager().as_ref())
                    .map(|ids| ids.map(|ids| (name.as_str(), ids)))
            })
            .transpose()
    }

    fn disjunct_candidates(&self, expr: &Bound, start: usize) -> Result<Option<Vec<usize>>, Error> {
        let Bound::Binary(op, a, b) = expr else {
            return Ok(None);
        };
        match op.as_str() {
            "and" => {
                if let Some(ids) = self.disjunct_candidates(a, start)? {
                    Ok(Some(ids))
                } else {
                    self.disjunct_candidates(b, start)
                }
            }
            "or" => {
                let Some(mut ids) = self.disjunct_candidates(a, start)? else {
                    return Ok(None);
                };
                let Some(other) = self.disjunct_candidates(b, start)? else {
                    return Ok(None);
                };
                ids.extend(other);
                ids.sort_unstable();
                ids.dedup();
                Ok(Some(ids))
            }
            _ => Ok(self.lookup(expr, start)?.map(|(_, ids)| ids.into_owned())),
        }
    }

    fn slot(&self, name: &str) -> Result<usize, Error> {
        self.resolve(None, name)
    }

    fn resolve(&self, source: Option<&str>, name: &str) -> Result<usize, Error> {
        let mut slots = self.columns.iter().enumerate().filter(|(i, c)| {
            c.name == name && source.is_none_or(|q| self.qualifiers.get(*i).is_some_and(|v| v == q))
        });
        let (slot, _) = slots.next().ok_or_else(|| sql("unknown column"))?;
        if slots.next().is_some() {
            return Err(sql("ambiguous column"));
        }
        Ok(slot)
    }
}

// Binding resolves column names even when a scan will return no rows.
#[derive(Clone)]
enum Bound {
    Correlated {
        db: Box<Database>,
        names: Vec<(String, String)>,
        query: Box<Statement>,
        kind: SubqueryKind,
    },
    Abs(Box<Bound>),
    Substr(Box<Bound>, Box<Bound>, Box<Bound>),
    Value(Value),
    Coalesce(Vec<Bound>),
    NullIf(Box<Bound>, Box<Bound>),
    Cast(Box<Bound>, String),
    Case(Option<Box<Bound>>, Vec<(Bound, Bound)>, Box<Bound>),
    Slot(usize),
    In(Box<Bound>, Vec<Bound>),
    InSet(Box<Bound>, Arc<BTreeSet<Value>>),
    Unary(String, Box<Bound>),
    Binary(String, Box<Bound>, Box<Bound>),
    Between(Box<Bound>, Box<Bound>, Box<Bound>),
    IsNull(Box<Bound>, bool),
}

#[derive(Clone)]
enum SubqueryKind {
    Scalar,
    Exists,
    In(Box<Bound>),
}

impl SubqueryKind {
    fn bind(&self, result: QueryResult) -> Result<Bound, Error> {
        if matches!(self, Self::Exists) {
            return Ok(Bound::Value(Value::Integer(
                (!result.rows.is_empty()) as i64,
            )));
        }
        if result.columns != 1 {
            return Err(sql("subquery needs one column"));
        }
        let mut values = result
            .rows
            .into_iter()
            .map(|mut row| Bound::Value(row.remove(0)));
        Ok(match self {
            Self::Scalar => values.next().unwrap_or(Bound::Value(Value::Null)),
            Self::In(v) => Bound::InSet(
                v.clone(),
                Arc::new(
                    values
                        .map(|v| match v {
                            Bound::Value(v) => v,
                            _ => unreachable!(),
                        })
                        .collect(),
                ),
            ),
            Self::Exists => unreachable!(),
        })
    }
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

#[derive(Clone)]
struct Aggregate {
    count: u64,
    function: AggregateFn,
    input: Bound,
    separator: Option<Bound>,
    seen: Option<BTreeSet<Value>>,
    value: Value,
}

impl Aggregate {
    fn finish(self) -> Result<Value, Error> {
        if matches!(self.function, AggregateFn::Avg) && self.count > 0 {
            return Value::real(self.value.number().unwrap() / self.count as f64);
        }
        Ok(self.value)
    }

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
        if matches!(self.function, AggregateFn::GroupConcat) {
            let text = |v: Value| match v {
                Value::Text(s) => s,
                Value::Integer(n) => n.to_string(),
                Value::Real(r) => r.sql_text(),
                Value::Blob(b) => String::from_utf8_lossy(&b).into_owned(),
                Value::Null => String::new(),
            };
            let next = text(next);
            if let Value::Text(acc) = &mut self.value {
                if let Some(sep) = &self.separator {
                    acc.push_str(&text(sep.eval(row)?));
                } else {
                    acc.push(',');
                }
                acc.push_str(&next);
            } else {
                self.value = Value::Text(next);
            }
            return Ok(());
        }
        let next = if matches!(self.function, AggregateFn::Sum) {
            match next {
                Value::Text(ref s) => match s.trim().parse::<i64>() {
                    Ok(n) => Value::Integer(n),
                    Err(_) => Value::real(next.as_sql_real().unwrap())?,
                },
                Value::Blob(_) => Value::real(next.as_sql_real().unwrap())?,
                other => other,
            }
        } else {
            next
        };
        self.value = match (&self.function, &self.value) {
            (AggregateFn::Avg | AggregateFn::Total, previous) => {
                self.count += 1;
                Value::real(previous.number().unwrap_or(0.0) + next.as_sql_real().unwrap())?
            }
            (AggregateFn::Sum, previous)
                if matches!(next, Value::Real(_)) || matches!(previous, Value::Real(_)) =>
            {
                Value::real(
                    previous.number().unwrap_or(0.0)
                        + next.number().ok_or_else(|| unsupported("SUM of text"))?,
                )?
            }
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
    fn bind_scalar(
        self,
        db: &Database,
        t: &Table,
        qualifier: Option<&str>,
    ) -> Result<Bound, Error> {
        let mut binding = Binding::default();
        let bound = self.bind(db, t, qualifier, &mut binding)?;
        if !binding.aggregates.is_empty() {
            return Err(sql("aggregate in scalar expression"));
        }
        Ok(bound)
    }
    fn bind(
        self,
        db: &Database,
        t: &Table,
        qualifier: Option<&str>,
        binding: &mut Binding,
    ) -> Result<Bound, Error> {
        Ok(match self {
            Expr::Substr(v, a, b) => Bound::Substr(
                Box::new(v.bind(db, t, qualifier, binding)?),
                Box::new(a.bind(db, t, qualifier, binding)?),
                Box::new(b.bind(db, t, qualifier, binding)?),
            ),
            Expr::Abs(v) => Bound::Abs(Box::new(v.bind(db, t, qualifier, binding)?)),
            Expr::Scalar(q) => db.bind_subquery(q, SubqueryKind::Scalar, t, qualifier)?,
            Expr::Exists(q) => db.bind_subquery(q, SubqueryKind::Exists, t, qualifier)?,
            Expr::InQuery(v, q) => {
                let needle = v.bind(db, t, qualifier, binding)?;
                db.bind_subquery(q, SubqueryKind::In(Box::new(needle)), t, qualifier)?
            }
            Expr::Concat(arg, separator) => {
                let sep = separator.bind_scalar(db, t, qualifier)?;
                let result = Expr::Aggregate(AggregateFn::GroupConcat, false, arg)
                    .bind(db, t, qualifier, binding)?;
                binding.aggregates.last_mut().unwrap().separator = Some(sep);
                result
            }
            Expr::Aggregate(function, distinct, arg) => {
                let input = arg.bind_scalar(db, t, qualifier)?;
                let slot = t.columns.len() + binding.aggregates.len();
                binding.aggregates.push(Aggregate {
                    count: 0,
                    function,
                    input,
                    separator: None,
                    seen: distinct.then(BTreeSet::new),
                    value: if matches!(function, AggregateFn::Count) {
                        Value::Integer(0)
                    } else if matches!(function, AggregateFn::Total) {
                        Value::real(0.0)?
                    } else {
                        Value::Null
                    },
                });
                Bound::Slot(slot)
            }
            Expr::Case(base, branches, fallback) => {
                let base = base
                    .map(|e| e.bind(db, t, qualifier, binding).map(Box::new))
                    .transpose()?;
                let branches = branches
                    .into_iter()
                    .map(|(test, value)| {
                        Ok((
                            test.bind(db, t, qualifier, binding)?,
                            value.bind(db, t, qualifier, binding)?,
                        ))
                    })
                    .collect::<Result<_, Error>>()?;
                Bound::Case(
                    base,
                    branches,
                    Box::new(fallback.bind(db, t, qualifier, binding)?),
                )
            }
            Expr::Coalesce(args) => Bound::Coalesce(
                args.into_iter()
                    .map(|e| e.bind(db, t, qualifier, binding))
                    .collect::<Result<_, _>>()?,
            ),
            Expr::Cast(v, ty) => {
                let input = v.bind(db, t, qualifier, binding)?;
                let literal = matches!(input, Bound::Value(_));
                let cast = Bound::Cast(Box::new(input), ty);
                // Preserve evaluation-time errors in branches that may never run.
                if literal && let Ok(value) = cast.eval(&[]) {
                    Bound::Value(value)
                } else {
                    cast
                }
            }
            Expr::NullIf(a, b) => Bound::NullIf(
                Box::new(a.bind(db, t, qualifier, binding)?),
                Box::new(b.bind(db, t, qualifier, binding)?),
            ),
            Expr::Literal(v) => Bound::Value(v),
            Expr::Qualified(name, col) => {
                let local = if t.qualifiers.is_empty() && Some(name.as_str()) != qualifier {
                    Err(sql("unknown table qualifier"))
                } else {
                    t.resolve((!t.qualifiers.is_empty()).then_some(name.as_str()), &col)
                };
                match local {
                    Ok(i) => {
                        binding.bare_column = true;
                        Bound::Slot(i)
                    }
                    Err(e) => db.outer_value(Some(&name), &col, e)?,
                }
            }
            Expr::In(v, list) => Bound::In(
                Box::new(v.bind(db, t, qualifier, binding)?),
                list.into_iter()
                    .map(|e| e.bind(db, t, qualifier, binding))
                    .collect::<Result<_, _>>()?,
            ),
            Expr::Column(c) => match t.slot(&c) {
                Ok(i) => {
                    binding.bare_column = true;
                    Bound::Slot(i)
                }
                Err(e) => db.outer_value(None, &c, e)?,
            },
            Expr::Unary(op, v) => Bound::Unary(op, Box::new(v.bind(db, t, qualifier, binding)?)),
            Expr::Binary(op, l, r) => Bound::Binary(
                op,
                Box::new(l.bind(db, t, qualifier, binding)?),
                Box::new(r.bind(db, t, qualifier, binding)?),
            ),
            Expr::Between(v, l, r) => Bound::Between(
                Box::new(v.bind(db, t, qualifier, binding)?),
                Box::new(l.bind(db, t, qualifier, binding)?),
                Box::new(r.bind(db, t, qualifier, binding)?),
            ),
            Expr::IsNull(v, neg) => {
                Bound::IsNull(Box::new(v.bind(db, t, qualifier, binding)?), neg)
            }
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

fn iso_date(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() != 10
        || b[4] != b'-'
        || b[7] != b'-'
        || b.iter()
            .enumerate()
            .any(|(i, c)| i != 4 && i != 7 && !c.is_ascii_digit())
    {
        return false;
    }
    let year = s[..4].parse::<u32>().unwrap();
    let month = s[5..7].parse::<u32>().unwrap();
    let day = s[8..].parse::<u32>().unwrap();
    let days = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        _ => 0,
    };
    day > 0 && day <= days
}

fn like(text: &str, pattern: &str) -> bool {
    let text: Vec<_> = text.chars().collect();
    let mut row = vec![false; text.len() + 1];
    row[0] = true;
    for c in pattern.chars() {
        if c == '%' {
            for i in 1..row.len() {
                row[i] |= row[i - 1];
            }
        } else {
            for i in (1..row.len()).rev() {
                row[i] = row[i - 1] && (c == '_' || text[i - 1].eq_ignore_ascii_case(&c));
            }
            row[0] = false;
        }
    }
    row[text.len()]
}

fn binary(op: &str, l: Value, r: Value) -> Result<Value, Error> {
    if matches!(op, "and" | "or") {
        return logic(op, &l, &r);
    }
    if l == Value::Null || r == Value::Null {
        return Ok(Value::Null);
    }
    if matches!(op, "<<" | ">>") {
        let value = l.as_sql_integer().unwrap();
        let count = r.as_sql_integer().unwrap();
        let left = (op == "<<") != (count < 0);
        let bits = count.unsigned_abs();
        return Ok(Value::Integer(if bits >= 64 {
            if !left && value < 0 { -1 } else { 0 }
        } else if left {
            value.wrapping_shl(bits as u32)
        } else {
            value >> bits
        }));
    }
    if op == "like" {
        if let (Value::Text(text), Value::Text(pattern)) = (&l, &r) {
            return Ok(Value::Integer(like(text, pattern) as i64));
        }
        return Err(unsupported("LIKE on non-text operand"));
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
        if !matches!(l, Value::Blob(_))
            && !matches!(r, Value::Blob(_))
            && matches!(l, Value::Text(_)) != matches!(r, Value::Text(_))
        {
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

fn predicates_match(terms: &[(Bound, Vec<usize>)], row: &[Value]) -> Result<bool, Error> {
    for (term, _) in terms {
        if truth(&term.eval(row)?)? != Some(true) {
            return Ok(false);
        }
    }
    Ok(true)
}

impl Bound {
    fn join_key(&self, inner: std::ops::Range<usize>, filled: &[bool]) -> Option<(usize, usize)> {
        let Self::Binary(op, a, b) = self else {
            return None;
        };
        if op == "or" {
            let left = a.join_key(inner.clone(), filled)?;
            return (b.join_key(inner, filled) == Some(left)).then_some(left);
        }
        if op == "and" {
            return a
                .join_key(inner.clone(), filled)
                .or_else(|| b.join_key(inner, filled));
        }
        if !matches!(op.as_str(), "=" | "==") {
            return None;
        }
        let (Self::Slot(a), Self::Slot(b)) = (&**a, &**b) else {
            return None;
        };
        [(*a, *b), (*b, *a)]
            .into_iter()
            .find(|(i, o)| inner.contains(i) && !inner.contains(o) && filled[*o])
    }

    fn slots(&self, out: &mut Vec<usize>) {
        match self {
            Self::Correlated { names, .. } => out.extend(0..names.len()),
            Self::Slot(i) => out.push(*i),
            Self::Value(_) => (),
            Self::Coalesce(v) => v.iter().for_each(|e| e.slots(out)),
            Self::Abs(e)
            | Self::Cast(e, _)
            | Self::Unary(_, e)
            | Self::IsNull(e, _)
            | Self::InSet(e, _) => e.slots(out),
            Self::NullIf(a, b) | Self::Binary(_, a, b) => {
                a.slots(out);
                b.slots(out);
            }
            Self::In(e, v) => {
                e.slots(out);
                v.iter().for_each(|e| e.slots(out));
            }
            Self::Between(e, a, b) | Self::Substr(e, a, b) => {
                e.slots(out);
                a.slots(out);
                b.slots(out);
            }
            Self::Case(base, branches, other) => {
                if let Some(e) = base {
                    e.slots(out);
                }
                for (e, v) in branches {
                    e.slots(out);
                    v.slots(out);
                }
                other.slots(out);
            }
        }
    }

    fn eval(&self, row: &[Value]) -> Result<Value, Error> {
        match self {
            Self::Correlated {
                db,
                names,
                query,
                kind,
            } => {
                let mut scoped = (**db).clone();
                scoped.push_scope(names, row);
                kind.bind(scoped.select((**query).clone())?)?.eval(row)
            }
            Self::Substr(v, a, b) => match (v.eval(row)?, a.eval(row)?, b.eval(row)?) {
                (Value::Null, _, _) | (_, Value::Null, _) | (_, _, Value::Null) => Ok(Value::Null),
                (Value::Text(s), Value::Integer(start), Value::Integer(len))
                    if start > 0 && len >= 0 =>
                {
                    Ok(Value::Text(
                        s.chars()
                            .skip((start - 1) as usize)
                            .take(len as usize)
                            .collect(),
                    ))
                }
                _ => Err(unsupported("substring range or argument type")),
            },
            Self::Abs(expr) => match expr.eval(row)? {
                Value::Integer(i) => Ok(Value::Integer(
                    i.checked_abs().ok_or_else(|| sql("integer overflow"))?,
                )),
                Value::Null => Ok(Value::Null),
                v => Value::real(v.as_sql_real().unwrap().abs()),
            },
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
                    ("date", Value::Text(s)) if iso_date(&s) => Ok(Value::Text(s)),
                    ("date", _) => Err(sql("invalid ISO date")),
                    ("text", Value::Integer(i)) => Ok(Value::Text(i.to_string())),
                    ("text", Value::Real(r)) => Ok(Value::Text(r.sql_text())),
                    ("text", Value::Blob(b)) => String::from_utf8(b)
                        .map(Value::Text)
                        .map_err(|_| sql("invalid UTF-8")),
                    ("text", v) => Ok(v),
                    _ => unreachable!(),
                }
            }
            Self::Value(v) => Ok(v.clone()),
            Self::InSet(v, items) => {
                let needle = v.eval(row)?;
                if items.is_empty() {
                    return Ok(Value::Integer(0));
                }
                if needle == Value::Null {
                    return Ok(Value::Null);
                }
                if items.contains(&needle) {
                    return Ok(Value::Integer(1));
                }
                if items.contains(&Value::Null) {
                    return Ok(Value::Null);
                }
                Ok(Value::Integer(0))
            }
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
            Self::Binary(op, l, r) => {
                let left = l.eval(row)?;
                if op == "and" && truth(&left)? == Some(false) {
                    return Ok(Value::Integer(0));
                }
                if op == "or" && truth(&left)? == Some(true) {
                    return Ok(Value::Integer(1));
                }
                binary(op, left, r.eval(row)?)
            }
            Self::Unary(op, v) => {
                let v = v.eval(row)?;
                match op.as_str() {
                    "year" => match v {
                        Value::Null => Ok(Value::Null),
                        Value::Text(s) if iso_date(&s) => {
                            Ok(Value::Integer(s[..4].parse().unwrap()))
                        }
                        _ => Err(sql("invalid ISO date")),
                    },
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

#[derive(Clone, Copy)]
pub(crate) struct PlannerOptions {
    pub hash_join: bool,
    pub join_order: bool,
    pub index_scan: bool,
}

impl Default for PlannerOptions {
    fn default() -> Self {
        Self {
            hash_join: true,
            join_order: true,
            index_scan: true,
        }
    }
}

#[derive(Clone, Default)]
pub struct Database {
    pub(crate) planner: PlannerOptions,
    pub(crate) pager: Option<Arc<Pager>>,
    outer: Vec<Vec<(String, String, Value)>>,
    pub(crate) temps: BTreeMap<String, Arc<Table>>,
    pub(crate) affected: usize,
    pub(crate) tables: BTreeMap<String, Arc<Table>>,
}

struct JoinStep<'a> {
    source: &'a Table,
    alias: String,
    indexed: Option<String>,
    start: usize,
    outer_key: Option<usize>,
    buckets: HashMap<Value, Vec<usize>>,
    required: Vec<usize>,
    candidates: Vec<usize>,
    on: Option<Bound>,
    predicates: Vec<(Bound, Vec<usize>)>,
    left: bool,
}

// The workload runner enables these coarse timers only during profiling.
fn join_timer() -> Option<std::time::Instant> {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    ENABLED
        .get_or_init(|| std::env::var_os("SQLDB_PROFILE").is_some())
        .then(std::time::Instant::now)
}
fn end_timer(start: Option<std::time::Instant>, phase: &str) {
    if let Some(start) = start {
        eprintln!("{} {}", phase, start.elapsed().as_micros());
    }
}

fn visit_join(
    steps: &[JoinStep<'_>],
    row: &mut [Value],
    visit: &mut impl FnMut(&[Value]) -> Result<(), Error>,
) -> Result<(), Error> {
    let Some((step, remaining)) = steps.split_first() else {
        return visit(row);
    };
    let ids = match step.outer_key {
        Some(slot) => step.buckets.get(&row[slot]).map_or(&[][..], Vec::as_slice),
        None => &step.candidates,
    };
    let range = step.start..step.start + step.source.columns.len();
    let mut matched = false;
    for &id in ids {
        let source = step.source.rows.row(id)?;
        for &i in &step.required {
            row[step.start + i].clone_from(&source[i]);
        }
        if let Some(on) = &step.on
            && truth(&on.eval(row)?)? != Some(true)
        {
            continue;
        }
        if predicates_match(&step.predicates, row)? {
            matched = true;
            visit_join(remaining, row, visit)?;
        }
    }
    if step.left && !matched {
        row[range].fill(Value::Null);
        visit_join(remaining, row, visit)?;
    }
    Ok(())
}

impl Database {
    fn name_taken(&self, name: &str) -> bool {
        self.tables.contains_key(name) || self.tables.values().any(|t| t.indexes.contains_key(name))
    }

    pub fn execute(&mut self, query: &str) -> Result<Option<QueryResult>, Error> {
        self.execute_statement(parse(query)?)
    }

    pub(crate) fn execute_statement(
        &mut self,
        stmt: Statement,
    ) -> Result<Option<QueryResult>, Error> {
        let event = match &stmt {
            Statement::Insert(name, ..) => Some((name, "insert")),
            Statement::Replace(insert) => match &**insert {
                Statement::Insert(name, ..) => Some((name, "insert")),
                _ => None,
            },
            Statement::Update(name, ..) => Some((name, "update")),
            Statement::Delete(name, ..) => Some((name, "delete")),
            _ => None,
        };
        if let Some((name, event)) = event
            && let Some(base) = self.tables.get(name).cloned()
            && base.triggers.values().any(|t| t.event == event)
        {
            let name = name.clone();
            let mut trial = self.clone();
            trial.execute_core(stmt)?;
            let change = RowDelta::between(&base, &trial.tables[&name])?;
            let mut staged = self.clone();
            let mut apply_row = |one: RowDelta,
                                 old: Option<Vec<Value>>,
                                 new: Option<Vec<Value>>,
                                 fired: &str|
             -> Result<(), Error> {
                let mut scope = Vec::new();
                for (qualifier, row) in [("old", old), ("new", new)] {
                    if let Some(row) = row {
                        scope.extend(
                            base.columns
                                .iter()
                                .zip(row)
                                .map(|(c, v)| (qualifier.to_owned(), c.name.clone(), v)),
                        );
                    }
                }
                staged.outer.push(scope);
                for before in [true, false] {
                    if !before {
                        one.apply(Arc::make_mut(staged.tables.get_mut(&name).unwrap()))?;
                    }
                    for trigger in base
                        .triggers
                        .values()
                        .filter(|t| t.event == fired && t.before == before)
                    {
                        for query in &trigger.queries {
                            staged.select(query.clone())?;
                        }
                    }
                }
                staged.outer.pop();
                Ok(())
            };
            for (id, version, edit) in change.edits {
                let old = base
                    .rows
                    .row(base.row_ids.binary_search(&id).unwrap())?
                    .clone();
                let new = edit.as_ref().map(|(_, row)| row.clone());
                let fired = if new.is_some() { "update" } else { "delete" };
                apply_row(
                    RowDelta {
                        edits: vec![(id, version, edit)],
                        ..Default::default()
                    },
                    Some(old),
                    new,
                    fired,
                )?;
            }
            for (_, version, row) in change.inserts {
                apply_row(
                    RowDelta {
                        allocated: 1,
                        inserts: vec![(0, version, row.clone())],
                        ..Default::default()
                    },
                    None,
                    Some(row),
                    "insert",
                )?;
            }
            staged.affected = trial.affected;
            *self = staged;
            return Ok(None);
        }
        self.execute_core(stmt)
    }

    fn execute_core(&mut self, stmt: Statement) -> Result<Option<QueryResult>, Error> {
        self.affected = 0;
        let (stmt, replace) = match stmt {
            Statement::Replace(insert) => (*insert, true),
            other => (other, false),
        };
        let constant = Table::default();
        let write_target = match &stmt {
            Statement::Insert(t, ..)
            | Statement::Update(t, ..)
            | Statement::Delete(t, ..)
            | Statement::CreateIndex { table: t, .. }
            | Statement::Drop(t, _) => Some(t),
            _ => None,
        };
        if write_target.is_some_and(|n| self.temps.contains_key(n)) {
            return Err(sql("cannot modify a temporary view"));
        }
        if write_target
            .and_then(|n| self.tables.get(n))
            .is_some_and(|t| t.view.is_some())
        {
            return Err(sql("cannot modify a view"));
        }
        match stmt {
            Statement::CreateTrigger(name, table, trigger) => {
                if self.tables.values().any(|t| t.triggers.contains_key(&name)) {
                    return Err(sql("trigger already exists"));
                }
                let t = self
                    .tables
                    .get_mut(&table)
                    .ok_or_else(|| sql("unknown table"))?;
                if t.view.is_some() {
                    return Err(unsupported("trigger on view"));
                }
                Arc::make_mut(t).triggers.insert(name, trigger);
            }
            Statement::DropTrigger(name, if_exists) => {
                if !self.tables.values_mut().any(|t| {
                    t.triggers.contains_key(&name)
                        && Arc::make_mut(t).triggers.remove(&name).is_some()
                }) && !if_exists
                {
                    return Err(sql("unknown trigger"));
                }
            }
            Statement::PlannerSetting(..) => return Err(unsupported("SET requires a session")),
            Statement::Explain(query) => return Ok(Some(self.plan_select(*query, true)?)),
            Statement::TempView(name, query) => {
                if self.temps.contains_key(&name) {
                    return Err(sql("temporary view already exists"));
                }
                let columns = self.output_columns(&query)?;
                self.temps.insert(
                    name,
                    Arc::new(Table {
                        columns,
                        view: Some(query),
                        ..Default::default()
                    }),
                );
            }
            Statement::DropView(ref name, _) if self.temps.remove(name).is_some() => (),
            Statement::View(name, query) => {
                if self.name_taken(&name) {
                    return Err(sql("schema name already exists"));
                }
                let columns = self.output_columns(&query)?;
                self.tables.insert(
                    name,
                    Arc::new(Table {
                        view: Some(query),
                        columns,
                        ..Default::default()
                    }),
                );
            }
            Statement::DropView(name, if_exists) => match self.tables.get(&name) {
                Some(t) if t.view.is_some() => {
                    self.tables.remove(&name);
                }
                None if if_exists => (),
                _ => return Err(sql("unknown view")),
            },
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
                let indexes = columns
                    .iter()
                    .enumerate()
                    .filter(|(_, c)| c.unique)
                    .map(|(slot, _)| {
                        (
                            format!("\0unique{slot}"),
                            Index {
                                columns: vec![(slot, false)],
                                unique: true,
                                entries: Default::default(),
                            },
                        )
                    })
                    .collect();
                let mut rows = RowStore::default();
                if let Some(pager) = &self.pager {
                    rows.attach(pager.clone())?;
                }
                self.tables.insert(
                    name,
                    Arc::new(Table {
                        rows,
                        indexes,
                        columns,
                        ..Table::default()
                    }),
                );
            }
            Statement::Begin(_) | Statement::Commit | Statement::Rollback => {
                return Err(unsupported("transaction requires a session"));
            }
            Statement::Replace(_) => unreachable!(),
            Statement::Update(name, changes, filter) => {
                let table = self.tables.get(&name).ok_or_else(|| sql("unknown table"))?;
                let filter = filter
                    .map(|e| e.bind_scalar(self, table, Some(&name)))
                    .transpose()?;
                let changes = changes
                    .into_iter()
                    .map(|(c, e)| Ok((table.slot(&c)?, e.bind_scalar(self, table, Some(&name))?)))
                    .collect::<Result<Vec<_>, Error>>()?;
                let mut next = (**table).clone();
                for id in 0..next.rows.len() {
                    let original = next.rows.row(id)?;
                    let row = &*original;
                    if let Some(p) = &filter
                        && truth(&p.eval(row)?)? != Some(true)
                    {
                        continue;
                    }
                    next.versions[id] += 1;
                    self.affected += 1;
                    let values = changes
                        .iter()
                        .map(|(slot, e)| store(&next.columns[*slot].ty, e.eval(row)?))
                        .collect::<Result<Vec<_>, _>>()?;
                    let mut row = row.clone();
                    for ((slot, _), v) in changes.iter().zip(values) {
                        row[*slot] = v;
                    }
                    next.rows.replace(id, row)?;
                }
                next.rebuild()?;
                self.tables.insert(name, Arc::new(next));
            }
            Statement::Delete(name, filter) => {
                let table = self.tables.get(&name).ok_or_else(|| sql("unknown table"))?;
                let predicate = filter
                    .map(|e| e.bind_scalar(self, table, Some(&name)))
                    .transpose()?;
                let table = Arc::make_mut(self.tables.get_mut(&name).unwrap());
                let mut positions = Vec::with_capacity(table.rows.len());
                let mut next = 0;
                table.rows.visit(|_, row| {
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
                    Ok(())
                })?;
                self.affected = table.rows.len() - next;
                if next < table.rows.len() {
                    let pk = table.columns.iter().position(|c| c.primary_key);
                    table.rows.retain(|i, row| {
                        if positions[i].is_some() {
                            return true;
                        }
                        if let Some(slot) = pk
                            && let Value::Integer(id) = row[slot]
                        {
                            table.keys.remove(&id);
                        }
                        false
                    })?;
                    let mut kept = positions.iter();
                    table.row_ids.retain(|_| kept.next().unwrap().is_some());
                    let mut kept = positions.iter();
                    table.versions.retain(|_| kept.next().unwrap().is_some());
                    for index in table.indexes.values_mut() {
                        if table.rows.pager().is_some() {
                            index.build(&table.rows)?;
                        } else {
                            index.remap(&positions);
                        }
                    }
                }
            }
            Statement::Drop(name, if_exists) => {
                if self.tables.remove(&name).is_none() && !if_exists {
                    return Err(sql("unknown table"));
                }
            }
            Statement::Reindex(name) => {
                let mut found = name.is_none();
                for (table_name, table) in &mut self.tables {
                    let all = name.as_ref().is_none_or(|n| n == table_name);
                    if all || name.as_ref().is_some_and(|n| table.indexes.contains_key(n)) {
                        found = true;
                        let t = Arc::make_mut(table);
                        for (id, index) in &mut t.indexes {
                            if all || Some(id) == name.as_ref() {
                                index.build(&t.rows)?;
                            }
                        }
                    }
                }
                if !found {
                    return Err(sql("unknown index or table"));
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
                    .map(Arc::make_mut)
                    .ok_or_else(|| sql("unknown table"))?;
                let specs = columns
                    .into_iter()
                    .map(|(name, desc)| Ok((t.slot(&name)?, desc)))
                    .collect::<Result<_, Error>>()?;
                let mut index = Index {
                    columns: specs,
                    unique,
                    entries: Default::default(),
                };
                index.build(&t.rows)?;
                t.indexes.insert(name, index);
            }
            Statement::DropIndex(name, if_exists) => {
                if !self.tables.values_mut().any(|t| {
                    t.indexes.contains_key(&name)
                        && Arc::make_mut(t).indexes.remove(&name).is_some()
                }) && !if_exists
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
                                    .map(|e| e.bind_scalar(self, &constant, None)?.eval(&[]))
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
                    .map(Arc::make_mut)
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
                // Later input rows can replace an earlier one in this statement.
                // Stage the replacement table so a bad final row rolls back the batch.
                let mut staged_table = replace.then(|| t.clone());
                let t = staged_table.as_mut().unwrap_or(t);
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
                        if !replace && (t.keys.contains(&id) || !new_keys.insert(id)) {
                            return Err(sql("duplicate primary key"));
                        }
                        row[slot] = Value::Integer(id);
                    }
                    if replace {
                        let mut delta = RowDelta {
                            allocated: 1,
                            ..Default::default()
                        };
                        t.rows.visit(|i, old| {
                            let conflict = key_column.is_some_and(|k| row[k] == old[k])
                                || t.indexes.values().any(|index| {
                                    index.unique
                                        && index.columns.iter().all(|(k, _)| {
                                            row[*k] != Value::Null && row[*k] == old[*k]
                                        })
                                });
                            if conflict {
                                delta.edits.push((t.row_ids[i], t.versions[i], None));
                            }
                            Ok(())
                        })?;
                        delta.inserts.push((0, 0, row));
                        delta.apply(t)?;
                        self.affected += 1;
                    } else {
                        rows.push(row);
                    }
                }
                if replace {
                    self.tables.insert(name, Arc::new(staged_table.unwrap()));
                    return Ok(None);
                }
                let mut staged = Vec::new();
                for index in t.indexes.values_mut() {
                    let entries = index.stage(&rows, t.rows.len(), t.rows.pager().as_ref())?;
                    staged.push((index, entries));
                }
                for (index, entries) in staged {
                    index.extend(entries, t.rows.pager().as_ref())?;
                }
                t.allocate_ids(rows.len())?;
                t.keys.append(&mut new_keys);
                self.affected = rows.len();
                t.rows.extend(rows)?;
            }
            stmt @ (Statement::Select { .. }
            | Statement::Derived(..)
            | Statement::Compound(..)
            | Statement::Rename(..)) => {
                return Ok(Some(self.select(stmt)?));
            }
        }
        Ok(None)
    }

    fn join(
        &self,
        first: &(String, Option<String>),
        joins: Vec<Join>,
        filter: Option<&Expr>,
    ) -> Result<(Table, Vec<JoinStep<'_>>), Error> {
        let mut schema = Table::default();
        let mut sources = vec![];
        let reorder = joins.iter().all(|j| !j.left && j.on.is_none());
        let first = Join {
            table: first.0.clone(),
            alias: first.1.clone(),
            left: false,
            on: None,
        };
        for join in std::iter::once(first).chain(joins) {
            let t = self
                .tables
                .get(&join.table)
                .ok_or_else(|| sql("unknown table"))?;
            let name = join.alias.unwrap_or(join.table);
            let start = schema.columns.len();
            schema.columns.extend_from_slice(&t.columns);
            schema.qualifiers.resize(schema.columns.len(), name);
            let on = join
                .on
                .map(|e| e.bind_scalar(self, &schema, None))
                .transpose()?;
            sources.push((t, start, on, join.left, Vec::new(), None));
        }
        // Evaluate each conjunct as soon as all its columns have been filled.
        let mut pending = vec![];
        if reorder && let Some(filter) = filter {
            let mut terms = vec![filter];
            while let Some(term) = terms.pop() {
                if let Expr::Binary(op, l, r) = term
                    && op == "and"
                {
                    terms.extend([l.as_ref(), r.as_ref()]);
                } else {
                    let expr = term.clone().bind_scalar(self, &schema, None)?;
                    let mut slots = vec![];
                    expr.slots(&mut slots);
                    pending.push((expr, slots));
                }
            }
        }
        let width = schema.columns.len();
        // Count the surviving source rows once. This also avoids retesting
        // independent filters at every iteration of a nested loop.
        let timer = join_timer();
        let mut scratch = vec![Value::Null; width];
        for (table, start, _, _, candidates, used_index) in &mut sources {
            let range = *start..*start + table.columns.len();
            let (local, remaining): (Vec<_>, Vec<_>) = pending
                .into_iter()
                .partition(|(_, slots)| slots.iter().all(|i| range.contains(i)));
            pending = remaining;
            let indexed = local
                .iter()
                .filter(|_| self.planner.index_scan)
                .map(|(expr, _)| table.lookup(expr, *start))
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .flatten()
                .min_by_key(|(_, ids)| ids.len());
            *used_index = indexed.as_ref().map(|(name, _)| (*name).to_owned());
            // A disjunction can restrict this source when every arm implies an
            // indexed equality. Keep the full predicate for the final join.
            let mut union = None;
            if indexed.is_none() && self.planner.index_scan {
                for (expr, _) in &pending {
                    if matches!(expr, Bound::Binary(op,_,_) if op == "or") {
                        union = table.disjunct_candidates(expr, *start)?;
                        if union.is_some() {
                            break;
                        }
                    }
                }
            }
            if union.is_some() {
                *used_index = Some("union of equality probes".into());
            }
            let ids: Box<dyn Iterator<Item = usize>> = match &indexed {
                Some((_, ids)) => Box::new(ids.iter().copied()),
                None if union.is_some() => Box::new(union.unwrap().into_iter()),
                None => Box::new(0..table.rows.len()),
            };
            let mut local_slots = local
                .iter()
                .flat_map(|(_, slots)| slots.iter().copied())
                .collect::<Vec<_>>();
            local_slots.sort_unstable();
            local_slots.dedup();
            for id in ids {
                if !local.is_empty() {
                    let row = &table.rows.row(id)?;
                    for &slot in &local_slots {
                        scratch[slot].clone_from(&row[slot - *start]);
                    }
                    if !predicates_match(&local, &scratch)? {
                        continue;
                    }
                }
                candidates.push(id);
            }
        }
        end_timer(timer, "candidates");
        let timer = join_timer();
        let mut filled = vec![false; width];
        let mut steps = Vec::new();
        while !sources.is_empty() {
            let choice = if reorder && self.planner.join_order {
                (0..sources.len())
                    .min_by_key(|&i| {
                        let (table, start, _, _, ids, _) = &sources[i];
                        let range = *start..*start + table.columns.len();
                        let mut connects = false;
                        let mut distinct = 1;
                        for (term, slots) in &pending {
                            if !slots.iter().all(|s| filled[*s] || range.contains(s)) {
                                continue;
                            }
                            connects |= slots.iter().any(|s| filled[*s]);
                            if let Some((inner, _)) = term.join_key(range.clone(), &filled) {
                                distinct = distinct.max(table.distinct_count(inner - start));
                            }
                        }
                        let has_edge = pending
                            .iter()
                            .any(|(_, slots)| slots.iter().any(|s| range.contains(s)));
                        (
                            !connects,
                            !has_edge,
                            ids.len().div_ceil(distinct),
                            ids.len(),
                            i,
                        )
                    })
                    .unwrap()
            } else {
                0
            };
            let (t, start, on, left, candidates, indexed) = sources.remove(choice);
            let end = start + t.columns.len();
            filled[start..end].fill(true);
            let (ready, later): (Vec<_>, Vec<_>) = pending
                .into_iter()
                .partition(|(_, slots)| slots.iter().all(|i| filled[*i]));
            pending = later;
            let key = ready
                .iter()
                .map(|(e, _)| e)
                .chain(on.as_ref())
                .filter(|_| self.planner.hash_join)
                .filter_map(|expr| expr.join_key(start..end, &filled))
                .max_by_key(|(inner, _)| t.distinct_count(inner - start));
            let mut buckets = HashMap::<Value, Vec<usize>>::new();
            if let Some((inner, _)) = key {
                for &id in &candidates {
                    let row = t.rows.row(id)?;
                    let value = &row[inner - start];
                    if *value != Value::Null {
                        buckets.entry(value.clone()).or_default().push(id);
                    }
                }
            }
            steps.push(JoinStep {
                source: t,
                alias: schema.qualifiers[start].clone(),
                indexed,
                start,
                outer_key: key.map(|(_, o)| o),
                buckets,
                required: Vec::new(),
                candidates,
                on,
                predicates: ready,
                left,
            });
        }
        end_timer(timer, "build");
        Ok((schema, steps))
    }

    fn output_columns(&self, stmt: &Statement) -> Result<Vec<Column>, Error> {
        Ok(self
            .describe(stmt)?
            .into_iter()
            .map(|(name, oid)| Column {
                name,
                ty: match oid {
                    20 => "integer",
                    701 => "real",
                    _ => "text",
                }
                .into(),
                primary_key: false,
                unique: false,
            })
            .collect())
    }

    fn materialize(&self, stmt: Statement) -> Result<Table, Error> {
        let columns = self.output_columns(&stmt)?;
        let mut rows = RowStore::default();
        rows.extend(self.select(stmt)?.rows)?;
        Ok(Table {
            columns,
            rows,
            ..Default::default()
        })
    }
    fn with_temp_views(&self) -> Self {
        let mut scoped = self.clone();
        scoped.tables.append(&mut scoped.temps);
        scoped
    }
    pub(crate) fn describe(&self, stmt: &Statement) -> Result<Vec<(String, u32)>, Error> {
        if !self.temps.is_empty() {
            return self.with_temp_views().describe(stmt);
        }
        match stmt {
            Statement::Explain(_) => return Ok(vec![("QUERY PLAN".into(), 25)]),
            Statement::Rename(names, stmt) => {
                let fields = self.describe(stmt)?;
                if names.len() != fields.len() {
                    return Err(sql("wrong number of derived column names"));
                }
                return Ok(names
                    .iter()
                    .cloned()
                    .zip(fields.into_iter().map(|f| f.1))
                    .collect());
            }
            Statement::Derived(bindings, main) => {
                let mut db = self.clone();
                for (name, q) in bindings {
                    let columns = db.output_columns(q)?;
                    db.tables.insert(
                        name.clone(),
                        Arc::new(Table {
                            columns,
                            ..Default::default()
                        }),
                    );
                }
                return db.describe(main);
            }
            Statement::Compound(left, _, _) => return self.describe(left),
            _ => (),
        }
        let Statement::Select {
            columns,
            table,
            joins,
            ..
        } = stmt
        else {
            return Ok(vec![]);
        };
        let mut sources = vec![];
        if let Some((name, alias)) = table {
            sources.push((name, alias));
            sources.extend(joins.iter().map(|j| (&j.table, &j.alias)));
        }
        let mut fields = vec![];
        for (name, alias) in sources {
            let t = self.tables.get(name).ok_or_else(|| sql("unknown table"))?;
            for c in &t.columns {
                let oid = match c.ty.as_str() {
                    "integer" | "int" => 20,
                    "real" | "float" => 701,
                    _ => 25,
                };
                fields.push((alias.as_ref().unwrap_or(name), &c.name, oid));
            }
        }
        let Some(columns) = columns else {
            return Ok(fields.into_iter().map(|(_, c, t)| (c.clone(), t)).collect());
        };
        fn oid(db: &Database, e: &Expr, fields: &[(&String, &String, u32)]) -> u32 {
            match e {
                Expr::Literal(Value::Blob(_)) => 17,
                Expr::Literal(Value::Real(_)) => 701,
                Expr::Literal(Value::Text(_) | Value::Null) => 25,
                Expr::Qualified(q, c) => fields
                    .iter()
                    .find(|(s, n, _)| *s == q && *n == c)
                    .map_or(25, |f| f.2),
                Expr::Column(c) => fields.iter().find(|(_, n, _)| *n == c).map_or(25, |f| f.2),
                Expr::Cast(_, ty) => match ty.as_str() {
                    "int" | "integer" => 20,
                    "real" | "float" => 701,
                    _ => 25,
                },
                Expr::Concat(..) | Expr::Aggregate(AggregateFn::GroupConcat, _, _) => 25,
                Expr::Aggregate(AggregateFn::Avg | AggregateFn::Total, _, _) => 701,
                Expr::Aggregate(AggregateFn::Count, _, _) => 20,
                Expr::Abs(v)
                | Expr::Unary(_, v)
                | Expr::Aggregate(_, _, v)
                | Expr::NullIf(v, _) => oid(db, v, fields),
                Expr::Binary(op, a, b) if matches!(op.as_str(), "+" | "-" | "*" | "/" | "%") => {
                    if oid(db, a, fields) == 701 || oid(db, b, fields) == 701 {
                        701
                    } else {
                        20
                    }
                }
                Expr::Coalesce(v) => v.first().map_or(25, |e| oid(db, e, fields)),
                Expr::Case(_, v, _) => v.first().map_or(25, |(_, e)| oid(db, e, fields)),
                Expr::Scalar(stmt) => db
                    .describe(stmt)
                    .ok()
                    .and_then(|f| f.first().map(|f| f.1))
                    .unwrap_or(25),
                Expr::Substr(..) => 25,
                _ => 20,
            }
        }
        Ok(columns
            .iter()
            .map(|(e, alias)| {
                let name = alias.as_deref().unwrap_or(match e {
                    Expr::Column(c) | Expr::Qualified(_, c) => c,
                    _ => "?column?",
                });
                (name.to_string(), oid(self, e, &fields))
            })
            .collect())
    }

    fn push_scope(&mut self, names: &[(String, String)], row: &[Value]) {
        self.outer.push(
            names
                .iter()
                .zip(row)
                .map(|((q, c), v)| (q.clone(), c.clone(), v.clone()))
                .collect(),
        );
    }
    fn outer_value(&self, q: Option<&str>, name: &str, error: Error) -> Result<Bound, Error> {
        if !matches!(&error,Error::Sql(why) if why=="unknown column"||why=="unknown table qualifier")
        {
            return Err(error);
        }
        for scope in self.outer.iter().rev() {
            let mut matches = scope
                .iter()
                .filter(|(source, c, _)| c == name && q.is_none_or(|q| q == source));
            if let Some((_, _, v)) = matches.next() {
                if matches.next().is_some() {
                    return Err(sql("ambiguous column"));
                }
                return Ok(Bound::Value(v.clone()));
            }
        }
        Err(error)
    }
    fn bind_subquery(
        &self,
        q: Box<Statement>,
        kind: SubqueryKind,
        t: &Table,
        qualifier: Option<&str>,
    ) -> Result<Bound, Error> {
        // An intervening scope can shadow a grandparent with the same column name.
        let eager = if self.outer.is_empty() {
            self.select((*q).clone())
        } else {
            Err(sql("unknown column"))
        };
        match eager {
            Ok(result) => kind.bind(result),
            Err(Error::Sql(why)) if why == "unknown column" || why == "unknown table qualifier" => {
                let names: Vec<_> = t
                    .columns
                    .iter()
                    .enumerate()
                    .map(|(i, c)| {
                        (
                            t.qualifiers
                                .get(i)
                                .map(String::as_str)
                                .or(qualifier)
                                .unwrap_or("")
                                .to_owned(),
                            c.name.clone(),
                        )
                    })
                    .collect();
                let mut scoped = self.clone();
                scoped.push_scope(&names, &vec![Value::Null; names.len()]);
                kind.bind(scoped.select((*q).clone())?)?;
                Ok(Bound::Correlated {
                    db: Box::new(self.clone()),
                    names,
                    query: q,
                    kind,
                })
            }
            Err(e) => Err(e),
        }
    }

    fn select(&self, stmt: Statement) -> Result<QueryResult, Error> {
        self.plan_select(stmt, false)
    }
    fn plan_select(&self, stmt: Statement, explain: bool) -> Result<QueryResult, Error> {
        if !self.temps.is_empty() {
            return self.with_temp_views().plan_select(stmt, explain);
        }
        match stmt {
            Statement::Rename(_, stmt) => return self.plan_select(*stmt, explain),
            Statement::Derived(bindings, main) => {
                let mut db = self.clone();
                for (name, q) in bindings {
                    let t = db.materialize(q)?;
                    db.tables.insert(name, Arc::new(t));
                }
                return db.plan_select(*main, explain);
            }
            Statement::Compound(left, op, right) => {
                if let Statement::Select { order, limit, .. } = right.as_ref()
                    && (!order.is_empty() || limit.is_some())
                {
                    return Err(unsupported("ordered or limited compound query"));
                }
                if explain {
                    let mut left = self.plan_select(*left, true)?;
                    left.rows.extend(self.plan_select(*right, true)?.rows);
                    left.rows.push(vec![Value::Text(op)]);
                    return Ok(left);
                }
                let mut a = self.select(*left)?;
                let b = self.select(*right)?;
                if a.columns != b.columns {
                    return Err(sql("compound query column count mismatch"));
                }
                if op == "union all" {
                    a.rows.extend(b.rows);
                } else {
                    let mut set: BTreeSet<_> = a.rows.into_iter().collect();
                    match op.as_str() {
                        "union" => set.extend(b.rows),
                        "except" => {
                            for row in b.rows {
                                set.remove(&row);
                            }
                        }
                        "intersect" => {
                            let rhs: BTreeSet<_> = b.rows.into_iter().collect();
                            set.retain(|r| rhs.contains(r));
                        }
                        _ => unreachable!(),
                    }
                    a.rows = set.into_iter().collect();
                }
                return Ok(a);
            }
            Statement::Select {
                ref table,
                ref joins,
                ..
            } => {
                let views: Vec<_> = table
                    .iter()
                    .map(|(n, _)| n)
                    .chain(joins.iter().map(|j| &j.table))
                    .filter_map(|n| self.tables.get(n)?.view.as_ref().map(|q| (n.clone(), q)))
                    .collect();
                if !views.is_empty() {
                    let mut db = self.clone();
                    for (name, q) in views {
                        db.tables.remove(&name);
                        let t = db.materialize((**q).clone())?;
                        db.tables.insert(name, Arc::new(t));
                    }
                    return db.plan_select(stmt, explain);
                }
            }
            _ => unreachable!(),
        }
        let db = self;
        let constant = Table::default();
        let Statement::Select {
            not_indexed,
            distinct,
            columns,
            table,
            filter,
            order,
            joins,
            group,
            having,
            limit,
        } = stmt
        else {
            unreachable!()
        };
        let qualifier = table
            .as_ref()
            .map(|(name, alias)| alias.as_ref().unwrap_or(name).as_str());
        let joined;
        let mut steps;
        let pushed = !joins.is_empty() && joins.iter().all(|j| !j.left && j.on.is_none());
        let t = if !joins.is_empty() {
            (joined, steps) = self.join(table.as_ref().unwrap(), joins, filter.as_ref())?;
            &joined
        } else {
            steps = Vec::new();
            match &table {
                Some((name, _)) => self.tables.get(name).ok_or_else(|| sql("unknown table"))?,
                None => &constant,
            }
        };
        let aliases: Vec<_> = columns
            .iter()
            .flatten()
            .map(|(_, alias)| alias.clone())
            .collect();
        let group = group
            .into_iter()
            .map(|e| {
                let target = match &e {
                    Expr::Column(name) if t.slot(name).is_err() => {
                        aliases.iter().position(|a| a.as_ref() == Some(name))
                    }
                    Expr::Literal(Value::Integer(i)) => {
                        Some(usize::try_from(*i).unwrap_or(0).wrapping_sub(1))
                    }
                    _ => None,
                };
                match target {
                    Some(i) => columns
                        .as_ref()
                        .and_then(|c| c.get(i))
                        .map(|(v, _)| v.clone())
                        .ok_or_else(|| sql("group position out of range")),
                    None => Ok(e),
                }
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut binding = Binding::default();
        let projection = match columns {
            Some(exprs) => exprs
                .into_iter()
                .map(|(e, _)| e.bind(db, t, qualifier, &mut binding))
                .collect::<Result<Vec<_>, _>>()?,
            None if table.is_some() => (0..t.columns.len()).map(Bound::Slot).collect(),
            None => return Err(sql("star requires a table")),
        };
        let filter = filter
            .filter(|_| !pushed)
            .map(|e| e.bind_scalar(db, t, qualifier))
            .transpose()?;
        let mut keys = vec![];
        let group: Vec<_> = group
            .into_iter()
            .map(|e| e.bind_scalar(db, t, qualifier))
            .collect::<Result<_, _>>()?;
        let having = having
            .map(|e| e.bind(db, t, qualifier, &mut binding))
            .transpose()?;
        let aggregate_query = !group.is_empty() || !binding.aggregates.is_empty();
        if having.is_some() && !aggregate_query {
            return Err(sql("HAVING needs a group or aggregate"));
        }
        for (expr, desc) in order {
            let key = match expr {
                Expr::Literal(Value::Integer(n)) if n > 0 && n as usize <= projection.len() => {
                    OrderKey::Output(n as usize - 1)
                }
                Expr::Literal(Value::Integer(_)) => {
                    return Err(sql("order position out of range"));
                }
                Expr::Column(name) => {
                    match aliases.iter().position(|a| a.as_ref() == Some(&name)) {
                        Some(i) => OrderKey::Output(i),
                        None => OrderKey::Expression(Expr::Column(name).bind(
                            db,
                            t,
                            qualifier,
                            &mut binding,
                        )?),
                    }
                }
                expr => OrderKey::Expression(expr.bind(db, t, qualifier, &mut binding)?),
            };
            keys.push((key, desc));
        }
        if !aggregate_query && !binding.aggregates.is_empty() {
            return Err(unsupported("aggregate in ORDER BY only"));
        }
        if aggregate_query && group.is_empty() && binding.bare_column {
            return Err(unsupported("bare column in aggregate query"));
        }
        if explain {
            let mut plan = Vec::new();
            if steps.is_empty() {
                if let Some((name, _)) = &table {
                    let index = filter
                        .as_ref()
                        .filter(|_| self.planner.index_scan && !not_indexed)
                        .map(|f| t.lookup(f, 0))
                        .transpose()?
                        .flatten();
                    plan.push(match index {
                        Some((index, _)) => format!("Index scan {name} using {index}"),
                        None => format!("Table scan {name}"),
                    });
                } else {
                    plan.push("Constant row".into());
                }
            }
            for (i, step) in steps.iter().enumerate() {
                let method = if i == 0 {
                    "Scan"
                } else if step.outer_key.is_some() {
                    "Hash join"
                } else {
                    "Nested loop"
                };
                let access = step
                    .indexed
                    .as_ref()
                    .map_or_else(|| "table".to_owned(), |name| format!("index {name}"));
                plan.push(format!(
                    "{method} {} ({access}, {} candidate rows)",
                    step.alias,
                    step.candidates.len()
                ));
            }
            if aggregate_query {
                plan.push("Group aggregate".into());
            }
            if distinct {
                plan.push("Distinct".into());
            }
            if !keys.is_empty() {
                plan.push("Sort".into());
            }
            if limit.is_some() {
                plan.push("Limit".into());
            }
            return Ok(QueryResult {
                columns: 1,
                rows: plan.into_iter().map(|p| vec![Value::Text(p)]).collect(),
            });
        }
        if !steps.is_empty() {
            let mut slots = Vec::new();
            for expr in projection
                .iter()
                .chain(&group)
                .chain(&filter)
                .chain(&having)
            {
                expr.slots(&mut slots);
            }
            for (key, _) in &keys {
                if let OrderKey::Expression(expr) = key {
                    expr.slots(&mut slots);
                }
            }
            for aggregate in &binding.aggregates {
                aggregate.input.slots(&mut slots);
                if let Some(expr) = &aggregate.separator {
                    expr.slots(&mut slots);
                }
            }
            for step in &steps {
                slots.extend(step.outer_key);
                if let Some(expr) = &step.on {
                    expr.slots(&mut slots);
                }
                for (_, used) in &step.predicates {
                    slots.extend(used);
                }
            }
            slots.sort_unstable();
            slots.dedup();
            for step in &mut steps {
                let range = step.start..step.start + step.source.columns.len();
                step.required = slots
                    .iter()
                    .filter(|i| range.contains(i))
                    .map(|i| i - step.start)
                    .collect();
            }
        }
        let mut groups = BTreeMap::new();
        if aggregate_query && group.is_empty() {
            groups.insert(
                vec![],
                (
                    vec![Value::Null; t.columns.len()],
                    binding.aggregates.clone(),
                ),
            );
        }
        let mut result = vec![];
        let mut seen = BTreeSet::new();
        let mut project = |row: &[Value]| -> Result<(), Error> {
            let values = projection
                .iter()
                .map(|e| e.eval(row))
                .collect::<Result<Vec<_>, _>>()?;
            if distinct && !seen.insert(values.clone()) {
                return Ok(());
            }
            let sort_keys = keys
                .iter()
                .map(|(key, _)| match key {
                    OrderKey::Output(i) => Ok(values[*i].clone()),
                    OrderKey::Expression(expr) => expr.eval(row),
                })
                .collect::<Result<Vec<_>, _>>()?;
            result.push((sort_keys, values));
            Ok(())
        };
        let mut visit = |row: &[Value]| -> Result<(), Error> {
            if let Some(pred) = &filter
                && truth(&pred.eval(row)?)? != Some(true)
            {
                return Ok(());
            }
            if aggregate_query {
                let key = group
                    .iter()
                    .map(|e| e.eval(row))
                    .collect::<Result<Vec<_>, _>>()?;
                let (_, aggs) = groups
                    .entry(key)
                    .or_insert_with(|| (row.to_vec(), binding.aggregates.clone()));
                for agg in aggs {
                    agg.step(row)?;
                }
            } else {
                project(row)?;
            }
            Ok(())
        };
        if steps.is_empty() {
            let candidates = filter
                .as_ref()
                .filter(|_| self.planner.index_scan && !not_indexed)
                .map(|p| t.lookup(p, 0))
                .transpose()?
                .flatten();
            if let Some((_, ids)) = candidates {
                for id in ids.iter() {
                    visit(&t.rows.row(*id)?)?;
                }
            } else if table.is_some() {
                t.rows.visit(|_, row| visit(row))?;
            } else {
                visit(&[])?;
            }
        } else {
            let timer = join_timer();
            visit_join(&steps, &mut vec![Value::Null; t.columns.len()], &mut visit)?;
            end_timer(timer, "probe_and_consume");
        }
        for (_, (mut row, aggs)) in groups {
            for agg in aggs {
                row.push(agg.finish()?);
            }
            if let Some(h) = &having
                && truth(&h.eval(&row)?)? != Some(true)
            {
                continue;
            }
            project(&row)?;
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
        let (limit, offset) = limit.unwrap_or((-1, 0));
        Ok(QueryResult {
            columns: projection.len(),
            rows: result
                .into_iter()
                .skip(offset.max(0) as usize)
                .take(if limit < 0 {
                    usize::MAX
                } else {
                    limit as usize
                })
                .map(|(_, r)| r)
                .collect(),
        })
    }
}
