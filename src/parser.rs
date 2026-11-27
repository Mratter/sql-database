use crate::{Error, Value};
use std::iter::Peekable;
use std::str::Chars;

#[derive(Clone, Debug, PartialEq)]
enum Token {
    Word(String),
    Quoted(String),
    Literal(Value),
    Symbol(String),
}

fn quoted(chars: &mut Peekable<Chars<'_>>, end: char) -> Result<String, Error> {
    let mut value = String::new();
    while let Some(c) = chars.next() {
        if c == end {
            if chars.next_if_eq(&end).is_none() {
                return Ok(value);
            }
        }
        value.push(c);
    }
    Err(Error::Sql("unterminated quote".into()))
}

fn lex(sql: &str, params: &[Value]) -> Result<Vec<Token>, Error> {
    let mut tokens = Vec::new();
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        let token = match c {
            c if c.is_whitespace() => continue,
            '$' => {
                let mut digits = String::new();
                while let Some(d) = chars.next_if(char::is_ascii_digit) {
                    digits.push(d);
                }
                let index = digits
                    .parse::<usize>()
                    .ok()
                    .and_then(|n| n.checked_sub(1))
                    .and_then(|i| params.get(i))
                    .ok_or_else(|| Error::Sql("unbound parameter".into()))?;
                Token::Literal(index.clone())
            }
            ':' if chars.next_if_eq(&':').is_some() => Token::Symbol("::".into()),
            '-' if chars.next_if_eq(&'-').is_some() => {
                for c in chars.by_ref() {
                    if c == '\n' {
                        break;
                    }
                }
                continue;
            }
            '\'' => Token::Literal(Value::Text(quoted(&mut chars, c)?)),
            '"' => Token::Quoted(quoted(&mut chars, c)?.to_ascii_lowercase()),
            c if c.is_ascii_digit()
                || (c == '.' && chars.peek().is_some_and(char::is_ascii_digit)) =>
            {
                let mut number = String::from(c);
                while let Some(d) = chars.next_if(char::is_ascii_digit) {
                    number.push(d);
                }
                if c != '.' && chars.next_if_eq(&'.').is_some() {
                    number.push('.');
                    while let Some(d) = chars.next_if(char::is_ascii_digit) {
                        number.push(d);
                    }
                }
                if let Some(e) = chars.next_if(|c| matches!(c, 'e' | 'E')) {
                    number.push(e);
                    if let Some(sign) = chars.next_if(|c| matches!(c, '+' | '-')) {
                        number.push(sign);
                    }
                    while let Some(d) = chars.next_if(char::is_ascii_digit) {
                        number.push(d);
                    }
                }
                Token::Literal(if let Ok(i) = number.parse::<i64>() {
                    Value::Integer(i)
                } else {
                    Value::real(
                        number
                            .parse()
                            .map_err(|_| Error::Sql("invalid number".into()))?,
                    )?
                })
            }
            'x' | 'X' if chars.next_if_eq(&'\'').is_some() => {
                let hex = quoted(&mut chars, '\'')?;
                if hex.len() % 2 != 0 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                    return Err(Error::Sql("invalid hex blob literal".into()));
                }
                Token::Literal(Value::Blob(
                    (0..hex.len())
                        .step_by(2)
                        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                        .collect(),
                ))
            }
            c if c == '_' || c.is_ascii_alphabetic() => {
                let mut word = String::from(c);
                while let Some(d) = chars.next_if(|d| d.is_ascii_alphanumeric() || *d == '_') {
                    word.push(d);
                }
                Token::Word(word.to_ascii_lowercase())
            }
            '.' | '(' | ')' | ',' | ';' | '+' | '-' | '*' | '/' | '%' | '=' | '<' | '>' | '!' => {
                let mut op = String::from(c);
                if matches!(c, '<' | '>' | '=' | '!') && chars.next_if_eq(&'=').is_some() {
                    op.push('=');
                } else if matches!(c, '<' | '>') && chars.next_if_eq(&c).is_some() {
                    op.push(c);
                } else if c == '<' && chars.next_if_eq(&'>').is_some() {
                    op.push('>');
                }
                Token::Symbol(op)
            }
            _ => return Err(unsupported("SQL token")),
        };
        tokens.push(token);
    }
    Ok(tokens)
}

pub(crate) fn unsupported(feature: &str) -> Error {
    Error::Unsupported(feature.into())
}

#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) enum AggregateFn {
    Total,
    GroupConcat,
    Avg,
    Count,
    Sum,
    Min,
    Max,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) enum Expr {
    Literal(Value),
    Aggregate(AggregateFn, bool, Box<Expr>),
    Concat(Box<Expr>, Box<Expr>),
    Abs(Box<Expr>),
    Substr(Box<Expr>, Box<Expr>, Box<Expr>),
    Scalar(Box<Statement>),
    Exists(Box<Statement>),
    InQuery(Box<Expr>, Box<Statement>),
    Coalesce(Vec<Expr>),
    NullIf(Box<Expr>, Box<Expr>),
    Cast(Box<Expr>, String),
    Case(Option<Box<Expr>>, Vec<(Expr, Expr)>, Box<Expr>),
    Column(String),
    Qualified(String, String),
    In(Box<Expr>, Vec<Expr>),
    Unary(String, Box<Expr>),
    Binary(String, Box<Expr>, Box<Expr>),
    Between(Box<Expr>, Box<Expr>, Box<Expr>),
    IsNull(Box<Expr>, bool),
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub(crate) struct Column {
    pub name: String,
    pub ty: String,
    pub primary_key: bool,
    #[serde(default)]
    pub unique: bool,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) enum InsertSource {
    Values(Vec<Vec<Expr>>),
    Select(Box<Statement>),
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct Trigger {
    pub before: bool,
    pub event: String,
    pub queries: Vec<Statement>,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) enum Statement {
    Explain(Box<Statement>),
    PlannerSetting(String, bool),
    Create(String, Vec<Column>),
    View(String, Box<Statement>),
    TempView(String, Box<Statement>),
    CreateTrigger(String, String, Trigger),
    DropTrigger(String, bool),
    DropView(String, bool),
    Derived(Vec<(String, Statement)>, Box<Statement>),
    Compound(Box<Statement>, String, Box<Statement>),
    Rename(Vec<String>, Box<Statement>),
    Insert(String, Option<Vec<String>>, InsertSource),
    Replace(Box<Statement>),
    Select {
        #[serde(default)]
        not_indexed: bool,
        distinct: bool,
        columns: Option<Vec<(Expr, Option<String>)>>,
        table: Option<(String, Option<String>)>,
        joins: Vec<Join>,
        group: Vec<Expr>,
        having: Option<Expr>,
        limit: Option<(i64, i64)>,
        filter: Option<Expr>,
        order: Vec<(Expr, bool)>,
    },
    Update(String, Vec<(String, Expr)>, Option<Expr>),
    Begin(bool),
    Commit,
    Rollback,
    Delete(String, Option<Expr>),
    Drop(String, bool),
    CreateIndex {
        name: String,
        table: String,
        unique: bool,
        columns: Vec<(String, bool)>,
    },
    DropIndex(String, bool),
    Reindex(Option<String>),
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct Join {
    pub table: String,
    pub alias: Option<String>,
    pub left: bool,
    pub on: Option<Expr>,
}

struct Parser {
    tokens: Vec<Token>,
    at: usize,
}
impl Parser {
    fn word(&self) -> &str {
        match self.tokens.get(self.at) {
            Some(Token::Word(s) | Token::Symbol(s)) => s,
            _ => "",
        }
    }
    fn take(&mut self, s: &str) -> bool {
        if self.word() == s {
            self.at += 1;
            true
        } else {
            false
        }
    }
    fn need(&mut self, s: &str) -> Result<(), Error> {
        if self.take(s) {
            Ok(())
        } else {
            Err(unsupported(&format!("expected {s}")))
        }
    }
    fn ident(&mut self) -> Result<String, Error> {
        match self.tokens.get(self.at) {
            Some(Token::Word(s) | Token::Quoted(s)) => {
                self.at += 1;
                Ok(s.clone())
            }
            _ => Err(unsupported("identifier syntax")),
        }
    }
    fn alias(&mut self) -> Result<Option<String>, Error> {
        let reserved = matches!(
            self.word(),
            "from"
                | "on"
                | "using"
                | "where"
                | "group"
                | "having"
                | "union"
                | "order"
                | "limit"
                | "except"
                | "intersect"
                | "collate"
                | "window"
                | "over"
                | "isnull"
                | "notnull"
                | "join"
                | "inner"
                | "left"
                | "right"
                | "full"
                | "cross"
                | "natural"
                | "indexed"
                | "not"
        );
        if self.take("as")
            || (!reserved
                && matches!(
                    self.tokens.get(self.at),
                    Some(Token::Word(_) | Token::Quoted(_))
                ))
        {
            Ok(Some(self.ident()?))
        } else {
            Ok(None)
        }
    }
    fn list<T>(
        &mut self,
        mut item: impl FnMut(&mut Self) -> Result<T, Error>,
    ) -> Result<Vec<T>, Error> {
        let mut values = vec![item(self)?];
        while self.take(",") {
            values.push(item(self)?);
        }
        Ok(values)
    }

    fn function(&mut self, name: String) -> Result<Expr, Error> {
        match name.as_str() {
            "extract" => {
                self.need("year")?;
                self.need("from")?;
                let v = self.expr(0)?;
                self.need(")")?;
                return Ok(Expr::Unary("year".into(), Box::new(v)));
            }
            "substring" | "substr" => {
                let v = self.expr(0)?;
                if !self.take("from") {
                    self.need(",")?;
                }
                let start = self.expr(0)?;
                if !self.take("for") {
                    self.need(",")?;
                }
                let len = self.expr(0)?;
                self.need(")")?;
                return Ok(Expr::Substr(Box::new(v), Box::new(start), Box::new(len)));
            }
            "abs" => {
                let arg = self.expr(0)?;
                self.need(")")?;
                return Ok(Expr::Abs(Box::new(arg)));
            }
            "cast" => {
                let expr = self.expr(0)?;
                self.need("as")?;
                let ty = self.ident()?;
                if !matches!(
                    ty.as_str(),
                    "integer" | "int" | "real" | "float" | "text" | "date"
                ) {
                    return Err(unsupported("cast target type"));
                }
                self.need(")")?;
                return Ok(Expr::Cast(Box::new(expr), ty));
            }
            "coalesce" => {
                let args = self.list(|p| p.expr(0))?;
                self.need(")")?;
                if args.len() < 2 {
                    return Err(Error::Sql(
                        "COALESCE requires at least two arguments".into(),
                    ));
                }
                return Ok(Expr::Coalesce(args));
            }
            "nullif" => {
                let a = self.expr(0)?;
                self.need(",")?;
                let b = self.expr(0)?;
                self.need(")")?;
                return Ok(Expr::NullIf(Box::new(a), Box::new(b)));
            }
            _ => {}
        }
        let function = match name.as_str() {
            "total" => AggregateFn::Total,
            "group_concat" => AggregateFn::GroupConcat,
            "avg" => AggregateFn::Avg,
            "count" => AggregateFn::Count,
            "sum" => AggregateFn::Sum,
            "min" => AggregateFn::Min,
            "max" => AggregateFn::Max,
            _ => return Err(unsupported(&format!("function {name}"))),
        };
        let (distinct, arg) = if self.take("*") {
            if !matches!(function, AggregateFn::Count) {
                return Err(Error::Sql("only COUNT accepts *".into()));
            }
            (false, Expr::Literal(Value::Integer(1)))
        } else {
            let distinct = self.take("distinct");
            if !distinct {
                self.take("all");
            }
            if distinct && self.word() == "*" {
                return Err(Error::Sql("DISTINCT requires an expression".into()));
            }
            (distinct, self.expr(0)?)
        };
        if matches!(function, AggregateFn::GroupConcat) && self.take(",") {
            if distinct {
                return Err(Error::Sql("DISTINCT requires a single argument".into()));
            }
            let separator = self.expr(0)?;
            self.need(")")?;
            return Ok(Expr::Concat(Box::new(arg), Box::new(separator)));
        }
        self.need(")")?;
        Ok(Expr::Aggregate(function, distinct, Box::new(arg)))
    }
    fn expr(&mut self, min: u8) -> Result<Expr, Error> {
        let op = self.word().to_string();
        let mut left = if self.take("(") {
            let v = if self.take("select") {
                Expr::Scalar(Box::new(self.select()?))
            } else {
                self.expr(0)?
            };
            self.need(")")?;
            v
        } else if self.word() == "date"
            && matches!(
                self.tokens.get(self.at + 1),
                Some(Token::Literal(Value::Text(_)))
            )
        {
            self.at += 1;
            Expr::Cast(Box::new(self.expr(8)?), "date".into())
        } else if self.take("exists") {
            self.need("(")?;
            self.need("select")?;
            let q = self.select()?;
            self.need(")")?;
            Expr::Exists(Box::new(q))
        } else if self.take("case") {
            let base = if self.word() == "when" {
                None
            } else {
                Some(Box::new(self.expr(0)?))
            };
            let mut branches = vec![];
            self.need("when")?;
            loop {
                let test = self.expr(0)?;
                self.need("then")?;
                branches.push((test, self.expr(0)?));
                if !self.take("when") {
                    break;
                }
            }
            let fallback = if self.take("else") {
                self.expr(0)?
            } else {
                Expr::Literal(Value::Null)
            };
            self.need("end")?;
            Expr::Case(base, branches, Box::new(fallback))
        } else if self.take("null") {
            Expr::Literal(Value::Null)
        } else if matches!(op.as_str(), "+" | "-" | "not") {
            self.at += 1;
            let prec = if op == "not" { 3 } else { 8 };
            Expr::Unary(op, Box::new(self.expr(prec)?))
        } else if let Some(Token::Literal(v)) = self.tokens.get(self.at) {
            self.at += 1;
            Expr::Literal(v.clone())
        } else {
            let name = self.ident()?;
            if self.take("(") {
                self.function(name)?
            } else if self.take(".") {
                Expr::Qualified(name, self.ident()?)
            } else {
                Expr::Column(name)
            }
        };
        loop {
            if self.take("::") {
                let ty = match self.ident()?.as_str() {
                    "int2" | "int4" | "int8" | "integer" | "bigint" | "int" => "integer",
                    "float4" | "float8" | "real" => "real",
                    "text" | "varchar" => "text",
                    _ => return Err(unsupported("cast target type")),
                };
                left = Expr::Cast(Box::new(left), ty.into());
                continue;
            }
            let prec = match self.word() {
                "or" => 1,
                "and" => 2,
                "=" | "==" | "!=" | "<>" | "is" | "between" | "in" | "not" | "like" => 3,
                "<" | ">" | "<=" | ">=" => 4,
                "<<" | ">>" => 5,
                "+" | "-" => 6,
                "*" | "/" | "%" => 7,
                _ => break,
            };
            if prec < min {
                break;
            }
            let negate = self.take("not");
            let op = self.word().to_owned();
            if negate && self.take("null") {
                left = Expr::IsNull(Box::new(left), true);
                continue;
            }
            if negate && !matches!(op.as_str(), "between" | "in" | "like") {
                return Err(unsupported("infix NOT operator"));
            }
            self.at += 1;
            if op == "in" {
                if !self.take("(") {
                    let table = self.ident()?;
                    let query = Statement::Select {
                        table: Some((table, None)),
                        distinct: false,
                        not_indexed: false,
                        columns: None,
                        joins: vec![],
                        filter: None,
                        group: vec![],
                        having: None,
                        order: vec![],
                        limit: None,
                    };
                    left = Expr::InQuery(Box::new(left), Box::new(query));
                    if negate {
                        left = Expr::Unary("not".into(), Box::new(left));
                    }
                    continue;
                }
                if self.take("select") {
                    let q = self.select()?;
                    self.need(")")?;
                    left = Expr::InQuery(Box::new(left), Box::new(q));
                } else {
                    let list = if self.take(")") {
                        vec![]
                    } else {
                        let list = self.list(|p| p.expr(0))?;
                        self.need(")")?;
                        list
                    };
                    left = Expr::In(Box::new(left), list);
                }
            } else if op == "is" {
                let negated = self.take("not");
                self.need("null")?;
                left = Expr::IsNull(Box::new(left), negated);
            } else if op == "between" {
                let low = self.expr(4)?;
                self.need("and")?;
                left = Expr::Between(Box::new(left), Box::new(low), Box::new(self.expr(4)?));
            } else {
                left = Expr::Binary(op, Box::new(left), Box::new(self.expr(prec + 1)?));
            }
            if negate {
                left = Expr::Unary("not".into(), Box::new(left));
            }
        }
        Ok(left)
    }
    fn select(&mut self) -> Result<Statement, Error> {
        let mut stmt = self.select_core()?;
        while matches!(self.word(), "union" | "intersect" | "except") {
            let mut op = self.ident()?;
            if op == "union" && self.take("all") {
                op.push_str(" all");
            }
            self.need("select")?;
            let right = self.select_core()?;
            stmt = Statement::Compound(Box::new(stmt), op, Box::new(right));
        }
        Ok(stmt)
    }
    fn source(
        &mut self,
        derived: &mut Vec<(String, Statement)>,
    ) -> Result<(String, Option<String>), Error> {
        let name = if self.take("(") {
            self.need("select")?;
            let name = format!("\0derived{}", self.at);
            let stmt = self.select()?;
            self.need(")")?;
            derived.push((name.clone(), stmt));
            name
        } else {
            self.ident()?
        };
        let alias = self.alias()?;
        if name.starts_with('\0') && self.take("(") {
            let names = self.list(Self::ident)?;
            self.need(")")?;
            let (internal, q) = derived.pop().unwrap();
            derived.push((internal, Statement::Rename(names, Box::new(q))));
        }
        Ok((name, alias))
    }
    fn from_clause(
        &mut self,
        derived: &mut Vec<(String, Statement)>,
        joins: &mut Vec<Join>,
    ) -> Result<(String, Option<String>), Error> {
        let grouped = self.word() == "("
            && !matches!(self.tokens.get(self.at + 1), Some(Token::Word(w)) if w == "select");
        let first = if grouped {
            self.need("(")?;
            let source = self.from_clause(derived, joins)?;
            self.need(")")?;
            source
        } else {
            self.source(derived)?
        };
        loop {
            let left = self.take("left");
            if left {
                self.take("outer");
            }
            if left || self.take("inner") || self.take("cross") {
                self.need("join")?;
            } else if !self.take("join") && !self.take(",") {
                break;
            }
            let (table, alias) = self.source(derived)?;
            joins.push(Join {
                table,
                alias,
                left,
                on: if self.take("on") {
                    Some(self.expr(0)?)
                } else {
                    None
                },
            });
        }
        Ok(first)
    }
    fn select_core(&mut self) -> Result<Statement, Error> {
        let distinct = self.take("distinct");
        if !distinct {
            self.take("all");
        }
        let columns = if self.take("*") {
            None
        } else {
            Some(self.list(|p| {
                let expr = p.expr(0)?;
                let alias = p.alias()?;
                Ok((expr, alias))
            })?)
        };
        let mut derived = vec![];
        let mut joins = Vec::new();
        let table = if self.take("from") {
            Some(self.from_clause(&mut derived, &mut joins)?)
        } else {
            None
        };
        let not_indexed = table.is_some() && joins.is_empty() && self.take("not");
        if not_indexed {
            self.need("indexed")?;
        }
        let filter = if self.take("where") {
            Some(self.expr(0)?)
        } else {
            None
        };
        let group = if self.take("group") {
            self.need("by")?;
            self.list(|p| p.expr(0))?
        } else {
            vec![]
        };
        let having = if self.take("having") {
            Some(self.expr(0)?)
        } else {
            None
        };
        let order = if self.take("order") {
            self.need("by")?;
            self.list(|p| {
                let v = p.expr(0)?;
                let desc = p.take("desc");
                if !desc {
                    p.take("asc");
                }
                Ok((v, desc))
            })?
        } else {
            vec![]
        };
        let limit = if self.take("limit") {
            let n = self.signed_integer()?;
            if self.take(",") {
                Some((self.signed_integer()?, n))
            } else {
                Some((
                    n,
                    if self.take("offset") {
                        self.signed_integer()?
                    } else {
                        0
                    },
                ))
            }
        } else {
            None
        };
        let stmt = Statement::Select {
            not_indexed,
            distinct,
            columns,
            table,
            joins,
            group,
            having,
            limit,
            filter,
            order,
        };
        Ok(if derived.is_empty() {
            stmt
        } else {
            Statement::Derived(derived, Box::new(stmt))
        })
    }
    fn signed_integer(&mut self) -> Result<i64, Error> {
        let negative = self.take("-");
        let Some(Token::Literal(Value::Integer(n))) = self.tokens.get(self.at) else {
            return Err(unsupported("nonliteral LIMIT or OFFSET"));
        };
        self.at += 1;
        Ok(if negative { -*n } else { *n })
    }
    fn create_table(&mut self) -> Result<Statement, Error> {
        self.need("table")?;
        let name = self.ident()?;
        self.need("(")?;
        let columns = self.list(|p| {
            if matches!(
                p.word(),
                "constraint" | "primary" | "foreign" | "unique" | "check"
            ) {
                return Err(unsupported("table constraint"));
            }
            let col = p.ident()?;
            let ty = if matches!(
                p.word(),
                "integer" | "int" | "text" | "varchar" | "real" | "float" | "numeric"
            ) {
                p.ident()?
            } else {
                String::new()
            };
            if ty == "varchar" && p.take("(") {
                if !matches!(p.tokens.get(p.at),Some(Token::Literal(Value::Integer(n))) if *n>=0) {
                    return Err(unsupported("VARCHAR length expression"));
                }
                p.at += 1;
                p.need(")")?;
            }
            let primary_key = p.take("primary");
            if primary_key {
                p.need("key")?;
                if ty != "integer" {
                    return Err(unsupported("non-rowid primary key"));
                }
            }
            Ok(Column {
                name: col,
                ty,
                primary_key,
                unique: p.take("unique"),
            })
        })?;
        self.need(")")?;
        Ok(Statement::Create(name, columns))
    }
    fn statement(&mut self) -> Result<Statement, Error> {
        let stmt = if self.take("set") {
            let name = self.ident()?;
            if !matches!(
                name.as_str(),
                "enable_hashjoin" | "enable_join_reordering" | "enable_indexscan"
            ) {
                return Err(unsupported("session setting"));
            }
            if !self.take("to") {
                self.need("=")?;
            }
            let enabled = if self.take("on") {
                true
            } else {
                self.need("off")?;
                false
            };
            Statement::PlannerSetting(name, enabled)
        } else if self.take("explain") {
            let query = self.statement()?;
            if !matches!(
                query,
                Statement::Select { .. } | Statement::Derived(..) | Statement::Compound(..)
            ) {
                return Err(unsupported("EXPLAIN requires a query"));
            }
            Statement::Explain(Box::new(query))
        } else if self.take("with") {
            let bindings = self.list(|p| {
                let name = p.ident()?;
                p.need("as")?;
                p.need("(")?;
                p.need("select")?;
                let q = p.select()?;
                p.need(")")?;
                Ok((name, q))
            })?;
            self.need("select")?;
            Statement::Derived(bindings, Box::new(self.select()?))
        } else if self.take("begin") || self.take("start") {
            self.take("transaction");
            let serializable = if self.take("isolation") {
                self.need("level")?;
                if self.take("repeatable") {
                    self.need("read")?;
                    false
                } else if self.take("snapshot") {
                    false
                } else {
                    self.need("serializable")?;
                    true
                }
            } else {
                true
            };
            Statement::Begin(serializable)
        } else if self.take("reindex") {
            let name = if self.at == self.tokens.len() || self.word() == ";" {
                None
            } else {
                Some(self.ident()?)
            };
            Statement::Reindex(name)
        } else if self.take("commit") {
            self.take("transaction");
            Statement::Commit
        } else if self.take("rollback") {
            self.take("transaction");
            Statement::Rollback
        } else if self.take("update") {
            let name = self.ident()?;
            self.need("set")?;
            let changes = self.list(|p| {
                let col = p.ident()?;
                p.need("=")?;
                Ok((col, p.expr(0)?))
            })?;
            let filter = if self.take("where") {
                Some(self.expr(0)?)
            } else {
                None
            };
            Statement::Update(name, changes, filter)
        } else if self.take("create") {
            if self.take("trigger") {
                let name = self.ident()?;
                let before = !self.take("after");
                if before {
                    self.take("before");
                }
                let event = self.ident()?;
                if !matches!(event.as_str(), "insert" | "delete" | "update") {
                    return Err(unsupported("trigger event"));
                }
                self.need("on")?;
                let table = self.ident()?;
                self.need("begin")?;
                let mut queries = Vec::new();
                loop {
                    self.need("select")?;
                    queries.push(self.select()?);
                    self.need(";")?;
                    if self.take("end") {
                        break;
                    }
                }
                Statement::CreateTrigger(
                    name,
                    table,
                    Trigger {
                        before,
                        event,
                        queries,
                    },
                )
            } else if self.take("temp") || self.take("temporary") {
                self.need("view")?;
                let name = self.ident()?;
                self.need("as")?;
                self.need("select")?;
                Statement::TempView(name, Box::new(self.select()?))
            } else if self.take("view") {
                let name = self.ident()?;
                self.need("as")?;
                self.need("select")?;
                Statement::View(name, Box::new(self.select()?))
            } else if self.word() == "table" {
                self.create_table()?
            } else {
                let unique = self.take("unique");
                self.need("index")?;
                let name = self.ident()?;
                self.need("on")?;
                let table = self.ident()?;
                self.need("(")?;
                let columns = self.list(|p| {
                    let name = p.ident()?;
                    let desc = p.take("desc");
                    if !desc {
                        p.take("asc");
                    }
                    Ok((name, desc))
                })?;
                self.need(")")?;
                Statement::CreateIndex {
                    name,
                    table,
                    unique,
                    columns,
                }
            }
        } else if matches!(self.word(), "insert" | "replace") {
            let replace = if self.take("insert") {
                if self.take("or") {
                    self.need("replace")?;
                    true
                } else {
                    false
                }
            } else {
                self.need("replace")?;
                true
            };
            self.need("into")?;
            let name = self.ident()?;
            let columns = if self.take("(") {
                let v = self.list(Self::ident)?;
                self.need(")")?;
                Some(v)
            } else {
                None
            };
            let source = if self.take("select") {
                InsertSource::Select(Box::new(self.select()?))
            } else {
                self.need("values")?;
                InsertSource::Values(self.list(|p| {
                    p.need("(")?;
                    let v = p.list(|p| p.expr(0))?;
                    p.need(")")?;
                    Ok(v)
                })?)
            };
            let stmt = Statement::Insert(name, columns, source);
            if replace {
                Statement::Replace(Box::new(stmt))
            } else {
                stmt
            }
        } else if self.take("select") {
            self.select()?
        } else if self.take("delete") {
            self.need("from")?;
            let name = self.ident()?;
            let filter = if self.take("where") {
                Some(self.expr(0)?)
            } else {
                None
            };
            Statement::Delete(name, filter)
        } else if self.take("drop") {
            let index = self.take("index");
            let trigger = self.take("trigger");
            let view = !index && !trigger && self.take("view");
            if !index && !view && !trigger {
                self.need("table")?;
            }
            let if_exists = self.take("if");
            if if_exists {
                self.need("exists")?;
            }
            let name = self.ident()?;
            if trigger {
                Statement::DropTrigger(name, if_exists)
            } else if index {
                Statement::DropIndex(name, if_exists)
            } else if view {
                Statement::DropView(name, if_exists)
            } else {
                Statement::Drop(name, if_exists)
            }
        } else {
            return Err(unsupported("statement type"));
        };
        self.take(";");
        if self.at != self.tokens.len() {
            return Err(unsupported(match self.word() {
                "cross" | "join" | "inner" | "left" | "right" | "full" | "natural" => "join",
                "group" => "GROUP BY",
                "having" => "HAVING",
                "union" | "intersect" | "except" => "compound query",
                _ => "trailing SQL clause or expression",
            }));
        }
        Ok(stmt)
    }
}

pub(crate) fn parse(sql: &str) -> Result<Statement, Error> {
    parse_params(sql, &[])
}

pub(crate) fn parse_params(sql: &str, params: &[Value]) -> Result<Statement, Error> {
    Parser {
        tokens: lex(sql, params)?,
        at: 0,
    }
    .statement()
}

// Skip quoted strings, quoted identifiers and line comments when finding statement and parameter boundaries.
pub fn split_statements(sql: &str) -> (Vec<&str>, usize) {
    let b = sql.as_bytes();
    let (mut i, mut start, mut max) = (0, 0, 0);
    let mut parts = vec![];
    let mut prefix = Vec::new();
    let mut trigger_depth = 0usize;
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
            c if c.is_ascii_alphabetic() || c == b'_' => {
                let begin = i;
                while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                    i += 1;
                }
                let word = &sql[begin..i];
                if prefix.len() < 2 {
                    prefix.push(word);
                }
                let trigger = prefix.len() == 2
                    && prefix[0].eq_ignore_ascii_case("create")
                    && prefix[1].eq_ignore_ascii_case("trigger");
                if trigger {
                    if word.eq_ignore_ascii_case("begin") || word.eq_ignore_ascii_case("case") {
                        trigger_depth += 1;
                    }
                    if word.eq_ignore_ascii_case("end") {
                        trigger_depth = trigger_depth.saturating_sub(1);
                    }
                }
            }
            b';' if trigger_depth == 0 => {
                prefix.clear();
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
