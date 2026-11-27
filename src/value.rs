use crate::Error;
use std::cmp::Ordering;

#[derive(serde::Serialize, serde::Deserialize, Clone, Copy, Debug)]
pub struct Real(f64);

impl Real {
    pub fn sql_text(self) -> String {
        let r = self.0;
        if r == 0.0 {
            return "0.0".into();
        }
        let scientific = format!("{r:.14e}");
        let (mantissa, power) = scientific.split_once('e').unwrap();
        let exponent = power.parse::<i32>().unwrap();
        let mut s = if (-4..15).contains(&exponent) {
            format!("{r:.places$}", places = (14 - exponent) as usize)
        } else {
            mantissa.to_owned()
        };
        if s.contains('.') {
            s.truncate(s.trim_end_matches('0').len());
        }
        if s.ends_with('.') {
            s.push('0');
        }
        if !s.contains('.') {
            s.push_str(".0");
        }
        if !(-4..15).contains(&exponent) {
            s.push_str(&format!("e{exponent:+03}"));
        }
        s
    }

    pub fn get(self) -> f64 {
        self.0
    }
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub enum Value {
    Null,
    Integer(i64),
    Real(Real),
    Text(String),
    Blob(Vec<u8>),
}

fn numeric_prefix(text: &str, real: bool) -> &str {
    let text = text.trim_start_matches(|c: char| c.is_ascii_whitespace());
    let bytes = text.as_bytes();
    let mut end = usize::from(matches!(bytes.first(), Some(b'+' | b'-')));
    let digits = end;
    while bytes.get(end).is_some_and(u8::is_ascii_digit) {
        end += 1;
    }
    let mut has_digits = end > digits;
    if real && bytes.get(end) == Some(&b'.') {
        end += 1;
        let start = end;
        while bytes.get(end).is_some_and(u8::is_ascii_digit) {
            end += 1;
        }
        has_digits |= end > start;
    }
    if !has_digits {
        return "";
    }
    if real && matches!(bytes.get(end), Some(b'e' | b'E')) {
        let exp = end + 1;
        let digits = exp + usize::from(matches!(bytes.get(exp), Some(b'+' | b'-')));
        let mut last = digits;
        while bytes.get(last).is_some_and(u8::is_ascii_digit) {
            last += 1;
        }
        if last > digits {
            end = last;
        }
    }
    &text[..end]
}

impl Value {
    pub fn as_sql_integer(&self) -> Option<i64> {
        Some(match self {
            Self::Null => return None,
            Self::Integer(n) => *n,
            Self::Real(r) => r.get() as i64,
            Self::Blob(bytes) => {
                return Self::Text(String::from_utf8_lossy(bytes).into_owned()).as_sql_integer();
            }
            Self::Text(t) => {
                let prefix = numeric_prefix(t, false);
                if prefix.is_empty() {
                    0
                } else {
                    prefix.parse().unwrap_or_else(|_| {
                        if prefix.starts_with('-') {
                            i64::MIN
                        } else {
                            i64::MAX
                        }
                    })
                }
            }
        })
    }

    pub fn as_sql_real(&self) -> Option<f64> {
        match self {
            Self::Blob(bytes) => Some(
                numeric_prefix(&String::from_utf8_lossy(bytes), true)
                    .parse()
                    .unwrap_or(0.0),
            ),
            Self::Text(t) => Some(numeric_prefix(t, true).parse().unwrap_or(0.0)),
            other => other.number(),
        }
    }

    pub fn real(n: f64) -> Result<Self, Error> {
        if n.is_finite() {
            Ok(Self::Real(Real(n)))
        } else {
            Err(Error::Unsupported("non-finite real value".into()))
        }
    }

    pub(crate) fn number(&self) -> Option<f64> {
        match self {
            Self::Integer(i) => Some(*i as f64),
            Self::Real(r) => Some(r.0),
            _ => None,
        }
    }
}

// Comparing by converting the integer to f64 would merge neighboring large keys.
fn int_real(i: i64, r: f64) -> Ordering {
    if r >= -(i64::MIN as f64) {
        return Ordering::Less;
    }
    if r < i64::MIN as f64 {
        return Ordering::Greater;
    }
    i.cmp(&(r as i64))
        .then_with(|| 0.0_f64.partial_cmp(&r.fract()).unwrap())
}

impl Ord for Value {
    fn cmp(&self, other: &Self) -> Ordering {
        use Value::*;
        match (self, other) {
            (Null, Null) => Ordering::Equal,
            (Null, _) => Ordering::Less,
            (_, Null) => Ordering::Greater,
            (Blob(a), Blob(b)) => a.cmp(b),
            (Blob(_), _) => Ordering::Greater,
            (_, Blob(_)) => Ordering::Less,
            (Text(a), Text(b)) => a.cmp(b),
            (Text(_), _) => Ordering::Greater,
            (_, Text(_)) => Ordering::Less,
            (Integer(a), Integer(b)) => a.cmp(b),
            (Integer(i), Real(r)) => int_real(*i, r.0),
            (Real(r), Integer(i)) => int_real(*i, r.0).reverse(),
            (Real(a), Real(b)) => a.0.partial_cmp(&b.0).unwrap(),
        }
    }
}
impl PartialOrd for Value {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for Value {}

impl std::hash::Hash for Value {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        match self {
            Self::Null => 0u8.hash(state),
            Self::Blob(bytes) => {
                3u8.hash(state);
                bytes.hash(state);
            }
            Self::Text(s) => {
                1u8.hash(state);
                s.hash(state);
            }
            // Equal integers and reals must share a bucket. Eq still distinguishes
            // large adjacent integers which round to the same floating point value.
            numeric => {
                2u8.hash(state);
                let n = numeric.number().unwrap();
                (if n == 0.0 { 0 } else { n.to_bits() }).hash(state);
            }
        }
    }
}
