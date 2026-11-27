use crate::Error;
use std::cmp::Ordering;

#[derive(Clone, Copy, Debug)]
pub struct Real(f64);

impl Real {
    pub fn get(self) -> f64 {
        self.0
    }
}

#[derive(Clone, Debug)]
pub enum Value {
    Null,
    Integer(i64),
    Real(Real),
    Text(String),
}

impl Value {
    pub(crate) fn real(n: f64) -> Result<Self, Error> {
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
