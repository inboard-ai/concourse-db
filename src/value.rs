//! Value types for query parameters and column extraction.

/// A database value used as a query parameter.
#[derive(Debug, Clone)]
pub enum Value {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

// --- Into libsql::Value ---

impl From<&Value> for libsql::Value {
    fn from(v: &Value) -> Self {
        match v {
            Value::Null => libsql::Value::Null,
            Value::Integer(i) => libsql::Value::Integer(*i),
            Value::Real(f) => libsql::Value::Real(*f),
            Value::Text(s) => libsql::Value::Text(s.clone()),
            Value::Blob(b) => libsql::Value::Blob(b.clone()),
        }
    }
}

// --- From Rust types into Value ---

impl From<&str> for Value {
    fn from(s: &str) -> Self {
        Value::Text(s.to_string())
    }
}

impl From<String> for Value {
    fn from(s: String) -> Self {
        Value::Text(s)
    }
}

impl From<&String> for Value {
    fn from(s: &String) -> Self {
        Value::Text(s.clone())
    }
}

impl From<i32> for Value {
    fn from(i: i32) -> Self {
        Value::Integer(i as i64)
    }
}

impl From<i64> for Value {
    fn from(i: i64) -> Self {
        Value::Integer(i)
    }
}

impl From<u32> for Value {
    fn from(i: u32) -> Self {
        Value::Integer(i as i64)
    }
}

impl From<u64> for Value {
    fn from(i: u64) -> Self {
        Value::Integer(i as i64)
    }
}

impl From<f64> for Value {
    fn from(f: f64) -> Self {
        Value::Real(f)
    }
}

impl From<bool> for Value {
    fn from(b: bool) -> Self {
        Value::Integer(b as i64)
    }
}

impl From<Vec<u8>> for Value {
    fn from(b: Vec<u8>) -> Self {
        Value::Blob(b)
    }
}

impl From<&[u8]> for Value {
    fn from(b: &[u8]) -> Self {
        Value::Blob(b.to_vec())
    }
}

impl<T: Into<Value>> From<Option<T>> for Value {
    fn from(opt: Option<T>) -> Self {
        match opt {
            Some(v) => v.into(),
            None => Value::Null,
        }
    }
}

// --- FromValue: extract typed values from a Row ---

/// Extract a typed value from a database row column.
pub trait FromValue: Sized {
    fn from_row(row: &libsql::Row, idx: usize) -> crate::Result<Self>;
}

impl FromValue for String {
    fn from_row(row: &libsql::Row, idx: usize) -> crate::Result<Self> {
        Ok(row.get(idx as i32)?)
    }
}

impl FromValue for i64 {
    fn from_row(row: &libsql::Row, idx: usize) -> crate::Result<Self> {
        Ok(row.get(idx as i32)?)
    }
}

impl FromValue for i32 {
    fn from_row(row: &libsql::Row, idx: usize) -> crate::Result<Self> {
        Ok(row.get::<i64>(idx as i32)? as i32)
    }
}

impl FromValue for f64 {
    fn from_row(row: &libsql::Row, idx: usize) -> crate::Result<Self> {
        Ok(row.get(idx as i32)?)
    }
}

impl FromValue for bool {
    fn from_row(row: &libsql::Row, idx: usize) -> crate::Result<Self> {
        Ok(row.get::<i64>(idx as i32)? != 0)
    }
}

impl FromValue for Vec<u8> {
    fn from_row(row: &libsql::Row, idx: usize) -> crate::Result<Self> {
        Ok(row.get(idx as i32)?)
    }
}

impl<T: FromValue> FromValue for Option<T> {
    fn from_row(row: &libsql::Row, idx: usize) -> crate::Result<Self> {
        match T::from_row(row, idx) {
            Ok(v) => Ok(Some(v)),
            Err(crate::Error::Libsql(libsql::Error::NullValue)) => Ok(None),
            Err(e) => Err(e),
        }
    }
}
