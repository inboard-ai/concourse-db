//! Database abstraction traits for the Inboard ecosystem.
//!
//! Defines the [`Database`], [`Connection`], [`Rows`], and [`Row`] traits so
//! that crates like tarmac and helm can be written against a generic database
//! interface. The default implementation wraps libsql.
//!
//! # Example
//!
//! ```ignore
//! use inboard_db::{Connection, Database, params};
//!
//! async fn count_users(db: &impl Database) -> Result<i64, inboard_db::Error> {
//!     let conn = db.connect()?;
//!     let mut rows = conn.query("SELECT COUNT(*) FROM users", &[]).await?;
//!     let row = rows.next().await?.unwrap();
//!     row.get(0)
//! }
//! ```

mod local;
mod value;
mod writer;

pub use writer::WriteTransaction;

use std::path::Path;
use std::sync::Arc;

use tokio::sync::OnceCell;

pub use value::{FromValue, Value};

// ---------------------------------------------------------------------------
// Error
// ---------------------------------------------------------------------------

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("database writer busy")]
    Busy,

    #[error("{0}")]
    Libsql(#[from] libsql::Error),

    #[error("could not resolve the local database path: {0}")]
    LocalPath(#[from] std::io::Error),

    #[error("SQLite did not enable WAL on the local database (reported {0:?})")]
    JournalMode(Option<String>),

    #[error("column type mismatch at index {index}: {message}")]
    ColumnType { index: usize, message: String },
}

pub type Result<T> = std::result::Result<T, Error>;

// ---------------------------------------------------------------------------
// Traits
// ---------------------------------------------------------------------------

/// A database handle that can create connections. Cheap to clone.
pub trait Database: Clone + Send + Sync + 'static {
    /// Create a new connection to the database.
    fn connect(&self) -> Result<Connection>;
}

/// A database connection that can execute queries.
///
/// This is a concrete type wrapping `libsql::Connection`, not a trait,
/// because the query interface (params, rows, row) is tightly coupled to
/// the underlying driver. The [`Database`] trait provides the pluggable
/// abstraction point.
pub struct Connection {
    raw: libsql::Connection,
    local: Option<OnceCell<()>>,
}

impl Connection {
    /// Execute a statement, returning the number of rows affected.
    pub async fn execute(&self, sql: &str, params: &[Value]) -> Result<u64> {
        let libsql_params: Vec<libsql::Value> = params.iter().map(Into::into).collect();
        Ok(self.ready().await?.execute(sql, libsql_params).await?)
    }

    /// Execute a query, returning an iterator over result rows.
    pub async fn query(&self, sql: &str, params: &[Value]) -> Result<Rows> {
        let libsql_params: Vec<libsql::Value> = params.iter().map(Into::into).collect();
        Ok(Rows(self.ready().await?.query(sql, libsql_params).await?))
    }

    /// Execute multiple statements in a batch.
    pub async fn execute_batch(&self, sql: &str) -> Result<()> {
        let mut batch = self.ready().await?.execute_batch(sql).await?;
        while batch.next_stmt_row().is_some() {}
        Ok(())
    }
}

/// An iterator over query result rows.
pub struct Rows(libsql::Rows);

impl Rows {
    /// Get the next row, or `None` if the result set is exhausted.
    pub async fn next(&mut self) -> Result<Option<Row>> {
        Ok(self.0.next().await?.map(Row))
    }
}

/// A single row from a query result.
pub struct Row(libsql::Row);

impl Row {
    /// Get a column value by index.
    pub fn get<T: FromValue>(&self, idx: usize) -> Result<T> {
        T::from_row(&self.0, idx)
    }
}

// ---------------------------------------------------------------------------
// Handle (shared database newtype)
// ---------------------------------------------------------------------------

/// Shared database handle, cheap to clone.
///
/// All crates in the Inboard ecosystem use this type instead of depending
/// on `libsql::Database` directly.
#[derive(Clone)]
pub struct Handle {
    db: Arc<libsql::Database>,
    writer: Arc<writer::Queue>,
    local: Option<Arc<Path>>,
}

impl Handle {
    /// Wrap an in-memory or remote database. Use [`Self::open_local`] for files.
    pub fn new(db: libsql::Database) -> Self {
        Arc::new(db).into()
    }
}

impl Handle {
    /// Get a connection from the database.
    pub fn connect(&self) -> Result<Connection> {
        Ok(Connection {
            raw: self.db.connect()?,
            local: self.local.as_ref().map(|_| OnceCell::new()),
        })
    }
}

impl Database for Handle {
    fn connect(&self) -> Result<Connection> {
        self.connect()
    }
}

impl From<Arc<libsql::Database>> for Handle {
    fn from(db: Arc<libsql::Database>) -> Self {
        Self::from_database(db, None)
    }
}

impl From<Handle> for Arc<libsql::Database> {
    fn from(h: Handle) -> Self {
        h.db
    }
}

impl std::fmt::Debug for Handle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Handle").field(&"Database(...)").finish()
    }
}

// ---------------------------------------------------------------------------
// params! macro
// ---------------------------------------------------------------------------

/// Construct a parameter list for a query.
///
/// ```ignore
/// use concourse_db::params;
/// let p = params!["hello", 42, some_id.to_string()];
/// ```
#[macro_export]
macro_rules! params {
    ($($val:expr),* $(,)?) => {
        [$($crate::Value::from($val)),*]
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn execute_batch_creates_table() {
        let db = libsql::Builder::new_local(":memory:")
            .build()
            .await
            .unwrap();
        let handle = Handle::new(db);
        let conn = handle.connect().unwrap();

        conn.execute_batch("CREATE TABLE test (id TEXT NOT NULL)")
            .await
            .unwrap();

        conn.execute("INSERT INTO test (id) VALUES (?1)", &params!["hello"])
            .await
            .unwrap();

        let mut rows = conn.query("SELECT id FROM test", &[]).await.unwrap();
        let row = rows.next().await.unwrap().expect("should have a row");
        let val: String = row.get(0).unwrap();
        assert_eq!(val, "hello");
    }
}
