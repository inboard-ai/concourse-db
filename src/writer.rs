//! Admit one complete transaction at a time. A cancelled waiter never owns work.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::time::Duration;

use tokio::sync::Semaphore;
use tokio::time::{Instant, timeout_at};

use crate::{Connection, Error, Handle};

const MAX_PENDING: usize = 64;
const WAIT: Duration = Duration::from_secs(1);

pub(crate) struct Queue {
    admitted: Semaphore,
    writer: Semaphore,
}

impl Default for Queue {
    fn default() -> Self {
        Self {
            admitted: Semaphore::new(MAX_PENDING + 1),
            writer: Semaphore::new(1),
        }
    }
}

// All file paths passed here were canonicalized by open_local. Remember the
// raw database too so converting a managed Handle through Arc preserves its settings.
struct Registered {
    database: Weak<libsql::Database>,
    path: Option<Arc<std::path::Path>>,
    writer: Arc<Queue>,
}

impl Handle {
    pub(crate) fn from_database(
        db: Arc<libsql::Database>,
        local: Option<Arc<std::path::Path>>,
    ) -> Self {
        static REGISTERED: LazyLock<Mutex<HashMap<usize, Registered>>> =
            LazyLock::new(Mutex::default);
        let mut entries = REGISTERED.lock().unwrap_or_else(|e| e.into_inner());
        entries.retain(|_, r| r.database.strong_count() > 0);
        let id = Arc::as_ptr(&db) as usize;
        if let Some(entry) = entries.get(&id) {
            return Self {
                db,
                local: entry.path.clone(),
                writer: entry.writer.clone(),
            };
        }
        let writer = local
            .as_ref()
            .and_then(|path| {
                entries
                    .values()
                    .find(|r| r.path.as_ref() == Some(path))
                    .map(|r| r.writer.clone())
            })
            .unwrap_or_default();
        entries.insert(
            id,
            Registered {
                database: Arc::downgrade(&db),
                path: local.clone(),
                writer: writer.clone(),
            },
        );
        Self { db, local, writer }
    }
}

/// Evidence that this callback holds the writer permit and has begun a transaction.
pub struct WriteTransaction<'a>(&'a Connection);

impl std::ops::Deref for WriteTransaction<'_> {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        self.0
    }
}

impl Handle {
    /// Run the callback once, after admission. An expired waiter never runs.
    pub async fn write<T, E>(
        &self,
        work: impl AsyncFnOnce(&WriteTransaction<'_>) -> Result<T, E>,
    ) -> Result<T, E>
    where
        E: From<Error>,
    {
        self.write_then(work, |_| {}).await
    }

    /// Run a transaction, then publish its committed result before admitting the next writer.
    /// Publication is synchronous and infallible. Use it only to update local authority
    /// that another admitted writer must see; perform notifications and I/O after returning.
    pub async fn write_then<T, E>(
        &self,
        work: impl AsyncFnOnce(&WriteTransaction<'_>) -> Result<T, E>,
        committed: impl FnOnce(&T),
    ) -> Result<T, E>
    where
        E: From<Error>,
    {
        let deadline = Instant::now() + WAIT;
        let _admitted = self
            .writer
            .admitted
            .try_acquire()
            .map_err(|_| Error::Busy)?;
        let _writer = timeout_at(deadline, self.writer.writer.acquire())
            .await
            .map_err(|_| Error::Busy)?
            .map_err(|_| Error::Busy)?;
        let conn = self.connect()?;
        loop {
            if Instant::now() >= deadline {
                return Err(Error::Busy.into());
            }
            match conn.execute_batch("BEGIN IMMEDIATE").await {
                Ok(()) => break,
                Err(error) if contended(&error) => {
                    tokio::time::sleep_until(
                        deadline.min(Instant::now() + Duration::from_millis(10)),
                    )
                    .await;
                }
                Err(error) => return Err(error.into()),
            }
        }
        if Instant::now() >= deadline {
            conn.execute_batch("ROLLBACK").await?;
            return Err(Error::Busy.into());
        }
        // The callback only borrows the connection. Dropping this future also
        // drops its private connection before the writer permit is released.
        match work(&WriteTransaction(&conn)).await {
            Ok(value) => {
                if let Err(error) = conn.execute_batch("COMMIT").await {
                    // Only report a definite refusal if SQLite confirms rollback.
                    if contended(&error) {
                        conn.execute_batch("ROLLBACK").await?;
                        return Err(Error::Busy.into());
                    }
                    return Err(error.into());
                }
                committed(&value);
                Ok(value)
            }
            Err(error) => {
                conn.execute_batch("ROLLBACK").await?;
                Err(error)
            }
        }
    }
}

fn contended(error: &Error) -> bool {
    match error {
        Error::Libsql(
            libsql::Error::SqliteFailure(code, _) | libsql::Error::RemoteSqliteFailure(code, _, _),
        ) => matches!(
            code & 0xff,
            libsql::ffi::SQLITE_BUSY | libsql::ffi::SQLITE_LOCKED
        ),
        _ => false,
    }
}

#[cfg(test)]
mod tests;
