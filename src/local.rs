//! Open on-disk databases in WAL mode before exposing them to callers.

use std::path::Path;
use std::sync::Arc;

use crate::{Connection, Error, Handle, Result};

impl Handle {
    /// Open a local file and verify WAL mode before any application work starts.
    pub async fn open_local(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        if path == Path::new(":memory:") {
            return Ok(Self::new(libsql::Builder::new_local(path).build().await?));
        }
        // Opening creates the file, so even a previously absent file or a
        // symlink to it has a canonical identity for the lifetime of this handle.
        let raw = libsql::Builder::new_local(path).build().await?.connect()?;
        configure(&raw).await?;
        let path = path.canonicalize()?;
        let mode = journal_mode(&raw, "PRAGMA journal_mode").await?;
        if mode.as_deref() != Some("wal") {
            let mode = journal_mode(&raw, "PRAGMA journal_mode=WAL").await?;
            if mode.as_deref() != Some("wal") {
                return Err(Error::JournalMode(mode));
            }
        }
        let db = libsql::Builder::new_local(&path).build().await?;
        Ok(Self {
            db: Arc::new(db),
            local: Some(path.into()),
        })
    }
}

async fn journal_mode(conn: &libsql::Connection, pragma: &str) -> Result<Option<String>> {
    let mut rows = conn.query(pragma, ()).await?;
    Ok(rows.next().await?.map(|row| row.get(0)).transpose()?)
}

impl Connection {
    /// The public handle opens synchronously. Configure a local connection once,
    /// before exposing its first statement, including concurrent callers.
    pub(super) async fn ready(&self) -> Result<&libsql::Connection> {
        if let Some(local) = &self.local {
            local.get_or_try_init(|| configure(&self.raw)).await?;
        }
        Ok(&self.raw)
    }
}

async fn configure(conn: &libsql::Connection) -> Result<()> {
    conn.execute_batch("PRAGMA busy_timeout=50; PRAGMA synchronous=NORMAL")
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn settings(conn: &Connection) -> (String, i64, i64) {
        let mode = conn
            .query("PRAGMA journal_mode", &[])
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .unwrap()
            .get(0)
            .unwrap();
        let sync = conn
            .query("PRAGMA synchronous", &[])
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .unwrap()
            .get(0)
            .unwrap();
        let busy = conn
            .query("PRAGMA busy_timeout", &[])
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .unwrap()
            .get(0)
            .unwrap();
        (mode, sync, busy)
    }

    #[tokio::test]
    async fn every_file_connection_inherits_the_settings_and_committed_data_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.db");
        {
            let db = Handle::open_local(&path).await.unwrap();
            let first = db.connect().unwrap();
            let second = db.connect().unwrap();
            let expected = ("wal".to_string(), 1, 50);
            assert_eq!(settings(&first).await, expected);
            assert_eq!(settings(&second).await, expected);
            first
                .execute_batch(
                    "CREATE TABLE saved(value); INSERT INTO saved VALUES (42); BEGIN IMMEDIATE",
                )
                .await
                .unwrap();
            first
                .execute("INSERT INTO saved VALUES (99)", &[])
                .await
                .unwrap();
            let value = second
                .query("SELECT sum(value) FROM saved", &[])
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .unwrap()
                .get::<i64>(0)
                .unwrap();
            assert_eq!(value, 42);
            first.execute_batch("ROLLBACK").await.unwrap();
        }
        let db = Handle::open_local(&path).await.unwrap();
        let conn = db.connect().unwrap();
        assert_eq!(settings(&conn).await, ("wal".into(), 1, 50));
        let row = conn
            .query("PRAGMA integrity_check", &[])
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.get::<String>(0).unwrap(), "ok");
        let row = conn
            .query("SELECT sum(value) FROM saved", &[])
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.get::<i64>(0).unwrap(), 42);
    }

    #[tokio::test]
    async fn memory_database_retains_native_defaults() {
        let db = Handle::open_local(":memory:").await.unwrap();
        let native = Handle::new(
            libsql::Builder::new_local(":memory:")
                .build()
                .await
                .unwrap(),
        );
        let observed = settings(&db.connect().unwrap()).await;
        assert_eq!(observed.0, "memory");
        assert_eq!(observed, settings(&native.connect().unwrap()).await);
    }
}
