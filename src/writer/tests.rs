use super::*;
use tokio::sync::oneshot;

async fn fixture() -> (tempfile::TempDir, Handle) {
    let temp = tempfile::tempdir().unwrap();
    let handle = Handle::open_local(temp.path().join("test.db"))
        .await
        .unwrap();
    handle
        .connect()
        .unwrap()
        .execute_batch("CREATE TABLE entries (value INTEGER)")
        .await
        .unwrap();
    (temp, handle)
}

async fn count(db: &Handle) -> i64 {
    db.connect()
        .unwrap()
        .query("SELECT count(*) FROM entries", &[])
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap()
}

#[tokio::test]
async fn returned_error_rolls_back_the_entire_callback() {
    let (_temp, db) = fixture().await;
    let error = db
        .write(async |tx| {
            tx.execute_batch("INSERT INTO entries VALUES (1)").await?;
            tx.execute_batch("INSERT INTO missing VALUES (2)").await
        })
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Libsql(_)));
    assert_eq!(count(&db).await, 0);
}

#[tokio::test]
async fn timed_out_waiter_never_writes_and_cancellation_releases_writer() {
    let (_temp, db) = fixture().await;
    let raw: Arc<libsql::Database> = db.clone().into();
    let other = Handle::from(raw);
    let (entered, inside) = oneshot::channel();
    let holder = tokio::spawn(async move {
        other
            .write(async |tx| {
                tx.execute_batch("INSERT INTO entries VALUES (1)").await?;
                entered.send(()).unwrap();
                std::future::pending::<crate::Result<()>>().await
            })
            .await
    });
    inside.await.unwrap();
    let error = db
        .write(async |tx| tx.execute_batch("INSERT INTO entries VALUES (2)").await)
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Busy));
    holder.abort();
    assert!(holder.await.unwrap_err().is_cancelled());
    db.write(async |tx| tx.execute_batch("INSERT INTO entries VALUES (3)").await)
        .await
        .unwrap();
    assert_eq!(count(&db).await, 1);
}

#[tokio::test]
async fn independent_file_handles_share_admission_and_other_files_do_not() {
    let (dir, db) = fixture().await;
    let same = Handle::open_local(dir.path().join("./test.db"))
        .await
        .unwrap();
    let unrelated = Handle::open_local(dir.path().join("other.db"))
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&db.writer, &same.writer));
    assert!(!Arc::ptr_eq(&db.writer, &unrelated.writer));
    let all = db
        .writer
        .admitted
        .acquire_many((MAX_PENDING + 1) as u32)
        .await
        .unwrap();
    let denied = same
        .write(async |tx| tx.execute_batch("INSERT INTO entries VALUES (1)").await)
        .await;
    assert!(matches!(denied, Err(Error::Busy)));
    unrelated
        .write(async |tx| tx.execute_batch("CREATE TABLE free(value)").await)
        .await
        .unwrap();
    drop(all);
    assert_eq!(count(&db).await, 0);
}
