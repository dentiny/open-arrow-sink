use open_arrow_sink_core::{ParallelSink, Sink, WriteMode};
use open_arrow_sink_lance::{LanceDatasetSink, Url};
use open_arrow_sink_test_support::{
    int64_batch, memory_warehouse, unordered_options, url, write_batches,
};
use std::num::NonZeroUsize;

async fn fixture() -> (LanceDatasetSink, Url) {
    let storage = memory_warehouse();
    let uri = url(&storage, "retry/");
    let sink = LanceDatasetSink::new(storage);
    write_batches(
        &sink,
        uri.clone(),
        &[int64_batch("id", vec![None])],
        unordered_options(),
    )
    .await;
    (sink, uri)
}

async fn check(sink: &LanceDatasetSink, uri: &Url, version: u64, rows: usize) {
    let ds = sink
        .dataset_builder(uri.clone())
        .unwrap()
        .load()
        .await
        .unwrap();
    assert_eq!(ds.version_id(), version);
    assert_eq!(ds.count_rows(None).await.unwrap(), rows);
    let txn = ds.read_transaction().await.unwrap().unwrap();
    assert!(
        txn.transaction_properties
            .unwrap()
            .contains_key(lance_idempotent_commit::APPEND_KEY)
    );
}

#[tokio::test]
async fn retry_across_partitions_and_other_commits() {
    let (sink, uri) = fixture().await;
    let a = sink.clone().with_commit_key("A");
    let b = sink.clone().with_commit_key("B");
    let options = unordered_options().with_mode(WriteMode::Append);
    let rows = int64_batch("id", vec![Some(1), None, Some(2), Some(1)]);
    let mut session = a
        .open_writers(
            uri.clone(),
            rows.schema(),
            options.clone(),
            NonZeroUsize::new(2).unwrap(),
        )
        .await
        .unwrap();
    session.writers[0].write(rows.slice(0, 2)).await.unwrap();
    session.writers[1].write(rows.slice(2, 2)).await.unwrap();
    let mut outputs = Vec::new();
    for mut writer in session.writers {
        outputs.push(writer.finish().await.unwrap());
    }
    session.committer.commit(outputs).await.unwrap();
    check(&a, &uri, 2, 5).await;
    write_batches(
        &b,
        uri.clone(),
        std::slice::from_ref(&rows),
        options.clone(),
    )
    .await;
    check(&b, &uri, 3, 9).await;
    let retry = sink.with_commit_key("A");
    write_batches(
        &retry,
        uri.clone(),
        &[int64_batch("id", vec![None, Some(2), Some(1), Some(1)])],
        options.clone(),
    )
    .await;
    check(&retry, &uri, 3, 9).await;

    // The caller owns input identity. The sink does not inspect rows.
    write_batches(
        &retry,
        uri.clone(),
        &[int64_batch("id", vec![None, Some(99)])],
        options,
    )
    .await;
    check(&retry, &uri, 3, 9).await;
}

#[tokio::test]
async fn concurrent_attempts_converge() {
    let (sink, uri) = fixture().await;
    let sink = sink.with_commit_key("same");
    let batch = int64_batch("id", vec![None, Some(1)]);
    let options = unordered_options().with_mode(WriteMode::Append);
    // Open both writers before publication so this also covers a late duplicate.
    let open = || sink.open(uri.clone(), batch.schema(), options.clone());
    let (a, b) = tokio::join!(open(), open());
    let (mut a, mut b) = (a.unwrap(), b.unwrap());
    a.write(batch.clone()).await.unwrap();
    b.write(batch).await.unwrap();
    let (first, second) = tokio::join!(a.commit(), b.commit());
    let mut counts = [
        first.unwrap().rows_committed,
        second.unwrap().rows_committed,
    ];
    counts.sort_unstable();
    assert_eq!(counts, [0, 2]);
    check(&sink, &uri, 2, 3).await;
}

#[tokio::test]
async fn missing_key_keeps_independent_writes_and_blank_key_fails() {
    let (sink, uri) = fixture().await;
    let batch = int64_batch("id", vec![None, Some(1)]);
    let options = unordered_options().with_mode(WriteMode::Append);
    for _ in 0..2 {
        write_batches(
            &sink,
            uri.clone(),
            std::slice::from_ref(&batch),
            options.clone(),
        )
        .await;
    }
    let ds = sink
        .dataset_builder(uri.clone())
        .unwrap()
        .load()
        .await
        .unwrap();
    assert_eq!(ds.count_rows(None).await.unwrap(), 5);
    assert!(
        sink.with_commit_key("  ")
            .open(uri, batch.schema(), options)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn indexed_retry_skips_staging_and_index_creation() {
    use lance::index::DatasetIndexExt;
    use open_arrow_sink_core::{IndexSpec, IndexType};
    let storage = memory_warehouse();
    let uri = url(&storage, "indexed/");
    let sink = LanceDatasetSink::new(storage.clone()).with_commit_key("batch-1");
    let batch = int64_batch("id", vec![Some(1), Some(2), Some(3)]);
    write_batches(
        &sink,
        uri.clone(),
        std::slice::from_ref(&batch),
        unordered_options(),
    )
    .await;
    let options = unordered_options()
        .with_mode(WriteMode::Append)
        .with_indexes(vec![IndexSpec::new("id", IndexType::Scalar)]);
    write_batches(
        &sink,
        uri.clone(),
        std::slice::from_ref(&batch),
        options.clone(),
    )
    .await;
    let path = storage.path(&uri).unwrap();
    let before = storage.list(&path).await.unwrap().len();
    let mut writer = sink
        .open(uri.clone(), batch.schema(), options)
        .await
        .unwrap();
    writer.write(batch).await.unwrap();
    assert_eq!(writer.commit().await.unwrap().rows_committed, 0);
    assert_eq!(storage.list(&path).await.unwrap().len(), before);
    check(&sink, &uri, 2, 6).await;
    let ds = sink.dataset_builder(uri).unwrap().load().await.unwrap();
    assert_eq!(ds.load_indices().await.unwrap().len(), 1);
}
