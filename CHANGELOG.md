# Changelog

## Unreleased

## 0.7.1 - 2026-12-27

- Add optional commit keys for retryable Lance appends (#274). Reuse a key only for the same logical append.
- Skip fragment staging for known replays and count new rows only for the winning writer.
- Keep OpenDAL 0.59 on the 0.7 release line.

## 0.7.0 - 2026-12-26

- Move to Arrow and Parquet 59, DataFusion 55 and Lance 15.
- Temporarily remove the top-level Iceberg feature. The adapter stays in the workspace pending an Arrow 59 release of the Iceberg SDK.

## 0.6.6 - 2026-12-01

- Retry all HTTP 409 responses through the configured retry policy.
- Release all seven public workspace crates with aligned internal dependency requirements.

## 0.6.5 - 2026-11-24

- Correct the parallel-writer regression test to expect abort to report a remaining in-flight write failure while still stopping both writers.

- Release all seven public workspace crates with aligned internal dependency requirements.

- Distinguish blob payload bytes (`open-arrow-sink:blob=bytes`) from source URIs (`uri`), validate their Arrow types, and retain legacy `true` inference. Consume input annotations when converting to native Blob fields so materialized binary reads do not retain stale URI instructions. DownloadBlobLayer emits `uri`; ingest/reference policy remains configurable. Enable absolute external URIs when Reference is explicitly selected.

- Accept blob-marked Binary and BinaryView payloads alongside LargeBinary, preserving slices, nulls and arbitrary bytes while normalizing to Lance's logical blob data type.

## 0.6.4 - 2026-11-20

- Release all 7 public workspace crates at 0.6.4 with matching internal dependency requirements.
- No source changes since 0.6.3.

## 0.6.3 - 2026-11-19

- Share one prepared Lance dataset across fragment writers to avoid repeated dataset preparation.
- Release all 7 public workspace crates at 0.6.3 with matching internal dependency requirements.

## 0.6.2 - 2026-11-19

- Allow Lance overwrite to recover destinations containing uncommitted files without a manifest. Preserve Create/Append validation and propagate other dataset errors.
- Release all 7 public workspace crates at 0.6.2 with matching internal dependency requirements.

## 0.6.1 - 2026-11-19

- Support skipping missing Lance source blobs with explicit failure reporting and download metrics.
- Release all 7 public workspace crates at 0.6.1 with matching internal dependency requirements.

## 0.6.0 - 2026-11-18

- Configure a global per-read `io_request_size` for blob network reads.
- Drive accepted parallel writes in writer-owned background tasks, preserving at most one accepted batch per physical writer; nonempty parallel writes now require the application's Tokio runtime.
- Forward unordered Lance blob downloads in completion order while retaining bounded in-flight downloads.
- Reuse single-row blob payload buffers and avoid an intermediate network buffer copy.
- Release all 7 public workspace crates at 0.6.0 with matching internal dependency requirements.

## 0.5.1 - 2026-11-18

- Replace UnorderedWriteLayer with ParallelIngestionLayer for fixed or metadata-driven writer concurrency.
- Expose input size hints and ingestion plans, coordinating automatic writer counts with target file sizes.
- Release all 7 public workspace crates at 0.5.1 with matching internal dependency requirements.

## 0.5.0 - 2026-11-18

- Handle media sources and inline data URLs in the default storage downloader.
- Add DownloadContext::with_source_storage so credential adapters can reuse the default downloader's HTTP dispatch, chunking, metrics, and request budget.
- Add workspace Rust and TOML lint targets.
- Release all seven public workspace crates at 0.5.0 with matching internal dependency requirements.

## 0.4.0 - 2026-11-17

- Remove blob download byte limits.
- Honor HTTP `Retry-After` using released OpenDAL APIs, removing the Git dependency patches.
- Release all seven public workspace crates at 0.4.0 with matching internal dependency requirements.

## 0.3.0 - 2026-11-17

- Add `SinkExt::write_all` to consume complete batch streams, commit at EOF, and abort on input or write errors.
- Return `CommitSummary` from writers, session committers, and `write_all`, including actual committed rows and failed blob row counts. Custom implementations must return or forward the summary.
- Support nested URL fields in `DownloadBlobLayer`.
- Add `Storage::for_url` to bind an existing OpenDAL operator to a target URL.
- Preserve missing-object error classification and classify invalid Lance compression paths as configuration errors.
- Simplify destination resolution, operation observation, blob materialization, and backend writer internals; expand shared conformance and round-trip test coverage.
- Release all seven public workspace crates at 0.3.0 with matching internal dependency requirements.

## 0.2.0 - 2026-11-16

- Download S3 blobs whose URLs include MD5 metadata query parameters.
- Replace positional return tuples with named result structs.
- Release all public workspace crates at 0.2.0 with matching internal dependency requirements; retain Arrow 58, Lance 14.0.3, and OpenDAL 0.59.5 compatibility.

## 0.1.1

- Update the Lance crate family to 14.0.3.
- Require OpenDAL 0.59.5 and object_store_opendal 0.60.5 for shared storage.
- Release the workspace together with matching internal dependency requirements.

## 0.1.0

Initial release of the Arrow RecordBatch sink workspace:

- Shared sink, writer, session, and commit contracts.
- OpenDAL storage with optional AWS, GCP, and Azure support.
- Composable write layers for concurrency, metrics, schema adaptation, and blobs.
- Parquet directory, Iceberg append, and Lance dataset backends.
- A facade crate with opt-in backend, cloud, and Parquet codec features.
