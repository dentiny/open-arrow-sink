#![cfg(feature = "aws")]

use std::{
    collections::BTreeMap,
    hash::{DefaultHasher, Hash, Hasher},
    num::NonZeroUsize,
    sync::{Arc, Mutex},
    time::Duration,
};

use http::{Method, Request, Response, StatusCode};
use open_arrow_sink_storage::opendal::raw::oio::ReadStream;
use open_arrow_sink_storage::{
    RetryConfig, Storage, StorageConfig,
    opendal::{self, Buffer, HttpBody, HttpTransport, HttpTransporter, Operator, services::S3},
};

#[derive(Default)]
struct Uploads {
    created: usize,
    completed: usize,
    parts: BTreeMap<String, Vec<u64>>,
}

struct MockS3 {
    uploads: Arc<Mutex<Uploads>>,
    code: &'static str,
    failures: usize,
}

fn response(status: u16, body: String) -> Response<HttpBody> {
    let length = body.len() as u64;
    Response::builder()
        .status(status)
        .header("etag", "\"part-etag\"")
        .header("x-amz-request-id", "oci-request")
        .body(HttpBody::new(
            futures::stream::iter([Ok(Buffer::from(body))]),
            Some(length),
        ))
        .unwrap()
}

impl HttpTransport for MockS3 {
    async fn fetch(&self, request: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        let query = request.uri().query().unwrap_or_default();
        let mut uploads = self.uploads.lock().unwrap();
        if request.method() == Method::POST && !query.contains("uploadId=") {
            uploads.created += 1;
            return Ok(response(200, "<InitiateMultipartUploadResult><UploadId>same-upload</UploadId></InitiateMultipartUploadResult>".into()));
        }
        if request.method() == Method::PUT && query.contains("uploadId=") {
            assert!(query.contains("uploadId=same-upload"));
            let part = url::form_urlencoded::parse(query.as_bytes())
                .find(|(key, _)| key == "partNumber")
                .unwrap()
                .1
                .into_owned();
            let mut hash = DefaultHasher::new();
            request.body().to_vec().hash(&mut hash);
            let attempts = uploads.parts.entry(part.clone()).or_default();
            attempts.push(hash.finish());
            if part == "2" && attempts.len() <= self.failures {
                return Ok(response(
                    409,
                    format!(
                        "<Error><Code>{}</Code><Message>Too much concurrency on the same upload</Message></Error>",
                        self.code
                    ),
                ));
            }
            return Ok(response(200, String::new()));
        }
        if request.method() == Method::POST && query.contains("uploadId=") {
            uploads.completed += 1;
            return Ok(response(200, "<CompleteMultipartUploadResult><ETag>\"object-etag\"</ETag></CompleteMultipartUploadResult>".into()));
        }
        panic!("unexpected request: {} {}", request.method(), request.uri());
    }
}

fn operator(transport: impl HttpTransport) -> Operator {
    let operator = Operator::new(
        S3::default()
            .bucket("diagnostic")
            .region("us-ashburn-1")
            .endpoint("http://mock.invalid")
            .access_key_id("dummy")
            .secret_access_key("dummy")
            .disable_config_load()
            .disable_ec2_metadata(),
    )
    .unwrap();
    let context = operator
        .base_context()
        .with_http_transport(HttpTransporter::new(transport));
    operator.with_context(context)
}

fn retry() -> StorageConfig {
    StorageConfig {
        retry: Some(RetryConfig {
            max_retries: 2,
            min_delay: Duration::from_millis(1),
            max_delay: Duration::from_millis(5),
            factor: 2.0,
            jitter: false,
        }),
        timeout: None,
    }
}

async fn upload(storage: &Storage, native: bool) -> Result<(), String> {
    let data = (0..16 * 1024 * 1024)
        .map(|index| (index / (5 * 1024 * 1024)) as u8)
        .collect::<Vec<_>>();
    if native {
        let mut upload = storage
            .object_store()
            .put_multipart_opts(
                &object_store::path::Path::from("replay"),
                Default::default(),
            )
            .await
            .map_err(|error| error.to_string())?;
        upload
            .put_part(data.into())
            .await
            .map_err(|error| error.to_string())?;
        upload.complete().await.map_err(|error| error.to_string())?;
    } else {
        let path = storage
            .path(&"s3://diagnostic/replay".parse().unwrap())
            .unwrap();
        let mut writer = storage
            .writer(&path)
            .await
            .map_err(|error| error.to_string())?;
        writer
            .write(data.into())
            .await
            .map_err(|error| error.to_string())?;
        writer.close().await.map_err(|error| error.to_string())?;
    }
    Ok(())
}

#[rstest::rstest]
#[case::byte_writer(false)]
#[case::native_object_store(true)]
#[tokio::test]
async fn conflict_retries_the_same_part_without_restarting_upload(#[case] native: bool) {
    let uploads = Arc::new(Mutex::new(Uploads::default()));
    // The caller's existing retry layer must work without Storage::with_config.
    let operator = retry()
        .apply(operator(MockS3 {
            uploads: uploads.clone(),
            code: "ConcurrentObjectUpdate",
            failures: 1,
        }))
        .unwrap();
    let storage = Storage::new(operator, "s3://diagnostic/".parse().unwrap())
        .unwrap()
        .with_upload_part_size(NonZeroUsize::new(5 * 1024 * 1024).unwrap())
        .with_upload_concurrency(NonZeroUsize::new(4).unwrap());
    upload(&storage, native).await.unwrap();
    let uploads = uploads.lock().unwrap();
    assert_eq!((uploads.created, uploads.completed), (1, 1));
    assert_eq!(uploads.parts.len(), 4);
    assert_eq!(uploads.parts["2"].len(), 2);
    assert_eq!(uploads.parts["2"][0], uploads.parts["2"][1]);
    for part in ["1", "3", "4"] {
        assert_eq!(uploads.parts[part].len(), 1);
    }
}

#[rstest::rstest]
#[case::bounded("ConcurrentObjectUpdate", 3, 2)]
#[case::disabled("ConcurrentObjectUpdate", 1, 0)]
#[case::precondition("PreconditionFailed", 1, 2)]
#[case::unknown("UnknownConflict", 1, 2)]
#[tokio::test]
async fn retry_budget_and_other_conflicts_are_preserved(
    #[case] code: &'static str,
    #[case] attempts: usize,
    #[case] max_retries: usize,
) {
    let uploads = Arc::new(Mutex::new(Uploads::default()));
    let mut config = retry();
    config.retry.as_mut().unwrap().max_retries = max_retries;
    let storage = Storage::new(
        operator(MockS3 {
            uploads: uploads.clone(),
            code,
            failures: usize::MAX,
        }),
        "s3://diagnostic/".parse().unwrap(),
    )
    .unwrap()
    .with_config(config)
    .unwrap()
    .with_upload_part_size(NonZeroUsize::new(5 * 1024 * 1024).unwrap());
    let error = upload(&storage, false).await.unwrap_err();
    assert!(error.contains(code), "{error}");
    let uploads = uploads.lock().unwrap();
    assert_eq!(uploads.parts["2"].len(), attempts);
    assert_eq!((uploads.created, uploads.completed), (1, 0));
}

struct ConflictResponse;
const CONFLICT: &str = "<Error><Code>ConcurrentObjectUpdate</Code><Message>busy</Message></Error>";
impl HttpTransport for ConflictResponse {
    async fn fetch(&self, _: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        Ok(response(409, CONFLICT.into()))
    }
}

#[rstest::rstest]
#[case::put_object("PUT", "", false)]
#[case::commit("POST", "?uploadId=id", false)]
#[case::missing_upload("PUT", "?partNumber=1", false)]
#[case::invalid_part("PUT", "?uploadId=id&partNumber=0", false)]
#[case::copy_part("PUT", "?uploadId=id&partNumber=1", true)]
#[tokio::test]
async fn other_operations_keep_the_original_response(
    #[case] method: &str,
    #[case] query: &str,
    #[case] copy: bool,
) {
    let storage = Storage::new(
        operator(ConflictResponse),
        "s3://diagnostic/".parse().unwrap(),
    )
    .unwrap();
    let mut request = Request::builder()
        .method(method)
        .uri(format!("http://mock.invalid/replay{query}"));
    if copy {
        request = request.header("x-amz-copy-source", "bucket/source");
    }
    let mut response = storage
        .operator()
        .context()
        .http_transport()
        .fetch(request.body(Buffer::new()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert_eq!(
        response.body_mut().read_all().await.unwrap().to_vec(),
        CONFLICT.as_bytes()
    );
}

struct OtherResponse {
    status: u16,
    body: &'static str,
}

impl HttpTransport for OtherResponse {
    async fn fetch(&self, _: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        Ok(response(self.status, self.body.into()))
    }
}

#[rstest::rstest]
#[case::malformed_xml(409, "<Error><Code>")]
#[case::different_code(409, "<Error><Code>OtherConflict</Code></Error>")]
#[case::different_status(412, CONFLICT)]
#[tokio::test]
async fn unrecognized_responses_preserve_status_headers_and_body(
    #[case] status: u16,
    #[case] body: &'static str,
) {
    let storage = Storage::new(
        operator(OtherResponse { status, body }),
        "s3://diagnostic/".parse().unwrap(),
    )
    .unwrap();
    let mut response = storage
        .operator()
        .context()
        .http_transport()
        .fetch(
            Request::builder()
                .method("PUT")
                .uri("http://mock.invalid/replay?uploadId=id&partNumber=1")
                .body(Buffer::new())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), status);
    assert_eq!(response.headers()["x-amz-request-id"], "oci-request");
    assert_eq!(
        response.body_mut().read_all().await.unwrap().to_vec(),
        body.as_bytes()
    );
}

#[tokio::test]
async fn non_s3_operators_do_not_reclassify_conflicts() {
    let storage = Storage::new(
        Operator::new(opendal::services::Http::default().endpoint("http://mock.invalid")).unwrap(),
        "http://mock.invalid/".parse().unwrap(),
    )
    .unwrap()
    .with_http_transport(HttpTransporter::new(ConflictResponse));
    let mut response = storage
        .operator()
        .context()
        .http_transport()
        .fetch(
            Request::builder()
                .method("PUT")
                .uri("http://mock.invalid/replay?uploadId=id&partNumber=1")
                .body(Buffer::new())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert_eq!(
        response.body_mut().read_all().await.unwrap().to_vec(),
        CONFLICT.as_bytes()
    );
}
