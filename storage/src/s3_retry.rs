//! Classify OCI's transient multipart conflict until OpenDAL supports its code.

use http::{Method, Request, Response, StatusCode};
use opendal::raw::oio::ReadStream;
use opendal::{Buffer, Error, ErrorKind, HttpBody, HttpTransport, HttpTransporter, Result};
use serde::Deserialize;

pub(crate) struct MultipartConflictTransport {
    pub(crate) inner: HttpTransporter,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct S3Error {
    code: String,
    #[serde(default)]
    message: String,
}

impl HttpTransport for MultipartConflictTransport {
    async fn fetch(&self, request: Request<Buffer>) -> Result<Response<HttpBody>> {
        let upload_part = request.method() == Method::PUT
            && !request.headers().contains_key("x-amz-copy-source")
            && {
                let mut upload_id = false;
                let mut part_number = false;
                for (key, value) in url::form_urlencoded::parse(
                    request.uri().query().unwrap_or_default().as_bytes(),
                ) {
                    match key.as_ref() {
                        "uploadId" => upload_id |= !value.is_empty(),
                        "partNumber" => {
                            part_number |= value
                                .parse::<u16>()
                                .is_ok_and(|part| (1..=10_000).contains(&part));
                        }
                        _ => {}
                    }
                }
                upload_id && part_number
            };
        let response = self.inner.fetch(request).await?;
        if !upload_part || response.status() != StatusCode::CONFLICT {
            return Ok(response);
        }

        let (parts, mut body) = response.into_parts();
        let buffer = body.read_all().await?;
        if let Ok(error) = quick_xml::de::from_reader::<_, S3Error>(buffer.to_bytes().as_ref())
            && error.code == "ConcurrentObjectUpdate"
        {
            // UploadPart is idempotent for the same upload ID and part number.
            // Keep the retry inside OpenDAL while it still owns the part bytes.
            let mut error = Error::new(ErrorKind::Conflict, error.message)
                .with_context("service_operation", "UploadPart")
                .with_context("status", 409)
                .with_context("code", "ConcurrentObjectUpdate")
                .set_temporary();
            for header in ["opc-request-id", "x-amz-request-id"] {
                if let Some(id) = parts.headers.get(header).and_then(|id| id.to_str().ok()) {
                    error = error.with_context(header, id);
                }
            }
            return Err(error);
        }

        // The native service parser must still see other conflicts unchanged.
        let length = buffer.len() as u64;
        Ok(Response::from_parts(
            parts,
            HttpBody::new(futures::stream::iter([Ok(buffer)]), Some(length)),
        ))
    }
}
