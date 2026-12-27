//! Keyed Lance appends. A retry must start at the first attempt's snapshot.
//! The checkpoint records the read version only. Lance decides publication.
use object_store::{ObjectStoreExt, PutMode, path::Path};
use open_arrow_sink_core::{Error, Result};

use crate::destination::LanceDestination;

pub(super) const PROPERTY: &str = "open-arrow-sink.append.v1";

fn checkpoint(dest: &LanceDestination, key: &str) -> Path {
    Path::from(dest.path.as_str())
        .join("_append_keys")
        .join(key)
}

async fn read(dest: &LanceDestination, key: &str) -> Result<Option<bytes::Bytes>> {
    match dest
        .storage
        .object_store()
        .get(&checkpoint(dest, key))
        .await
    {
        Ok(object) => object.bytes().await.map(Some).map_err(Error::backend),
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(err) => Err(Error::backend(err)),
    }
}

pub(super) async fn base(dest: &LanceDestination, key: &str) -> Result<Option<u64>> {
    let Some(bytes) = read(dest, key).await? else {
        return Ok(None);
    };
    let invalid = || Error::InvalidInput("invalid Lance append checkpoint".into());
    let version = u64::from_le_bytes(bytes[..].try_into().map_err(|_| invalid())?);
    if version == 0 {
        return Err(invalid());
    }
    Ok(Some(version))
}

/// Persist before calling Lance. A competing attempt may have created the
/// checkpoint since open. Never relabel fragments with a different read version.
pub(super) async fn bind(dest: &LanceDestination, key: &str, version: u64) -> Result<()> {
    let record = version.to_le_bytes();
    let store = dest.storage.object_store();
    match store
        .put_opts(
            &checkpoint(dest, key),
            record.to_vec().into(),
            PutMode::Create.into(),
        )
        .await
    {
        Ok(_) => Ok(()),
        Err(
            object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. },
        ) => {
            let saved = read(dest, key).await?;
            if saved.as_deref() == Some(record.as_slice()) {
                Ok(())
            } else {
                Err(Error::InvalidInput(
                    "append key already bound to another snapshot; reopen the writer".into(),
                ))
            }
        }
        Err(err) => Err(Error::backend(err)),
    }
}
