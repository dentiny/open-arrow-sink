//! Keyed Lance appends. A retry must start at the first attempt's snapshot.
//! The checkpoint binds a logical write to its input, not to a successful commit.
//! Only Lance's manifest publication establishes success.
use arrow_row::{RowConverter, SortField};
use object_store::{ObjectStoreExt, PutMode, path::Path};
use open_arrow_sink_core::{Error, RecordBatch, Result};

use crate::destination::LanceDestination;

pub(super) const PROPERTY: &str = "open-arrow-sink.append.v1";

/// The sink is unordered. Add four independent lanes of each row digest modulo
/// 2^64 so regrouping batches or workers is immaterial and duplicates count.
/// The target's validated schema fixes the meaning of each Arrow row.
#[derive(Default, Clone, Copy)]
pub(super) struct Content {
    sum: [u64; 4],
    rows: u64,
}

impl Content {
    pub fn add(&mut self, batch: &RecordBatch) -> Result<()> {
        let fields = batch
            .columns()
            .iter()
            .map(|c| SortField::new(c.data_type().clone()))
            .collect();
        let converter = RowConverter::new(fields).map_err(Error::backend)?;
        let rows = converter
            .convert_columns(batch.columns())
            .map_err(Error::backend)?;
        for row in rows.iter() {
            let digest = blake3::hash(row.as_ref());
            for (lane, chunk) in self
                .sum
                .iter_mut()
                .zip(digest.as_bytes().as_chunks::<8>().0)
            {
                *lane = lane.wrapping_add(u64::from_le_bytes(*chunk));
            }
        }
        self.rows += batch.num_rows() as u64;
        Ok(())
    }

    pub fn merge(&mut self, other: Self) {
        self.rows += other.rows;
        for (lane, value) in self.sum.iter_mut().zip(other.sum) {
            *lane = lane.wrapping_add(value);
        }
    }

    pub fn key(self, scope: &str) -> String {
        let mut hash = blake3::Hasher::new();
        hash.update(PROPERTY.as_bytes());
        hash.update(blake3::hash(scope.as_bytes()).as_bytes());
        hash.update(&self.rows.to_le_bytes());
        for lane in self.sum {
            hash.update(&lane.to_le_bytes());
        }
        hash.finalize().to_hex().to_string()
    }
}

fn checkpoint(dest: &LanceDestination, scope: &str) -> Path {
    Path::from(dest.path.as_str())
        .join("_append_scopes")
        .join(blake3::hash(scope.as_bytes()).to_hex().to_string())
}

async fn read(dest: &LanceDestination, scope: &str) -> Result<Option<bytes::Bytes>> {
    match dest
        .storage
        .object_store()
        .get(&checkpoint(dest, scope))
        .await
    {
        Ok(object) => object.bytes().await.map(Some).map_err(Error::backend),
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(err) => Err(Error::backend(err)),
    }
}

pub(super) async fn base(dest: &LanceDestination, scope: &str) -> Result<Option<u64>> {
    if scope.trim().is_empty() {
        return Err(Error::InvalidConfig(
            "append scope must not be blank".into(),
        ));
    }
    let Some(bytes) = read(dest, scope).await? else {
        return Ok(None);
    };
    let invalid = || Error::InvalidInput("invalid Lance append checkpoint".into());
    if bytes.len() != 72 {
        return Err(invalid());
    }
    let version = u64::from_le_bytes(bytes[..8].try_into().unwrap());
    if version == 0 {
        return Err(invalid());
    }
    Ok(Some(version))
}

/// Persist before calling Lance. A competing attempt may have created the
/// checkpoint since open. Never relabel fragments with a different read version.
pub(super) async fn bind(
    dest: &LanceDestination,
    scope: &str,
    version: u64,
    key: &str,
) -> Result<()> {
    let mut record = version.to_le_bytes().to_vec();
    record.extend_from_slice(key.as_bytes());
    let store = dest.storage.object_store();
    match store
        .put_opts(
            &checkpoint(dest, scope),
            record.clone().into(),
            PutMode::Create.into(),
        )
        .await
    {
        Ok(_) => Ok(()),
        Err(
            object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. },
        ) => {
            let saved = read(dest, scope).await?;
            if saved.as_deref() == Some(record.as_slice()) {
                Ok(())
            } else {
                Err(Error::InvalidInput("append scope already bound to different content or snapshot; reopen with the original input".into()))
            }
        }
        Err(err) => Err(Error::backend(err)),
    }
}
