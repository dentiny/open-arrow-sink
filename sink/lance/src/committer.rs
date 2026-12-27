use lance_idempotent_commit::{CommitOutcome, PreparedAppend};
use std::sync::Arc;

use lance::dataset::transaction::{Operation, Transaction};
use open_arrow_sink_core::{Error, IndexSpec, Result, SessionCommitter, async_trait};

use crate::{
    LanceFragments, destination::LanceDestination, error, indexed_commit::IndexedCommitHandler,
};

pub(crate) struct LanceCommitter {
    pub destination: LanceDestination,
    pub append: Option<PreparedAppend>,
    pub indexes: Vec<IndexSpec>,
    pub storage_version: Option<lance_file::version::LanceFileVersion>,
}

impl LanceCommitter {
    fn configure<'a>(
        &self,
        mut builder: lance::dataset::CommitBuilder<'a>,
    ) -> lance::dataset::CommitBuilder<'a> {
        if let Some(version) = self.storage_version {
            // Fragment writes and manifest publication must use the same format.
            // Lance preserves the existing manifest default for append operations.
            builder = builder.with_storage_format(version);
        }
        if !self.indexes.is_empty() {
            // Lance caches the operation's original index list after commit.
            // Keep that bookkeeping cache out of subsequent reader sessions:
            // the published manifest also contains indexes built by the handler.
            builder = builder
                .with_session(self.destination.isolated_session())
                .with_commit_handler(Arc::new(IndexedCommitHandler {
                    destination: self.destination.clone(),
                    indexes: self.indexes.clone(),
                }));
        }
        builder
    }
}

#[async_trait]
impl SessionCommitter<LanceFragments> for LanceCommitter {
    async fn commit(
        self: Box<Self>,
        outputs: Vec<LanceFragments>,
    ) -> Result<open_arrow_sink_core::CommitSummary> {
        let mut summary = open_arrow_sink_core::CommitSummary::default();
        for output in &outputs {
            summary.rows_committed += output.summary.rows_committed;
            summary.rows_skipped += output.summary.rows_skipped;
            summary.rows_failed_blobs += output.summary.rows_failed_blobs;
        }
        if matches!(self.append, Some(PreparedAppend::AlreadyCommitted(_))) {
            return Ok(summary);
        }
        let transaction = merge_transactions(outputs)?;
        if let Some(PreparedAppend::Ready { token, snapshot }) = &self.append {
            let outcome = token
                .commit_with(snapshot.clone(), transaction, |builder| {
                    self.configure(builder)
                })
                .await
                .map_err(Error::backend)?;
            if matches!(outcome, CommitOutcome::AlreadyCommitted(_)) {
                summary.rows_committed = 0;
            }
        } else {
            self.configure(self.destination.commit_builder())
                .execute(transaction)
                .await
                .map_err(Error::backend)?;
        }
        Ok(summary)
    }
    async fn abort(self: Box<Self>) -> Result<()> {
        Ok(())
    }
}

/// Combine worker fragments without publishing or discarding native transaction metadata.
fn merge_transactions(outputs: Vec<LanceFragments>) -> Result<Transaction> {
    let mut outputs = outputs.into_iter();
    let mut transaction = outputs
        .next()
        .and_then(|o| o.transaction)
        .ok_or_else(error::empty_writer_session)?;
    for LanceFragments {
        transaction: incoming,
        ..
    } in outputs
    {
        let incoming = incoming.ok_or_else(error::empty_writer_session)?;
        if transaction.read_version != incoming.read_version {
            return Err(error::different_dataset_versions());
        }
        match (&mut transaction.operation, incoming.operation) {
            (
                Operation::Overwrite { fragments, .. },
                Operation::Overwrite {
                    fragments: mut other,
                    ..
                },
            )
            | (
                Operation::Append { fragments },
                Operation::Append {
                    fragments: mut other,
                },
            ) => {
                fragments.append(&mut other);
            }
            _ => return Err(error::invalid_create_fragments()),
        }
    }
    Ok(transaction)
}
