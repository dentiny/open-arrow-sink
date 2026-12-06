use open_arrow_sink_core::{Error, RecordBatch, Result, SchemaRef};
use std::io::Cursor;

pub(crate) fn from_iceberg_schema(schema: &arrow_schema_iceberg::Schema) -> Result<SchemaRef> {
    let mut ipc = Vec::new();
    arrow_ipc_iceberg::writer::StreamWriter::try_new(&mut ipc, schema)
        .and_then(|mut writer| writer.finish())
        .map_err(Error::backend)?;
    arrow_ipc::reader::StreamReader::try_new(Cursor::new(ipc), None)
        .map(|reader| reader.schema())
        .map_err(Error::backend)
}

pub(crate) fn to_iceberg(batch: &RecordBatch) -> Result<arrow_array_iceberg::RecordBatch> {
    let mut ipc = Vec::new();
    let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut ipc, &batch.schema())
        .map_err(Error::backend)?;
    writer.write(batch).map_err(Error::backend)?;
    writer.finish().map_err(Error::backend)?;
    arrow_ipc_iceberg::reader::StreamReader::try_new(Cursor::new(ipc), None)
        .map_err(Error::backend)?
        .next()
        .ok_or_else(|| Error::InvalidConfig("missing Iceberg input batch".into()))?
        .map_err(Error::backend)
}
