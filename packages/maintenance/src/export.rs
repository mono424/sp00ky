//! Exporting the main SurrealDB to a file, surviving a table whose rows
//! SurrealDB can no longer export.
//!
//! SurrealDB 4.0.1 can leave rows in a table that its export refuses: on
//! whitepawn (2026-11-21) a per-user edge table removed and defined again
//! while edge writes were in flight kept rows stamped with a retired layout
//! generation ("names generation 47, outside the table's generations 48 to
//! 48"). `SELECT` still reads them, but the export task fails on them, and it
//! fails by cutting the HTTP stream, so the client sees only "error decoding
//! response body". Every nightly backup failed for eight days on that one
//! table, while the rest of the database exported fine.
//!
//! The tables that can end up like that are sp00ky's own edge tables
//! (`_00_list_ref*`): the SSP is the only writer that removes and defines
//! tables under live writes, and it rebuilds their rows from the registered
//! views whenever it registers again, which a restore makes it do. So when an
//! export fails, each of those tables is exported on its own, the ones
//! SurrealDB refuses are left out of a second full export, and their
//! definitions (fields, permissions) are appended without their rows. A
//! failure anywhere else still fails the export: an application table is
//! never left out of a backup.
//!
//! The export streams into its file and, for a backup, is gzipped on the way
//! ([`Encoding::Gzip`]): the unpacked export never touches the disk. Writing
//! it whole first and packing it after needed both copies at once, about
//! 24 GB for whitepawn's 3.8 GB backup, and filled the scheduler's disk
//! (2026-12-15).

use std::fs::File;
use std::future::IntoFuture;
use std::io::{BufWriter, Write};
use std::path::Path;

use anyhow::{Context, Result};
use flate2::write::GzEncoder;
use flate2::Compression;
use futures_util::{Stream, StreamExt};
use surrealdb::method::Backup;
use surrealdb_rpc::export::{ExcludedTables, TableConfig};
use tracing::{info, warn};

use crate::db::HttpDb;

/// The tables an export may leave the rows of out: the SSP's edge tables,
/// which it writes again from the views it serves.
pub const REBUILDABLE_TABLE_PREFIX: &str = "_00_list_ref";

/// Whether `table` is one whose rows the SSP writes again after a restore.
pub fn is_rebuildable(table: &str) -> bool {
    table.starts_with(REBUILDABLE_TABLE_PREFIX)
}

/// How an export file is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Encoding {
    /// SurrealQL as SurrealDB sends it, for a host that imports the file.
    Plain,
    /// Gzip (one member), compressed as the export streams in.
    Gzip,
}

/// Chunks of an export waiting for the writer thread. SurrealDB's chunks are
/// small, so this is a few MB at most.
const WRITE_QUEUE: usize = 64;

/// Export the database `db` has selected into `path`, written as `encoding`.
///
/// Returns the tables whose rows were left out because SurrealDB refused to
/// export them (empty for a complete export). Their definitions are in the
/// file.
pub async fn export_database(db: &HttpDb, path: &Path, encoding: Encoding) -> Result<Vec<String>> {
    let first = match write_export(db.export(()), path, encoding, &[]).await {
        Ok(()) => return Ok(Vec::new()),
        // This host could not write the file (a full disk, most likely):
        // probing SurrealDB's tables cannot help with that.
        Err(Failure::Sink(e)) => return Err(e),
        Err(Failure::Source(e)) => e,
    };
    warn!(error = %format!("{first:#}"), "Export failed; probing sp00ky's edge tables for rows SurrealDB refuses to export");

    let refused = match refused_rebuildable_tables(db).await {
        Ok(refused) => refused,
        Err(probe) => {
            warn!(error = %format!("{probe:#}"), "Could not probe the edge tables");
            return Err(first);
        }
    };
    if refused.is_empty() {
        return Err(first.context(
            "SurrealDB ended the export early, and none of sp00ky's edge tables is the cause \
             (SurrealDB's own log names what it failed on)",
        ));
    }
    warn!(
        tables = ?refused,
        "SurrealDB refuses to export the rows of these edge tables; exporting without their rows \
         (the SSP writes them again when it registers after a restore)"
    );

    export_without_rows_of(db, path, &refused, encoding).await?;
    info!(tables = ?refused, "Export complete without the rows of the refused edge tables");
    Ok(refused)
}

/// Export the database into `path` without the rows of `tables`, keeping
/// their definitions: a restore must still have the tables, with their
/// permissions, before the SSP writes their edges again.
pub async fn export_without_rows_of(
    db: &HttpDb,
    path: &Path,
    tables: &[String],
    encoding: Encoding,
) -> Result<()> {
    // The definitions first, in memory: a few statements per table. They go
    // at the end of the same stream, so a gzipped export stays one member.
    let definitions =
        collect(only_tables(db.export(()).with_config(), tables.to_vec()).records(false))
            .await
            .with_context(|| format!("Failed to export the definitions of {tables:?}"))?;
    let definitions =
        String::from_utf8(definitions).context("The table definitions are not UTF-8")?;
    let export = db
        .export(())
        .with_config()
        .tables(TableConfig::Exclude(ExcludedTables {
            exclude: tables.to_vec(),
        }));
    write_export(
        export,
        path,
        encoding,
        without_import_option(&definitions).as_bytes(),
    )
    .await
    .map_err(Failure::into_error)
    .with_context(|| format!("Export without the rows of {tables:?} failed"))
}

/// The edge tables whose own export SurrealDB refuses, in name order.
async fn refused_rebuildable_tables(db: &HttpDb) -> Result<Vec<String>> {
    let mut response = db
        .query("RETURN object::keys((INFO FOR DB).tables);")
        .await
        .context("Failed to list the database's tables")?;
    let tables: surrealdb::types::Value =
        response.take(0).context("Failed to read the table list")?;
    let mut candidates = rebuildable_tables(&tables.into_json_value());
    candidates.sort();

    let mut refused = Vec::new();
    for table in candidates {
        let probe = only_tables(db.export(()).with_config(), vec![table.clone()]).records(true);
        if let Err(e) = drain(probe).await {
            warn!(table = %table, error = %format!("{e:#}"), "SurrealDB refuses to export this table's rows");
            refused.push(table);
        }
    }
    Ok(refused)
}

/// The rebuildable tables in an `object::keys((INFO FOR DB).tables)` answer.
fn rebuildable_tables(tables: &serde_json::Value) -> Vec<String> {
    tables
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|t| t.as_str())
        .filter(|t| is_rebuildable(t))
        .map(str::to_owned)
        .collect()
}

type ExportWithConfig<'r> = surrealdb::method::Export<
    'r,
    surrealdb::engine::remote::http::Client,
    (),
    surrealdb::method::ExportConfig,
>;

/// An export of `tables` and nothing database-wide: no database definition,
/// users, accesses, params, functions, analyzers, APIs, buckets, modules,
/// configs or sequences, which the full export already carries.
fn only_tables(export: ExportWithConfig<'_>, tables: Vec<String>) -> ExportWithConfig<'_> {
    export
        .database_definition(false)
        .users(false)
        .accesses(false)
        .params(false)
        .functions(false)
        .analyzers(false)
        .apis(false)
        .buckets(false)
        .modules(false)
        .configs(false)
        .sequences(false)
        .versions(false)
        .tables(tables)
}

/// Why writing an export into its file failed.
enum Failure {
    /// SurrealDB refused the export or cut it short.
    Source(anyhow::Error),
    /// Writing the file failed: this host's problem, which another export
    /// cannot fix.
    Sink(anyhow::Error),
}

impl Failure {
    fn into_error(self) -> anyhow::Error {
        match self {
            Failure::Source(e) | Failure::Sink(e) => e,
        }
    }
}

/// Stream `export` into `path` as `encoding`, then `tail`.
async fn write_export<F>(
    export: F,
    path: &Path,
    encoding: Encoding,
    tail: &[u8],
) -> Result<(), Failure>
where
    F: IntoFuture<Output = surrealdb::Result<Backup>>,
{
    let backup = export
        .await
        .map_err(|e| Failure::Source(anyhow::Error::new(e)))?;
    write_stream(backup, path, encoding, tail).await
}

/// Write `chunks` into `path` as `encoding`, then `tail` once every chunk
/// arrived. Compression and file I/O run on a blocking thread, so the async
/// side only moves chunks along.
///
/// A chunk that is an error means the export was cut short: the file is then
/// incomplete and the error is the answer, whatever the writer did. When the
/// writer fails first, the stream is dropped, which closes the export's HTTP
/// response and ends it on SurrealDB's side too.
async fn write_stream<S, E>(
    mut chunks: S,
    path: &Path,
    encoding: Encoding,
    tail: &[u8],
) -> Result<(), Failure>
where
    S: Stream<Item = std::result::Result<Vec<u8>, E>> + Unpin,
    E: Into<anyhow::Error>,
{
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Vec<u8>>(WRITE_QUEUE);
    let target = path.to_path_buf();
    let writer = tokio::task::spawn_blocking(move || write_file(&target, encoding, &mut rx));

    let mut source = Ok(());
    while let Some(chunk) = chunks.next().await {
        match chunk {
            Ok(bytes) => {
                if tx.send(bytes).await.is_err() {
                    break; // the writer stopped; its own error says why
                }
            }
            Err(e) => {
                source = Err(e.into());
                break;
            }
        }
    }
    drop(chunks);
    if source.is_ok() && !tail.is_empty() {
        let _ = tx.send(tail.to_vec()).await;
    }
    drop(tx);

    let written = writer
        .await
        .map_err(|e| Failure::Sink(anyhow::anyhow!("The export writer panicked: {e}")))?;
    source.map_err(Failure::Source)?;
    written.map_err(Failure::Sink)
}

/// The blocking half of [`write_stream`]: everything `rx` delivers, into a
/// new file at `path`.
fn write_file(
    path: &Path,
    encoding: Encoding,
    rx: &mut tokio::sync::mpsc::Receiver<Vec<u8>>,
) -> Result<()> {
    let file =
        File::create(path).with_context(|| format!("Failed to create {}", path.display()))?;
    let buffered = BufWriter::with_capacity(1 << 20, file);
    match encoding {
        Encoding::Plain => {
            let mut out = buffered;
            while let Some(chunk) = rx.blocking_recv() {
                out.write_all(&chunk)
                    .context("Failed to write the export")?;
            }
            out.flush().context("Failed to write the export")?;
        }
        Encoding::Gzip => {
            let mut out = GzEncoder::new(buffered, Compression::default());
            while let Some(chunk) = rx.blocking_recv() {
                out.write_all(&chunk).context("Failed to gzip the export")?;
            }
            out.finish()
                .context("Failed to finish the gzipped export")?
                .flush()
                .context("Failed to write the gzipped export")?;
        }
    }
    Ok(())
}

/// Read an export to its end without keeping it: does SurrealDB finish it?
async fn drain<F>(export: F) -> Result<()>
where
    F: IntoFuture<Output = surrealdb::Result<Backup>>,
{
    let mut backup = export.await?;
    while let Some(chunk) = backup.next().await {
        chunk?;
    }
    Ok(())
}

/// A small export, whole, in memory.
async fn collect<F>(export: F) -> Result<Vec<u8>>
where
    F: IntoFuture<Output = surrealdb::Result<Backup>>,
{
    let mut backup = export.await?;
    let mut out = Vec::new();
    while let Some(chunk) = backup.next().await {
        out.extend_from_slice(&chunk?);
    }
    Ok(out)
}

/// The table definitions of a definitions-only export, ready to follow a full
/// export: without the `OPTION IMPORT;` their own export opens with, since
/// the full export already set it and `/import` refuses a second one.
fn without_import_option(export: &str) -> String {
    let mut out = String::from("\n");
    for line in export.lines().filter(|l| l.trim() != "OPTION IMPORT;") {
        out.push_str(line);
        out.push('\n');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn only_sp00kys_edge_tables_are_rebuildable() {
        let tables = json!([
            "game",
            "_00_list_ref",
            "_00_list_ref_anon",
            "_00_list_ref_user_eb0wzu5qq1a3z666tfi9",
            "_00_query",
            "list_ref_notes",
        ]);
        assert_eq!(
            rebuildable_tables(&tables),
            vec![
                "_00_list_ref",
                "_00_list_ref_anon",
                "_00_list_ref_user_eb0wzu5qq1a3z666tfi9"
            ]
        );
        assert!(rebuildable_tables(&json!(null)).is_empty());
    }

    fn chunks(
        items: Vec<std::result::Result<&'static str, &'static str>>,
    ) -> impl Stream<Item = std::result::Result<Vec<u8>, anyhow::Error>> + Unpin {
        futures_util::stream::iter(items.into_iter().map(|item| {
            item.map(|s| s.as_bytes().to_vec())
                .map_err(anyhow::Error::msg)
        }))
    }

    fn gunzip(path: &Path) -> String {
        use std::io::Read;
        // One member: a plain GzDecoder (what a restore uses) reads it all.
        let mut out = String::new();
        flate2::read::GzDecoder::new(File::open(path).unwrap())
            .read_to_string(&mut out)
            .unwrap();
        out
    }

    #[tokio::test]
    async fn an_export_is_gzipped_as_it_streams_with_its_tail_in_the_same_member() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let stream = chunks(vec![
            Ok("OPTION IMPORT;\n"),
            Ok("UPDATE game:a CONTENT {};\n"),
        ]);
        let tail = without_import_option("OPTION IMPORT;\nDEFINE TABLE t SCHEMALESS;\n");
        assert!(
            write_stream(stream, file.path(), Encoding::Gzip, tail.as_bytes())
                .await
                .is_ok()
        );
        assert_eq!(
            gunzip(file.path()),
            "OPTION IMPORT;\nUPDATE game:a CONTENT {};\n\nDEFINE TABLE t SCHEMALESS;\n"
        );
    }

    #[tokio::test]
    async fn a_plain_export_is_written_as_it_came() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let stream = chunks(vec![Ok("a"), Ok("b")]);
        assert!(write_stream(stream, file.path(), Encoding::Plain, b"c")
            .await
            .is_ok());
        assert_eq!(std::fs::read_to_string(file.path()).unwrap(), "abc");
    }

    #[tokio::test]
    async fn an_export_cut_short_is_a_source_failure_without_its_tail() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let stream = chunks(vec![
            Ok("a"),
            Err("error decoding response body"),
            Ok("never"),
        ]);
        match write_stream(stream, file.path(), Encoding::Plain, b"tail").await {
            Err(Failure::Source(e)) => assert!(e.to_string().contains("decoding"), "{e}"),
            Err(Failure::Sink(e)) => panic!("a cut export is SurrealDB's failure, got sink: {e}"),
            Ok(()) => panic!("a cut export must fail"),
        }
        assert_eq!(std::fs::read_to_string(file.path()).unwrap(), "a");
    }

    #[tokio::test]
    async fn a_file_that_cannot_be_written_is_a_sink_failure() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("no-such-dir").join("export.surql.gz");
        let stream = chunks(vec![Ok("a"), Ok("b")]);
        match write_stream(stream, &missing, Encoding::Gzip, &[]).await {
            Err(Failure::Sink(e)) => {
                assert!(format!("{e:#}").contains("Failed to create"), "{e:#}")
            }
            Err(Failure::Source(e)) => panic!("expected a sink failure, got source: {e}"),
            Ok(()) => panic!("writing into a missing directory must fail"),
        }
    }

    #[test]
    fn appended_definitions_drop_their_import_option() {
        let defs = "-- OPTION\n\nOPTION IMPORT;\n\nDEFINE TABLE t SCHEMALESS;\n";
        let out = without_import_option(defs);
        assert!(!out.contains("OPTION IMPORT;"), "{out}");
        assert!(out.contains("DEFINE TABLE t SCHEMALESS;\n"), "{out}");
    }
}
