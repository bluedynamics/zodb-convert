# Changelog

## 1.0.0b13 (unreleased)

- The README and the package description carry the product name Cloudbrine Database Convert.
  The package name stays `zodb-convert`.
- Declare and test Python 3.15 support: trove classifier and CI test matrix.
  The test suite passes on 3.15.0 without code changes.
- Lower ruff's C901 max-complexity threshold from 15 to 13 as part of the
  ecosystem-wide complexity ratchet. The code base passes as-is after the
  `copy_transactions`/`upload_from_manifest` refactor (#10).
- Refactor `copy_transactions` (complexity 25 → 12) and `upload_from_manifest`
  (18 → 4) below the C901 threshold and drop their `# noqa: C901` markers (#10).
  Record copying, blob loading, dry-run counting, and manifest parsing/upload
  are now small dedicated helpers; behavior is unchanged.
- Enable ruff's cyclomatic-complexity check (`C901`, mccabe) with
  `max-complexity = 15`. Two existing hotspots are marked with targeted
  `# noqa: C901` as visible refactor candidates (`copy_transactions` 25,
  `upload_from_manifest` 18); the argparse CLI entry point is exempted via
  per-file-ignores.
- Bump `hynek/build-and-inspect-python-package` from v2 to v3.0.1. Hatchling now
  emits `Metadata-Version: 2.5`, which the Twine bundled in v2 rejects with
  `InvalidDistribution: '2.5' is not a valid metadata version` — the release
  build failed before uploading anything. v3 ships Twine 7, which supports it.

## 1.0.0b12

- Fix `--upload-blobs` hanging with no progress output (#7). Add progress
  logging every 100 completions. Use interruptible sleep in retry loops so
  Ctrl+C shuts down workers immediately instead of blocking for seconds per
  thread. Workers skip retries during shutdown.

## 1.0.0b11

- `--upload-blobs` no longer opens source or destination storage connections (#5).
  New standalone S3 flags (`--s3-bucket`, `--s3-endpoint-url`, `--s3-region`,
  `--s3-access-key`, `--s3-secret-key`) allow blob uploads without any database
  connections, enabling parallel execution with an ongoing `--deferred-blobs` import.

## 1.0.0b10

- Add `--background-blobs` flag: upload blobs to S3 in a background thread pool,
  decoupled from PG writes. Significantly faster for large migrations where S3
  latency is the bottleneck. Only effective with parallel workers (`-w`).
- Add `--deferred-blobs PATH` flag: write blob upload tasks to a manifest file
  instead of uploading to S3 during migration. Process the manifest later with
  `--upload-blobs`.
- Add `--upload-blobs MANIFEST` flag: upload deferred blobs from a manifest file
  (created by `--deferred-blobs`) with parallel workers and retry logic.

## 1.0.0b9

- Support `--incremental -w N` together. Previously, `--incremental`
  forced a fallback to sequential copy even when `-w` was specified.
  Now passes `start_tid` through to the destination's parallel
  `copyTransactionsFrom()` for resumable parallel imports.

## 1.0.0b8

- Remove source transaction counting (saves a full iteration over 200k+
  databases). Progress is now based on unique OIDs seen vs `len(source)`
  (O(1) for FileStorage) for approximate percentage and ETA.
- Smooth ETA with exponential moving average (EMA) on OID processing rate
  to avoid jumpy estimates from variable transaction sizes.

## 1.0.0b7

- Fix logging: configure root logger so destination storage progress
  (e.g. from zodb-pgjsonb parallel workers) is visible with `-v`.

## 1.0.0b6

- Add `--workers N` (`-w N`) CLI flag for parallel migration. When the
  destination storage supports it (e.g. zodb-pgjsonb), delegates to
  `destination.copyTransactionsFrom(source, workers=N)`. Falls back
  gracefully to the generic sequential copier for storages that don't
  support the parameter. No hard dependency on any specific storage.

## 1.0.0b5

- Progress percentage with one decimal place precision in per-transaction log.

## 1.0.0b4

- Blob count now reflects actual blob file data transfers, not pickle class
  references. Uses `loadBlob()` per (oid, tid) as the definitive check, with
  `is_blob_record()` as a fast pre-filter to avoid expensive stat calls on
  non-blob records.
- Graceful Ctrl-C handling: aborts any in-flight TPC transaction and exits
  cleanly instead of dumping a traceback.
- ETA now shown on per-transaction log lines (`-v` mode).

## 1.0.0b3

- Fix `--incremental` resume when destination has wall-clock TIDs from ZODB.DB
  initialization that overshoot the source TID range. The incremental logic now
  compares source/destination TID ranges and scans for the real resume point.

## 1.0.0b2

- Fix progress reporting: per-transaction record count was cumulative instead of per-transaction.

## 1.0.0b1

Initial release. Derived from
[RelStorage's zodbconvert](https://github.com/zodb/relstorage)
(Copyright Zope Foundation and Contributors, ZPL-2.1).

### Differences from RelStorage's zodbconvert

- **Standalone package**: no RelStorage dependency -- works with any
  ZODB-compatible storage (FileStorage, RelStorage, zodb-pgjsonb, ZEO, ...).
- **zope.conf extraction**: `--source-zope-conf` / `--dest-zope-conf` flags
  extract storage configuration from existing Zope config files, no need to
  write a separate conversion config.
- **Mixed mode**: combine a traditional config file with zope.conf extraction
  (e.g. destination from config file, source from zope.conf).
- **Enhanced progress reporting**: multi-tier output with per-transaction
  logging for small conversions, interval-based updates with throughput and
  ETA for large ones, and a summary at completion.
- **Incremental copy**: `--incremental` resumes from the last transaction in
  the destination storage.
- **Dry-run mode**: `--dry-run` previews what would be copied.
