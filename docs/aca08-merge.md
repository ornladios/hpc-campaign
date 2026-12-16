# ACA 0.8 fork merging

New archives use ACA 0.8. Application table columns and keys are unchanged;
identity and history live in separate tables. ADIOS2's `aca08_support` branch
accepts ACA 0.7 and 0.8, maps sparse host/directory/key IDs, and excludes deleted
ADIOS datasets and replicas. It opens the archive read-only and ignores the
additive merge tables. Older readers accepting only 0.7 reject 0.8 explicitly.
Changing the archive's version label is not a supported compatibility workaround.

The reader was built and tested in `/Users/pnb/shared/ADIOS2/build.debug`.
Select its Python package with:

```sh
export PYTHONPATH=/Users/pnb/shared/ADIOS2/build.debug/lib/python3.13/site-packages
~/.virtualenvs/pulse/bin/python -m pytest -q
```

Reader regression tests cover both versions, sparse IDs, soft deletion,
unsupported-version rejection, actual BP array reads, and source preservation.
An HPC Campaign test reads both forks' arrays after merging real ingested BP
metadata. It skips with a clear reason when using an older 0.7-only reader.

## Workflow

Back up an existing archive, then upgrade it **once before making copies**:

```sh
hpc_campaign manager original.aca upgrade
cp original.aca colleague.aca
```

Make independent changes through Manager on either copy. Preview the exchange,
then apply it when the result has no conflicts:

```sh
hpc_campaign merge colleague.aca original.aca --dry-run
hpc_campaign merge colleague.aca original.aca

# Combine two sources into a new or existing destination:
hpc_campaign merge original.aca colleague.aca combined.aca
```

The final argument is the destination; all preceding arguments are sources.
Merges apply by default; `--dry-run` previews without changing or creating the
destination. All sources are opened read-only. Archive names use the usual
campaign-store conventions and gain `.aca` if omitted; `-s/--campaign_store`
overrides the configured store, and `./` paths bypass it.

An existing destination retains its own changes and receives all sources in one
transaction. A conflict or incompatible source rolls back the entire operation.
A missing destination starts empty with the first source's campaign UUID,
baseline, schema and archive metadata, then imports all sources. It is only
created after a successful merge. All inputs must share the campaign UUID and
baseline; independently created campaigns cannot be combined by this command.

The campaign identity is a random persistent UUID in `campaign_identity.uuid`,
assigned at creation (or upgrade if absent), rather than a hash of archive contents.
The separate baseline UUID in `merge_meta.baseline` identifies the initialization
of merge history. Copying an initialized archive preserves both identifiers.

The Python Manager API retains its preview-by-default behavior. From Python:

```python
from hpc_campaign.manager import Manager

manager = Manager(archive="original.aca")
manager.open()
preview = manager.merge("colleague.aca")
if not preview.conflicts:
    result = manager.merge("colleague.aca", apply=True)
manager.close()
```

Apply recomputes the plan under a destination write lock. It never trusts an
old preview. Both preview and apply leave the source unchanged. A conflict
prevents every destination change. Merge requires committed local work, the
same campaign UUID, the same baseline, protocol 3, and the supported schema.
Independently upgraded 0.7 copies cannot be merged. Upgrade cannot recover
historical edits: it records only the existing state, including soft deletions.
Repeated 0.8 upgrades preserve the existing identities and baseline.

Concurrent changes to one object conflict, including delete/update races and
changes which return to an earlier value. Identical final row values can
converge. Independent objects with colliding unique names conflict. All
concurrent time-series membership/order edits, edits to one visualization
aggregate, and edits to provenance documents are handled conservatively.
There is no automatic source-wins policy or JSON graph union. Resolve conflicts
through coordinated edits to a shared copy; unresolved divergent histories
remain conflicts even if someone adjusts their clock.

## Protocol and storage

`entity_identity` maps a table and local rowid to a UUID with an active flag.
The table name is an integer reference to `history_kind`; the UUID is a
16-byte (128-bit) BLOB, not a 16-bit integer. Its `entityid` integer primary key
is a local storage reference and has no portable meaning.
Retired mappings remain; the partial unique index prevents two active
identities sharing a rowid. A reused rowid gets a new UUID. Imported objects
already deleted in the source retain retired identities without a local rowid.
Dataset merge UUIDs are separate from application dataset UUIDs. Valid
provenance UUIDs and campaign UUIDs are retained. Key identifiers have
namespace-derived identities because they already identify the same key across
copies. Relationships have portable natural keys; auxiliary identity mappings
also track their local lifecycle.

Each `change_log` row describes one operation, not one entity. Its operation
UUID identifies that particular edit; the stored payload's `entity_id` references the affected
`entity_identity.entityid`. Many edits can reference the same entity. In the
portable representation, this reference is exposed as `entity_uuid`, and its
table name as `kind`. These columns are derived rather than repeated in every
physical operation row. If dataset rowid 17 maps to entity UUID E, an update
and later deletion both target E. A different archive can map E to rowid 31.
Reusing rowid 17 after deletion creates a different entity UUID, so the old
operations cannot accidentally target its replacement. The application-level
`dataset.uuid` remains separate from this general merge identity.

`change_log` is an operation index: local `opid`, the unique operation UUID,
and a block ID/position (both NULL for an uncompressed tail operation).
Payloads retain sequence, a fresh diagnostic timestamp, entity reference,
portable key, action, before/after values and causal parents.
Writer and transaction UUIDs live once in `history_transaction`, referenced
by the payload's `transaction_id`. `history_action` supplies integer action
codes. Operation, entity, writer, transaction and frontier UUIDs use 16-byte
BLOBs. Parents are packed consecutive 16-byte UUIDs, including every parent
at a merge frontier; an empty BLOB represents no parents. When the portable
object key is the entity UUID, a NULL stored key means to derive it from the
entity mapping. Relationship keys keep their portable natural-key JSON.

Top-level string `name` fields in before/after values use a pair of integer
references into `history_path` and `history_role`. Paths preserve the exact
prefix, including separators. Roles store repeated basenames. A role with
`uses_stem=1` also reuses the final directory component: `323/323.xyz` and
`78/78.xyz` share the `.xyz` role. Literal names and Unicode round-trip
without substituting text in arbitrary user metadata. Application tables
retain their original names, UUIDs and columns; this encoding applies only
to history storage.

The merge reader expands all local dictionaries to canonical portable records
before comparing operations or translating references. Forks may assign
different integer codes to the same kind, path or role. All dictionary and
transaction allocations participate in the application transaction and its
savepoints, so rollback does not leave allocated metadata behind.

Baseline entries are synthetic inserts. `merge_meta` stores the baseline UUID
and protocol; `merge_head` stores
the current causal frontier. Every new operation references the entire known
frontier. Ancestry, rather than clocks or source modification times, determines
whether changes are sequential. Imported operations retain their original IDs,
parents and transactions, so round trips and three-copy exchange deduplicate.

The registry in `hpc_campaign.merge` declares every integer reference and
supported column. Null and zero references retain their sentinel meaning.
Local integer primary keys are omitted from portable values. References carry
table and UUID. Every BLOB is retained as base64 of its exact stored bytes with
a SHA-256 integrity digest, including ciphertext and compressed metadata.
History and payloads are never garbage-collected.

This normalized layout is the sole supported ACA 0.8 history format, marked
as protocol 3. Experimental 0.8/protocol-1 and protocol-2 archives must be rebuilt. There is
no legacy history decoder or migration path. Upgrading 0.7 creates a new
baseline directly in the normalized layout.

For inspection, the Python decoder returns portable operation records with
UUID strings and decoded names. It works on ordinary read-only SQLite
connections without registering SQL functions or creating views:

```python
import sqlite3
from hpc_campaign.history_storage import HistoryStorage

con = sqlite3.connect("file:example.aca?mode=ro", uri=True)
operations = HistoryStorage(con).records()
for operation in operations.values():
    print(operation["kind"], operation["action"], operation["entity_uuid"])
```

Ordinary SQLite tools can inspect the operation index and block allocation
without decoding functions:

```sql
SELECT count(*) AS operations FROM change_log;
SELECT count(*) AS tail_operations FROM history_tail;
SELECT id, row_count, raw_size, length(data) AS compressed_bytes
FROM history_block;
```

### Compressed blocks and durable tail

New operations are inserted into `history_tail` and the UUID-unique
`change_log` index in the same application statement/transaction. Their
normalized metadata uses the dictionaries above. `history_tail_state` keeps a
transactional byte count; it is not an in-memory cache. At approximately
1 MiB of serialized data, the complete tail is sealed automatically into an
immutable `history_block`, using Zstandard level 3. A single operation larger
than the target gets its own larger block. Small edits remain durable in the
uncompressed tail across closes and restarts.

Block rows are compact JSON arrays of the normalized fields. Packed binary
parents are represented as hex within that serialization and compressed with
the rest of the block. The operation UUID remains solely in the relational
index; each block row includes its local operation ID for index validation.
Each block records its codec, encoding version, decoded byte size, row count,
SHA-256 of its decoded bytes, and a Zstandard frame checksum. The reader checks
these plus every block/position pointer, tail byte count, and operation coverage.
It rejects missing, duplicated, misdirected or corrupt payloads.

Automatic sealing runs inside capture's application SQL statement, or the
merge/baseline caller's transaction. Inserting the block, redirecting index
entries, clearing the tail and resetting its byte count roll back together,
including at savepoints. No previously sealed block is rewritten. Explicit
`HistoryStorage(con).seal()` can seal a partial tail; it uses a savepoint and
never commits an existing caller transaction. It is optional for durability.

Merging reads both blocks and tails and expands their local dictionary IDs
into portable records. Incoming records are re-encoded for the destination
and appended through the same tail/sealing path; compressed blocks are not
copied between databases with different dictionary IDs. Operation identities,
transactions, timestamps, parents and payload contents are retained. Block
boundaries have no causal meaning. Conflicts and failed writes roll back all
application, dictionary, index, tail and block changes. Sources are read-only.
The current merge algorithm still materializes complete portable histories in
memory; compression reduces disk storage, not that memory requirement.

Persistent AFTER triggers call a connection-local capture function. Identity,
operation and frontier edits occur inside the same SQLite statement/transaction
as application edits. Rollback and savepoint rollback undo all of them.
Changing a relationship key emits delete and insert operations. Changing local
rowids directly is unsupported. Recursive triggers cover SQL REPLACE deletes.
The connection trace callback tracks transaction boundaries, including outer
savepoint transactions, and records a shared transaction UUID; sequence orders
operations within that transaction. Reopened connections always get a fresh
writer UUID. No writer metadata copied in a file is reused to generate IDs.

Manager initializes every writable connection. Other Python writers must call
`initialize_connection(connection)` before writing. Replay starts a fresh writer
session and holds its capture control in Python; SQL has no capture-disable
function. Do not replace its
trace callback or disable recursive triggers. Uninitialized SQL connections
fail when triggers call the missing capture function. History tables and
capture functions are internal; deliberately bypassing capture or modifying
internal storage is unsupported. There is no SQL JSON-extension requirement.

Merge opens a read-only source transaction and checks each live snapshot
against its captured state. It combines causal histories, detects conflicts,
and rehearses the complete resulting state in private SQLite storage.
Reconstruction allocates destination rowids and translates UUID references in
dependency order, retaining existing destination rowids. Final application and
history import use one transaction, preserving atomic multi-row results even
when original writer operations span several committed transactions. Capture
is suppressed only on the replay connection; imported operations are inserted
with their original IDs. Constraint failures, dangling references, duplicate
time-series positions, payload digest errors, provenance hashes and the active
provenance graph are validated before commit.

This first implementation materializes the combined final state and retains
all intermediate operations. Preview copies the database into memory, and
history scans/ancestry checks favor clarity over large-history performance.
Large embedded payloads require corresponding memory and history storage.
