Release 0.7.2 implementation notes
===================================

These notes describe changes on ``release_072`` since ``release_071`` that
extend the developer workflows and index internals documented in this guide.
For API examples, see :doc:`../usage_api` and :doc:`../provenance`.
The package release is 0.7.2; the ACA format version remains 0.7.

Visualization catalogue and payloads
------------------------------------

``manager.py`` exposes registration methods; ``manager_funcs.py`` normalizes
arguments, resolves live datasets, and writes SQLite records. ``info.py``
loads these records for consumers and ``info --images`` output.
``ensure_visualization_tables`` creates additive tables, including when an
older archive is opened for visualization registration:

* ``visualization_sequence`` stores the sequence ID, unique name, visualization
  type, thumbnail item UUID, and serialized metadata.
* ``visualization_variable`` links a sequence to a source dataset ID, variable
  name, and role. The variable name is relative to that dataset.
* ``visualization_file`` links a sequence to a whole source dataset and role.
  File associations support text, images, and other registered datasets without
  requiring a variable association.
* ``visualization_item`` stores ordered items by sequence ID and zero-based
  item order, with item type, dataset UUID, and optional serialized metadata.

Items support ``IMAGE``, ``VIDEO``, and ``SCALAR_FIELD``. Resolve references to
live datasets and check their formats before storing associations. File specs
normalize to ``{"dataset": name, "role": role}``; the default role is
``source``, and duplicate normalized specs are removed. These catalogue links
do not author scientific provenance.

In-memory images must be embedded (``store=True``). Registration stores their
bytes through ``file`` and ``repfiles`` and records replica dimensions in
``resolution``. Scalar fields use the ``SCALAR_FIELD`` dataset format and a
``scalar_field(datasetid, metadata)`` table. The current payload contract is a
nonempty, raw, uncompressed two-dimensional field with shape
``[height, width]`` and a declared dtype. Sequence compatibility checks include
shape, dtype, byte order, layout, encoding, compression, and value encoding.

``Manager.video`` registers opaque video bytes and attaches physical-time
metadata to the visualization item. It requires a frame count, supplied by the
caller or obtained with optional ``ffprobe``. Explicit frame times, an inclusive
time range, or indices into source time values resolve to one finite,
non-decreasing time per frame. A one-frame range requires equal endpoints.
This registration path does not transcode video.

``Manager.add_image_tar`` registers image replicas from a TAR index without
embedding image bytes. Keep archive membership and byte offsets intact when
changing this path; readers retrieve the original archive members.

Regression coverage is in ``tests/test_visualization_sequence.py``,
``tests/test_adios_image_ingest.py``, and ``tests/test_video.py``.

Atomic publication
-------------------

``image_publication.py`` implements ``Manager.publish_image`` and
``Manager.publish_video`` for embedded products. Unlike the individual
registration calls, each publication reserves the SQLite writer with
``BEGIN IMMEDIATE`` before looking up the publication UUID. The payload,
replicas, associations, and catalogue record commit together; exceptions roll
back the entire operation. Helpers called from this transaction must preserve
``commit=False`` rather than committing intermediate work.

A retry using the same publication UUID and kind returns the stored record,
even when the supplied payload differs. Validate the title and UUID before the
lookup; a retry is not an update operation. Reusing the UUID across image and
video kinds fails. Pending transactions and encrypted campaigns are rejected.

Images must be valid PNG bytes. Video publication requires MP4 bytes, a PNG
preview, and caller-supplied positive width, height, frame count, fps, and
duration. Physical-time metadata, when used, must provide one non-decreasing finite value per encoded frame. The MP4 header is checked here;
this path does not probe or fully decode the movie.

Payload names are ``published-images/<UUID>.png`` or
``published-videos/<UUID>.mp4`` with a PNG poster alongside the latter.
The corresponding TEXT datasets are
``__published_images/<UUID>.json`` and ``__published_videos/<UUID>.json``.
These version-1 records include hashes, names, UUIDs, title, creation time, and
associations and are limited to 128 KiB. A visualization sequence is added only
when variable or file associations exist. Publication creates no PROV records.

``tests/test_image_publication.py`` and ``tests/test_video_publication.py``
cover retries, competing writers, and rollback after intermediate failures.

Provenance storage and validation
---------------------------------

The public authoring facade in ``provenance.py`` builds causal activities and
product entities using ``prov.model``. ``prov_mapping.py`` owns the vocabulary
and stable identifiers. ``prov_store.py`` persists documents;
``prov_validation.py`` validates the proposed union of active documents.

New archives have two additional tables:

* ``campaign_identity(singleton, uuid)`` holds one persistent campaign UUID.
* ``provenance_document(uuid, name, format, content, sha256, active, modtime)``
  holds uniquely named PROV-JSON documents and nanosecond modification times.

``upgrade.py`` adds both tables to legacy 0.7 archives without changing their
format version. Provenance operations on archives lacking storage report that
an upgrade is required. Preserve campaign identity when moving an archive;
SQLite row IDs do not define public PROV identities.

``CampaignProvIds`` constructs identifiers in
``urn:hpc-campaign:<campaign-UUID>:`` using object UUIDs. The vocabulary uses
``urn:hpc-campaign:vocabulary:``. Logical variables retain their identity as
steps are appended. Dataset entities describe registered products, and sequence
entities capture ordered membership snapshots. Reordering a sequence requires
a matching new snapshot before it can be referenced as the current sequence.

Storage serializes with sorted JSON keys, compact separators, UTF-8 text, and
finite numbers, then checks that the PROV library can deserialize the result.
The SHA-256 covers the exact stored UTF-8 content and is verified when loading
it. This is the package's deterministic encoding, not a general PROV-JSON
canonicalization standard.

Writes use ``BEGIN IMMEDIATE`` and reject an already pending transaction.
Replacing a document supports optimistic concurrency through its expected hash.
Activation, replacement, and deactivation validate the resulting active graph
before committing. Inactive imports are parsed, canonicalized, and preserved
without applying active-graph constraints. Active documents must have
self-contained references, compatible identifiers, valid supported scientific
records, unique generation, and acyclic causal relationships. Cross-campaign
references are rejected. Unknown PROV records can remain when their references
are self-contained and respect campaign namespaces.

The authored document is named ``campaign-provenance``. Dataset registration,
visualization associations, and publication remain separate from provenance
authoring. See :doc:`../provenance` for the supported causal API.

Storage, import, mapping, activity, and product regressions live in
``tests/test_prov_store.py``, ``tests/test_prov_import.py``,
``tests/test_prov_mapping.py``, ``tests/test_activity_provenance.py``, and
``tests/test_product_provenance.py``. ``tools/benchmark_provenance_scale.py``
exercises larger graphs.

Schema interpretation
----------------------

``schema.py:interpret_schema_layout`` interprets version-1 ingestion schemas
against known dataset names and time-series membership without opening
ADIOS or HDF5 data. It resolves file groups, append versus file-per-timestep
layouts, timestep extraction, group associations, and time references
normalized onto time-series groups. Unsupported versions and inconsistent
layouts raise ``SchemaInterpretationError``. Keep metadata interpretation
independent of payload reads. Examples are in ``data/schema_examples``;
coverage is in ``tests/test_schema.py`` and ``tests/test_schema_validation.py``.

Globus and connector handoff
----------------------------

Globus storage records use the collection UUID as the campaign host and
``globus`` as its protocol. Paths must be absolute collection paths without
``.`` or ``..`` components. Registration accepts individual objects, BP5
directories, and TAR locations with member offsets supplied by a TAR index.
Registration requires no credentials. Campaign open and variable listing use
embedded metadata without probing remote datasets. Remote authentication and
access errors are reported when payloads are read, including for Globus.
There is no separate per-item HEAD/one-byte GET access check. HTTPS object size
is reused within an open transport and invalidated on close; successful access
is not cached globally across credentials or sessions. Globus TAR reads require corresponding
ADIOS2 ACA and ACX reader support; readers that still reject TAR locations must
be updated before using these catalogues. ADIOS2 performs the eventual remote reads using the HTTPS profile
and credentials prepared by ``globus.py``. See the Globus workflow in
:doc:`../usage_api` for commands.

The optional ``globus`` dependency supplies the SDK, imported only at login.
Login discovers the collection HTTPS origin via Transfer unless ``--endpoint``
is supplied. It requests the collection's HTTPS scope and, for a non-high-
assurance mapped collection discovered through Transfer, the data-access scope.
With an explicit endpoint, authenticated login also requests data access.
``--anonymous --endpoint`` skips SDK authentication and discovery entirely.
Client selection is ``--client-id``, then ``HPC_CAMPAIGN_GLOBUS_CLIENT_ID``, then
the built-in native application UUID.

``prepare_collection`` serializes updates with a directory lock and atomically
adds a collection profile to ``~/.config/hpc-campaign/hosts.yaml``. An existing
HTTPS profile must match the origin; conflicting entries are rejected.
Authenticated login writes ``<collection-UUID>.json`` containing ``origin``,
``access_token``, and ``expires_at`` in ``ADIOS2_GLOBUS_RUNTIME_DIR`` or,
by default, ``~/.config/hpc-campaign/globus``. The directory must belong to the
current user with owner-only access; credential files are written with mode
0600. Tokens are held in memory by the SDK and are not embedded in an ACA.
Anonymous preparation removes an existing runtime token. SDK failures are
reported by error type without exposing response bodies. Keep these properties
when modifying login or diagnostics. Mocked coverage is in
``tests/test_globus.py``. Authenticated TAR reads (including BP, HDF5,
image, and text payloads through ACA and ACX, plus invalid-token rejection)
are covered by ``tests/test_globus_tar_reads.py``. Run this optional test with
``HPC_CAMPAIGN_TEST_GLOBUS_TAR=1`` and a matching ADIOS2 build on ``PYTHONPATH``.
It uses a local TLS range server and test credentials, with no Globus account
or external collection required. It also checks ACA/ACX listing and index
creation against unavailable Globus, HTTPS, S3, SSH, and XRootD endpoints.
Set ``ADIOS2_TEST_BPLS`` to a matching ``bpls`` executable to exercise long
listings against those endpoints as well.

The SSH connector separately supports ``identity_file`` for the destination
and ``jumpidentity_file`` for its jump host. Expand and apply each key to its
own connection, including when reusing a jump connection. Coverage is in
``tests/test_connector_jump_identity.py``.

Index matching and regression fixes
-------------------------------------

In addition to the time-series and embedded HDF5 implementation described in
:doc:`campaign_index`, archive searches now resolve explicit ``./`` and ``../``
paths and patterns from the working directory. Unqualified searches continue
to use the campaign store. Dataset assignment prefers the longest matching
name and requires a complete path component, so ``input`` cannot capture
``input_dir/file``. Preserve these rules when changing filters.

Standalone text variables may lack bounds; missing statistics must stay SQL
NULL. JSON values must preserve their intended types. Calling ``index remove``
without archive arguments removes all indexed archives. Related regressions
are in ``tests/test_index.py`` and ``tests/test_index_hdf5.py``.
