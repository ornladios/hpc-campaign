[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Documentation](https://readthedocs.org/projects/hpc-campaign/badge/?version=latest)](https://hpc-campaign.readthedocs.io/en/latest/?badge=latest)

## Documentation

Documentation is hosted at [readthedocs](https://hpc-campaign.readthedocs.io).
See [Installation](https://hpc-campaign.readthedocs.io/en/latest/installation.html) for installation instructions. It can be installed by `pip3 install hpc-campaign` but needs to be configured before first use.

# hpc-campaign
HPC Campaign Management is a set of Python scripts for creating small metadata files about large datasets in one or more locations, which can be shared among project users, and which refer back to the real data. 

A Campaign Archive file can contain

- metadata of ADIOS2 BP5 datasets 
- metadata of HDF5 files 
- images (stored inside the campaign archive, or reference to a remote image)
- text files (stored compressed in campaign archive, or reference to a remote text file)

Each dataset can have multiple replicas, in multiple host/directory locations. Datasets are assigned a unique identifier at first insert and then all history of replicas can be tracked by the unqiue identifier. Special locations can be designated as *archives*, meaning they are not directly accessible but first have to be restored to some location. 

Campaign management requires an I/O solution to support 

- extracting metadata from datasets
- handling the metadata file (.ACA) as a supported file format
- understand that the data is remote and support remote data access for actual data operations.

Currently, this toolkit is being developed for the `ADIOS I/O framework <https://adios2.readthedocs.io/>`_, however, the intention is to make this toolkit extendible for other file formats and I/O libraries. 


# hpc_campaign manager
Script to create/update/delete a campaign archive.

This is the code to create a campaign archive of small files that can be shared with users and which contains references to the actual data in large files. 

Example 1: add existing files on a resource 
```
hpc_campaign manager myproject/mycampaign_001.aca create
hpc_campaign manager myproject/mycampaign_001.aca dataset file1.bp restart/restart.bp`
```

Example 2: add existing files on a resource and encrypt them with a keyfile
`hpc_campaign manager myproject/mycampaign_001.aca -k keyfile dataset file1.bp restart/restart.bp` 

Example 2: create a new campaign file and add datasets pointing to an S3 bucket
`hpc_campaign manager mys3campaigns/shot001.aca create dataset --hostname SERVERNAME --s3_bucket /example-bucket --s3_datetime "2024-10-22 10:20:15 -0400" file1.bp file2.bp file3.bp`

Note: use `SERVERNAME` in the host configuration file to specify on a local resource to how to connect to it

# hpc_campaign genkey
Script to generate a key file used to encrypt files added into a campaign archive.

Anyone with the keyfile can process a campaign archive but without it one can only list the content of the archive itself (list of files, host, folders and creation times).

The encoding key in the file is stored as plain text by default. Optionally, a password can be used to encrypt the key itself. Only those who has the keyfile and know the password, can process the campaign archive. 

Example 1: Generate a keyfile. 
`hpc_campaign genkey generate keyfile`

Example 2: Generate a password-encrypted keyfile 
`hpc_campaign genkey generate -p keyfile`

Example 3: Verify a password encrypted keyfile. Asks for the password and decrypts the key in memory to verify the key/password combo is valid. 
`hpc_campaign genkey verify keyfile`

Example 4: Print keyfile information. It does not ask for password.
`hpc_campaign genkey info keyfile`

# hpc_campaign connector
SSH tunnel and port forwarding using paramiko.

This is a service that needs to be started on the local machine, so that ADIOS can ask for connections to remote hosts, as specified in the remote host configuration. Additionally, this scripts loads the available keyfiles, and serves to ADIOS on demand. 

Example: `hpc_campaign connector -c ~/.config/hpc-campaign/hosts.yaml -p  30000`

Note that ADIOS currently looks for this service on fixed port 30000

## Provenance

Provenance records how data are created and used, following the standards
established by W3C PROV. It describes the Plans, Activities, Entities, and
Agents involved in a workflow.

A Plan is a short description of a workflow, configuration, or method. An
Activity is a step carried out in the workflow, such as a simulation, analysis,
or visualization. An Entity is a data product, such as a simulation variable,
reduced result, or image. An Agent is a person, software package, organization,
or instrument responsible for an Activity.

For example, a simulation Activity can use a simulation Plan and produce a
pressure Entity. A reduction Activity can use that pressure Entity and produce
a reduced-pressure Entity. A visualization Activity can use the reduced result
and produce an image Entity. Software Agents can be associated with each
Activity to identify the software that carried it out.

These records describe the workflow and its data relationships. The simulation
Activity is recorded as producing pressure, the reduction as using pressure and
producing reduced pressure, and the visualization as using reduced pressure and
producing the image. This makes it possible to follow the image back through the
reduction to the simulation data and identify the software and Plans associated
with each step.

Provenance can be added with explicit calls to the `Manager` API, such as
`add_variable()`, `add_activity()`, `add_agent()`, and `add_plan()`. Existing
W3C PROV documents can also be stored with `add_prov_document()`. Creating a
campaign archive does not accept provenance records as creation arguments.

## ACA 0.8 format changes

### Ability to merge changes from divergent copies of the same campaign

Archives now record persistent identities and transactional change history.
Upgrade an existing archive once before copying it, then preview or apply merges
between copies. See [the merge workflow and protocol](docs/aca08-merge.md).

### Importing a TAR file

Read a local, uncompressed TAR and register its text (including compressed text),
BP, HDF5 and image datasets as non-embedded replicas:

```sh
hpc_campaign manager collection.aca tar /scratch/1.tar
hpc_campaign manager collection.aca tar /scratch/1.tar /scratch/1.tar.idx \
  --host storage.example.org --directory /collections/pubchem --protocol https \
  --include-patterns '^323/' '^78/' --exclude-patterns 'Hessian'
```

The optional index selects only listed members. Its CSV rows retain the format
`type,offset,data_offset,size,"member/path"`, with an optional sixth field `embed`
to embed individual text or image members. Without an index, all supported members
are considered. Filters use Python regular expressions against TAR dataset paths;
any include may match, and excludes take precedence. BP directories form one dataset.
Existing datasets with the same name and format receive another replica.

Destination options describe the final TAR location; the TAR must still be locally
readable during import. Defaults are the local host, TAR parent directory, and `fs`.
The TAR basename is retained at the destination. Metadata needed to describe BP and
HDF5 datasets is stored as with the `data` command.

The Python API provides the same behavior through
`Manager.tar(file, index=None, include_patterns=None, exclude_patterns=None,
host=None, directory=None, protocol="fs")` (options after `index` are keyword-only).

TAR imports compact the campaign with SQLite `VACUUM` after a successful commit.
Use `tar ... --no-vacuum` (Python: `Manager.tar(..., vacuum=False)`) to skip
this rewrite during repeated imports and reuse free pages. Compact an existing
archive explicitly with `hpc_campaign manager collection.aca vacuum` or
`Manager.vacuum()`. Compaction preserves history, including its uncompressed tail,
and requires no active transaction. It rewrites the database, can require temporary
disk space up to twice the archive size, and can be blocked by other connections.

### Publication archives without history (ACA 0.8)

For large final collections that do not need fork merging, create a publication
archive with:

```sh
hpc_campaign manager --no-history pubchem-publication.aca tar 1.tar 1.tar.idx
```

The mode is stored in the archive: later commands can edit it without repeating
`--no-history`. No change log, history blocks, or merge entity identities are
created. Data, embedded metadata, provenance documents, and normal readers remain
available. Merge previews and merges are rejected, including merges of copies.
Normal archives continue to record history by default.

To remove history from an existing ACA 0.8 archive:

```sh
hpc_campaign manager pubchem-publication.aca remove-history
```

This command warns and asks for confirmation (default: cancel). Confirming
permanently removes history and disables merging, then vacuums the archive. It
preserves live application records and does not change other archive copies.
The mode cannot be switched back to recover the lost history. If vacuum fails,
history removal has already committed; rerun `vacuum` to compact the file.
`--no-history` refuses to discard history from an existing normal archive.

Python: `Manager(path, no_history=True)` creates a publication archive;
`Manager(path)` respects its persisted mode. `manager.history_enabled` reports
its mode. `manager.remove_history(confirm=True)` explicitly acknowledges permanent
history removal; the Python method never prompts and refuses pending transactions.
