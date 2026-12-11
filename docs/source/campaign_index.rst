.. _campaign-index:

Campaign Index
==============

A Campaign Index (``.acx``) catalogs metadata from one or more Campaign
Archives (``.aca``). It gives you a single entry point for discovering datasets,
variables, and attributes across campaigns. The index stores variable summaries,
including shapes, step counts, and minimum and maximum values when available.
The campaign archives supply detailed metadata and replica locations when a
reader needs to access the underlying data.

.. figure:: hpc-campaign-hierarchy.png
   :alt: ADIOS2 opens a Campaign Index, which references Campaign Archives for datasets and their locations.

   A Campaign Index sits above the archives that describe individual datasets.

Command line
------------

.. code-block:: bash

   hpc_campaign index [options] INDEXFILE {add,remove,ls,dump} [PATTERN ...]

``INDEXFILE`` accepts a name or path. The command appends ``.acx`` if the
extension is omitted. Names are resolved under the campaign store. Absolute
paths and paths starting with ``./``, ``../``, or ``~/`` can point elsewhere.
The campaign store defaults to ``campaignstorepath`` in
``~/.config/hpc-campaign/config.yaml``.

* ``add`` indexes matching ``.aca`` files and creates the index if needed.
  Run it again for an archive to refresh its metadata. Patterns are matched
  against archive paths relative to the store. You can also pass an existing
  archive by absolute path or with a ``./`` or ``../`` prefix.
* ``ls`` lists indexed archives and their indexing dates.
* ``remove`` removes matching entries from the index and leaves the source
  archives in place.
* ``dump`` prints the index tables. It always prints the full index.

For ``add``, ``ls``, and ``remove``, any supplied pattern can match an archive.
With no patterns, each command applies to all archives in its scope. For
``ls`` and ``remove``, patterns match the archive paths stored in the index.

* ``-w``, ``--wildcard`` uses filename wildcards such as ``*`` and ``?``.
  By default, patterns are regular expressions searched within the path. Quote
  patterns so the shell passes them through unchanged.
* ``-s PATH``, ``--campaign_store PATH`` overrides the configured campaign store.
* ``-v``, ``--verbose`` increases verbosity. Repeat it for more detail.
* ``-h``, ``--help`` displays command help.

The following commands build an index from archives under ``experiments/`` in
the store, list its members, and inspect the tables. The final command removes
one archive from the index.

.. code-block:: bash

   hpc_campaign index -s /path/to/campaign-store -w runs add 'experiments/*.aca'
   hpc_campaign index -s /path/to/campaign-store runs ls
   hpc_campaign index -s /path/to/campaign-store runs dump
   hpc_campaign index -s /path/to/campaign-store runs remove '^experiments/run_001\.aca$'

Python
------

``Index(index_file, campaign_store="", verbose=0)`` uses the same path rules
as the CLI. Pass ``campaign_store`` to override the configured store and
increase ``verbose`` for diagnostic output. Use ``open(create=True)`` to open
or create the file. By default, ``open()`` requires an existing index.
``open(truncate=True)`` clears an existing index before use.

``add()``, ``ls()``, and ``remove()`` take a list of patterns and accept
``wildcard=True``. Pass an empty list to match all archives in the operation's
scope. ``ls()`` returns matching archive paths by default. Use
``collect=False`` to print the paths and indexing dates. ``print_tables()``
is the Python equivalent of ``dump``.

.. code-block:: python

   from hpc_campaign import Index

   index = Index("runs", campaign_store="/path/to/campaign-store", verbose=1)
   index.open(create=True)
   try:
       index.add(["experiments/*.aca"], wildcard=True)
       print(index.ls([]))
       index.print_tables()
       index.remove([r"^experiments/run_001\.aca$"])
   finally:
       index.close()

Reading an index with ADIOS2
----------------------------

ADIOS2 2.13.0 can read ``.acx`` files directly. The extension automatically
selects the ``CampaignIndex`` engine in builds with Campaign support. Listing
the indexed variables uses metadata from the index. Reading underlying data
may require access to the referenced archives and their dataset replicas.
Variable names use the form ``archive/dataset/variable``, where ``archive``
includes the path and ``.aca`` extension stored in the index.

.. code-block:: bash

   bpls -l /path/to/campaign-store/runs.acx

.. code-block:: python

   from adios2 import FileReader

   with FileReader("/path/to/campaign-store/runs.acx") as reader:
       for name in reader.available_variables():
           print(name)
