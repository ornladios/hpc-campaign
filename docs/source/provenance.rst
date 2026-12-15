Provenance
==========

Provenance records how data are created and used, following the standards
established by `W3C PROV <https://www.w3.org/TR/prov-overview/>`_. It describes
the Plans, Activities, Entities, and Agents involved in a workflow. HPC Campaign
stores these records in the campaign archive and exports them as PROV-JSON.

Concepts and names
------------------

* **Plan**. A description of a workflow, configuration, or method associated
  with an Activity. It can reference a configuration file or script, or contain
  the Plan text.
* **Activity**. A step carried out in a workflow, such as a simulation,
  reduction, or visualization. It uses input Entities and generates outputs.
* **Entity**. A data product, such as a variable, dataset, or image.
  A variable belongs to a registered dataset and can record units and a
  coordinate system.
* **Agent**. A person, software package, organization, or instrument responsible
  for an Activity. Software Agents can include version information.

Metadata can be attached to each of these concepts as PROV attributes. The
``Manager`` API provides specific fields such as Plan text, variable units,
and Agent versions. Activities also accept a ``metadata`` mapping for
additional information. Other custom attributes can be supplied in an imported
W3C PROV document.

Supported Activity types
------------------------

The ``Manager.add_activity`` API supports five types for describing an
Activity.

* ``simulation`` describes an Activity classified as a simulation step.
* ``reduction`` describes an Activity involving data reduction.
* ``projection`` describes an Activity involving a mapping to another space
  or representation.
* ``quantity_of_interest`` describes an Activity involving the calculation of
  a result of interest, such as a total, average, or profile.
* ``visualization`` describes an Activity involving the creation of images
  or videos from data.

Pass the type as the first argument to ``add_activity``. These types describe
the recorded step and do not execute the corresponding operation. Additional
Activity types can be included in imported W3C PROV documents, but cannot be
created through ``add_activity``.

A simulation and visualization workflow
---------------------------------------

In the example, a simulation produces pressure, a reduction produces reduced
pressure, and a visualization creates an image from the reduced result. Provenance
records which Activity produced each Entity and which inputs contributed to it.
Agents identify the software or people responsible, and Plans describe the
configurations or methods associated with the steps.

These relationships allow a user to follow an image back through its reduction
to the simulation data. Dataset registration records where the products are
located. Provenance records how those products are related.

Recording provenance in Python
------------------------------

Use the ``Manager`` API to add provenance to a new or existing campaign archive.
Dataset registration and provenance authoring are separate operations. The
campaign constructor and ``open`` do not accept provenance arguments.

The following example assumes the simulation, reduction, and renderer have
already produced their files. HPC Campaign records the workflow rather than
executing those applications. Substitute paths and variable names from your
own workflow.

Register the products
^^^^^^^^^^^^^^^^^^^^^

Open the campaign and register the datasets and image before referring to them
in provenance.

.. code-block:: python

   from hpc_campaign import Manager

   manager = Manager(archive="pressure-workflow.aca", campaign_store=".")
   manager.open(create=True)
   manager.data("runs/simulation.bp", name="simulation")
   manager.data("analysis/reduced.bp", name="reduced")
   manager.image("images/pressure.png", name="pressure-image", store=True)

Declare the Entities
^^^^^^^^^^^^^^^^^^^^

``add_variable`` requires ``dataset``, ``variable``, and ``definition``.
``dataset`` is the registered campaign dataset name, and ``variable`` is the
variable name within that dataset.

A definition identifies what the variable represents. For example, variables
named ``P`` and ``P_reduced`` can both have the definition ``pressure``. This
records their shared meaning even though their names and datasets differ.
``definition`` is a short identifier rather than a prose description. It must
start with a letter and contain only letters, digits, or underscores.

``units`` and ``coordinate_system`` are optional metadata. The example includes
units and omits the coordinate system. ``variable_id`` is also optional and is
generated automatically when omitted.

.. code-block:: python

   pressure = manager.add_variable(
       dataset="simulation",
       variable="P",
       definition="pressure",
       units="Pa",
   )
   reduced_pressure = manager.add_variable(
       dataset="reduced",
       variable="P_reduced",
       definition="pressure",
       units="Pa",
   )
   image = manager.add_dataset_entity("pressure-image")

Each call returns a PROV Entity reference to pass to Activities. Images and
videos use dataset Entities directly, without variable wrappers.
Declaring an Entity does not assert which Activity produced it.

Record software and a Plan
^^^^^^^^^^^^^^^^^^^^^^^^^^

Agents and Plans are optional associations for an Activity. Create them before
referring to them in an Activity call. ``add_agent`` requires the Agent kind.
Its name and version are optional. ``add_plan`` requires a name, while
``location`` and ``value`` are optional and may be supplied together or omitted.

.. code-block:: python

   simulation_software = manager.add_agent("software", "simulation-code", version="1.0")
   simulation_plan = manager.add_plan(
       "simulation configuration",
       location="inputs/simulation.yaml",
   )

``location`` records a reference and does not embed that file. Use ``value``
to store Plan text. Register a configuration separately with ``manager.text``
when the file should be included in the campaign archive.

Record the Activities
^^^^^^^^^^^^^^^^^^^^^

An Activity names its outputs and, when present, its causal inputs. Mapping keys
are roles describing how products participate in a step. A simulation can be a
root Activity with no causal inputs. ``action`` and a nonempty ``outputs``
mapping are required. ``inputs``, ``name``, ``agent``, ``plan``, ``context``,
``derivations``, and ``metadata`` are optional. The example associates software
and a Plan only with the simulation.

.. code-block:: python

   simulation_result = manager.add_activity(
       "simulation",
       name="pressure simulation",
       outputs={"pressure": pressure},
       agent=simulation_software,
       plan=simulation_plan,
   )
   manager.add_activity(
       "reduction",
       name="pressure reduction",
       inputs={"source": pressure},
       outputs={"reduced_pressure": reduced_pressure},
   )
   manager.add_activity(
       "visualization",
       name="pressure rendering",
       inputs={"color_by": reduced_pressure},
       outputs={"image": image},
   )

The simulation generates pressure. The reduction uses pressure, generates
reduced pressure, and records that the reduced product derives from pressure.
The visualization records the corresponding relationships for its image.
Agents and Plans can also be associated with the reduction and visualization.
``add_activity`` returns an object whose ``activity`` and ``outputs`` attributes
contain the recorded references.

Inputs, outputs, and context
----------------------------

By default, every output derives from every causal input. For a branching step,
``derivations`` maps output roles to the input roles that contribute to them.
The following illustrates the arguments for additional products already
declared as Entities.

.. code-block:: python

   manager.add_activity(
       "reduction",
       inputs={"pressure": pressure, "temperature": temperature},
       outputs={"pressure": new_pressure, "temperature": new_temperature},
       derivations={"pressure": ["pressure"], "temperature": ["temperature"]},
   )

Supporting information can be supplied through ``context``. For example, a
visualization can use a data-model Plan as context while taking pressure as its
causal input. Context records Usage without asserting that outputs derive
from it.

.. code-block:: python

   data_model = manager.add_plan("data model", location="inputs/data-model.json")
   # alternate_image is a separately registered image Entity.
   manager.add_activity(
       "visualization",
       inputs={"color_by": reduced_pressure},
       outputs={"image": alternate_image},
       context={"data_model": data_model},
   )

Input and context roles must be distinct. Each output must be a new product for
that Activity, and an Entity can have at most one producing Activity. Causal
relationships must be acyclic. Failed authoring leaves existing provenance
unchanged. The first successful authoring call creates the stored document
named ``campaign-provenance``.

Images, videos, and sequences
-----------------------------

Use ``add_dataset_entity`` for a registered image or video that participates in
an Activity. For a registered visualization sequence, use
``add_visualization_sequence_entity`` to record ordered membership.

.. code-block:: python

   # pressure-frames is an existing campaign visualization sequence.
   sequence = manager.add_visualization_sequence_entity("pressure-frames")

The returned Entity is a collection snapshot. Unchanged membership reuses the
existing snapshot, while changed membership creates a new one. Membership
records order and inclusion without asserting producers or causal dependencies
for the members.

Snapshots preserve membership rather than copies of mutable media files.
Register rerendered media under new dataset names and record their producing
Activities to preserve earlier products.

Visualization arguments such as ``source_files`` and ``variables`` record
catalogue associations. These associations do not replace explicit provenance
Activities and derivations.

Reading and exporting provenance
--------------------------------

List stored documents, load one by name or UUID, or export its canonical
PROV-JSON representation.

.. code-block:: python

   documents = manager.prov_documents()
   document = manager.prov_document("campaign-provenance")
   manager.export_prov("campaign-provenance", "pressure-provenance.json")

``prov_document`` returns a ``prov.model.ProvDocument`` whose records can be
inspected with the Python ``prov`` package. Loading it does not modify the
stored copy. Close the manager when finished. Successful operations have
already committed their changes.

.. code-block:: python

   manager.close()

Importing provenance
--------------------

Existing W3C PROV documents can also be stored in a campaign. With an open
manager, load a PROV-JSON file and import it under a new name.

.. code-block:: python

   from prov.model import ProvDocument

   imported = ProvDocument.deserialize("external-provenance.json", format="json")
   document_id = manager.add_prov_document(imported, name="external-workflow")

Imports are inactive by default. Activate a document to include its records in
the active graph used for authoring and Entity lookup. Activation validates
its records and relationships against the active campaign graph.

.. code-block:: python

   manager.set_prov_document_active(document_id, active=True)
   active_documents = manager.prov_documents(active=True)

Alternatively, pass ``activate=True`` to ``add_prov_document``. Inactive imports
remain stored but are excluded from active authoring and lookups. Each stored
document must have a unique name.

API operations
--------------

The provenance methods are available on ``Manager``.

* ``add_variable`` returns a variable Entity reference. Required
  arguments are ``dataset``, ``variable``, and ``definition``. Optional
  descriptions include ``units`` and ``coordinate_system``.
* ``add_dataset_entity(name)`` registers a dataset Entity and returns its
  reference. Unchanged registration performs no write. Call it again to refresh
  newly added replica locations.
* ``dataset_entity(name)`` looks up a registered dataset Entity in active
  documents. It raises ``LookupError`` if none is registered.
* ``add_visualization_sequence_entity(name)`` returns the current ordered
  sequence snapshot, registering it if necessary.
* ``visualization_sequence_entity(name)`` looks up a snapshot matching current
  membership. It raises ``LookupError`` if none is registered. Lookup does not
  refresh membership or create records.
* ``add_agent(kind, name)`` returns an Agent reference. Supported kinds are
  ``person``, ``software``, ``organization``, and ``instrument``. ``version``
  optionally records version information.
* ``add_plan(name)`` returns a Plan reference. ``location`` and ``value``
  optionally record a reference and Plan text.
* ``add_activity(action, outputs=...)`` returns an Activity reference and output
  references. Supported actions are ``simulation``, ``reduction``, ``projection``,
  ``quantity_of_interest``, and ``visualization``. Optional arguments include
  ``inputs``, ``name``, ``derivations``, ``context``, ``metadata``, ``agent``,
  and ``plan``. ``metadata`` accepts a mapping with JSON-serializable values,
  such as ``metadata={"resolution": 256}``.
* ``prov_documents(active=None)`` lists document metadata. Pass ``True`` or
  ``False`` to filter by activation state.
* ``prov_document(document_id)`` loads a document by UUID or name.
* ``export_prov(document_id, path)`` exports its stored PROV-JSON.
* ``add_prov_document(document, name=...)`` stores a document and returns its
  UUID. ``activate`` defaults to ``False``.
* ``set_prov_document_active(document_id, active=True)`` changes activation and
  returns updated document metadata.

The authoring calls accept optional UUID arguments named ``variable_id``,
``agent_id``, ``plan_id``, and ``activity_id`` respectively. IDs are generated
when omitted. Pass a ``uuid.UUID`` when supplying an ID explicitly.

Runnable examples
-----------------

Both example scripts create complete campaigns using placeholder data and a
small valid image. They record the workflow without running a simulation,
reduction, or renderer. Run them from a repository checkout with a new output
directory. They refuse to overwrite an existing campaign archive.

Simulation to image
^^^^^^^^^^^^^^^^^^^

Run ``examples/provenance_hello_world.py`` with the following command.

.. code-block:: bash

   python examples/provenance_hello_world.py /tmp/pressure-provenance

The example records the following workflow. Arrows connect Activities to the
Entities they generate and Entities to the Activities that use them.

.. figure:: _static/provenance-simple-workflow.svg
   :alt: Simulation generates pressure, reduction uses pressure and generates reduced pressure, and visualization uses reduced pressure and generates an image.
   :width: 100%
   :align: center

   Provenance for the simulation-to-image example.

After registering the placeholder datasets, the example declares pressure and
records the simulation that produced it.

.. code-block:: python

   pressure = manager.add_variable(
       dataset="simulation",
       variable="pressure",
       definition="pressure",
   )
   manager.add_activity(
       "simulation",
       name="simulation",
       outputs={"pressure": pressure},
   )

``add_variable`` creates the pressure Entity and returns its reference.
``add_activity`` records its generation by the simulation. This root Activity
has no causal inputs. The example omits optional Agents and Plans to keep the
first workflow small.

The next step reuses the pressure reference as an input to reduction.

.. code-block:: python

   reduced_pressure = manager.add_variable(
       dataset="reduced",
       variable="pressure",
       definition="pressure",
   )
   manager.add_activity(
       "reduction",
       name="reduction",
       inputs={"source": pressure},
       outputs={"reduced_pressure": reduced_pressure},
   )

The reduced product is a separate Entity even though its definition is also
``pressure``. The reduction uses the original pressure, generates the reduced
product, and records the derivation between them. Passing Entity references
connects the steps in the graph.

The example registers the generated PNG, then records its producer.

.. code-block:: python

   manager.image(image_path, name="pressure-image", store=True)
   image = manager.add_dataset_entity("pressure-image")
   manager.add_activity(
       "visualization",
       name="visualization",
       inputs={"color_by": reduced_pressure},
       outputs={"image": image},
   )

``manager.image`` registers the payload. ``add_dataset_entity`` makes that
registered image available as a provenance Entity. The visualization Activity
records that the image derives from reduced pressure, which is used in the
``color_by`` role.

The example then exports and reads the stored provenance.

.. code-block:: python

   export_path = campaign_store / "provenance-hello-world.json"
   manager.export_prov("campaign-provenance", export_path)

   # Read the persisted graph to inspect the image's complete ancestry.
   document = manager.prov_document("campaign-provenance")
   print("Image ancestry:")
   print(describe_ancestry(document, image))
   return export_path

Exporting writes a PROV-JSON copy while the provenance remains in the archive.
``describe_ancestry`` is a helper defined in the example, rather than a
``Manager`` method. It follows stored Generation and Derivation records to
print the image ancestry.

.. code-block:: text

   Image ancestry:
   pressure-image
     produced by visualization
       derived from reduced.pressure
         produced by reduction
           derived from simulation.pressure
             produced by simulation

The indentation shows the chain from the image to the simulation output.

A branching workflow
^^^^^^^^^^^^^^^^^^^^

Run ``examples/provenance_workflow.py`` for a workflow that also records a
quantity of interest, software Agents, and a simulation Plan.

.. code-block:: bash

   python examples/provenance_workflow.py /tmp/pressure-workflow

The graph branches when reduced pressure is used by both the quantity-of-interest
Activity and the visualization. The quantity-of-interest Activity produces a
separate total-pressure Entity, which the visualization does not use. Solid
arrows show data inputs and generated products. Dashed lines connect Activities
to their software Agents. Plans are omitted from the diagram.

.. figure:: _static/provenance-branching-workflow.svg
   :alt: Simulation produces pressure, reduction produces reduced pressure, which branches to a quantity-of-interest Activity that produces total pressure and to a visualization Activity that produces an image.
   :width: 100%
   :align: center

   Provenance for the branching workflow example.

Its reduction records software and method metadata alongside the data
relationships.

.. code-block:: python

   mgard = manager.add_agent("software", "MGARD", version="example")
   reduced_pressure = manager.add_variable(
       dataset="reduced-products",
       variable="P_reduced",
       definition="pressure",
       units="Pa",
       coordinate_system="boozer",
   )
   manager.add_activity(
       "reduction",
       name="reduction",
       inputs={"source": pressure},
       outputs={"result": reduced_pressure},
       metadata={"method": "mgard", "error_bound": 0.001},
       agent=mgard,
   )

The ``agent`` association identifies MGARD as the responsible software.
``metadata`` records the reduction method and error bound. These fields add
detail to the Activity without creating additional data dependencies.

The quantity-of-interest Activity records the total-pressure result as its own
output. It uses reduced pressure as its input. This example labels the operation
as a sum, but does not perform the calculation.

.. code-block:: python

   analysis_software = manager.add_agent("software", "QoI analysis", version="example")
   total_pressure = manager.add_variable(
       dataset="qoi-products",
       variable="total_pressure",
       definition="total_pressure",
       units="Pa",
   )
   manager.add_activity(
       "quantity_of_interest",
       name="quantity_of_interest",
       inputs={"pressure": reduced_pressure},
       outputs={"total": total_pressure},
       metadata={"operation": "sum"},
       agent=analysis_software,
   )

The visualization then uses reduced pressure to produce the image. It does not
use the total-pressure Entity.

.. code-block:: python

   visualization_software = manager.add_agent("software", "Visualization software", version="example")
   image_path = payload_dir / "pressure.png"
   Image.new("RGB", (16, 16), color="navy").save(image_path)
   manager.image(image_path, name="pressure-image", store=True)
   image = manager.add_dataset_entity("pressure-image")
   manager.add_activity(
       "visualization",
       name="visualization",
       inputs={"color_by": reduced_pressure},
       outputs={"image": image},
       metadata={"representation": "isosurface"},
       agent=visualization_software,
   )

The image derives from ``reduced_pressure``. The quantity-of-interest Activity
also uses that Entity and produces ``total_pressure`` as a separate output.
The visualization Agent identifies the software, and Activity metadata records
the representation.

The ancestry helper follows the image's causal path through reduced pressure
to the simulation output.
