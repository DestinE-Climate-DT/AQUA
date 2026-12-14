.. _aqua-projects:

Projects
========

What is a project?
------------------

A **project** is a Python package that ships its own configuration on top of AQUA core: the configuration files
of the :ref:`analysis <aqua_analysis>`, the ``collections`` of diagnostics, extra grids, fixes and styles, and the
static files of its tools. ``diagnostics`` (the package ``aqua-diagnostics``) is the default project, installed by
:ref:`aqua install <aqua-install>`; others, such as ``climatedt``, are added with
:ref:`aqua project add <aqua-project-add>`. AQUA core is not a project.

Several projects can be installed together, each in its own subfolder of the configuration folder
(e.g. ``$HOME/.aqua/analysis/diagnostics``). They are listed by the ``project`` key of ``config-aqua.yaml``;
the first one is the **active** project, i.e. the one read by default by ``aqua analysis`` and by the Reader,
and another installed project can be selected for one run with the ``AQUA_PROJECT`` environment variable
(see :ref:`aqua-project-context` and :ref:`aqua_analysis_project`). Projects are managed with the
:ref:`aqua project <aqua-project>` commands of the console.

This page is for the developers of a project package: users only need the console commands.

.. _aqua-console-plugins:

The plugin contract
-------------------

``aqua install`` does not hardcode the list of components it knows how to install: besides ``core``,
any Python package can advertise itself as an installable AQUA component through a standard
`entry point <https://packaging.python.org/en/latest/specifications/entry-points/>`_
in the ``aqua.plugins`` group. This is how ``aqua-diagnostics`` is discovered, and it is the mechanism
a project package (e.g. ``aqua-climatedt``) uses to plug into ``aqua project add``, ``aqua update`` and ``aqua list``
without any change in AQUA core.

Every plugin is a **project**: its name is the entry point name (``diagnostics``, ``climatedt``, ...),
which is also the name of its subfolder in the installation, the value of the ``project`` key of
``config-aqua.yaml`` and the argument of ``aqua project add``.
AQUA core is not a plugin and not a project; ``diagnostics`` is the default project, installed by ``aqua install``.

A plugin package needs two things:

1. An entry point declared in its ``pyproject.toml``:

   .. code-block:: toml

       [project.entry-points."aqua.plugins"]
       climatedt = "aqua.climatedt:get_install_dirs"

2. A ``get_install_dirs()`` function, importable from that module, returning a dictionary that follows
   the **plugin contract version 2**:

   .. code-block:: python

       def get_install_dirs():
           return {
               "contract": 2,
               "project": ["analysis", "collections", "grids"],
               "exclusive": [],
               "shared": ["tools"],
           }

The three keys say **who owns** what is installed. The folder names are relative to the ``aqua/<name>/config``
folder of the package (``aqua/<name>/templates`` for the shared ``templates``), and they are installed as follows:

.. list-table::
   :header-rows: 1

   * - Key
     - Installed as
     - Owner
     - Example (``aqua-diagnostics``)
   * - ``project``
     - a subfolder named after the project: ``<config>/<dir>/<name>``. Only ``analysis``, ``collections`` and
       the layered ``fixes``, ``grids`` and ``styles`` (see :ref:`aqua-layers`).
     - the project, in its own subfolder
     - ``analysis``, ``collections``
   * - ``exclusive``
     - a whole folder: ``<config>/<dir>``
     - this project alone: no other package can write there
     - ``definitions``
   * - ``shared``
     - one entry (file or folder) at a time: ``<config>/<dir>/<entry>``. Only ``tools`` and ``templates``.
     - each package owns its entries, which sit next to those of core and of the other projects
     - ``tools`` (``tools/ecmean``, ...), ``templates`` (``templates/collections``)

Rules:

- ``"contract": 2`` is mandatory. A plugin returning a dictionary without it (the version 1 contract of
  older ``aqua-diagnostics`` releases) is rejected and ``aqua install`` stops with an error asking to update that plugin.
- Missing keys default to an empty list and a single folder name is read as a one-item list.
  Unknown keys are rejected, with an error naming the package: among them ``config``, ``flat``, ``files`` and
  ``templates``, the names used before ``project``, ``exclusive`` and ``shared``.
- ``project`` accepts only ``analysis``, ``collections``, ``fixes``, ``grids`` and ``styles``, and at least one of
  ``analysis`` and ``collections`` is mandatory: these folders are what tells that a project is on disk.
  ``shared`` accepts only ``tools`` and ``templates``. Any other folder name is rejected.
  The names ``core`` and ``custom`` are reserved to the layers of grids, fixes and styles and cannot be projects.
- In editable mode (``aqua project add <name> -e <path>``, ``<path>`` being the repository containing ``aqua/<name>/config``)
  the links are made at the ``<config>/<dir>/<name>`` level for the project folders, on the whole folder for the
  exclusive ones and on each entry for the shared ones,
  so that different projects can be editable or not independently.
- ``get_install_dirs()`` may check the version of AQUA core and raise an exception if it is too old:
  the message is shown by ``aqua install``.
- An ``exclusive`` folder belongs to the project that declares it: the installation stops if it already exists,
  ``aqua project update`` replaces it and ``aqua project remove`` deletes it. A project cannot declare as
  ``exclusive`` a folder of AQUA core, of the project layout or among the shared ones (``catgen``, ``data_model``,
  ``fixes``, ``grids``, ``styles``, ``tools``, ``templates``, ``analysis``, ``collections``, ``catalogs``):
  to add something to these, use ``project`` (its own subfolder, also for ``fixes``, ``grids`` and ``styles``)
  or ``shared`` (``tools`` and ``templates``).
- The ``shared`` entries of a project are copied (linked in editable mode) one by one, at the first level of the
  shared folder, such as the folder ``tools/ecmean``, which is then
  replaced as a whole by an update. Two packages cannot ship an entry with the same name: ``aqua project add`` stops
  if the entry already exists, ``aqua project update`` and ``aqua update`` if it belongs to core or to another
  installed project. So a project can add ``tools/<its tool>`` or ``templates/<its folder>``, but not a file inside
  the ``tools/ecmean`` or ``templates/collections`` of another package.
  ``aqua project update`` and ``aqua project remove`` find the entries by listing the installed package again:
  an entry that a new version of the package does not ship any more is left in the installation.
- ``tools`` holds the static files of a tool (e.g. ``tools/ecmean``) and ``templates`` the blank configuration files
  to start from (e.g. ``templates/collections`` of ``aqua-diagnostics``): both are read whatever the active project.
  AQUA core adds its own entries to ``templates``, as any package: ``analysis``, ``catgen``, ``drop`` and ``gridbuilder``.

AQUA core is not a project, but its folders follow the same contract, with these exceptions:

- it is not listed by the ``project`` key and it is installed, updated and removed only with the whole installation;
- its ``project`` folders are ``fixes``, ``grids`` and ``styles``, installed in their ``core`` layer
  (``<config>/<dir>/core``, see :ref:`aqua-layers`); its ``exclusive`` folders are ``catgen`` and ``data_model``;
- it ships nothing in ``tools``, which exists only once a project adds an entry to it.

A package that is registered but cannot be imported (e.g. installed metadata left over after an incomplete
removal) is skipped with a warning, rather than breaking the install.
