.. _aqua-console:

The AQUA console
================

What is the AQUA console?
-------------------------

.. warning::
    The console changed in AQUA 1.3: many commands are now ``aqua <noun> <verb>`` and the installation
    supports projects. If a command or a script of a previous version stopped working, see the
    :ref:`migration map <aqua-deprecated>` from the old commands and configuration to the new ones.

The AQUA console is a command line interface that has two main purposes:

- A central access to install and to manage where the configuration (also fixes and grids) and catalog files are stored has been added.
- A tool for more complex operations:

    - DROP (see :ref:`aqua-drop` and :ref:`drop`)
    - FDB catalog generator (see :ref:`catalog_generator`).
    - Diagnostics wrapper for a complete experiment analysis (see :ref:`aqua_analysis`).

Here we give a brief overview of the features.
If you are a developer, you may want to read the :ref:`dev-notes` section.

The entry point for the console is the command ``aqua``.
Commands follow the grammar ``aqua <noun> <verb> [arguments]``, e.g. ``aqua catalog add ci``,
plus a few top-level commands acting on the whole installation or running a tool.

Top-level commands:

- :ref:`aqua-install`, :ref:`aqua-uninstall`, :ref:`aqua-update`, :ref:`aqua-list`
- :ref:`aqua-drop`, :ref:`aqua-analysis`, :ref:`aqua_push` and ``aqua catgen`` (see :ref:`catalog_generator`)

Nouns and their verbs:

.. list-table::
   :header-rows: 1

   * - Noun
     - Verbs
   * - :ref:`catalog <aqua-catalog>`
     - ``add <name> [-e path | -r user/repo]``, ``remove <name>``, ``set <name>``, ``update <name|all> [-r user/repo]``, ``list``, ``avail [-r user/repo]``
   * - :ref:`project <aqua-project>`
     - ``add <name> [-e path]``, ``remove <name>``, ``set <name>``, ``update <name>``, ``list``
   * - :ref:`grids <aqua-grids>`
     - ``add <file> [-e]``, ``remove <file>``, ``list``, ``path <path>``, ``build ...``, ``deploy <name>``
   * - :ref:`fixes <aqua-fixes>`
     - ``add <file> [-e]``, ``remove <file>``, ``list``
   * - :ref:`styles <aqua-fixes>`
     - ``add <file> [-e]``, ``remove <file>``, ``list``

``aqua <noun>`` without a verb, or ``aqua <noun> -h``, prints the verbs of that noun.

The main command has some options listed below:

.. option:: --version

    To show the AQUA version.

.. option:: --path

    To show the path where the source code is installed.
    This is particularly useful if you're running a script that uses AQUA.

.. warning::
    Some of the CLI commands (see :ref:`cli`) are still relying on the existance
    of an environment variable ``AQUA`` pointing to the main AQUA folder.
    This is deprecated in favor of the new console command.

.. option:: --help, -h

    To show the help message.

It is possible to set the level of verbosity with two options:

.. option:: --verbose, -v

    It increases the verbosity level, setting it to INFO.

.. option:: --very-verbose, -vv

    It increases the verbosity level, setting it to DEBUG.

.. warning::
    In both cases the level of verbosity has to be specified before the subcommand.

.. _aqua-install:

aqua install
------------

With this command the configuration file and the default data models, grids and fixes are copied to the destination folder.
A bare ``aqua install`` installs AQUA core and, if ``aqua-diagnostics`` is installed in the current environment,
the ``diagnostics`` project: its project folders go in a subfolder named after it (e.g. ``analysis/diagnostics``)
and it is the active project, written in the ``project`` key of ``config-aqua.yaml``.
Other projects (see :ref:`aqua-console-plugins`) are added with :ref:`aqua project add <aqua-project-add>`.

.. note::
    ``diagnostics`` is not a project like the others: it is the default configuration of AQUA, shipped with
    ``aqua-diagnostics``, used by :ref:`aqua analysis <aqua_analysis>` to run the analysis and evaluation of an experiment.
    It is installed and handled as a project only to share the same mechanism: other projects
    (e.g. ``climatedt``) add their own configuration on top of AQUA core in the same way.

By default, the destination folder will be ``$HOME/.aqua``.
It is possible to specify from where to copy and where to store.
It is also possible to ask for an editable installation, so that only links are created, ideal for developers,
which can keep their catalogs or fixes files under version control.

.. note::
    A configuration file is necessary to run AQUA.
    In the AQUA release a template is provided.
    Even if the ``aqua install`` is done in editable mode, this configuration file will be copied and customized in the destination folder.

Mandatory arguments are:

.. option:: machine-name

    The name of the machine where you are installing. **It is a mandatory argument.**
    Even if you are working on your local machine, always define it (even a random name would suffice!)
    Setting machine to `lumi`, `levante` or `MN5` is fundamental to use AQUA on these platforms.

Optional arguments are:

.. option:: -c, --core, --core <path/to/aqua-core/repo>

    If used without specifying a path, it will copy the configuration files from the AQUA core package installed in the current environment.
    If a path is specified, the folders containing the configuration files will be linked from the specified path,
    allowing developers to work on their local copy of AQUA core.

.. option:: -d, --diagnostics, --diagnostics <path/to/aqua-diagnostics/repo>

    If used without specifying a path, it will copy the configuration files from the AQUA diagnostics package installed in the current environment.
    If a path is specified, the folders containing the configuration files will be linked from the specified path,
    allowing developers to work on their local copy of AQUA diagnostics.

.. note::
    ``-c`` alone installs only core; ``-d`` alone adds diagnostics to an existing installation, with the same steps
    as ``aqua project add`` for the other projects. It is the only way to install diagnostics:
    ``aqua project add diagnostics`` is refused. Without ``-c`` and ``-d``, both are installed in standard mode.

.. option:: --path, -p <path>

    The folder where the configuration file is copied to. Default is ``$HOME/.aqua``.
    When the path is specified, the reinstallation prompt only refers to an existing installation at that path.
    If this option is used, the tool will ask the user if they want a link in the default folder ``$HOME/.aqua``.
    If this link is not created, the environment variable ``AQUA_CONFIG`` has to be set to the folder specified
    in order to expose it to AQUA.

A project is a package plugged into AQUA through an entry point: its definition and the plugin contract that
the package has to follow are described in the :ref:`Projects <aqua-projects>` page.

.. _aqua-list:

aqua list
---------

This command lists some information about the current AQUA installation (path, machine, available components),
the installed projects with their installation mode (standard or editable) and package version,
and the available catalogs in the installation folder.
It will show also if a catalog is installed in editable mode.

.. option:: -a, --all

    This will show also all the fixes, grids and data models installed

.. _aqua-uninstall:

aqua uninstall
--------------

This command removes the configuration and catalog files from the installation folder.
If the installation was done in editable mode, only the links will be removed.

.. note::
    If you need to reinstall aqua, the command ``aqua install`` will ask if you want to overwrite the existing files.

.. _aqua-update:

aqua update
-----------

This command will update the configuration files of AQUA core and of every project installed
(see :ref:`aqua-console-plugins`), except those installed in editable mode, which are left untouched
since they already point to the developer's own working copy.

.. note::
    The installed projects are those listed by the ``project`` key of ``config-aqua.yaml``: a package available in the
    environment but not installed with ``aqua project add`` is not touched.

Each project is refreshed as by ``aqua project update``, so the other projects are kept,
and the ``custom`` layers of grids, fixes and styles, where ``aqua grids|fixes|styles add`` puts your files,
are never touched.

.. warning::
    The rule is the same for core and for the projects: an installed folder belongs to its package and is replaced.
    A file which the package does not ship is lost: one written by hand in a core or project folder,
    or one that the new version of the package removes or renames. Only links are kept.
    Before a folder is replaced, a warning lists what is about to be removed and is not copied again.

.. warning::
    The checks are those of ``aqua project update``, done for every installed project before any change:
    if the package of one of them is missing from the environment or breaks the plugin contract, nothing is updated.
    A broken package which is not installed as a project does not stop the update.

An installation that predates project support is refused (see :ref:`aqua-pre-project`).
To update the catalogs, use :ref:`aqua-catalog-update`.

.. _aqua-check:

aqua check
----------

This command validates the installation specified by ``AQUA_CONFIG``, or ``$HOME/.aqua`` when it is unset or empty.
It exits with a non-zero code if the selected installation is missing or any of the following checks fails:

- the ``project`` key is present in ``config-aqua.yaml`` (see :ref:`aqua-pre-project`);
- the active project is installed, i.e. listed by the ``project`` key;
- every project listed by the ``project`` key has at least one of its project folders
  (a single missing ``analysis`` or ``collections`` folder is only reported as a warning,
  as a project folder that does not belong to a listed project);
- every catalog listed by the ``catalog`` key has its folder, and its ``catalog.yaml`` can be loaded
  (a folder in ``catalogs`` which is not listed is only reported as a warning, and not loaded).

.. _aqua-catalog:

aqua catalog
------------

The ``catalog`` noun manages the catalogs installed in the configuration folder.

.. note::
    The Climate-DT catalogs are detached from the AQUA repository and
    they are available in the `Climate-DT-catalog <https://github.com/DestinE-Climate-DT/Climate-DT-catalog>`_ repository.
    It is possible to use other catalogs as well. The folder structure has to be the same
    as the Climate-DT catalogs.

.. warning::
    Adding, updating or listing catalogs from GitHub makes use of the GitHub API.
    These are limited to 60 requests per hour for unauthenticated users and it may easily hit the limit.
    If you encounter this issue, you can generate a personal access token and set it as an environment variable
    ``GITHUB_TOKEN``, together with a ``GITHUB_USER`` variable with your GitHub username.

.. _aqua-avail:

aqua catalog avail
^^^^^^^^^^^^^^^^^^

This simple command will print all the available catalogs to be installed from a repository.
By default this will be the `Climate-DT-catalog <https://github.com/DestinE-Climate-DT/Climate-DT-catalog>`_.

.. option:: -r, --repository <user/repo>

    It is possible to specify a different repository to explore.
    The format is ``user/repo``. For example, ``DestinE-Climate-DT/Climate-DT-catalog``.
    If this option is not specified, the default repository will be used.

.. _aqua-add:

aqua catalog add <catalog>
^^^^^^^^^^^^^^^^^^^^^^^^^^

This command adds a catalog to the list of available catalogs and sets it as the default one,
i.e. the preferred one when the same model-experiment-source is found in more than one catalog.
It will copy the catalog folder and files to the destination folder.
Multiple catalogs can be installed with multiple calls to ``aqua catalog add``.
By default the catalog will be downloaded from the external
`Climate-DT catalog <https://github.com/DestinE-Climate-DT/Climate-DT-catalog>`_ repository
(on GitHub only: a repository hosted elsewhere, e.g. on GitLab, cannot be downloaded this way),
if a matching catalog is found. It is possible to specify a different GitHub repository.
As shown below, it is also possible to specify a local path and install the catalog from there.
Similarly to the installation command, this will create symbolic links to the local folder,
ideal for developers.
As for ``aqua project add``, a catalog already installed (listed by the ``catalog`` key) is refused:
use ``aqua catalog update``. A folder with the same name in ``catalogs`` which is not listed is refused too
and never deleted: remove it by hand first.

.. option:: catalog

    The name of the catalog to be added.
    **It is a mandatory argument.**
    If the installation is done in editable mode, this name can be customized.

.. option:: --editable, -e <path>

    It installs the catalog based on the path given.
    It will create a symbolic link to the catalog folder.
    This is very recommended for developers. Please read the :ref:`dev-notes` section.

.. option:: --repository, -r <user/repo>

    It is possible to specify a different repository to explore.
    The format is ``user/repo``. For example, ``DestinE-Climate-DT/Climate-DT-catalog``.
    If this option is not specified, the default repository will be used.
    It cannot be used together with ``--editable``.

.. _aqua-remove:

aqua catalog remove <catalog>
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

It removes a catalog from the list of available catalogs.
This means that the catalog folder will be removed from the installation folder or the link will be deleted
if the catalog is installed in editable mode.

.. option:: catalog

    The name of the catalog to be removed.
    **It is a mandatory argument.**

.. _aqua-set:

aqua catalog set <catalog>
^^^^^^^^^^^^^^^^^^^^^^^^^^

This command sets the default catalog, i.e. the first one of the ``catalog`` key of ``config-aqua.yaml``.

.. note::
    As for ``aqua catalog update``, ``remove`` and ``list``, the catalog must be installed,
    i.e. listed by the ``catalog`` key of ``config-aqua.yaml``: a folder copied by hand in ``catalogs`` is not.
    If a listed catalog has no folder, these commands stop with an error: as for a project without its folders,
    ``aqua catalog remove`` followed by ``aqua catalog add`` restores it.

Since it is possible to have multiple catalogs installed and accessible at the same time,
if more than one catalog is present it will move the selected catalog to the top of the list.
The ``Reader`` behaviour will be then, if multiple triplets of ``model``, ``exp``, ``source`` are found in multiple
catalogs, to use the one found in the default catalog.

.. option:: catalog

    The name of the catalog to be set as default.
    **It is a mandatory argument.**

.. _aqua-catalog-update:

aqua catalog update <catalog>
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

This command downloads the catalog again from the Climate-DT repository, overwriting the current installation.
The default catalog does not change: use ``aqua catalog set`` for that.

.. warning::
    As for ``aqua catalog add``, the downloaded catalog must load: if it does not, or the download fails
    or is interrupted, the installed catalog is kept as it was.

A catalog installed in editable mode follows its repository: it is not touched, with a warning,
and ``aqua catalog update all`` goes on with the other catalogs.

.. option:: catalog

    The name of the catalog to be updated, or ``all`` to update all the catalogs installed not in editable mode.
    **It is a mandatory argument.**

.. option:: --repository, -r <user/repo>

    The repository to download the catalog from, as for ``aqua catalog add``.
    AQUA does not record where a catalog was added from: without this option the default repository is used,
    also for a catalog added with ``-r``.

aqua catalog list
^^^^^^^^^^^^^^^^^

This command lists the installed catalogs by name, as ``aqua project list`` does for the projects:
each one is ``standard`` or ``editable``, with the path it links to.

.. _aqua-project:

aqua project
------------

The ``project`` noun selects the AQUA project, i.e. the package shipping configuration (and optionally diagnostics)
that AQUA uses: for example ``climatedt``, or ``diagnostics``, the default configuration installed by ``aqua install``
(see :ref:`aqua-install`). Each project has its own subfolder in the project
configuration folders ``analysis`` and ``collections`` (e.g. ``$HOME/.aqua/analysis/diagnostics``),
and in the layered ``grids``, ``fixes`` and ``styles`` if it ships any (see :ref:`aqua-layers`).
The installed projects are listed by the ``project`` key of ``config-aqua.yaml``, in the same way as the catalogs
by the ``catalog`` key: the first one listed is the active project (a single project is written as a plain name).
Another installed project can be selected with the ``AQUA_PROJECT`` environment variable
(see :ref:`aqua-project-context`). See :ref:`aqua-projects` for what a project is.

.. note::
    ``diagnostics`` is a special project: it is the default configuration of AQUA, installed with
    ``aqua install -d`` rather than with ``aqua project add``, so some console commands behave differently for it
    (e.g. ``aqua project add diagnostics`` is refused).

.. _aqua-pre-project:

.. note::
    Installations that predate project support (no ``project`` key, flat layout such as ``$HOME/.aqua/analysis``)
    are not supported: the ``aqua project`` verbs, ``aqua update`` and the project folders stop with an error
    asking to upgrade the installation with ``aqua install``.

aqua project set <project>
^^^^^^^^^^^^^^^^^^^^^^^^^^

This command sets the active project, moving it to the top of the ``project`` key of ``config-aqua.yaml``.
The project must be installed, i.e. listed by that key (see :ref:`aqua-project-add`).
As for the catalogs, ``aqua project set``, ``update`` and ``list``, and ``aqua update``, stop with an error
if a listed project has none of its folders: ``aqua project remove`` followed by ``aqua project add`` restores it.
``core`` is not a project and is refused.

.. option:: project

    The name of the project to be set as active.
    **It is a mandatory argument.**

aqua project list
^^^^^^^^^^^^^^^^^

This command lists the installed projects with their installation mode (standard or editable)
and package version, in alphabetical order. The active project is not marked:
it is the first one of the ``project`` key of ``config-aqua.yaml``.

.. _aqua-project-add:

aqua project add <project> [-e path]
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

This command adds a project to an existing installation and makes it the active one:
once its files are installed, it is added at the top of the ``project`` key of ``config-aqua.yaml``.
Its folders and shared entries (see :ref:`aqua-console-plugins`) are copied from the package installed
in the current environment.
If the project cannot be written in ``config-aqua.yaml``, what was installed is removed.

.. note::
    As for ``aqua catalog add``, a project already installed (listed by the ``project`` key) is refused:
    use ``aqua project update``. A project folder with its name which is not listed is refused too and never deleted:
    remove it by hand first.

.. note::
    ``diagnostics`` is refused: it is installed with ``aqua install -d``, also in an existing installation.
Once installed, ``aqua project set``, ``update``, ``remove`` and ``list`` handle it as any other project.

.. option:: -e, --editable <path>

    Link the folders and the shared entries from the repository of the project at ``<path>``
    (the link is made at the ``<dir>/<project>`` level), as for ``aqua catalog add``.

aqua project update <project>
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

This command copies again the folders and shared entries of an installed project from its package:
the folders are replaced, as ``aqua update`` does for core, and editable (linked) entries are skipped.
A project installed entirely in editable mode follows its repository and is not touched.

.. note::
    There is no ``aqua project update all``: ``aqua update`` updates core and every installed project.

.. warning::
    The folders of a project belong to its package: a file written there by hand, or one that the new version of
    the package removes or renames, is deleted by the update, which lists it in a warning first.
    Keep your own files outside the project folders, or install the project in editable mode.

aqua project remove <project>
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

This command removes the ``analysis`` and ``collections`` folders of a project, its ``exclusive`` folders
and its entries in the shared folders (only the links, in editable mode).
These are found from the project package: if it is not installed in the current environment, the command stops
without removing anything.
The project is removed from the ``project`` key: if it was the active project, the next installed one becomes active;
if none is left, the key stays empty until a project is installed.

.. _aqua-fixes:

aqua {grids,fixes,styles} {add,remove,list}
-------------------------------------------

The ``grids``, ``fixes`` and ``styles`` nouns manage your own files in the ``custom`` layer of the configuration
folder with the same name (see :ref:`aqua-layers`): grids and fixes YAML files, and matplotlib style files
(``.mplstyle``) used by the AQUA graphics.
``add`` copies a file to ``<config>/<noun>/custom``, or creates a symbolic link if the editable mode is used:
the custom layer is read whatever the active project and is never touched by ``aqua update``.
A grids or fixes file is added only if none of its entries is already defined in a layer (core, active project,
custom), and a style only if no layer has a style with the same name: there is no priority between layers.
A file which cannot be added (missing, not mergeable, not a ``.mplstyle`` for styles, or with a name already installed)
stops the command with an error and exit code 1.
``remove`` removes a file (or its link) of the custom layer, ``list`` lists the files of every layer read.

.. option:: <file>

    The path of the file to be added, or the name of the file to be removed.
    This is a mandatory field for ``add`` and ``remove``.

.. option:: -e, --editable

    It will create a symbolic link to the file. Valid only for ``add``.

.. _aqua-grids:

aqua grids
----------

Besides ``add``, ``remove`` and ``list``, the ``grids`` noun has three verbs to set up the grids of a machine.

.. _aqua-grids-set:

aqua grids path <path>
^^^^^^^^^^^^^^^^^^^^^^

This subcommand sets in the configuration file the path to the grids, areas and weights folders.
If you need to deploy grids in this path, you can use the ``aqua grids deploy`` command (see :ref:`aqua-grids-deploy`).

.. option:: <path>

    The path to the grids, areas and weights folders.
    This is a mandatory field.
    The code will create the subfolders ``grids``, ``areas`` and ``weights`` in the specified path.

.. note::
    By default, it is not needed to set the path to the grids, areas and weights folders.
    AQUA will determine the path automatically based on the machine in the configuration file.
    This command is useful in new machines or if you don't have access to the default folders.
    In a locall installation for example, catalogs will not be able to find the grids, areas and weights
    unless this command is used to set the correct path.

.. _aqua-grids-deploy:

aqua grids deploy <grid-name>
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

This subcommand is used to deploy a grid from a bucket to the local file system.
It is useful to set up AQUA in a new machine, where the grids are not available yet.
A match for the grid name (wildcard are supported) will be searched in the grids file in the configuration folder.
If a match is found, the grid will be deployed from the bucket to the local file system.

.. note::

    In order to avoid unwanted overriding of existing grids in a shared system,
    the command will work only if the user has set a custom path for the grids, areas and weights folders with the ``aqua grids path`` command.
    See the :ref:`aqua-grids-set` section for more details.

.. option:: <grid-name>

    The name of the grid to be deployed.
    This is a mandatory field.

Example usage:

    To deploy the atmospheric healpix10 grid, you can run the following command:

    .. code-block:: bash

        aqua grids deploy hpz10-nested

.. _aqua-grids-build:

aqua grids build
^^^^^^^^^^^^^^^^

This subcommand is used to build grids from sources. Given a specific ``Reader()`` source, it tries to build a grid file based on the data available.
This is available for regular, healpix, curvilinear grids. Partial support for unstructured grids is also available, while gaussian grids are not supported yet.
It also creates the grid entry in a grid file of the ``custom`` layer, ``<config>/grids/custom`` (see :ref:`aqua-layers`).

The following options are available for ``aqua grids build``:

.. option:: -c, --config <file>

    YAML configuration file for the builder. If not specified, options must be provided via CLI.

.. option:: --catalog <catalog>

    Catalog identifying the source for the Reader() call.

.. option:: -m, --model <model>

    Model name (e.g. "IFS") for the Reader() call. **(Required)**

.. option:: -e, --exp <experiment>

    Experiment name for the Reader() call. **(Required)**

.. option:: -s, --source <source>

    Data source for the Reader() call. **(Required)**

.. option:: -l, --loglevel <level>

    Log level for the builder. Default is WARNING.

.. option:: --rebuild

    Rebuild the grid even if it already exists.

.. option:: --version <version>

    Version number for the grid file. Currently integer versioning is supported. Useful for multiple versions of the same grid.

.. option:: --outdir <directory>

    Output directory for the grid file. Default is the current directory.

.. option:: --original <resolution>

    Original resolution of the grid. Useful for masked grids which have been remapped to a different resolution.

.. option:: --modelname <name>

    Alternative name for the model for grid naming. Useful for coupled models sources.

.. option:: --gridname <name>

    Alternative name for the grid for grid naming. Required for Curvilinear and Unstructured grids, where the CDO grids cannot be guessed.

.. option:: --vert_coord <name>

    Name of the vertical coordinate in the dataset. Useful for 3D datasets where the vertical coordinate is not automatically detected by ``GridInspector``.

.. option:: --fix

    Apply fixes and data model to the original source before building the grid. Useful for models with very specific coordinates/dimensions.
    Suggested as default setting, disabled if issues arise.

.. option:: --datamodel

    Apply data model to the original source before building the grid. Useful for models with very specific coordinates/dimensions.
    Suggested as default setting, disabled if issues arise.

.. option:: --verify

    Verify the grid file after creation. This is done by calling CDO via ``smmregrid`` to check if the weights generation is valid.

.. option:: --yaml

    Create the grid entry in the grid file after building. This has to be added to catalog `source_grid_name` manually to be used by the Reader.
    Please keep in mind that this is not verified yet.

.. option:: --force_unstructured

    Force the grid detection to use unstructured grid type. Useful for datasets with ambiguous grid types (e.g. gaussian regular with inverted lon/lat dimensions).

.. option:: --reader_kwargs <json>

    Pass additional Reader parameters using a JSON object. For example, to select the Polytope engine and set time chunks:

    .. code-block:: bash

        aqua grids build --catalog CATALOG --model MODEL --exp EXP --source SOURCE \
            --reader_kwargs '{"engine": "polytope", "chunks": {"time": 12}}'

    Quote the entire object with single quotes in the shell and use double quotes for JSON keys and strings.
    JSON preserves numbers, booleans (``true`` and ``false``), lists, nested objects and ``null`` (Python ``None``).
    The selected Reader/backend determines which additional parameters it supports.

.. _aqua-drop:

aqua drop -c <config_file> <drop-options>
-----------------------------------------

This subcommand launch DROP (Data Reduction OPerator).
For full description of the DROP functionalities, please refer to the :ref:`drop` section.
In most of cases, it is better to embed this tool within a batch job.

.. _aqua-analysis:

aqua analysis <analysis-options>
--------------------------------

This subcommand launch the analysis tool, which is a flexible wrapper for the diagnostics.
It allows to run a set of diagnostics on a specific experiment.
For a complete description of the analysis tool, please refer to the :ref:`aqua_analysis` section.

.. _aqua-deprecated:

Migrating from previous versions
--------------------------------

Commands
^^^^^^^^

The commands of previous AQUA versions listed on the left have been removed and give a usage error:
replace each one with the command on the same row.

+----------------------+-------------------------------------------------+--------------------------------------------------------------------------------------------------------------+
| Area                 | Before (AQUA < 1.3)                             | Now (AQUA >= 1.3)                                                                                            |
+======================+=================================================+==============================================================================================================+
| Catalogs             | ``aqua add <catalog> [-e path] [-r user/repo]`` | ``aqua catalog add <catalog> [-e path | -r user/repo]``                                                      |
+----------------------+-------------------------------------------------+--------------------------------------------------------------------------------------------------------------+
|                      | ``aqua remove <catalog>``                       | ``aqua catalog remove <catalog>``                                                                            |
+----------------------+-------------------------------------------------+--------------------------------------------------------------------------------------------------------------+
|                      | ``aqua set <catalog>``                          | ``aqua catalog set <catalog>``                                                                               |
+----------------------+-------------------------------------------------+--------------------------------------------------------------------------------------------------------------+
|                      | ``aqua avail [-r user/repo]``                   | ``aqua catalog avail [-r user/repo]``                                                                        |
+----------------------+-------------------------------------------------+--------------------------------------------------------------------------------------------------------------+
|                      | ``aqua update -c <catalog|all>``                | ``aqua catalog update <catalog|all> [-r user/repo]``                                                         |
+----------------------+-------------------------------------------------+--------------------------------------------------------------------------------------------------------------+
| Grids                | ``aqua grids set <path>``                       | ``aqua grids path <path>``                                                                                   |
+----------------------+-------------------------------------------------+--------------------------------------------------------------------------------------------------------------+
| Projects             | ``aqua install <machine> --<project> [path]``   | ``aqua project add <project> [-e path]``                                                                     |
+----------------------+-------------------------------------------------+--------------------------------------------------------------------------------------------------------------+
|                      | (no command)                                    | ``aqua project set|list|update|remove``                                                                      |
+----------------------+-------------------------------------------------+--------------------------------------------------------------------------------------------------------------+
| Fixes, grids, styles | ``aqua fixes|grids add|remove|list``            | unchanged, files go to the custom layer (new: aqua styles ...)                                               |
+----------------------+-------------------------------------------------+--------------------------------------------------------------------------------------------------------------+
| Analysis             | ``aqua analysis ...`` (one configuration)       | ``aqua analysis ...`` reads the active project; ``AQUA_PROJECT=<project> aqua analysis ...`` for another one |
+----------------------+-------------------------------------------------+--------------------------------------------------------------------------------------------------------------+
| Installation         | ``aqua update``                                 | ``aqua update``, now also for every installed project (files not shipped by the package are removed)         |
+----------------------+-------------------------------------------------+--------------------------------------------------------------------------------------------------------------+
|                      | (no command)                                    | ``aqua check``, to validate the installation                                                                 |
+----------------------+-------------------------------------------------+--------------------------------------------------------------------------------------------------------------+

``aqua install`` now installs only AQUA core and ``aqua-diagnostics`` (see :ref:`aqua-install`):
any other package is added with ``aqua project add``.

Configuration
^^^^^^^^^^^^^

- Installations made before project support (no ``project`` key in ``config-aqua.yaml``) are not supported:
  create them again with ``aqua install``.
- The ``reader.fixer`` and ``reader.regrid`` keys of ``config-aqua.yaml`` are removed: grids, fixes and styles
  are read in layers (see :ref:`aqua-layers`).
- Plugins must return the plugin contract v2 from ``get_install_dirs()``: ``config``, ``flat``, ``files`` and
  ``templates`` become ``project``, ``exclusive`` and ``shared`` (see :ref:`aqua-console-plugins`).
