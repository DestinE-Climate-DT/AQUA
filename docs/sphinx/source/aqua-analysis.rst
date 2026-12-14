.. _aqua_analysis:

AQUA analysis wrapper
=====================

A wrapper containing calls to all the state-of-the-art diagnostic available in AQUA.

Basic usage
-----------

.. code-block:: bash

    aqua analysis <options>

Without any argument, the script will look for a default configuration file ``config.aqua-analysis.yaml``
in the ``analysis`` folder of the active project of your installation (see :ref:`aqua-install` and :ref:`aqua_analysis_project`)
and run all the diagnostics available in AQUA on an hard-coded dataset
(IFS-NEMO-5km baseline-hist from ClimateDT gen2), which is available on LUMI.

The output of the analysis directory in the ``./output`` folder.
All the diagnostic logfiles will be saved in this main folder, while the diagnostics output will be saved in subfolders
named after the diagnostic name.
Inside each diagnostic folder, the output will be saved in a subfolder named with the filetype (e.g. ``pdf``, ``netcdf``).

The exact list of diagnostics to run and technical details of the analysis
(such as the number of workers/thread/memory to use for the dask cluster) are specified in the configuration file ``config.aqua-analysis.yaml``.

.. note::
    The ``config.aqua-analysis.yaml`` file is available in the `aqua-diagnostic <https://aqua-diagnostics.readthedocs.io/en/latest/>`_ package
    in the ``aqua/diagnostics/config/analysis`` folder and it is installed
    with AQUA when also the diagnostics package is installed (see :ref:`aqua-install`).

Additional options
------------------

Some options are available to launch the script without having to modify the config file,
so that the script can be used in a batch job or in a workflow. These override corresponding options in the config file.

.. option:: -c <catalog>, --catalog <catalog>

    The catalog to use. If a default is not specified in the configuration file,
    then the default first catalog installed is used.

.. option:: -m <model>, --model <model>

    The  model to use.

.. option:: -e <exp>, --exp <exp>

    The experiment to use.

.. option:: -s <source>, --source <source>

    The source to use.

.. option:: --source_oce <source_oce>

    Additional ocean source to use for diagnostics accepting it (currently only ECmean).

.. option:: --realization <realization>

    The realization to use. If not specified or set to ``None``,
    no realization argument will be passed to the diagnostics.

.. option:: --config <config>

    The config file to use.
    Default is ``config.aqua-analysis.yaml`` (``config.aqua-analysis-ensemble.yaml`` for ``aqua analysis ensemble``)
    in the ``analysis`` folder of the project, see :ref:`aqua_analysis_project`.
    An explicit config file wins over the project folder.

.. option:: --regrid <target_grid>

    The target grid to use for regridding the data.
    If not specified, the default is ``null``, which means no regridding will be applied.

.. option:: --startdate <YYYY-MM-DD>

    Start date to limit the time range for the analysis.
    If not specified, all available data from the beginning will be used.
    Can be specified in the format YYYY-MM-DD.

.. option:: --enddate <YYYY-MM-DD>

    End date to limit the time range for the analysis.
    If not specified, all available data until the end will be used.
    Can be specified in the format YYYY-MM-DD.

.. option:: -o <dir>, --outputdir <dir>

    The output directory to use.
    The default in the config file is ``$AQUA/cli/aqua-analysis/output``.
    Better to use an absolute path.

.. option:: -k <kind>, --kind <kind>

    Experiment kind to run (e.g. ``climatedt-hist-cmip7``, ``climatedt-projections-cmip6``, ``storyline``).
    This works in combination with the jinja template configuration files available in `AQUA-diagnostics <https://aqua-diagnostics.readthedocs.io/en/latest/>`_,
    and allow for configuring the diagnostics startdate/enddate and other parameters based on the experiment kind.
    Kinds inherit from the ``default`` kind and only list their overrides (see the Configuration file section below).
    Overrides the value from the configuration file.

.. option:: --setup_checker

    Activate the setup checker diagnostic. This diagnostic checks if the input data are available and
    if the configuration is correct before running the other diagnostics.
    Default is ``False``. Overrides the value from the configuration file.
    The checker is contained in the ``aqua-diagnostics`` package and it is installed with
    AQUA when also the diagnostics package is installed (see :ref:`aqua-install`).

.. option:: --serial

    Disable the Dask cluster. Each diagnostic tool runs with the single-threaded synchronous Dask scheduler
    (``DASK_SCHEDULER=synchronous``, unless ``DASK_SCHEDULER`` is already set in the environment), which is useful
    for profiling. Collections within a ``run`` group are still launched concurrently: add ``--nmaxprocesses 1``
    to run them one at a time.

.. option:: --nworkers <nworkers>

    Number of Dask workers to use in the global cluster. Overrides the ``workers`` key in the cluster section of the config file.

.. option:: --nthreads <nthreads>

    Number of threads per Dask worker. Overrides the ``threads`` key in the cluster section of the config file.

.. option:: --nmaxprocesses <nmaxprocesses>

    Maximum number of processes to use in the ``ThreadPoolExecutor`` for running diagnostic collections.
    Default is ``-1`` (no limit).

.. option:: -l <loglevel>, --loglevel <loglevel>

    The log level to use for the cli and the diagnostics.
    Default is ``INFO``.

.. note::
    By default the script will run all the state-of-the-art diagnostics available in AQUA.
    It is possible to run only a subset of the diagnostics by modifying the ``run`` key in the configuration file.

.. _aqua-analysis-report:

Analysis report
---------------

Each diagnostic tool writes its own logfile, so a run can easily produce tens of logs.
To get an overview of the run, at the end of the analysis a Markdown report
``aqua-analysis-report_<YYYYmmdd-HHMMSS>.md`` is written in the run directory
(``<outputdir>/<catalog>/<model>/<exp>/<realization>``), next to the logfiles.
The timestamp is the start of the run, so that reports of successive runs in the same folder are kept.
The report is meant to be human readable and can be pasted as it is in a GitLab or GitHub issue.
It uses plain Unicode emoji and almost no HTML, so it is readable also from a terminal,
e.g. with ``less`` or rendered with `glow <https://github.com/charmbracelet/glow>`_ (``glow -p <report>.md``).

The report contains:

- the run metadata (catalog, model, experiment, source, dates, host, user, AQUA version and duration);
- a summary with the number of failed tools, the number of ``CRITICAL``/``ERROR``/``WARNING`` messages
  and Python tracebacks, and the number of figures and NetCDF files written by the run;
- one line per tool with its status (``FAILED`` for a non-zero exit code, ``ERRORS`` if errors or tracebacks
  were logged, ``OK`` otherwise), exit code, duration, message counts and the files saved by the tool
  (the latter only when the run uses ``INFO`` or ``DEBUG`` log level);
- the number of output files per output folder and extension. Since the analysis is often re-run in the same folder,
  files older than the start of the run are counted separately as *stale*, and empty files are flagged;
- the distinct error messages of each logfile with their number of occurrences
  (messages differing only by file paths are grouped together), and the tracebacks in collapsible blocks.

Only the logfiles of the tools launched by the current run are considered: logfiles left in the folder
by earlier runs are ignored. If the setup checker fails, the analysis stops and the report covers
only the setup checker log.

The report can be disabled with ``report: false`` in the ``job`` section of the configuration file,
while ``report_warnings: true`` lists also the distinct ``WARNING`` messages.

.. _aqua_analysis_project:

Projects
--------

A project is a package that ships its own configuration on top of AQUA core, such as ``diagnostics``
(the default one) or ``climatedt`` (see :ref:`aqua-projects`).
An installation can hold the configuration of several projects, each in its own subfolder of the
project-scoped configuration folders (e.g. ``~/.aqua/analysis/<project>``); one of them is the active project
(see :ref:`aqua-project-context`).
``aqua analysis`` takes its default configuration file from the ``analysis`` folder of the active project.
To run another installed project for one run only, without changing the active one, set ``AQUA_PROJECT``:

.. code-block:: bash

    AQUA_PROJECT=climatedt aqua analysis -c ci -m IFS -e test -s short

Two runs on two projects can go in parallel this way. ``AQUA_PROJECT`` selects everything the run reads: its
configuration file, ``${AQUA_PROJECT}`` inside it, the grids, fixes and styles of that project (also for DROP and
any ``Reader``) and the diagnostic tools it starts. It must name an installed project.
``aqua project set <project>`` instead changes the active project for every later run, by modifying the
``project`` key of the ``config-aqua.yaml`` configuration file.

Before reading the configuration file, ``aqua analysis`` exports the project name (e.g. ``diagnostics``) as
``AQUA_PROJECT``: the file can use it as ``${AQUA_PROJECT}``, and the diagnostic tools inherit it, so they read
the configuration of the same project.
On an installation that predates project support (no ``project`` key in ``config-aqua.yaml``)
only an explicit ``--config`` works: the default configuration file is refused. Run ``aqua install`` to upgrade
the installation.

Configuration file
------------------

Although the default configuration file is contained in the ``aqua-diagnostics`` package,
a template configuration file ``config.aqua-analysis.tmpl`` is shipped by the ``aqua-core`` package and installed by
``aqua install`` in the ``templates/analysis`` folder of the AQUA configuration folder
(by default ``$HOME/.aqua/templates/analysis``): it
contains an example of list of diagnostics to run and technical details of the analysis.

This template configuration file can be copied and modified to create a custom configuration file for the analysis.
It is possible to select a subset of diagnostics to run, or even to add new diagnostics to the list,
as long as they can accept the same command line arguments as the other diagnostics.

.. note::
    If a configuration is available also as a command line argument (e.g., ``--nworkers``, ``--nthreads``, etc.), the command line argument will take precedence.

The configuration file is divided in three main sections:

- ``job``: contains the technical details of the analysis.
- ``cluster``: contains the details of the dask cluster to use.
- ``diagnostics``: contains the list of diagnostics to run.

.. note::
    The configuration file allows for the definition of a custom folder path where the individual diagnostics configuration files are stored.
    This is done by setting an environment variable ``AQUA_CONFIG``.

Please noticed that a supplementary configuration file is needed for each diagnostic, which contains the specific configuration for that diagnostic (e.g. the variables to use, the time range, etc.).
These files are specified in the ``script_path`` key of each diagnostic in the ``diagnostics``, and can be templated with jinja to allow for dynamic configuration based on the experiment kind or other parameters.
The ``config.exp-kind.tmpl`` file, in the same ``templates/analysis`` folder, contains an example of how to use jinja templating in the diagnostic configuration files with the ``--kind`` option.

The experiment kind file (``experiment_kind`` key of the ``job`` section) must define a ``default`` kind,
which holds every definition used by the templates.
Any other kind is recursively merged on top of ``default``, so it only needs to list the keys it overrides.
If the requested kind is not found in the file, an error listing the available kinds is raised.
The name of the resolved kind is available to the templates as ``kind`` (e.g. ``{% if kind == 'storyline' %}``),
so ``kind`` is a reserved key that cannot be defined in the experiment kind file.
If no experiment kind file is set, the configuration files are used as they are, without templating.

The experiment kinds of the Climate DT workflow are defined in ``climatedt-experiment-kind.yaml``, shipped with AQUA-diagnostics.
The kind to use for each Climate DT experiment is listed in the
`AQUA-diagnostics documentation <https://aqua-diagnostics.readthedocs.io/en/latest/analysis_collections.html#which-kind-to-use-for-each-climate-dt-experiment>`_.

Job
^^^

The job section contains the following keys:

- ``loglevel``: the log level to use for the cli and the diagnostics. Default is ``WARNING``
- ``run_setup_checker``: a boolean flag to activate the setup checker diagnostic. Default is ``true``
- ``outputdir``: the output directory to use. Default is ``$AQUA/cli/aqua-analysis/output``
- ``catalog``: the catalog to use. Default is ``climatedt-gen2``
- ``model``: the model to use. Default is ``IFS-NEMO-5km``
- ``exp``: the experiment to use. Default is ``baseline-hist``
- ``source``: the source to use. Default is ``lra-r100-monthly``
- ``regrid``: the target grid to use for regridding the data. Default is ``null``, which means no regridding will be applied.
- ``script_path_base``: the base path for the diagnostic scripts. Default is ``${AQUA}/diagnostics``, but it is going to be updated.
- ``startdate``: the start date to limit the time range for the analysis. Default is ``null``.
- ``enddate``: the end date to limit the time range for the analysis. Default is ``null``.
- ``report``: write the analysis report at the end of the run (see :ref:`aqua-analysis-report`). Default is ``true``.
- ``report_warnings``: list also the distinct ``WARNING`` messages in the report. Default is ``false``.

.. note::

    The ``catalog``, ``model``, ``exp`` and ``source`` keys are used only if the corresponding command line arguments are not provided.

Cluster
^^^^^^^

The cluster section contains the following keys:

- ``nworkers``: the number of workers to use. Default is ``32``.
- ``nthreads``: the number of threads per worker. Default is ``2``.
- ``memory_limit``: the memory per worker. Default is ``7GiB``.
- ``connect_timeout``: the timeout in seconds to wait for client to connect to the cluster.
  Default is ``120``.
  Can be overridden also setting an environment variable: ``DASK_DISTRIBUTED__COMM__TIMEOUTS__CONNECT=120s``.
- ``tcp_timeout``: the timeout in seconds for tcp connections.
  Default is ``60``.
  Can be overridden also setting an environment variable: ``DASK_DISTRIBUTED__COMM__TIMEOUTS__FTP=60s``

.. note::

    These values are optimized for LUMI. If you are running the script on a different machine, you may want to change them.

Diagnostics
^^^^^^^^^^^

The diagnostics section contains the list of diagnostics to run.
A ``run`` list contains the diagnostics to run. By default, all the diagnostics are in this list.

The diagnostics are specified as a dictionary with the following keys:

- ``nworkers``: the number of workers to use for this diagnostic.
- ``nthreads``: the number of threads per worker to use for this diagnostic.
- ``script_path``: the relative path to the diagnostic script with respect to ``script_path_base``.
- ``config``: the configuration file for the diagnostic.
- ``nocluster``: a boolean flag to disable the use of the global dask cluster for this diagnostic (used by ECmean)
- ``source_oce``: a boolean flag to pass the additional ocean source to the diagnostic (currently only ECmean). Defaults to False.
- ``extra``: a string with extra arguments to pass to the diagnostic script.
- ``outname``: the name of the output folder if different from the diagnostic name.

Ensemble analysis
-----------------

As described above, it is possible to run the analysis with different options and diagnostics by customizing the configuration file.
However, AQUA provides also a wrapper with a set of predefined configurations for running the analysis on an ensemble of experiments, models, sources and realizations.

This is an extension of the ``aqua analysis`` command, and it can be used with the ``aqua analysis ensemble`` command.
This command takes the same options as the ``aqua analysis`` command, and it can ingest the same configuration file structure, but it points
by default to a different configuration file ``config.aqua-analysis-ensemble.yaml`` which contains a list of diagnostics
specifically tailored for ensemble analysis.

.. note::
    The current ensemble analysis approach on AQUA is based on a two step approach. First, the analysis performed with the ``aqua-diagnostics`` package must
    be run on a set of experiments, models, sources and realizations. Then, the ensemble analysis is done on the output of the diagnostics.
