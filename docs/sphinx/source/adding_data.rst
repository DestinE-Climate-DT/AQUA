.. _add-data:

Adding new data
===============

To add new data the 3-level hierarchy on which AQUA is based must be respected (i.e. **model** - **exp** - **source**), so that specific files must be created within the catalog.
How to create a new source and add new data is documented in the next sections.
If you need to add data in a new catalog, please refer to :ref:`new-catalog` before proceeding.

- To add your data to AQUA, you have to provide an ``intake`` catalog that describes your data,
  and in particular, the location of the data.
  The source can refer to files directly (:ref:`file-based-sources`), select a NetCDF or Zarr asset
  through a STAC collection or item (:ref:`stac-based-sources`), or retrieve data from the FDB
  (:ref:`FDB-based-sources`).
- A set of pre-existing fixes can be applied to the data, or you can modify or create your own fixes (see :ref:`fixer`).
- To exploit the regridding functionalities, you will also need to verify the grid is available in the ``aqua/core/config/grids`` folder
  or to add it (see :ref:`grid_definition`).
- Finally, if the installation was not editable or you created a new catalog, you will need to copy or link the new catalog files
  in the AQUA configuration folder (see :ref:`aqua-add`).

.. _file-based-sources:

File-based sources
------------------

Adding file-based sources in AQUA is done with default interface by ``intake``.
Files supported can include NetCDF files (as the one described in the example below) or other formats as GRIB or Zarr.
The best way to explain the process is to follow the example of adding some fake dataset to an existing catalog (``obs`` in our example).

Let's imagine we have a dataset called ``SST``, with yearly data, part of a data collection called ``NEWSATDATA`` which we would like to add.
Suppose that the dataset consists of the following:

- 2 netCDF files, each file contains one year of data (``/data/path/1990.nc`` and ``/data/path/1991.nc``)
- data are stored in 2D arrays, with dimensions ``lat`` and ``lon``
- coordinate variables are ``lat`` and ``lon``, and the time variable is ``time``, all one dimensional
- data located on the LUMI machine

We will create a catalog entry that will describe this dataset.
The "model" name will be ``NEWSATDATA`` (we use the "model/exp/source" hierarchy also for observations)

The first step is to add a new entry to the ``config/catalogs/obs/catalog.yaml`` file.

The additional entry, to be added in the `sources:` section, will look like this:

.. code-block:: yaml

    NEWSATDATA:
        description: amazing NEWSAT collection of SST data
        driver: yaml_file_cat
        args:
          path: "{{CATALOG_DIR}}/NEWSATDATA/main.yaml"

This will create the ``model`` entry within the catalog that can be used later by the ``Reader()``.

.. note::
    Catalog source files are processed by intake, which means that they can exploit of the built-in Jinja2 template replacement as done in the example above with ``{{CATALOG_DIR}}``.

Then we will need to create an appropriate entry at the ``exp`` level, which will be included in the file ``config/catalogs/lumi//catalog/NEWSATDATA/main.yaml``.
For our example we will call this "experiment" ``SST``.
In our case, the ``main.yaml`` file will look like this (but many other experiments, corresponding to the same model, can be added in the ``sources`` section):

.. code-block:: yaml

    sources:
      SST:
        description: amazing SST dataset from the NEWSATDATA collection
        driver: yaml_file_cat
        args:
          path: "{{CATALOG_DIR}}/SST.yaml"


The final step is to create/edit the file  ``SST.yaml``, also to be stored  ``config/catalogs/lumi/catalog/NEWSATDATA`` directory.

The most straightforward intake catalog describing our dataset will look like this:

.. code-block:: yaml

    sources:
      annual:
        description: my amazing yearly_SST dataset
        driver: netcdf
        args:
            chunks:
                time: 1
            urlpath:
            - /data/path/1990.nc
            - /data/path/1991.nc
        metadata:
            source_grid_name: lon-lat
            fixer_name: amazing_fixer

Where we have specified the ``source`` name of the catalog entry.
As for the ``exp`` case, we could have multiple sources for the same experiment (for example, monthly data, daily data, etc).

Once this is defined, we can access our dataset from AQUA with the following command:

.. code-block:: python

    from aqua import Reader
    reader = Reader(model="NEWSATDATA", exp="SST", source="annual")
    data = reader.retrieve()

Finally, the ``metadata`` entry contains optional additional information useful to define how to postprocess the data:

    - ``source_grid_name``: the grid name defined in ``aqua-grids.yaml`` to be used for areas and regridding.
      if set to ``null`` or not specified, the regridder will try to guess the grid based on the data coordinates, but this can be costly and not always successful.
      if set to ``False``, the regridder will be disabled and no attempt to guess the grid will be done.
      It can be templated on the source intake parameters, e.g. ``hpz{{ zoom }}-nested``: the Reader resolves it with the value it receives (``Reader(..., zoom=5)``).
    - ``fixer_name``: the name of the fixer defined in the fixes folder
    - ``deltat`` (optional): the cumulation window of fluxes in the dataset. This is a fixer option. If not present, the default is 1 second.
    - ``time_coder`` (optional): xarray builds on pandas, and pandas support a limited time range becuase time precision is based on nanoseconds.
      Despite recent updates to underlying ``np.datetime64`` class, support for time range before 1678 CE and after 2262 AD is very limited.
      A partial solution build on passing a coarser time_coder, e.g. "s". If this is specified modifies the time resolution when decoding dates.
      Underneath it is used by the ``CFDatetimeCoder`` and it is working only for NetCDF sources.
    - ``filter_key`` (optional): Sometimes NetCDF sources are based on many small files: loading long time series can be extremely slow due to the large number of files.
      This key is meant to filter files based information in the filename.
      Currently only "year" key is supported, which will filter files based on years between ``startdate`` and ``enddate`` (of course, only if "year" is found in the filename).
      Requires that both ``startdate`` and ``enddate`` are specified in the ``Reader()`` call (will not work at `.retrieve()`` level).
      Working only with NetCDF sources.

You can add fixes to your dataset by following examples in the ``aqua/core/config/fixes/`` directory (see :ref:`fixer`).

.. note::

    If you want to add a Zarr or GRIB source the syntax may be slightly different,
    but the general structure of the catalog will be the same.
    You can find examples in the existing catalog or more information on the
    `intake <https://intake.readthedocs.io/en/stable/>`_ documentation.
    The ``netcdf`` and ``zarr`` drivers are provided by AQUA itself
    (``aqua.core.intake_drivers.xarray``), keeping the same catalog syntax as
    the former intake-xarray ones.

.. _stac-based-sources:

STAC-based sources
------------------

The ``stac`` Intake driver accesses NetCDF or Zarr assets through a STAC
Collection or Item JSON, supplied as a local path or URL in ``args.urlpath``.
Relative links inside the JSON are resolved against that document's location.
For remote documents, links starting with ``/`` use the server or bucket root.
Links that specify their own URL scheme are preserved unchanged.
Pass xarray options in ``args.xarray_kwargs``, using ``engine: netcdf4`` for
NetCDF or ``engine: zarr`` for Zarr; set chunk sizes with ``args.chunks``.

Some DKRZ STAC catalogues require ``gribscan``. Install it separately when needed;
the driver imports it if available, but AQUA does not require it.

The local examples below require the separately downloaded ``AQUA_tests``
directory at the AQUA repository root and the ``ncdump`` command.
Before using either example, generate the STAC JSON documents from the
repository root:

.. code-block:: console

    python3 tests/stac_catalogue/generate_catalog.py

This creates ``tests/stac_catalogue/collections/ifs.json`` and the Item
JSON files referenced by these examples. Run the examples from the
repository root so their relative paths resolve correctly.

For other datasets, replace ``urlpath`` and the metadata with their
corresponding values.

For example, add a collection to the top-level ``catalog.yaml`` of an AQUA
catalog installed as ``stac-example`` (see :ref:`new-catalog`):

.. code-block:: yaml

    sources:
      ifs:
        driver: stac
        args:
          urlpath: tests/stac_catalogue/collections/ifs.json
          chunks: {time: 12}
          xarray_kwargs: {engine: netcdf4}
        metadata:
          source_grid_name:
            ifs-long-regridded-r18x9: lon-lat
            ifs-short-ifs2d-tco79: tco79
          fixer_name:
            ifs-long-regridded-r18x9: ifs-ci-test

In this layout, ``collection``, ``item`` and ``asset`` select the collection
entry, item ID and asset key. These are aliases for ``model``, ``exp`` and
``source``, respectively:

.. code-block:: python

    from aqua import Reader

    reader = Reader(catalog="stac-example", collection="ifs",
                    item="ifs-short-ifs2d-tco79", asset="data", areas=False)
    data = reader.retrieve()

``source_grid_name`` and ``fixer_name`` may be scalars
shared by all items or dictionaries keyed by item ID, as above. A missing
key leaves that setting unspecified.
Optional ``args.item`` and ``args.asset`` provide default selections when
accessing the collection directly through Intake.
An item configured in ``args.item`` is a read default: collection keys still list
items. Indexing or calling with ``item=`` selects an item view whose keys list
assets. When switching items, inferred defaults and asset roles are resolved again
for the new item; explicit asset selectors are retained unless overridden.
Named item and asset entries take precedence over inherited parameter defaults
when AQUA rebuilds an entry. Missing API or sibling-file candidates allow lookup
to continue; access, connection, and JSON parsing failures are reported with the
attempted path or URL.

Alternatively, describe individual items in a nested YAML catalog. Add this
entry alongside ``ifs`` in the top-level ``sources`` mapping:

.. code-block:: yaml

    ifs-items:
      driver: yaml_file_cat
      args:
        path: "{{CATALOG_DIR}}/catalog/ifs/main.yaml"

In ``catalog/ifs/main.yaml``, point each entry to its Item JSON and specify
its metadata directly:

.. code-block:: yaml

    sources:
      ifs-long-regridded-r18x9:
        driver: stac
        args:
          urlpath: tests/stac_catalogue/items/ifs/ifs-long-regridded-r18x9.json
          xarray_kwargs: {engine: netcdf4}
        metadata:
          source_grid_name: lon-lat
          fixer_name: ifs-ci-test

Use ``Reader(catalog="stac-example", model="ifs-items",
exp="ifs-long-regridded-r18x9", source="data", areas=False)`` for this entry.
The YAML item name supplies ``exp``; ``source`` still selects the STAC asset.

.. _FDB-based-sources:

FDB-based sources
-----------------

FDB based sources are built using a specific interface developed by AQUA.
While the procedure of adding the catalog tree entries is the same,
the main difference is on how the specific source is descrived.

We report here an example and we later describe the different elements.

.. code-block:: yaml

    sources:
        hourly-hpz7-sfc:
            args:
                request:
                    class: d1
                    dataset: climate-dt
                    activity: projections
                    experiment: SSP3-7.0
                    generation: 2
                    model: IFS-NEMO
                    realization: 1
                    resolution: standard
                    expver: '0001'
                    type: fc
                    stream: clte
                    date: 20150101
                    time: '0000'
                    param: 78
                    levtype: sfc
                data_start_date: 20150101T0000
                data_end_date: 20491231T2300
                bridge_start_date: complete
                chunks: D  # Default time chunk size
                savefreq: h  # at what frequency are data saved
                timestep: h  # base timestep for step timestyle
                timestyle: date  # variable date or variable step
            description: hourly 2D surface data on healpix grid (zoom=7, h128).
            driver: gsv
            metadata: &metadata-default
                fdb_home: '{{ FDB_HOME }}'
                fdb_home_bridge: '{{ FDB_HOME_BRIDGE }}'
                variables: [78, 79, 134, 136, 137, 151, 165, 166, 167, 168, 207, 235,
                    228141, 228164, 235020, 235021, 235031, 235033, 235034, 235035, 235036,
                    235037, 235038, 235039, 235040, 235041, 235042, 235043, 235049, 235050,
                    235051, 235052, 235053, 235055]
                source_grid_name: hpz7-nested
                fixer_name: climatedt-phase2-production
                fdb_info_file: '{{ FDB_PATH }}/0001.yaml'


This is a source entry from the FDB of the IFS-NEMO 5km SSP3-7.0 projection (``projections-ssp370``)
of the ``climatedt-gen2`` catalog.
The source name is ``hourly-hpz7-sfc``, because it contains hourly surface data on the HEALPix grid at zoom 7
(see :ref:`climatedt-naming` for the naming rules).
Some of the parameters are here described:

.. option:: request

    - The ``request`` entry in the intake catalog primarily serves as a template for making data requests,
      following the standard MARS-style syntax used by the GSV retriever.
    - The ``date`` parameter will be automatically overwritten by the appropriate ``data_start_date``.

    This documentation provides an overview of the key parameters used in the catalog, helping users better understand how to configure their data requests effectively.

.. option:: data_start_date

    This defines the starting date of the experiment.
    It is mandatory to be set up because there is no easy way to get this information directly from the FDB.
    In the case of the schema used in the operational experiments, which use the 'date' ``timestyle`` (see below),
    it is possible to set this parameter to ``auto``.
    In that case the date will be automatically determined from the FDB (available only for local FDB access, not for databridge).
    Please notice that, due to how the date information is retrieved in the ``auto`` case,
    the time of the last date wll always be ``0000``. If there is more data available on the
    last day, please consider setting the date manually.

.. option:: data_end_date

    As above, it tells AQUA when to stop reading from the FDB and it can be set to ``auto`` too (only if ``timestyle`` is 'date').

.. option:: bridge_start_date

    This optional date is used for cases where part of the data are on the HPC FDB and part on the databridge.
    This is the first date/time for which data are stored on the databridge. Previous data are assumed to be on the HPC.
    If set to ``complete`` then all data are assumed to be on the bridge.
    If omitted, but ``bridge_end_date`` is set, it is assumed to be the same as ``data_start_date``.
    It can be set to a filename from which to read the date/time (in any format understood by pandas).
    If set to ``stac``, the DestinE STAC API will be used to get both ``bridge_start_date`` and ``bridge_end_date``.
    Only LUMI Bridge is supported for now.

.. option:: bridge_end_date

    This optional date is used for cases where part of the data are on the HPC FDB and part on the databridge.
    This is the last date/time (included) for which data are stored on the databridge. Following data are assumed to be on the HPC.
    If set to ``complete`` then all data are assumed to be on the bridge (equivalent to setting ``data_end_date`` to "complete").
    If omitted, but ``bridge_start_date`` is set, it is assumed to be the same as ``data_end_date``.
    It can be set to a filename from which to read the date/time (in any format understood by pandas)
    If set to ``stac``, the DestinE Bridge STAC API will be used to get both `bridge_start_date` and `bridge_end_date`.
    Only LUMI Bridge is supported for now.

.. option:: hpc_expver

    This optional parameter is used to specify the expver of the data on the HPC FDB.
    If not set, the expver is assumed to be the same for all data.

.. option:: engine

    This optional parameter is used to specify the data retrieval engine.
    The default is ``gsv``. Alternatives are ``polytope`` (see :ref:`polytope`), ``polytope-gsv`` (functionally identical to ``polytope``at the moment) and ``z3fdb``.
    To use the ``z3fdb`` alternative access method, you must specify ``engine="z3fdb"``
    when instantiating the ``Reader`` class, or configure it as ``engine: z3fdb`` in the intake catalog source entry.

.. option:: config_fdb

    This optional parameter is used to specify a custom configuration file path for the ``z3fdb`` engine.

.. option:: chunks

    The chunks parameter is essential, whether you are using Dask or a generator.
    It determines the size of the chunk loaded in memory at each iteration.

    When using a generator, it corresponds to the chunk size loaded into memory during each iteration.
    For Dask, it controls the size of each chunk used by Dask's parallel processing.

    The choice of the chunks value is crucial as it strikes a balance between memory consumption and
    distributing enough work to each worker when Dask is utilized with multiple cores.
    In most cases, the default values in the catalog have been thoughtfully chosen through experimentation.

    For instance, an chunks value of ``D`` (for daily) works well for hourly-native data because it
    occupies approximately 1.2GB in memory.
    Increasing it beyond this limit may lead to memory issues.

    It is possible to choose a smaller chunks value, but keep in mind that each worker has its own overhead,
    and it is usually more efficient to retrieve as much data as possible from the FDB for each worker.

    By default, the ``chunks`` argument is a string and refers to time-chunking.
    In more advanced cases it is possible to chunk both in time and in the vertical (along levels)
    by passing a dictionary to chunks with the keys ``time`` and ``vertical``.
    ``time`` accepts a time frequency (in pandas notation) or a positive integer counting saved frames,
    while ``vertical`` is the maximum number of vertical levels
    in each chunk.

    An example would be:

.. code-block:: yaml

    chunks:
      time: D  # Default time chunk size
      vertical: 3  # Three vertical levels in each chunk

For example, ``reader_kwargs: {chunks: {time: 12}}`` groups 12 consecutive saved frames per chunk
with the GSV and Polytope engines, leaving a smaller final chunk when needed. This means 12 hours
for hourly data or 72 hours for six-hourly data with ``timestyle: step``.
An integer can also be passed directly as ``chunks=12``. Frequency strings retain their calendar-based grouping.
Choose chunks that stay within a single day for ``timestyle: date`` or a single year for ``timestyle: yearmonth``;
crossing those boundaries is not handled here. Chunks must also align with the catalog's HPC/bridge availability boundaries.

.. note::
    With ``z3fdb``, frequency chunks such as ``D``, ``MS`` and ``6h`` group
    samples by calendar day, calendar month or six-hour interval, including
    partial bins and bins spanning HPC/bridge periods. ``S`` gives single saved
    frames. An integer ``time`` value groups that many samples. By default all
    selected levels share a chunk; ``vertical`` (or ``level``) sets a level count.

.. warning::
    Fixed time counts must fit each native request part's time axis. Vertical
    sizes must divide the selected level count; otherwise the driver warns and
    uses single-level chunks. These native constraints come from `z3fdb's API
    <https://sites.ecmwf.int/docs/fdb/develop/z3fdb/api.html>`_.
    Frequency-based time chunks can also produce incompatible native read groups
    and raise an error; the driver does not retry with single-timestep output
    chunks. See :ref:`z3fdb-chunking` for examples and restrictions.

.. option:: timestep

    The timestep parameter, denoted as ``H``, represents the original frequency of the model's output.

    When timestep is set to ``H``, requesting data at ``step=6`` and ``step=7`` from the FDB will result
    in a time difference of 1 hour (``1H``).

    This parameter exists because even when dealing with monthly data,
    it is still stored at steps like 744, 1416, 2160, etc., which correspond to the number of hours since 00:00 on January 1st.

.. option:: savefreq

    Savefreq, indicated as ``M`` for monthly or ``h`` for hourly, signifies the actual frequency at which data are
    available in this stream.

    Combining this information with the timestep parameter allows us to anticipate data availability at specific steps,
    such as 744 and 1416 for monthly data.

.. option:: timestyle

    The timestyle parameter can be ``date``, ``step`` or ``yearmonth`` according to the FDB schema.
    Indeed, it determines how the time axis data is written in the FDB.

    The above examples have used ``date``, directly specifying both ``date`` and ``time`` in the request.
    With ``step``, the reference date/time stays fixed at ``data_start_date`` and forecast steps
    vary in units of ``timestep``. These styles are honored by both GSV and z3fdb.
    When using instead the ``yearmonth`` timestyle you do not have to set neither time or date in the request.
    On the contrary, the ``year`` and ``month`` keys need to be specified.
    The FDB module will then build the corresponding request.

    Please note that it is very important to know which timestyle has been used in the FDB before creating the request

.. option:: timeshift

    Timeshift is a legacy boolean parameter used exclusively for shifting the date of monthly data back by one month.
    It works only with GSV, not z3fdb. With ``engine="z3fdb"``, leave it unset
    or false; a true value raises an error.

    Implementing this correctly in a general case can be quite complex, so it was decided to implement only the monthly shift.

.. option:: metadata

    This includes important supplementary information:

    - ``fdb_home``: the path to where the FDB data are stored
    - ``fdb_path``: the path of the FDB configuration file (deprecated, use only if config.yaml is in a not standard place)
    - ``fdb_home_bridge``: FDB_HOME for bridge access
    - ``fdb_path_bridge``: the path of the FDB configuration file for bridge access (deprecated, use only if needed)
    - ``variables``: a list of variables available in the fdb.
    - ``source_grid_name``: the grid name defined in aqua-grids.yaml to be used for areas and regridding
    - ``fixer_name``: the name of the fixer defined in the fixes folder
    - ``levels``: for 3D FDB data with a ``levelist`` in the request, this is the list of physical levels
                  (e.g. [0.5, 10, 100, ...] meters while levelist contains [1, 2, 3, ...]).
    - ``deltat`` (optional): the cumulation window of fluxes in the dataset. This is a fixer option. If not present, the default is 1 second.
    - ``fdb_info_file`` (optional): the path to the YAML file written by the workflow that can be used to infer ``data_start_date``, ``data_end_date``
                  and other information as ``bridge_start_date`` and ``bridge_end_date``. If not present, default values are used.
                  It consists of two blocks, a ``data`` block and a ``bridge`` block. The first one contains the information for the entire
                  simulation and it is mandatory, while the second one contains the information for the databridge and can be written
                  only if the data are split between the FDB and the databridge.

    If the ``levels`` key is defined, then retrieving 3D data is greatly accelerated, since only one level
    of each variable will actually have to be retrieved in order to define the Dataset.

.. warning::

    For FDB sources the ``metadata`` section contains very important informations that are used to
    retrieve the correct variables and levels.

Experiment metadata
-------------------

It is highly recommended (but optional) to provide additional metadata for each experiment in the ``main.yaml`` file.
This information is particularly useful to documents aspects of experiments such as resolution, forcing type, autosubmit expid, etc.
These details are later used by the AQUA :ref:`dashboard` for visualization of model results.

This can be done with an additional ``metadata`` key in the ``main.yaml`` file, as shown below:

.. code-block:: yaml

    sources:
        historical-1990:
            description: IFS-NEMO, historical 1990, tco1279/eORCA12 (a0h3)
            metadata:
            expid: a0h3
            resolution_atm: tco1279
            resolution_oce: eORCA12
            forcing: historical
            start: 1990
            dashboard:
                menu: historical 1990
                resolution_id: SR
            driver: yaml_file_cat
            args:
            path: '{{CATALOG_DIR}}/historical-1990.yaml'

All keys are optional, others could be freely added, the following are recommended:

- ``expid``: the autosubmit expid of the experiment, useful to uniquely identify it.

- ``resolution_atm``: the atmospheric resolution of the experiment.

- ``resolution_oce``: the oceanic resolution of the experiment.

- ``forcing``: the forcing type of the experiment (examples are "historical", "scenario ssp370", etc).

- ``start``: the starting year of the experiment.

- ``dashboard``: a dictionary with additional information for the dashboard/aqua-web:

  - ``menu``: the name of the experiment as it will appear in the dashboard menu.

  - ``resolution_id``: a short string to identify the resolution of the experiment in the dashboard (LR, MR, SR, HR).
    This is an internal classification for aqua-web. Our convention is LR=about 144 km, MR=about 36 km, SR=about 25 km, SR=about 10 km, HR=about 5 km.

Regridding capabilities
-----------------------

In order to make use of the AQUA regridding capabilities we will need to define the way the grid are defined for each source.
AQUA is shipped with multiple grids definition, which are defined in the ``aqua/core/config/aqua-grids.yaml`` file.
In the following paragraphs we will describe how to define a new grid if needed.
Once the grid is defined, you can come back to this section to understand how to use it for your source.

Let's imagine that for our ``yearly_SST`` source we want to use the ``lon-lat`` grid,
which is defined in the ``aqua/core/config/aqua-grids.yaml`` file and consists on a regular lon-lat grid.
In our case, we will need to add the following metadata to the ``yearly_SST.yaml`` file as ``source_grid_name``.

.. code-block:: yaml

     yearly_SST:
        description: amazing yearly_SST dataset
        driver: yaml_file_cat
        args:
          path: "{{CATALOG_DIR}}/yearly_SST/main.yaml"
        metadata:
            source_grid_name: lon-lat

.. _grid_definition:

Grid definitions
----------------

As mentioned above, AQUA has some predefined grids available in the ``aqua/core/config/grids`` folder.
Here below we provide some information on the grid key so that it might me possibile define new grids.
As an example, we use the healpix grid for ICON and tco1279 for IFS:

.. code-block:: yaml

    icon-healpix:
        path:
            2d: '{{grids}}/HealPix/icon_hpx{{ zoom }}_atm_2d.nc'   # this is the default 2d grid
            2dm: '{{grids}}/HealPix/icon_hpx{{ zoom }}_oce_2d.nc'  # this is an additional and optional 2d grid used if data are masked
            depth_full: '{{grids}}/HealPix/icon_hpx{{ zoom }}_oce_depth_full.nc'
            depth_half: '{{grids}}/HealPix/icon_hpx{{ zoom }}_oce_depth_half.nc'
        masked:   # This is the attribute used to distinguish variables which should go into the masked category
            component: ocean
        space_coord: ["cell"]


    tco1279:
        path:
            2d: '{{grids}}/IFS/tco1279_grid.nc'
            2dm: '{{grids}}/IFS/tco1279_grid_masked.nc'
        masked_vars: ["ci", "sst"]

.. note::

    The files contained in the ``aqua/core/config/grids`` folder use the Jinja formatting ``{{ var }}``.
    Variables are taken from the machine paths of the ``catalog.yaml`` file (e.g. ``{{ grids }}``)
    and from the intake parameters of the source (e.g. ``{{ zoom }}``), including their catalog defaults.


- ``path``: Path to the grid data file, can be a single file if the grid is 2d,
  but can include multiple files as a function of the grid used.
  ``2d`` refers to the default grids, ``2dm`` to the grid for masked variables,
  any other key refers to specific 3d vertical masked structures, as ``depth_full``, ``depth_half``, ``level``, etc.
  Alternatively, a single ``skipna`` key pointing to a 2D grid file enables the smmregrid ``skipna`` option:
  missing source points are skipped and the weights renormalized at each call,
  so that a single 2D weights matrix handles all variables and levels,
  including masks varying in time or along any dimension. A target cell is NaN when the fraction of its weights
  on missing source points exceeds ``na_thres``, which AQUA sets to the smmregrid default ``'auto'``
  (0.5 for the conservative methods, as without skipna; see :ref:`regrid-missing-values`).
  The ``skipna`` key must be the only key of ``path``: it cannot be combined with ``2d``, ``2dm`` or 3D keys
  such as ``depth_full`` (e.g. ``path: {skipna: '{{grids}}/NEMO/my_ocean_grid.nc'}``). Default is off.
  A path value can be the reserved word ``data``: the grid is then taken from the dataset itself,
  as for grids without ``path``. ``path: {skipna: data}`` is the default ``lon-lat-skipna`` grid
  (regular lon-lat data with missing values varying in time).
  For data on the r100 grid, ``lon-lat-r100-skipna`` takes the grid from its file instead,
  so that the ``Reader`` does not read the data to set up the regridder.
- ``space_coord``: The space coordinate how coordinates are defined and used for interpolation.
  There is an automatic guessing routine, but this is a bit costly so it is better to specify this if possible.
- ``masked``: (if applicable): Keys to define variables which are masked.
  When using this, the code will search for an attribute to make the distinction (``component: ocean`` in this case).
  In alternative, if you want to apply masking only on a group of variables, you can defined ``vars: [var1, var2]``.
  In all the cases, the ``2dm`` grid will be applied to the data.
- ``cdo_extra``: (if applicable): Additional CDO command to be used to process the files defined in ``path``.
- ``cdo_options``: (if applicable): Additional CDO options to be used to process the files defined in ``path``.
- ``cellareas``, ``cellareas_var``: (if applicable): Optional path and variable name where to specify a file to retrieve
  the grid area cells when the grid shape is too complex for being automatically computed by CDO.
- ``regrid_method``: (if applicable): Alternative CDO regridding method which is not the ``ycon`` default.
  To be used when grid corners are not available. Alterntives might be ``bil``, ``bic`` or ``nn``.

Other simpler grids can be defined using the CDO syntax, so for example we have ``r100: r360x180``.
Further CDO compatible grids can be of course defined in this way.

A standard `lon-lat` grid is defined for basic interpolation and can be used for most of the regular cases,
as long as the ``space_coord`` are ``lon`` and ``lat``.


Compact catalogs with YAML override
-------------------------------------

In order to avoid having to write the same catalog entry for each source,
in AQUA we can use the YAML override functionality also for the intake catalogs.
This allows to write the full rquest information only for a first
base catalog source and then define the following ones as copies of the first,
overriding only the keys that are different.

For example, let's imagine that we have a first source called ``hourly-native``
that is defined as:

.. code-block:: yaml

    sources:
    hourly-native: &base-default
        description: hourly data on native grid TCo1279 (about 10km).
        args: &args-default
        request: &request-default
            class: d1
            resolution: high
            [ ... other request parameters ... ]
        data_start_date: 19900101T0000
        data_end_date: 19941231T2300
        chunks: D
        [ ... other keys ... ]
        metadata: &metadata-default
            fdb_path: [ ... some path to the FDB ... ]
            eccodes_path: [ ... some path to the eccodes ... ]
            [ ... other keys ... ]

We can then define a second source as a copy of the first one,
specifying only what is different:

.. code-block:: yaml

    hourly-r025:
        <<: *base-default
        description: hourly 2D atmospheric data on regular r025 grid (1440x721).
        args:
            <<: *args-default
            request:
                <<: *request-default
                resolution: standard
        metadata:
            <<: *metadata-default
            fdb_path: [ ... some different path to the FDB ... ]

This second source will have the same keys as the first one, except for
the ones that are explicitly overridden.

.. Checking new data
.. -----------------

.. Checking that all the details of the source and of the experiments are fine can be exhausting task,
.. considering that several surces can be added to the same experiment. A good thing to do is to check that all
.. sources are correctly working and most important reader functionalities as regridding and spatial averaging are working

.. We thus developed a basic function to run a check, `check_experiment()`, which can be simply called as:

.. .. code-block:: python

..     from aqua import check_experiment

..     check_experiment(model="IFS-NEMO", exp="awesome-exp")

.. This will open all the sources available and will regrid them. It can take a while and can be memory intensive, so it would be
.. safer to not launch it from notebook.


Intake capabilities and kwargs data access
------------------------------------------

Intake ships a template replacement capabilities based on Jinja2 which is able to "compress" multiple sources.
This is combined by the capacity of AQUA of elaborating extra arguments which goes beyond the classical model-exp-source hierarchy
For example, we could assume we have a FDB source as the one above. However, this sources is made by multiple ensemble
members, and we want to described this in the catalog. This is something intake can easily handle with the Jinja `{{ }}`` syntax.


.. code-block:: yaml

    sources:
        hourly-native:
            args:
                request:
                    domain: g
                    class: rd
                    expver: a06x
                    realization: '{{ realization }}'

                    ...

                driver: gsv
                parameters:
                    realization:
                        allowed: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
                        description: realization member
                        type: int
                        default: 1

This can be later accessed via the reader providing an extra argument, or kwargs in python jargon, which define the realization

.. code-block:: python

    from aqua import Reader
    reader = Reader(model="IFS", exp="control-1950-devcon", source="hourly-native", realization=5)
    data = reader.retrieve(var='2t')

This will load the realization number 5 of my experiment above. Of course, if we do not specify the realization in the `Reader()`
call a default will be provided, so in the case above the number 1 will be loaded.

This capacity can be tuned to multiple features according to source characteristics, and will be further expanded in the future.

.. warning::

    Some kwargs might have an impact on the resolution of the data, and consequently on the grid file name and format. An example is the `zoom` key used for some ICON data.
    In this case, AQUA will modify the file templates accordingly. If this modification is required or not can be controlled through the
    variable ``default_weights_areas_parameters`` in the ``reader.py`` module.
    This is a test feature and will be expanded in the future.



DE_340 source syntax convention
-------------------------------

Although free combination of model-exp-source can be defined in each catalog to get access to the data,
inside DE_340 a series of decision has been  taken to try to homogenize the definition of experiments and of sources.
We decide to use the dash (`-`) to connect the different elements of the syntax below.

Models (`model` key)
^^^^^^^^^^^^^^^^^^^^

This will be simply one of the three coupled models used in the project: IFS-NEMO, IFS-FESOM and ICON.
Since version v0.5.2 we created coupled models catalog entries, though only on Lumi.
Analysing specific atmosphere-only or oceanic-only runs will still be possible.

Experiments (`exp` key)
^^^^^^^^^^^^^^^^^^^^^^^

Considering that we have strict set of experiments that must be produced, we will follow this 3-string convention:

1. **Experiment kind**: historical, control, sspXXX
2. **Starting year**: 1950, 1990, etc...
3. **Extra info** (optional): any information that might be important to define an experiment, as dev, test,
   the expid of the simulation, or anything else that can help for defining the experiment.

Examples are `historical-1990-dev` or `control-1950-dev`. For test experiments, we use simply the expid of the experiment

Sources (`source` key)
^^^^^^^^^^^^^^^^^^^^^^

For the sources, we decide to uniform the different requirements of grids and temporal resolution.

1. **Domain**: Oceanic sources will have a `oce` prepended to all their sources
2. **Time resolution**: `monthly`, `daily`, `6hourly`, `hourly`, etc.
3. **Space resolution**: `native`, `1deg`, `025deg`, `r100`, etc... For some oceanic model we could add the horizontal grid so `native-elem` or `native-gridT`` could be an option. Similarly, if multiple healpix are present, they can be `healpix-0` or `healpix-6` in the case we want to specify the zoom level.
4. **Extra info**: `2d` or `3d`. Not mandatory, but to be used when confusion might arise.
