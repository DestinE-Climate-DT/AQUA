.. _other-components:

Other core functionalities
==========================

.. _time-statistics:

Time Statistics
---------------

Input data may not be available at the desired time frequency.
It is possible to perform time statistics, including
time averaging, minimum, maximum and standard deviation at a given time frequency by using the ``Timstat()`` class and its method ``timstat()```
which allow for several statistical operations.
The class is nested into the ``Reader``, and its method are exposed so that is sufficient
to use ``timstat()`` and its sibilings ``timmean()``, ``timmin()``, ``timmax()``, ``timsum()``,
``timfirst()``, ``timlast()`` and ``timstd()``, as in the case below.

.. code-block:: python

    from aqua import Reader
    reader = Reader(catalog="climatedt-gen2", model="IFS-NEMO-5km", exp="baseline-hist", source="hourly-hpz7-sfc")
    data = reader.retrieve()
    daily = reader.timmean(data, freq='daily')
    # alternatively: daily = reader.timstat(data, stat='mean', freq='daily')

Data have now been averaged at the desired daily timescale. Similarly operations can be performed with others methods.
``timfirst()`` and ``timlast()`` can be used to select the first and last record in each group after resampling the data at a given frequency.

Additional keyword arguments supported by the selected xarray statistic are passed to it directly,
both for resampled and full-period statistics. For example, ``reader.timmean(data, freq="daily", skipna=False)``
propagates missing values, and ``reader.timstd(data, ddof=1)`` computes the sample standard deviation over time.
Named statistics use the time dimension by default.

.. note::
    The ``TimStat()`` class supposes that the input data has a time coordinate and converts it to a Gregorian calendar if needed.

.. warning::
    If you do not specify the ``freq`` argument, the statistical operation will be operated on the entire dataset!

Some extra options are available:

- ``exclude_incomplete=True``: this flag will remove averaged chunks which are not complete
  (for example, verify  that all the record from each month are available before doing the time mean).
- ``center_time=True``: this flag will center the time coordinate on the mean time window.
  Otherwise, the time coordinate will be the first timestamp of the time window.
- ``time_bounds=True``: this flag can be activated to build time bounds in a similar way to CMOR-like standard.

The ``timhist()``method is also available as a method of the ``Reader()`` class, passsing through the ``TimStat()``
class, so that it is easy to compute histograms on time-resampled data:

.. code-block:: python

    hist = reader.timhist(data['t2m'], freq="1D", bins=100, range=(250, 350), units='K')

or

.. code-block:: python

    hist = data['t2m'].aqua.timhist(freq="1D", bins=100, range=(250, 350), units='K')

When no time frequency information is provided, this method operates on the full time series,
providing results identical to the ``histogram()`` method.
See the ``histogram()`` section below for more details on the available options.

.. warning::
    We are aware of issues when using data with non nanosecond time resolution (not datetime64[ns]) in combination with the extra options of the timstat methods.
    We suggest to switch them off when using such data until further notice.

.. _detrend:

Detrend
-------

For some analysis, computing or removing a linear (or polynominial) trend can be helpful to highlight the internal variability.
The ``detrend`` method can be used as a high-level wrapper of xarray polyfit functionalities to achieve this goal.

.. code-block:: python

    from aqua import Reader
    reader = Reader(catalog="climatedt-gen2", model="IFS-NEMO-5km", exp="baseline-hist", source="hourly-hpz7-sfc")
    data = reader.retrieve()
    daily = reader.detrend(data['2t'], dim='time')

In this way, linear trend is removed from each grid point of the original dataset along the time dimension.
Other dimension can be targeted too, although with limited physical meaning.
Of course, it can be used in collaboration with temporal and spatial averaging. Higher order polynominial fits are available too.

Some options includes:

- ``degree``: this will define with an integer the order of the polynominial fit. Default is 1, i.e. linear detrending.
- ``skipna=True``: removing the NaN from the fit. Default is ``True``.

.. warning::
    Trend and detrend might lead to incorrect results if there is not an equal amount of time elements (e.g. same amount of months or days) in the dataset.

It is also possible to evaluate the coefficients of the fit by calling the ``trender.coeffs()`` method.
This will call the ``coeffs()`` method of the ``Trender()`` class, which is used internally by the ``detrend()`` method.
A ``dataarray`` with the coefficients will be returned, with the same dimensions as the original data.

.. _spatial-selection:

Spatial Selection
-----------------

The ``AreaSelection()`` class, part of the ``aqua.core.fldstat`` module, allows to select a specific region of the domain based on latitude and longitude limits
or based on predefined regions from the `regionmask package <https://regionmask.readthedocs.io/en/stable/>`_.
The ``select_area()`` method can be used to perform the selection on a DataArray or Dataset.

It is possible to consider or drop the limits of the selection by setting the ``box_brd`` flag to ``True`` or ``False`` respectively.
It is also possible to drop the NaN values after the selection by setting the ``drop`` flag to ``True``.

The class is nested into the ``Reader()`` class, so it is possible to call the ``select_area()`` method directly from the reader instance or as aqua accessor.

An example of usage with regionmask predefined regions is:

.. code-block:: python

    from aqua import Reader
    import regionmask

    reader = Reader(catalog='ci', model='ERA5', exp='era5-hpz3', source='monthly', regrid='r100', loglevel='INFO')
    data = reader.retrieve()
    data = reader.regrid(data)

    region = regionmask.defined_regions.natural_earth_v5_0_0.countries_110
    selected = reader.select_area(data['2t'], region=region, region_sel=['United States of America', 'Russia'])
    selected.isel(time=0).plot()

.. note::
    When selecting a region that crosses the Greenwich meridian (e.g. ``lon_limits=[350, 10]``),
    the method will automatically convert longitudes to the -180 to 180 range for the selection,
    in order to allow flawless plotting. The option can be disabled by setting the ``to_180`` flag to ``False``.

.. warning::
    In order to apply an area selection the data Xarray must include ``lon`` and ``lat`` as coordinates.
    It can work also on unstructured grids, but information on coordinates must be available.
    If the dataset does not include these coordinates, this can be achieved with the fixer
    described in the :ref:`fixer` section.

.. _spatial-statistics:

Spatial Statistics
------------------

The ``FldStat()`` class and its method ``fldstat()`` are used to do spatial operations and similary as for ``TimStat()`` does for time.
Statistical operations can be area-weighted if the class is initialized with an xarray dataset containing the areas of the corresponding grid.

The class is nested into the ``Reader()``, which computes/load the areas of the corresponding source at the initialization.
Thus when calling for example ``reader.fldmean()`` method area-weighted spatial averaging will be performed.
The methods are exposed so that is sufficient to use ``fldstat(data, stat=statname)`` with `statname` being a string such as: ``mean``, ``min``, ``max``, ``sum``, ``std``, ``integral``, ``areasum``;
Otherwise the relative sibilings can be called ``fldmean()``, ``fldmin()``, ``fldmax()``, ``fldsum()``, ``fldstd()``, ``fldintg()``, ``fldarea()``.
When cell areas are unavailable, for example with ``Reader(areas=False)``, the standard statistics are unweighted and still respect the requested dimensions and regions.
The ``integral`` and ``areasum`` statistics require cell areas.
For example, if we run the following commands:

.. code-block:: python

    from aqua import Reader
    reader = Reader(model="PSC", exp="PIOMAS", source="monthly", regrid="r100", loglevel='info')
    data = reader.retrieve()
    regrid_sithick = reader.regrid(data['sithick'])
    global_thick_mean = reader.fldmean(regrid_sithick)
    # alternatively: global_thick_mean = reader.fldstat(regrid_sithick, stat='mean')

we get a time series of the global average ``sithick``.

It is also possible to apply a regional section to the domain before performing the averaging.
This will internally use the ``AreaSelection()`` class described in the :ref:`spatial-selection` section.

.. code-block:: python

    tprate = data.tprate
    global_mean = reader.fldmean(tprate, lon_limits=[-50, 50], lat_limits=[-10,20])

.. warning::
    In order to apply an area selection the data Xarray must include ``lon`` and ``lat`` as coordinates.
    It can work also on unstructured grids, but information on coordinates must be available.
    If the dataset does not include these coordinates, this can be achieved with the fixer
    described in the :ref:`fixer` section.

    Also, if you do not specify the ``dims`` argument (e.g. ``dims=['lon']``), the statistical operation will be operated on both
    the (automatically found) horizontal dimensions of the dataset!

The ``areasum`` statistic (``fldarea()``) sums the area of the cells where the data are neither NaN nor zero (or ``False``),
so the field has to be masked first. The cells outside ``lon_limits``, ``lat_limits`` or ``region`` are not counted.
For example, the sea ice extent is the area of the cells with a concentration larger than 15%:

.. code-block:: python

    siconc = data['siconc']
    extent = reader.fldarea(siconc.where(siconc > 0.15))  # same result with the boolean mask siconc > 0.15
    arctic_extent = reader.fldarea(siconc.where(siconc > 0.15), lat_limits=[40, 90])

The same field statistics methods are also available through the ``aqua`` accessor on
``xarray`` objects, mirroring the behaviour of the ``Reader`` methods. For example:

.. code-block:: python

    global_thick_mean = regrid_sithick.aqua.fldmean()
    # or with an explicit choice of statistic and regional selection:
    regional_sum = regrid_sithick.aqua.fldstat(stat='sum', lon_limits=[-50, 50], lat_limits=[-10, 20])

.. _histogram:

Histogram
---------

The ``histogram()`` function is a simple utility to compute histograms of input data, working with a Xarray DataArray in input.
The syntax is similar to the ``numpy.histogram()`` function, but it returns a DataArray with the histogram.
If the input DataArray is Dask-based then the computation will be lazy.
If a Dataset is passed, the first variable will be used.
Latitudinal weighting is activated by default, so the 'counts' of the histogram will not be integers.
This can be overridden by setting the ``weighted=False`` argument or by passing a weights DataArray to the ``weights`` argument.
It is possible to compute a complete PDF (Probability Density Function) by setting the ``density=True`` argument.

.. code-block:: python

    from aqua import histogram, Reader

    reader = Reader(catalog="climatedt-gen2", model="IFS-NEMO-5km", exp="baseline-hist", source="hourly-hpz7-sfc")
    data = reader.retrieve()
    hist = histogram(data['t2m'], bins=100, range=(250, 350), units='K')

This will return a DataArray with the histogram of the ``t2m`` variable, with 100 bins ranging from 250 to 350,
with area weighting (on by default) after converting the units to 'K' (if needed)
In the output DataArray the ``center_of_bin`` and ``width`` coordinates contains the center and width of each bin respectively.
The ``bins`` and ``range`` arguments are recommended, all others totally optional.

Some extra options are available:

- ``weights=xr.DataArray``: this will pass a weights DataArray to the histogram computation.
- ``weighted=False``: this will switch off computing a weighted histogram, where the weights are the cosines of the latitudes (true by default).
- ``density=True``: this will compute a PDF (Probability Density Function) instead of a histogram (false by default).
- ``dask=False``: this will force the computation of the histogram using numpy (true by default).
- ``check=True``: this will perform a test to verify that the sum of the counts is equal to the number of elements in the input data.
                  It will fail if not appropriate bounds are used for the classes. Can be only used if the ``density`` flag is ``False``.
                  It will force a computation of the histogram and a numpy array will be returned.


.. _time-selection:

Time selection
--------------

Even if slicing your data after the ``retrieve()`` method is an easy task,
being able to perform a time selection during the Reader initialization
can speed up your code, having less metadata to explore.
For this reason ``startdate`` and ``enddate`` options are available both
during the Reader initialization and the ``retrieve()`` method to subselect
immediately only a chunk of data.

In addition, AQUA provides the ``seldate()`` method on the ``Reader`` instance
and as an ``aqua`` accessor on datasets and dataarrays for post-retrieval time selection:

.. code-block:: python

    from aqua import Reader

    reader = Reader(model="IFS", exp="test-tco79", source="short")
    data = reader.retrieve()

    # Select a single date / day:
    day_data = reader.seldate(data, "1985-01-01")
    # Or via the accessor:
    day_data = data.aqua.seldate("1985-01-01")

    # Select a date range:
    range_data = reader.seldate(data, "1985-01-01", "1985-01-05")
    # Or via the accessor:
    range_data = data.aqua.seldate("1985-01-01", "1985-01-05")

    # Select from a starting date to the end of the dataset:
    open_data = reader.seldate(data, "1985-01-01", enddate=None)
    # Or via the accessor:
    open_data = data.aqua.seldate("1985-01-01", enddate=None)


.. _lev-selection:

Level selection
---------------

Similarly to :ref:`time-selection`, level selection is a trivial operation,
but when dealing with high-resolution 3D datasets, only ask for the
required levels can speed up the retrieve process.

When reading 3D data it is possible to specify already during ``retrieve()``
which levels to select using the ``level`` keyword.
The levels are specified in the same units as they are stored in the archive
(for example in hPa for atmospheric IFS data, but an index for NEMO data in the FDB archive).

.. note::
    In the case of FDB data this presents the great advantage that a significantly reduced request will be read from the FDB
    (by default all levels would be read for each timestep even if later a ``sel()`` or ``isel()`` selection
    is performed on the XArray).

.. warning::
    If you're dealing with level selection and regridding, please take a look at
    the section :ref:`lev-selection-regrid`.

.. _accessors:

Accessors
---------

The ``aqua`` accessor exposes Reader operations on xarray Datasets and DataArrays:

.. code-block:: python

    data = reader.retrieve(var="2t")
    mean = data.aqua.timmean(freq="YS").aqua.fldmean()

Objects returned by Reader operations retain that Reader for subsequent ``.aqua`` calls.
Transformations do not change the global default. ``convert_data_units()``, ``select_season()``, and
Trender operations also preserve an existing input binding.

.. warning::
    Ordinary xarray operations, including ``.sel()``, ``.isel()``, arithmetic, and
    variable extraction such as ``data["2t"]``, can create objects that do not retain
    the Reader binding. Their accessor uses the global default when first accessed.
    With multiple Readers, this can select the wrong grid or cell areas.

Usage with multiple Reader instances
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Prefer explicit Reader calls after xarray selection:

.. code-block:: python

    reader1 = Reader(model="IFS", exp="test-tco79", source="short", regrid="r100")
    reader2 = Reader(model="IFS", exp="test-tco79", source="short", regrid="r200")
    data1, data2 = reader1.retrieve(), reader2.retrieve()
    field1 = data1["2t"].isel(time=slice(0, 5))
    mean1 = reader1.fldmean(field1)
    mean2 = reader2.fldmean(data2["2t"])

Or explicitly bind the selected object before chaining:

.. code-block:: python

    mean1 = field1.aqua.set_default(reader1).aqua.fldmean()

``field.aqua.set_default(reader)`` binds that object **and changes the global default**.
``reader.set_default()`` only changes the default for new accessors; it does not rebind
existing ones. Reader construction and ``retrieve()`` also set the global default.
For example, ``reader1.retrieve()`` makes ``reader1`` the default for subsequently accessed objects.
Further ordinary xarray operations may require binding again.

Parallel Processing
-------------------

Since most of the objects in AQUA are based on ``xarray``, you can use parallel processing capabilities provided by
``xarray`` through integration with ``dask`` to speed up the execution of data processing tasks.

For example, if you are working with AQUA interactively
in a Jupyter Notebook, you can start a dask cluster to parallelize your computations.

.. code-block:: python

    from dask.distributed import Client
    import dask
    dask.config.config.get('distributed').get('dashboard').update({'link':'{JUPYTERHUB_SERVICE_PREFIX}/proxy/{port}/status'})

    client = Client(n_workers=40, threads_per_worker=1, memory_limit='5GB')
    client

The above code will start a dask cluster with 40 workers and one thread per worker.

.. _data-provenance:

Data provenance
---------------

The implementation of data provenance is under development and only basic functionalities are available.
A set of metadata is stored as ``AQUA_metadata_name`` in the attributes of the ``xarray.Dataset`` retrieved by the ``Reader``.
The metadata includes information about the model, experiment, source and AQUA version used to retrieve the data.

Additionally the ``history`` attribute is updated with details of the operations performed on the data.
This is done by the ``Reader`` and it is under implementation for diagnostics as well.

A function ``log_history`` is available in the ``aqua.core.logger`` module to log in this attribute for a specific dataset.
This can be used as well to log the history of the operations performed on the data in custom scripts.
