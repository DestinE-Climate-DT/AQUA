.. _examples_tutorials:

Examples and Tutorials
=======================

Jupyter Notebooks for Various Use Cases
---------------------------------------

AQUA provides a collection of Jupyter notebooks to help users explore and understand its capabilities,
which are stored in the `notebooks` folder and include a range of use cases, from basic examples to advanced applications.
Some example notebooks include:

1. `Introduction and main features <https://github.com/DestinE-Climate-DT/AQUA/blob/main/notebooks/reader/main.ipynb>`_
2. `Regridding <https://github.com/DestinE-Climate-DT/AQUA/blob/main/notebooks/reader/regrid.ipynb>`_
3. `Coordinate, variable name, units fixer <https://github.com/DestinE-Climate-DT/AQUA/blob/main/notebooks/reader/fixer.ipynb>`_
4. `Temporal averaging <https://github.com/DestinE-Climate-DT/AQUA/blob/main/notebooks/reader/timmean.ipynb>`_
5. `Spatial (field) averaging <https://github.com/DestinE-Climate-DT/AQUA/blob/main/notebooks/reader/fldmean.ipynb>`_
6. `Field statistics <https://github.com/DestinE-Climate-DT/AQUA/blob/main/notebooks/reader/fldstat.ipynb>`_
7. `Vertical interpolation <https://github.com/DestinE-Climate-DT/AQUA/blob/main/notebooks/reader/vertinterp.ipynb>`_
8. `Detrending <https://github.com/DestinE-Climate-DT/AQUA/blob/main/notebooks/reader/detrend.ipynb>`_
9. `Access to observational datasets <https://github.com/DestinE-Climate-DT/AQUA/blob/main/notebooks/reader/datasets_observational.ipynb>`_
10. `The AQUA accessor <https://github.com/DestinE-Climate-DT/AQUA/blob/main/notebooks/reader/accessor.ipynb>`_
11. `Graphics: single map <https://github.com/DestinE-Climate-DT/AQUA/blob/main/notebooks/graphics/single_map.ipynb>`_
12. `Graphics: multiple maps <https://github.com/DestinE-Climate-DT/AQUA/blob/main/notebooks/graphics/multiple_maps.ipynb>`_
13. `Graphics: zonal and meridional profiles <https://github.com/DestinE-Climate-DT/AQUA/blob/main/notebooks/graphics/lat_lon_profiles.ipynb>`_
14. `Graphics: vertical profiles <https://github.com/DestinE-Climate-DT/AQUA/blob/main/notebooks/graphics/vertical_profiles.ipynb>`_
15. `The DROP class <https://github.com/DestinE-Climate-DT/AQUA/blob/main/notebooks/drop/drop.ipynb>`_

The notebooks read all their data online, so that they can be run on any machine with an internet connection:
model data come from the IFS-NEMO-5km Low Resolution Archive of the ``climatedt-gen2`` catalog (a public LUMI-O S3 bucket)
and observations from the HEALPix monthly datasets of the ``obs`` catalog (``source="monthly-healpix"``, served by DKRZ).
The HEALPix grid files needed for areas and regridding can be deployed with ``aqua grids set`` and ``aqua grids deploy``
(see :ref:`aqua-grids-deploy`).
