import glob
import logging
import os
import re
from unittest.mock import patch

import dask.array as da
import icechunk
import numpy as np
import pandas as pd
import pytest
import xarray as xr
from utils_tests import LOGLEVEL

from aqua import Drop
from aqua.core.drop.catalog_entry_builder import CatalogEntryBuilder
from aqua.core.drop.drop import available_stats
from aqua.core.drop.drop_writer_icechunk import IcechunkWriter
from aqua.core.drop.drop_writer_netcdf import NetCDFWriter
from aqua.core.drop.drop_writer_zarr import ZarrWriter
from aqua.core.drop.output_path_builder import OutputPathBuilder
from aqua.core.lock import SafeFileLock
from aqua.core.reader.reader import Reader
from aqua.core.util import dump_yaml, load_yaml

DROP_PATH = "ci/IFS/test-tco79/r1/r100/monthly/mean/global"
DROP_PATH_DAILY = "ci/IFS/test-tco79/r1/r100/daily/mean/europe"

# Applies to every test class in this module; additional marks are added per-class below.
pytestmark = pytest.mark.aqua


@pytest.fixture
def drop_arguments(tmp_path):
    """Provides DROP arguments as a dictionary, with the output directory under ``tmp_path``."""
    return {"model": "IFS", "exp": "test-tco79", "source": "long", "var": "2t", "outdir": str(tmp_path / "drop_test")}


class TestOutputPathBuilder:
    """Class containing tests for OutputPathBuilder."""

    expected = [
        None,
        "ci/IFS/test-tco79/r1/native/native/nostat/europe/2t_ci_IFS_test-tco79_r1_native_native_nostat_europe_202001.nc",
        None,
    ]

    @pytest.mark.parametrize(
        "resolution, frequency, realization, region, stat, expected",
        [
            ("r100", "monthly", "r1", "global", "mean", expected[0]),
            (None, None, None, "europe", None, expected[1]),
            ("r200", "daily", "r2", "global", "nostat", expected[2]),
        ],
    )
    def test_build_path(self, drop_arguments, resolution, frequency, realization, region, stat, expected):
        """Test building output path."""
        builder = OutputPathBuilder(
            catalog="ci",
            model=drop_arguments["model"],
            exp=drop_arguments["exp"],
            resolution=resolution,
            frequency=frequency,
            realization=realization,
            stat=stat,
            region=region,
        )
        path = builder.build_path(drop_arguments["outdir"], var=drop_arguments["var"], year=2020, month=1)

        if not expected:
            drop_path = f"ci/IFS/test-tco79/{realization}/{resolution}/{frequency}/{stat}/{region}"
            expected = os.path.join(
                drop_arguments["outdir"],
                drop_path,
                f"2t_ci_IFS_test-tco79_{realization}_{resolution}_{frequency}_{stat}_{region}_202001.nc",
            )
        else:
            expected = os.path.join(drop_arguments["outdir"], expected)

        assert path == expected


class TestCatalogEntryBuilder:
    """Class containing tests for CatalogEntryBuilder."""

    @pytest.mark.parametrize(
        "resolution, frequency, realization, region, stat, source_grid_name",
        [
            ("r100", "monthly", "r1", "global", "mean", "lon-lat-r100"),
            ("r050", "monthly", "r1", "global", "mean", "lon-lat-r050"),
            ("r200", "daily", "r1", "global", "mean", "lon-lat"),
            ("r050s", "monthly", "r4", "europe", "max", "lon-lat"),
        ],
    )
    def test_create_entry_name(
        self,
        drop_arguments,
        resolution,
        frequency,
        realization,
        region,
        stat,
        source_grid_name,
    ):
        """Test creation of entry name."""
        builder = CatalogEntryBuilder(
            catalog="ci",
            **drop_arguments,
            resolution=resolution,
            frequency=frequency,
            realization=realization,
            stat=stat,
            region=region,
            loglevel=LOGLEVEL,
        )
        entry_name = builder.create_entry_name()
        block = builder.create_entry_details(basedir=drop_arguments["outdir"], source_grid_name=source_grid_name)
        entry_name_zarr = builder.create_entry_name(output_format="zarr")
        block_zarr = builder.create_entry_details(
            basedir=drop_arguments["outdir"], source_grid_name=source_grid_name, output_format="zarr"
        )

        if resolution in ("r100", "r050") and frequency == "monthly":
            expected_name = f"lra-{resolution}-{frequency}"
        else:
            expected_name = f"{resolution}-{frequency}"

        assert entry_name == expected_name
        assert entry_name_zarr == expected_name + "-zarr"
        assert block["driver"] == "netcdf"
        assert block["parameters"].keys() == {"realization", "stat", "region"}
        assert block_zarr["driver"] == "zarr"
        # no output on disk: chunks cannot be defined
        assert block["args"]["chunks"] == {}

        builder2 = CatalogEntryBuilder(
            catalog="ci",
            **drop_arguments,
            resolution=resolution,
            frequency=frequency,
            realization="r2",
            stat=stat,
            region=region,
            loglevel=LOGLEVEL,
        )
        newblock = builder2.create_entry_details(
            basedir=drop_arguments["outdir"],
            catblock=block,
            source_grid_name=source_grid_name,
        )
        assert newblock["args"]["urlpath"] == block["args"]["urlpath"]
        assert newblock["parameters"]["realization"]["allowed"] == [realization, "r2"]
        # chunks of an existing entry are not modified
        block["args"]["chunks"] = {"time": 7}
        newblock = builder2.create_entry_details(basedir=drop_arguments["outdir"], catblock=block)
        assert newblock["args"]["chunks"] == {"time": 7}


class TestOptimalChunks:
    """Tests for CatalogEntryBuilder.define_optimal_chunks on synthetic DROP outputs."""

    @staticmethod
    def _write(path, var, dims, sizes, output_format="netcdf"):
        """Write the metadata of a variable with the given dims and sizes, without its (zero) data.

        `define_optimal_chunks` only reads dimension sizes and dtype, so no data is needed: a lazy zero array
        written with `compute=False` defines the variable in the file without allocating or writing it
        (the full-size arrays were 466 MB each).
        """
        coords = {"time": pd.date_range("2000-01-01", periods=sizes[0], freq="MS")}
        if "lat" in dims:
            coords.update(lat=np.linspace(-89.5, 89.5, sizes[dims.index("lat")]))
            coords.update(lon=np.linspace(0.5, 359.5, sizes[dims.index("lon")]))
        ds = xr.DataArray(da.zeros(sizes, chunks=-1), dims=dims, coords=coords, name=var).to_dataset()
        if output_format == "zarr":
            ds.to_zarr(path, mode="w", consolidated=False, compute=False)
        else:
            ds.to_netcdf(path, compute=False)

    @pytest.fixture
    def builder(self, drop_arguments):
        return CatalogEntryBuilder(catalog="ci", **drop_arguments, resolution="r100", frequency="monthly", loglevel=LOGLEVEL)

    @pytest.mark.parametrize(
        "dims, sizes, chunk_target, expected",
        [
            # default case: r100 monthly 2D, the time chunk is capped by the yearly file
            (("time", "lat", "lon"), (12, 180, 360), "128MiB", {"time": 12, "lat": -1, "lon": -1}),
            # r100 monthly 3D: vertical levels are split to stay within the target
            (("time", "level", "lat", "lon"), (12, 75, 180, 360), "128MiB", {"time": 12, "level": 21, "lat": -1, "lon": -1}),
            (("time", "level", "lat", "lon"), (12, 75, 180, 360), "64MiB", {"time": 12, "level": 10, "lat": -1, "lon": -1}),
            (("time", "level", "lat", "lon"), (12, 75, 180, 360), "0.2GiB", {"time": 12, "level": 34, "lat": -1, "lon": -1}),
            # ocean depth is a smmregrid mask dim, also treated as vertical
            (("time", "depth", "lat", "lon"), (12, 75, 180, 360), "128MiB", {"time": 12, "depth": 21, "lat": -1, "lon": -1}),
            # healpix-like 1D horizontal grid
            (("time", "cell"), (12, 3072), "128MiB", {"time": 12, "cell": -1}),
            # a single horizontal slice exceeds the target: horizontal dims are never split
            (("time", "level", "lat", "lon"), (2, 3, 18, 36), "1kB", {"time": 1, "level": 1, "lat": -1, "lon": -1}),
        ],
    )
    def test_chunk_size(self, builder, tmp_path, dims, sizes, chunk_target, expected):
        """Chunks are derived from the size of the data and the target size."""
        self._write(tmp_path / "var_2000.nc", "var", dims, sizes)
        chunks = builder.define_optimal_chunks(str(tmp_path / "*.nc"), chunk_target=chunk_target)
        assert chunks == expected

    @pytest.mark.parametrize("output_format, ext", [("netcdf", ".nc"), ("zarr", ".zarr")])
    def test_merge_variables(self, builder, tmp_path, output_format, ext):
        """2D and 3D variables in the same entry share a single chunks dictionary."""
        for year in (2000, 2001, 2002):
            self._write(tmp_path / f"tos_{year}{ext}", "tos", ("time", "lat", "lon"), (12, 180, 360), output_format)
            self._write(
                tmp_path / f"thetao_{year}{ext}", "thetao", ("time", "level", "lat", "lon"), (12, 75, 180, 360), output_format
            )
        chunks = builder.define_optimal_chunks(str(tmp_path / f"*{ext}"), output_format=output_format)
        assert chunks == {"time": 12, "level": 21, "lat": -1, "lon": -1}

    def test_no_files(self, builder, tmp_path):
        """No output on disk returns empty chunks."""
        assert builder.define_optimal_chunks(str(tmp_path / "*.nc")) == {}


class TestDROPLevelParameter:
    """Unit tests for DROP level parameter handling."""

    pytestmark = pytest.mark.aqua

    @pytest.mark.parametrize(
        "level,expected",
        [
            (50000, 50000),
            (50000.5, 50000.5),
            ([50000, 70000], [50000, 70000]),
            ([50000.5, 70000.5], [50000.5, 70000.5]),
            ([50000, 70000.5, 30000], [50000, 70000.5, 30000]),
            (None, None),
        ],
        ids=[
            "single_int",
            "single_float",
            "list_int",
            "list_float",
            "list_mixed",
            "none",
        ],
    )
    def test_drop_level_parameter(self, level, expected, tmp_path):
        """Test that DROP correctly stores level parameter in various formats."""
        drop = Drop(
            catalog="ci",
            model="IFS",
            exp="test-tco79",
            source="long",
            var="2t",
            tmpdir=str(tmp_path),
            outdir=str(tmp_path / "out"),
            level=level,
            loglevel=LOGLEVEL,
        )
        assert drop.level == expected, f"Level not stored correctly. Got {drop.level}, expected {expected}"


class TestDROP:
    """Integration tests for the Drop pipeline (netcdf, zarr, icechunk)."""

    # Own group (not the one of timstat and gsv): the DROP runs share the session-private test catalog, which
    # test_catalog_exclude_incomplete edits, and use dask clusters, so they run one after the other on one worker
    pytestmark = pytest.mark.xdist_group(name="drop_operations")

    def test_definitive_false(self, drop_arguments, tmp_path):
        """Test DROP with definitive=False."""
        test = Drop(
            catalog="ci", **drop_arguments, tmpdir=str(tmp_path), resolution="r100", frequency="monthly", loglevel=LOGLEVEL
        )

        test.retrieve()
        test.drop_generator()
        # a dry run writes nothing: the output directory is created by Drop.__init__, whatever the run does
        pattern = os.path.join(drop_arguments["outdir"], "**")
        written = [path for path in glob.glob(pattern, recursive=True) if os.path.isfile(path)]
        assert written == []

    @pytest.mark.parametrize("nworkers", [1, 2])
    def test_definitive_true(self, drop_arguments, tmp_path, nworkers):
        test = Drop(
            catalog="ci",
            **drop_arguments,
            tmpdir=str(tmp_path),
            nworkers=nworkers,
            resolution="r100",
            frequency="monthly",
            definitive=True,
            loglevel=LOGLEVEL,
        )

        test.retrieve()
        test.data = test.data.sel(time="2020-01")
        test.drop_generator()

        file_path = os.path.join(
            drop_arguments["outdir"],
            DROP_PATH,
            "2t_ci_IFS_test-tco79_r1_r100_monthly_mean_global_202001.nc",
        )
        assert os.path.isfile(file_path)
        # the file just written is complete and its last record is January
        assert test.writer.validate(file_path)

        file = xr.open_dataset(file_path)
        assert len(file.time) == 1
        assert pd.Timestamp(file.time.values[-1]).strftime("%Y%m%d") == "20200101"
        assert pytest.approx(file["2t"][0, 1, 1].item()) == 248.0704

        # verify history: it must be written, a file without it is a failure
        history = file.attrs["history"]
        assert "DROP" in history, "DROP not found in history"
        assert "regridded" in history, "Regridding information not found in history"
        assert "resampled" in history, "Frequency resampling information not found in history"

    def test_stat_varname(self, drop_arguments, tmp_path):
        """A statistic changing the meaning of the variable renames it, with the GRIB attributes of the new name."""
        stat, name, paramid = "max", "max_2t", "237167"
        test = Drop(
            catalog="ci",
            **drop_arguments,
            tmpdir=str(tmp_path),
            resolution="r100",
            frequency="monthly",
            stat=stat,
            definitive=True,
            loglevel=LOGLEVEL,
        )

        test.retrieve()
        test.data = test.data.sel(time="2020-01")
        test.drop_generator()

        file_path = os.path.join(
            drop_arguments["outdir"],
            f"ci/IFS/test-tco79/r1/r100/monthly/{stat}/global",
            f"{name}_ci_IFS_test-tco79_r1_r100_monthly_{stat}_global_202001.nc",
        )
        assert os.path.isfile(file_path)
        file = xr.open_dataset(file_path)
        assert list(file.data_vars) == [name]
        assert file[name].attrs["paramId"] == paramid
        assert file[name].attrs["units"] == "K"

    def test_stat_kwargs(self, drop_arguments, tmp_path):
        """DROP writes sample standard deviations when stat_kwargs specifies ddof=1."""
        test = Drop(
            catalog="ci",
            **drop_arguments,
            tmpdir=str(tmp_path),
            resolution="native",
            frequency="monthly",
            stat="std",
            stat_kwargs={"ddof": 1},
            definitive=True,
            loglevel=LOGLEVEL,
        )
        test.retrieve()
        test.data = test.data.isel(time=slice(0, 3))
        expected = test.data["2t"].isel(lon=0, lat=0).std(dim="time", ddof=1).compute().item()
        test.drop_generator()

        file_path = os.path.join(
            drop_arguments["outdir"],
            "ci/IFS/test-tco79/r1/native/monthly/std/global",
            "std_2t_ci_IFS_test-tco79_r1_native_monthly_std_global_202001.nc",
        )
        with xr.open_dataset(file_path) as file:
            assert file["std_2t"].isel(time=0, lon=0, lat=0).item() == pytest.approx(expected)
            assert "by AQUA timstd" in file.attrs["history"]

    def test_stat_no_frequency(self, drop_arguments, tmp_path):
        """Without frequency no statistic is applied, so the variable is not renamed."""
        test = Drop(
            catalog="ci",
            **drop_arguments,
            tmpdir=str(tmp_path),
            resolution="r100",
            frequency=None,
            stat="max",
            definitive=True,
            loglevel=LOGLEVEL,
        )
        test.retrieve()
        test.data = test.data.sel(time="2020-01")
        test.drop_generator()

        pattern = os.path.join(drop_arguments["outdir"], "**", "*.nc")
        written = [os.path.basename(path) for path in glob.glob(pattern, recursive=True)]
        assert written
        assert all(name.startswith("2t_") for name in written), written

    def test_regional_subset(self, drop_arguments, tmp_path):
        """Test DROP with regional subset."""
        region = {"name": "europe", "lon": [-10, 30], "lat": [35, 70]}

        test = Drop(
            catalog="ci",
            **drop_arguments,
            tmpdir=str(tmp_path),
            resolution="r100",
            frequency="daily",
            definitive=True,
            loglevel=LOGLEVEL,
            region=region,
        )

        test.retrieve()
        test.data = test.data.sel(time="2020-01-20")
        test.drop_generator()

        file_path = os.path.join(
            drop_arguments["outdir"],
            DROP_PATH_DAILY,
            "2t_ci_IFS_test-tco79_r1_r100_daily_mean_europe_202001.nc",
        )
        assert os.path.isfile(file_path), "File not found: {}".format(file_path)

        xfield = xr.open_dataset(file_path).where(lambda x: x.notnull(), drop=True)
        assert xfield.lat.min() > 35
        assert xfield.lat.max() < 70
        assert "AQUA_regridded" not in xfield.attrs
        assert "AQUA_regridded" not in xfield["2t"].attrs

    @pytest.mark.parametrize(
        "resolution, region, expected",
        [
            ("r100", None, "lon-lat-r100-skipna"),
            ("r050", None, "lon-lat-r050-skipna"),
            ("r100", {"name": "europe", "lon": [-10, 30], "lat": [35, 70]}, "lon-lat-skipna"),
            ("r200", None, "lon-lat-skipna"),
            ("r360x180", None, "lon-lat-skipna"),
            ("F256", None, "F256"),
            ("native", None, "lon-lat"),
        ],
    )
    def test_define_source_grid_name(self, drop_arguments, tmp_path, resolution, region, expected):
        """Global r100/r050: grid files; regional and regular grids: grid from the data; native: grid of the source;
        other CDO grids: their name."""
        test = Drop(
            catalog="ci", **drop_arguments, tmpdir=str(tmp_path), resolution=resolution, region=region, loglevel=LOGLEVEL
        )
        if resolution == "native":
            test.retrieve()  # the native grid comes from the reader
        assert test._define_source_grid_name() == expected

    def test_remove_regridded(self):
        """Test that _remove_regridded removes AQUA_regridded from attributes."""
        drop = Drop.__new__(Drop)

        # DataArray
        da = xr.DataArray([1.0], attrs={"AQUA_regridded": 1, "units": "K"})
        cleaned_da = drop._remove_regridded(da)
        assert "AQUA_regridded" not in cleaned_da.attrs
        assert cleaned_da.attrs["units"] == "K"

        # Dataset (removes from both dataset-level and data variables)
        ds = xr.Dataset({"2t": da}, attrs={"AQUA_regridded": 1, "title": "test"})
        cleaned_ds = drop._remove_regridded(ds)
        assert "AQUA_regridded" not in cleaned_ds.attrs
        assert "AQUA_regridded" not in cleaned_ds["2t"].attrs
        assert cleaned_ds.attrs["title"] == "test"

        assert drop._remove_regridded(None) is None

    def test_catalog_entry_r050(self, drop_arguments, tmp_path):
        """A global r050 entry is lra-r050-monthly and opens with the lon-lat-r050-skipna grid file:
        a wrong grid name or a missing grid file gives another grid or no cell areas."""
        test = Drop(
            catalog="ci", **drop_arguments, tmpdir=str(tmp_path), resolution="r050", frequency="monthly", loglevel=LOGLEVEL
        )
        # one synthetic month instead of a DROP run: only the catalog entry and its grid are tested
        self._write_zero_month(
            os.path.join(
                drop_arguments["outdir"],
                "ci/IFS/test-tco79/r1/r050/monthly/mean/global",
                "2t_ci_IFS_test-tco79_r1_r050_monthly_mean_global_202001.nc",
            ),
            "netcdf",
            step=0.5,
        )
        test.create_catalog_entry()

        reader = Reader(
            catalog="ci",
            model=drop_arguments["model"],
            exp=drop_arguments["exp"],
            source="lra-r050-monthly",
            loglevel=LOGLEVEL,
        )
        assert reader.src_grid_name == "lon-lat-r050-skipna"
        # the cell areas are computed from the grid file
        assert dict(reader.src_grid_area.cell_area.sizes) == {"lat": 360, "lon": 720}

        catalogfile = os.path.join(test.configdir, "catalogs", test.catalog, "catalog", test.model, test.exp + ".yaml")
        with SafeFileLock(catalogfile + ".lock"):
            cat_file = load_yaml(catalogfile)
            del cat_file["sources"]["lra-r050-monthly"]
            dump_yaml(outfile=catalogfile, cfg=cat_file)

    @staticmethod
    def _write_zero_month(path, output_format, step=1.0):
        """Write a complete but wrong output (zeros) of one month at path, on a global grid of step degrees:
        only overwrite=True replaces it."""
        lat = np.arange(-90 + step / 2, 90, step)
        lon = np.arange(step / 2, 360, step)
        zeros = xr.Dataset(
            {"2t": (("time", "lat", "lon"), np.zeros((1, lat.size, lon.size), dtype="float32"))},
            coords={"time": [np.datetime64("2020-01-01")], "lat": lat, "lon": lon},
        )
        os.makedirs(os.path.dirname(path), exist_ok=True)
        if output_format == "zarr":
            zeros.to_zarr(path, mode="w", consolidated=False)
        else:
            zeros.to_netcdf(path)

    @pytest.mark.parametrize("output_format", ["netcdf", "zarr", "icechunk"])
    def test_dask_overwrite(self, drop_arguments, tmp_path, output_format):
        """Test DROP with overwrite=True and Dask initialization across all output formats:
        the three months are written, and a complete output that already exists is replaced."""
        test = Drop(
            catalog="ci",
            **drop_arguments,
            tmpdir=str(tmp_path),
            resolution="r100",
            frequency="monthly",
            nworkers=4,
            nthreads=1,
            loglevel=LOGLEVEL,
            definitive=True,
            overwrite=True,
            output_format=output_format,
        )

        test.retrieve()
        test.data = test.data.sel(time=slice("2020-01", "2020-03"))  # 3 months: limits dask+icechunk overhead
        if output_format != "icechunk":
            january = test.writer.get_filename(drop_arguments["var"], year=2020, month=1)
            self._write_zero_month(january, output_format)
        test.drop_generator()

        if output_format == "icechunk":
            storage = icechunk.local_filesystem_storage(test.writer.repo_path)
            ds = xr.open_zarr(icechunk.Repository.open(storage).readonly_session("main").store, consolidated=False)
            assert len(ds.time) == 3, "The store should have Jan+Feb+Mar"
            return

        for month in (1, 2, 3):
            assert os.path.exists(test.writer.get_filename(drop_arguments["var"], year=2020, month=month))
        engine = "zarr" if output_format == "zarr" else None
        january = xr.open_dataset(january, engine=engine, **({"consolidated": False} if engine else {}))
        assert january["2t"][0, 1, 1].item() == pytest.approx(248.0704)  # the zeros were replaced by the data

    def test_nothing_left_after_time_statistics(self, drop_arguments, tmp_path, aqua_caplog):
        """A period that exclude_incomplete empties (the test data start on 20 January) writes nothing, and says so."""
        caplog = aqua_caplog(logging.getLogger("DROP"))
        test = Drop(
            catalog="ci",
            **drop_arguments,
            tmpdir=str(tmp_path),
            resolution="r100",
            frequency="monthly",
            definitive=True,
            loglevel=LOGLEVEL,
            exclude_incomplete=True,
        )

        test.retrieve()
        test.data = test.data.sel(time="2020-01")
        test.drop_generator()

        assert any("No data available after time statistics" in message for message in caplog.messages)
        assert any("No data to write for variable 2t" in message for message in caplog.messages)
        assert glob.glob(os.path.join(drop_arguments["outdir"], "**", "*.nc"), recursive=True) == []

    @pytest.mark.parametrize("output_format", ["netcdf", "zarr"])
    def test_catalog_exclude_incomplete(self, drop_arguments, tmp_path, output_format):
        """Test DROP's exclude_incomplete option."""
        test = Drop(
            catalog="ci",
            **drop_arguments,
            tmpdir=str(tmp_path),
            resolution="r100",
            frequency="monthly",
            definitive=True,
            loglevel=LOGLEVEL,
            exclude_incomplete=True,
            overwrite=True,
            output_format=output_format,
        )

        test.retrieve()
        test.drop_generator()
        ext = test.writer.get_extension()

        missing_file = os.path.join(
            drop_arguments["outdir"],
            DROP_PATH,
            f"2t_ci_IFS_test-tco79_r1_r100_monthly_mean_global_202008{ext}",
        )
        existing_file = os.path.join(
            drop_arguments["outdir"],
            DROP_PATH,
            f"2t_ci_IFS_test-tco79_r1_r100_monthly_mean_global_202002{ext}",
        )

        assert not os.path.exists(missing_file), f"Incomplete file should be excluded: {missing_file}"
        assert os.path.exists(existing_file), f"Complete file should exist: {existing_file}"

        # Create catalog entry
        test.create_catalog_entry()

        # Determine source name based on format
        if output_format == "netcdf":
            source_name = "lra-r100-monthly"
        else:  # zarr
            source_name = "lra-r100-monthly-zarr"

        # monthly files hold a single time step, horizontal dims are kept whole
        cat_file = load_yaml(os.path.join(test.configdir, "catalogs", test.catalog, "catalog", test.model, test.exp + ".yaml"))
        assert cat_file["sources"][source_name]["args"]["chunks"] == {"time": 1, "lat": -1, "lon": -1}
        # global r100 entries read their grid from the r100 grid file, with skipna regridding
        assert cat_file["sources"][source_name]["metadata"]["source_grid_name"] == "lon-lat-r100-skipna"

        # Use Reader to access the newly created source through intake
        reader = Reader(
            catalog="ci",
            model=drop_arguments["model"],
            exp=drop_arguments["exp"],
            source=source_name,
            loglevel=LOGLEVEL,
        )

        # Read data through intake and verify it matches
        data = reader.retrieve(var=drop_arguments["var"])
        assert "2t" in data.data_vars, f"Variable '2t' not found in {output_format} intake data"
        # the catalog chunks are used by the intake driver
        assert data["2t"].data.chunksize == (1, 180, 360)
        assert len(data.time) == 6, f"{output_format} Reader data should have 6 timesteps instead of {len(data.time)}"

        catalogfile = os.path.join(test.configdir, "catalogs", test.catalog, "catalog", test.model, test.exp + ".yaml")
        with SafeFileLock(catalogfile + ".lock"):
            cat_file = load_yaml(catalogfile)
            del cat_file["sources"][source_name]
            dump_yaml(outfile=catalogfile, cfg=cat_file)

        # file = xr.open_dataset(existing_file)
        # assert len(file.time) == 1

    @pytest.mark.parametrize(
        "output_format,compact_method,num_months,should_concat,level",
        [
            ("netcdf", "cdo", 3, False, None),  # <12 months: monthly files remain
            ("netcdf", "cdo", 12, True, None),  # 12 months: yearly file created
            ("netcdf", "cdo", 12, True, 500),  # level in the filename: yearly file created
            ("netcdf", "xarray", 3, False, None),  # <12 months: monthly files remain
            ("netcdf", "xarray", 12, True, None),  # 12 months: yearly file created
            ("zarr", "xarray", 3, False, None),  # <12 months: monthly stores remain
            ("zarr", "xarray", 12, True, None),  # 12 months: yearly store created
            ("zarr", "xarray", 12, True, 500),  # level in the store name: yearly store created
            ("zarr", None, 12, False, None),  # null compacting: monthly stores remain
            ("zarr", "cdo", 12, False, None),  # cdo is invalid for zarr: compaction is disabled
        ],
    )
    def test_concat_threshold(self, drop_arguments, tmp_path, output_format, compact_method, num_months, should_concat, level):
        """Test concatenation threshold: requires exactly 12 months for both NetCDF and Zarr.

        Fails if a writer does not use the level when looking for the monthly files to concatenate.
        """
        resolution = "r100"
        frequency = "monthly"
        year = 2022

        test = Drop(
            catalog="ci",
            **drop_arguments,
            tmpdir=str(tmp_path),
            compact=compact_method,
            resolution=resolution,
            frequency=frequency,
            output_format=output_format,
            loglevel=LOGLEVEL,
        )

        # Create monthly files/stores in the appropriate format
        for month in range(1, num_months + 1):
            mm = f"{month:02d}"
            filename = test.writer.get_filename(drop_arguments["var"], level=level, year=year, month=mm)
            timeobj = pd.Timestamp(f"{year}-{mm}-01")
            ds = xr.Dataset({drop_arguments["var"]: xr.DataArray([month], dims=["time"], coords={"time": [timeobj]})})

            if output_format == "netcdf":
                ds.to_netcdf(filename)
            else:  # zarr
                ds.to_zarr(filename, mode="w")

        # Attempt concatenation
        result = test.writer.concat_year_files(drop_arguments["var"], year=year, level=level)
        yearly_file = test.writer.get_filename(drop_arguments["var"], level=level, year=year)

        if should_concat:
            # With 12 months: yearly file/store should be created, monthly ones removed
            assert result is True, f"Concatenation should succeed with {num_months} months"
            assert os.path.exists(yearly_file), f"Yearly {output_format} file/store not found"

            # Verify monthly files/stores are removed
            for month in range(1, 13):
                mm = f"{month:02d}"
                monthly_file = test.writer.get_filename(drop_arguments["var"], level=level, year=year, month=mm)
                assert not os.path.exists(monthly_file), f"Monthly file/store {monthly_file} should be removed"

            # Verify yearly file/store content
            if output_format == "netcdf":
                ds_yearly = xr.open_dataset(yearly_file)
            else:  # zarr
                ds_yearly = xr.open_zarr(yearly_file, consolidated=True)

            assert len(ds_yearly.time) == 12, "Yearly file should have 12 timesteps"
            ds_yearly.close()
        else:
            # With <12 months: concatenation should not happen, monthly files/stores remain
            assert not result, f"Concatenation should not happen with {num_months} months"
            assert not os.path.exists(yearly_file), f"Yearly {output_format} file/store should not exist"

            # Verify monthly files/stores still exist
            for month in range(1, num_months + 1):
                mm = f"{month:02d}"
                monthly_file = test.writer.get_filename(drop_arguments["var"], level=level, year=year, month=mm)
                assert os.path.exists(monthly_file), f"Monthly file/store {monthly_file} should exist"

    def test_unknown_statistic(self, drop_arguments, tmp_path):
        """Test DROP with an unknown statistic."""
        error = f"Please specify a valid statistic: {available_stats}."
        with pytest.raises(ValueError, match=re.escape(error)):
            Drop(
                catalog="ci",
                **drop_arguments,
                tmpdir=str(tmp_path),
                resolution="r100",
                frequency="monthly",
                stat="unknown_stat",
                loglevel=LOGLEVEL,
            )

    def test_wrong_stat_kwargs(self, drop_arguments, tmp_path):
        """Test DROP with histogram stat but wrong stat_kwargs."""
        error = "stat_kwargs must be a dictionary."
        with pytest.raises(TypeError, match=re.escape(error)):
            test = Drop(
                catalog="ci",
                **drop_arguments,
                tmpdir=str(tmp_path),
                frequency="monthly",
                stat="histogram",
                stat_kwargs=512,  # This should be a dict, not an int
                loglevel=LOGLEVEL,
            )
            test.retrieve()
            test.drop_generator()

    @pytest.mark.parametrize("output_format", ["netcdf", "zarr", "icechunk"])
    def test_write_output(self, drop_arguments, tmp_path, output_format):
        """Test DROP writes readable output for netcdf, zarr and icechunk formats.

        With only 3 months of data, no concatenation occurs (requires 12 months),
        so monthly files/stores remain. For icechunk, all months share one repo.
        """
        test = Drop(
            catalog="ci",
            **drop_arguments,
            tmpdir=str(tmp_path),
            resolution="r100",
            frequency="monthly",
            output_format=output_format,
            definitive=True,
            loglevel=LOGLEVEL,
        )

        test.retrieve()
        test.data = test.data.sel(time=slice("2020-01", "2020-03"))
        test.drop_generator()

        # get_filename returns the correct output path for each format
        feb_path = test.writer.get_filename(drop_arguments["var"], year=2020, month="02")

        if output_format == "icechunk":
            assert os.path.isdir(feb_path), f"Icechunk repo not found: {feb_path}"
            storage = icechunk.local_filesystem_storage(feb_path)
            repo = icechunk.Repository.open(storage)
            session = repo.readonly_session("main")
            ds = xr.open_zarr(session.store, consolidated=False)
            assert len(ds.time) == 3, "Icechunk single store should hold all 3 months"
            assert drop_arguments["var"] in ds.data_vars
            ds = ds.sel(time=slice("2020-02", "2020-02"))
        elif output_format == "zarr":
            assert os.path.isdir(feb_path), f"Monthly Zarr store not found: {feb_path}"
            ds = xr.open_zarr(feb_path, consolidated=False)
        else:  # netcdf
            assert os.path.isfile(feb_path), f"Monthly NetCDF file not found: {feb_path}"
            ds = xr.open_dataset(feb_path)
        assert len(ds.time) == 1  # Only February data
        assert drop_arguments["var"] in ds.data_vars
        # one on-disk chunk per horizontal slice, for every output format
        chunk_key = "chunksizes" if output_format == "netcdf" else "chunks"
        assert tuple(ds[drop_arguments["var"]].encoding[chunk_key]) == (1, 180, 360)
        assert pytest.approx(float(ds[drop_arguments["var"]][0, 1, 1].values)) == 240.32689

    def test_stats_file_performance_reporting(self, drop_arguments, tmp_path):
        """Stats file is written correctly when definitive=True and performance_reporting=True.

        performance_reporting limits execution to the first month only, so exactly one
        CHUNK line and one SUMMARY line (chunks=1) are expected. Memory fields are absent
        because MemorySampler is skipped in the performance-reporting code path.

        This test verifies both the monitoring behaviour (only January is written,
        February is not) and the stats file content.
        """
        test = Drop(
            catalog="ci",
            **drop_arguments,
            tmpdir=str(tmp_path),
            resolution="r100",
            frequency="monthly",
            performance_reporting=True,
            definitive=True,
            loglevel=LOGLEVEL,
        )

        test.retrieve()
        test.drop_generator()

        # ---- monitoring behaviour: only the first month must be written ----
        jan_path = os.path.join(
            drop_arguments["outdir"],
            DROP_PATH,
            "2t_ci_IFS_test-tco79_r1_r100_monthly_mean_global_202001.nc",
        )
        feb_path = os.path.join(
            drop_arguments["outdir"],
            DROP_PATH,
            "2t_ci_IFS_test-tco79_r1_r100_monthly_mean_global_202002.nc",
        )
        assert os.path.isfile(jan_path), "First month must be written in monitoring mode"
        assert not os.path.isfile(feb_path), "Second month must NOT be written in monitoring mode"

        # ---- stats file: exactly one CHUNK and one SUMMARY line ----
        stats_files = [f for f in os.listdir(test.basedir) if f.startswith("drop_stats_") and f.endswith(".txt")]
        assert len(stats_files) == 1, f"Expected one stats file, found: {stats_files}"

        content = open(os.path.join(test.basedir, stats_files[0]), encoding="utf-8").read()
        assert "DROP Performance Stats" in content
        assert f"Model: {drop_arguments['model']}" in content
        assert "Workers: 1" in content

        chunk_lines = [line for line in content.splitlines() if "CHUNK" in line]
        assert len(chunk_lines) == 1, f"Expected 1 CHUNK line, got {len(chunk_lines)}"
        assert f"var={drop_arguments['var']}" in chunk_lines[0]
        assert "elapsed=" in chunk_lines[0]
        assert "size=" in chunk_lines[0]
        assert "throughput=" in chunk_lines[0]
        # Memory fields absent: MemorySampler is disabled in the performance-reporting path
        assert "avg_mem" not in chunk_lines[0]

        summary_lines = [line for line in content.splitlines() if "SUMMARY" in line]
        assert len(summary_lines) == 1, f"Expected 1 SUMMARY line, got {len(summary_lines)}"
        assert "chunks=1" in summary_lines[0]


class _SpyRepo:
    """An icechunk repository that counts the garbage collections and delegates everything else."""

    def __init__(self, repo):
        self._repo = repo
        self.garbage_collected = 0

    def garbage_collect(self, *args, **kwargs):
        self.garbage_collected += 1
        return self._repo.garbage_collect(*args, **kwargs)

    def __getattr__(self, name):
        return getattr(self._repo, name)


class TestZarrWriter:
    """Unit tests for ZarrWriter (validation, encoding, error paths)."""

    @pytest.fixture
    def writer(self, tmp_path):
        return ZarrWriter(tmpdir=str(tmp_path), outdir=str(tmp_path), loglevel=LOGLEVEL)

    @pytest.mark.parametrize(
        "ds,expected",
        [
            pytest.param(xr.Dataset({"v": xr.DataArray([1], dims=["x"])}), False, id="no_time"),
            pytest.param(xr.Dataset({"v": xr.DataArray([], dims=["time"], coords={"time": []})}), False, id="empty"),
            pytest.param(
                xr.Dataset(
                    {
                        "v": xr.DataArray(
                            [1, 2], dims=["time"], coords={"time": [pd.Timestamp("2020-01-01"), pd.Timestamp("2020-01-01")]}
                        )
                    }
                ),
                False,
                id="dup",
            ),
            pytest.param(
                xr.Dataset(
                    {
                        "v": xr.DataArray(
                            [1, 2], dims=["time"], coords={"time": [pd.Timestamp("2020-02-01"), pd.Timestamp("2020-01-01")]}
                        )
                    }
                ),
                False,
                id="unsorted",
            ),
            pytest.param(
                xr.Dataset(
                    {
                        "v": xr.DataArray(
                            [1, 2], dims=["time"], coords={"time": [pd.Timestamp("2020-01-01"), pd.Timestamp("2020-02-01")]}
                        )
                    }
                ),
                True,
                id="valid",
            ),
        ],
    )
    def test_validation(self, writer, tmp_path, ds, expected):
        """Parametrized coverage of all ZarrWriter.validate() edge cases."""
        store = os.path.join(str(tmp_path), "test.zarr")
        ds.to_zarr(store, mode="w")
        assert writer.validate(store) is expected

    def test_write_error_path(self, writer):
        """_write_chunk_to_disk returns False when the write fails."""
        ds = xr.Dataset({"var": xr.DataArray([1.0], dims=["time"])})
        assert writer._write_chunk_to_disk(ds, "/proc/nonexistent/test.zarr", None) is False


class TestWriteExistingValidation:
    """write_variable validates existing yearly/monthly files before skipping them."""

    @pytest.fixture
    def writer(self, tmp_path):
        builder = OutputPathBuilder(catalog="ci", model="IFS", exp="test", resolution="r100", frequency="monthly", stat="mean")
        tmpdir, outdir = tmp_path / "tmp", tmp_path / "out"
        tmpdir.mkdir()
        outdir.mkdir()
        return NetCDFWriter(tmpdir=str(tmpdir), outdir=str(outdir), compact=None, filename_builder=builder, loglevel=LOGLEVEL)

    @pytest.fixture
    def data(self):
        time = pd.date_range("2000-01-01", "2000-03-31", freq="D")
        return xr.DataArray(np.random.rand(len(time)), dims=["time"], coords={"time": time}, name="2t")

    @staticmethod
    def corrupt(path):
        with open(path, "w") as f:
            f.write("corrupted")

    def test_valid_files_are_skipped(self, writer, data):
        """A second definitive run leaves valid files untouched."""
        writer.write_variable(data, "2t", definitive=True)
        jan = writer.get_filename("2t", year=2000, month=1)
        mtime = os.path.getmtime(jan)
        writer.write_variable(data, "2t", definitive=True)
        assert os.path.getmtime(jan) == mtime

    def test_invalid_file_is_regenerated(self, writer, data):
        """An invalid monthly file is regenerated in a definitive run, but only reported in a dry run."""
        writer.write_variable(data, "2t", definitive=True)
        feb = writer.get_filename("2t", year=2000, month=2)
        self.corrupt(feb)

        writer.write_variable(data, "2t", definitive=False)
        assert writer.report.invalid == ["2000-02"]
        assert not writer.validate(feb)

        writer.write_variable(data, "2t", definitive=True)
        assert writer.validate(feb)

    def test_overwrite(self, writer, data):
        """With overwrite the existing files are rewritten without being validated or reported as invalid."""
        writer.write_variable(data, "2t", definitive=True)
        feb = writer.get_filename("2t", year=2000, month=2)
        self.corrupt(feb)
        writer.write_variable(data, "2t", definitive=True, overwrite=True)
        assert writer.validate(feb)
        assert writer.report.invalid == [] and writer.report.failed == []

    def test_validate_existing_false(self, writer, data):
        """Without validation an existing file is always kept."""
        writer.write_variable(data, "2t", definitive=True)
        feb = writer.get_filename("2t", year=2000, month=2)
        self.corrupt(feb)
        writer.write_variable(data, "2t", definitive=True, validate_existing=False)
        assert not writer.validate(feb)

    def test_failed_periods_are_reported_once(self, writer, data):
        """A failing chunk is reported in the final summary and not retried."""
        with patch.object(writer, "_write_chunk", return_value=False) as write:
            writer.write_variable(data, "2t", definitive=True)
        assert write.call_count == 3
        assert writer.report.failed == ["2000-01 (write)", "2000-02 (write)", "2000-03 (write)"]


class TestYearlyFiles:
    """Yearly files must span 12 months; a partial year is not a failure but cannot fix an invalid yearly file."""

    @pytest.fixture
    def writer(self, tmp_path):
        builder = OutputPathBuilder(catalog="ci", model="IFS", exp="test", resolution="r100", frequency="monthly", stat="mean")
        tmpdir, outdir = tmp_path / "tmp", tmp_path / "out"
        tmpdir.mkdir()
        outdir.mkdir()
        return NetCDFWriter(tmpdir=str(tmpdir), outdir=str(outdir), filename_builder=builder, loglevel=LOGLEVEL)

    @staticmethod
    def make_data(start, end):
        time = pd.date_range(start, end, freq="D")
        return xr.DataArray(np.random.rand(len(time)), dims=["time"], coords={"time": time}, name="2t")

    def test_partial_year_is_not_a_failure(self, writer):
        """Data ending in June: monthly files are kept, nothing is reported as failed."""
        writer.write_variable(self.make_data("2000-01-01", "2000-06-30"), "2t", definitive=True)
        assert writer.report.invalid == [] and writer.report.failed == []
        assert not os.path.exists(writer.get_filename("2t", year=2000))
        assert os.path.exists(writer.get_filename("2t", year=2000, month=6))

    def test_yearly_file_with_few_months_is_invalid(self, writer):
        """A yearly file spanning less than 12 months fails validation."""
        writer.write_variable(self.make_data("2000-01-01", "2000-12-31"), "2t", definitive=True)
        yearfile = writer.get_filename("2t", year=2000)
        assert writer.validate(yearfile, min_months=12)
        short = self.make_data("2000-01-01", "2000-06-30").to_dataset()
        short.to_netcdf(yearfile)
        assert writer.validate(yearfile)
        assert not writer.validate(yearfile, min_months=12)

    def test_invalid_yearly_file_with_partial_year_is_reported(self, writer):
        """An invalid yearly file cannot be regenerated from a partial year: it is kept and reported."""
        writer.write_variable(self.make_data("2000-01-01", "2000-12-31"), "2t", definitive=True)
        yearfile = writer.get_filename("2t", year=2000)
        with open(yearfile, "w") as f:
            f.write("corrupted")
        writer.write_variable(self.make_data("2000-01-01", "2000-06-30"), "2t", definitive=True)
        assert writer.report.invalid == ["2000 (partial year requested, may not be regenerated)"]
        assert "invalid yearly file kept" in writer.report.failed[0]
        assert os.path.exists(yearfile)


class TestDiskChunks:
    """On-disk chunks shared by all writers: whole horizontal dimensions, 1 along all the others."""

    @pytest.fixture(params=[NetCDFWriter, ZarrWriter, IcechunkWriter], ids=["netcdf", "zarr", "icechunk"])
    def writer(self, request, tmp_path):
        return request.param(tmpdir=str(tmp_path), outdir=str(tmp_path), loglevel=LOGLEVEL)

    @staticmethod
    def _chunks(writer, ds):
        """Chunk sizes of the 'var' encoding, None if left to the backend default."""
        encoding = writer._get_encoding(ds, "var")["var"]
        return encoding.get("chunksizes" if isinstance(writer, NetCDFWriter) else "chunks")

    @pytest.mark.parametrize(
        "dims,sizes,expected",
        [
            (("time", "plev", "lat", "lon"), (3, 4, 5, 6), (1, 1, 5, 6)),
            (("time", "lat", "lon"), (3, 5, 6), (1, 5, 6)),
            (("time", "cell"), (3, 7), (1, 7)),
            (("time",), (3,), None),
        ],
        ids=["3d", "2d", "unstructured", "no_horizontal"],
    )
    def test_disk_chunks(self, writer, dims, sizes, expected):
        """Every writer encodes the same on-disk chunks."""
        ds = xr.Dataset({"var": (dims, np.zeros(sizes))}, coords={"time": pd.date_range("2020-01-01", periods=3)})
        assert self._chunks(writer, ds) == expected


@pytest.mark.parametrize(
    "chunk_target,expected",
    # one horizontal slice is 5 * 6 * 8 = 240 bytes: shards fill time, then levels
    [("1GiB", (3, 4, 5, 6)), ("960B", (3, 1, 5, 6)), ("1B", (1, 1, 5, 6))],
    ids=["whole_store", "split_levels", "one_slice"],
)
def test_zarr_shards(drop_arguments, tmp_path, chunk_target, expected):
    """ZarrWriter shards are the read chunks of the catalog entry, one file each."""
    writer = ZarrWriter(tmpdir=str(tmp_path), outdir=str(tmp_path), chunk_target=chunk_target, loglevel=LOGLEVEL)
    ds = xr.Dataset(
        {"var": (("time", "level", "lat", "lon"), np.random.rand(3, 4, 5, 6))},
        coords={"time": pd.date_range("2020-01-01", periods=3)},
    )
    encoding = writer._get_encoding(ds)
    assert encoding["var"]["shards"] == expected

    store = tmp_path / "var_2020.zarr"
    ds.to_zarr(store, mode="w", consolidated=False, encoding=encoding)
    xr.testing.assert_identical(xr.open_zarr(store, consolidated=False).load(), ds)
    # one file per shard instead of one per chunk
    nfiles = sum(len(files) for _, _, files in os.walk(store / "var" / "c"))
    assert nfiles == -(-3 // expected[0]) * -(-4 // expected[1])

    # the read chunks of the catalog entry match the shards
    builder = CatalogEntryBuilder(catalog="ci", **drop_arguments, resolution="r100", frequency="monthly", loglevel=LOGLEVEL)
    chunks = builder.define_optimal_chunks(str(tmp_path / "*.zarr"), output_format="zarr", chunk_target=chunk_target)
    assert chunks == {"time": expected[0], "level": expected[1], "lat": -1, "lon": -1}


class TestIcechunkWriter:
    """Unit and integration tests for IcechunkWriter (integrity check, resume, skip)."""

    # Same group as TestDROP: both build icechunk and netcdf outputs with dask
    pytestmark = pytest.mark.xdist_group(name="drop_operations")

    def _first_run(self, common, tmp_path):
        """Write Jan-Feb as the initial committed state for resume/skip tests."""
        run = Drop(**common, tmpdir=str(tmp_path))
        run.retrieve()
        run.data = run.data.sel(time=slice("2020-01", "2020-02"))
        run.drop_generator()

    def test_integrity_var_not_found(self, tmp_path):
        """check_integrity returns incomplete when the variable is missing from the repo."""
        writer = IcechunkWriter(tmpdir=str(tmp_path), outdir=str(tmp_path), loglevel=LOGLEVEL)
        writer._init_repo()
        ds = xr.Dataset({"foo": xr.DataArray([1.0], dims=["time"], coords={"time": [pd.Timestamp("2020-01-01")]})})
        assert writer._write_to_icechunk_session(ds, writer.main_session, mode="w")
        writer.main_session.commit("test")

        result = writer.check_integrity("bar")
        assert result["complete"] is False
        assert "bar" in result["message"]

    def test_resume_and_skip(self, drop_arguments, tmp_path):
        """IcechunkWriter skips a variable already fully committed and appends only the missing months later."""
        common = dict(
            catalog="ci",
            **drop_arguments,
            resolution="r100",
            frequency="monthly",
            output_format="icechunk",
            definitive=True,
            loglevel=LOGLEVEL,
        )
        self._first_run(common, tmp_path)

        def committed_months(enddate):
            """Run DROP again up to enddate and count the months in the store."""
            run = Drop(**common, tmpdir=str(tmp_path))
            run.retrieve()
            run.data = run.data.sel(time=slice("2020-01", enddate))
            run.drop_generator()
            storage = icechunk.local_filesystem_storage(run.writer.repo_path)
            ds = xr.open_zarr(icechunk.Repository.open(storage).readonly_session("main").store, consolidated=False)
            return len(ds.time)

        assert committed_months("2020-02") == 2, "Skip run must not add timesteps"
        assert committed_months("2020-03") == 3, "Resumed store should have Jan+Feb+Mar"

    @pytest.mark.parametrize(
        "scenario,expected",
        [
            ("nonexistent", False),
            ("with_time", True),
            ("without_time", False),
        ],
        ids=["nonexistent", "with_time", "without_time"],
    )
    def test_validate(self, tmp_path, scenario, expected):
        """validate() returns True only for committed icechunk stores with a non-empty time dimension."""
        writer = IcechunkWriter(tmpdir=str(tmp_path), outdir=str(tmp_path), loglevel=LOGLEVEL)

        if scenario == "nonexistent":
            path = str(tmp_path / "nonexistent.zarr")
        else:
            writer._init_repo()
            if scenario == "with_time":
                ds = xr.Dataset({"foo": xr.DataArray([1.0], dims=["time"], coords={"time": [pd.Timestamp("2020-01-01")]})})
            else:  # without_time
                ds = xr.Dataset({"foo": xr.DataArray([1.0], dims=["x"])})
            writer._write_to_icechunk_session(ds, writer.main_session, mode="w")
            writer.main_session.commit("test")
            path = writer.repo_path

        assert writer.validate(path) is expected

    @pytest.mark.parametrize("garbage_collect_yearly, collections", [(True, 1), (False, 0)])
    def test_garbage_collect_yearly(self, tmp_path, garbage_collect_yearly, collections):
        """concat_year_files() runs the garbage collection of the repo once if garbage_collect_yearly is set,
        never otherwise, and the store stays readable."""
        writer = IcechunkWriter(
            tmpdir=str(tmp_path),
            outdir=str(tmp_path),
            garbage_collect_yearly=garbage_collect_yearly,
            loglevel=LOGLEVEL,
        )
        writer._init_repo()
        writer.repo = _SpyRepo(writer.repo)

        ds = xr.Dataset(
            {
                "foo": xr.DataArray(
                    [1.0, 2.0],
                    dims=["time"],
                    coords={"time": pd.date_range("2020-01-01", periods=2, freq="MS")},
                )
            }
        )
        writer._write_to_icechunk_session(ds, writer.main_session, mode="w")
        writer.main_session.commit("pre-gc")
        writer.main_session = writer.repo.writable_session("main")

        writer.concat_year_files("foo", 2020)
        assert writer.repo.garbage_collected == collections

        # Store must remain readable after GC
        ds_after = writer._open_files(writer.repo_path)
        assert "foo" in ds_after.data_vars
        assert len(ds_after.time) == 2
