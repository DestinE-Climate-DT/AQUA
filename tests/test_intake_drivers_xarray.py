"""Tests for aqua.core.intake_drivers.xarray: the AQUA-provided netcdf/zarr intake drivers."""

import json
import os
import subprocess
import sys
from copy import deepcopy
from functools import partial

import intake
import numpy as np
import pytest
import xarray as xr
from intake.readers.readers import XArrayDatasetReader
from intake.source import get_plugin_class

from aqua.core.exceptions import NoDataError
from aqua.core.intake_drivers import IntakeSTACSource
from aqua.core.intake_drivers.xarray import IntakeNetCDFSource, IntakeZarrSource
from aqua.core.util import create_zarr_reference


@pytest.fixture
def sample_dataset():
    """A small in-memory dataset with a time axis."""
    return xr.Dataset(
        {"tas": (("time", "lat"), np.arange(12.0).reshape(4, 3))},
        coords={
            "time": xr.date_range("2020-01-01", periods=4, freq="D"),
            "lat": [0.0, 1.0, 2.0],
        },
    )


@pytest.fixture
def netcdf_tree(tmp_path, sample_dataset):
    """One standalone file holding the whole sample, plus the same sample split in two."""
    sample_dataset.to_netcdf(tmp_path / "one.nc")
    sample_dataset.isel(time=slice(0, 2)).to_netcdf(tmp_path / "part_a.nc")
    sample_dataset.isel(time=slice(2, 4)).to_netcdf(tmp_path / "part_b.nc")
    return tmp_path


@pytest.mark.aqua
class TestDriverRegistration:
    """The AQUA sources own the intake netcdf/zarr driver names."""

    def test_netcdf_driver_registered(self):
        assert get_plugin_class("netcdf") is IntakeNetCDFSource

    def test_zarr_driver_registered(self):
        assert get_plugin_class("zarr") is IntakeZarrSource


@pytest.mark.aqua
class TestIntakeNetCDFSource:
    """Behaviour of the netcdf source built on the intake 2 readers."""

    @pytest.mark.parametrize("urlkind", ["single_str", "single_list", "multi_list", "glob"])
    def test_read_is_lazy_and_complete(self, netcdf_tree, sample_dataset, urlkind):
        # this is the backend's own read path: it calls source.reader.read(), not to_dask().
        # intake sends a single url to xr.open_dataset and a list/glob to xr.open_mfdataset,
        # and only the latter forces chunks={} on its own, hence the driver default (#3064)
        urlpath = {
            "single_str": str(netcdf_tree / "one.nc"),
            "single_list": [str(netcdf_tree / "one.nc")],
            "multi_list": [str(netcdf_tree / "part_a.nc"), str(netcdf_tree / "part_b.nc")],
            "glob": str(netcdf_tree / "part_*.nc"),
        }[urlkind]
        source = IntakeNetCDFSource(urlpath)
        assert source.reader.kwargs["chunks"] == {}
        data = source.reader.read()
        assert data["tas"].chunks is not None
        assert data.sizes["time"] == 4
        xr.testing.assert_equal(data["tas"], sample_dataset["tas"])

    @pytest.mark.parametrize(
        "kwargs,time_chunks",
        [
            ({}, (4,)),  # driver default: lazy in a single chunk
            ({"chunks": {"time": 1}}, (1, 1, 1, 1)),  # catalog args (and Reader(chunks=...)) win
            ({"xarray_kwargs": {"chunks": {"time": 2}}}, (2, 2)),  # so does the xarray_kwargs block
            ({"chunks": None}, None),  # explicit opt-out from dask is honoured
        ],
        ids=["driver_default", "source_args", "xarray_kwargs", "explicit_none"],
    )
    def test_chunks_precedence(self, netcdf_tree, kwargs, time_chunks):
        # the default must never be added on top of an explicit chunks, or the reader
        # would receive it twice and raise TypeError (real case: climatedt-phase1 zonalmean)
        data = IntakeNetCDFSource(str(netcdf_tree / "one.nc"), **kwargs).reader.read()
        if time_chunks is None:
            assert data["tas"].chunks is None
        else:
            assert data["tas"].chunks[0] == time_chunks

    def test_access_modes(self, netcdf_tree, sample_dataset):
        # the ported intake-xarray API: to_dask() is lazy, read()/discover() are eager
        source = IntakeNetCDFSource(str(netcdf_tree / "one.nc"))
        assert source.to_dask()["tas"].chunks is not None
        eager = source.read()
        assert eager["tas"].chunks is None
        xr.testing.assert_equal(eager["tas"], sample_dataset["tas"])

    def test_engine_defaults_to_netcdf4(self):
        source = IntakeNetCDFSource("dummy.nc")
        assert source.reader.kwargs["engine"] == "netcdf4"
        # the exposed dict is the effective one: what the backend re-reads with
        assert source.xarray_kwargs["engine"] == "netcdf4"

    def test_engine_override_from_xarray_kwargs(self):
        source = IntakeNetCDFSource("dummy.nc", xarray_kwargs={"engine": "h5netcdf"})
        assert source.reader.kwargs["engine"] == "h5netcdf"
        assert source.xarray_kwargs == {"engine": "h5netcdf", "chunks": {}}

    def test_call_returns_self(self):
        source = IntakeNetCDFSource("dummy.nc")
        assert source() is source
        assert source.get() is source

    def test_data_and_metadata_exposed(self):
        urls = ["a.nc", "b.nc"]
        source = IntakeNetCDFSource(urls, metadata={"fixer_name": "amazing_fixer"})
        assert source.data.url == urls
        assert source.metadata["fixer_name"] == "amazing_fixer"

    def test_single_file_tolerates_mfdataset_kwargs(self, netcdf_tree, sample_dataset):
        # mfdataset-only kwargs (combine etc.) are common in AQUA catalogs and must
        # not break single-file reads, which xarray routes to xr.open_dataset
        source = IntakeNetCDFSource(str(netcdf_tree / "one.nc"), combine="by_coords")
        xr.testing.assert_equal(source.reader.read()["tas"], sample_dataset["tas"])

    def test_filtered_single_file_tolerates_mfdataset_kwargs(self, netcdf_tree):
        # the backend narrows source.data.url between reads (glob expansion, date
        # filtering): a one-file leftover must still read with mfdataset-only kwargs
        source = IntakeNetCDFSource(str(netcdf_tree / "part_*.nc"), combine="by_coords")
        source.data.url = [str(netcdf_tree / "part_b.nc")]
        assert source.reader.read().sizes["time"] == 2


@pytest.mark.aqua
class TestIntakeZarrSource:
    """Behaviour of the zarr source built on the intake 2 readers."""

    def test_read_is_lazy(self, tmp_path, sample_dataset):
        # a single store takes the same xr.open_dataset branch as a single netcdf file,
        # so it needs the same chunks default to come back dask-backed (#3064)
        store = tmp_path / "sample.zarr"
        sample_dataset.to_zarr(store)
        data = IntakeZarrSource(str(store)).reader.read()
        assert data["tas"].chunks is not None
        xr.testing.assert_equal(data["tas"], sample_dataset["tas"])

    def test_chunks_honored(self, tmp_path, sample_dataset):
        store = tmp_path / "sample.zarr"
        sample_dataset.to_zarr(store)
        data = IntakeZarrSource(str(store), chunks={"time": 2}).reader.read()
        assert data["tas"].chunks[0] == (2, 2)

    def test_data_and_metadata_exposed(self, tmp_path, sample_dataset):
        store = tmp_path / "sample.zarr"
        source = IntakeZarrSource(str(store), metadata={"source_grid_name": "lon-lat"})
        assert source.data.url == str(store)
        assert source.metadata["source_grid_name"] == "lon-lat"

    def test_glob_multiple_stores(self, tmp_path, sample_dataset):
        # DROP-generated entries point to multiple stores through a glob urlpath
        sample_dataset.isel(time=slice(0, 2)).to_zarr(tmp_path / "sample_a.zarr")
        sample_dataset.isel(time=slice(2, 4)).to_zarr(tmp_path / "sample_b.zarr")
        data = IntakeZarrSource(str(tmp_path / "sample_*.zarr")).reader.read()
        assert data.sizes["time"] == 4
        xr.testing.assert_equal(data["tas"], sample_dataset["tas"])

    def test_single_store_tolerates_mfdataset_kwargs(self, tmp_path, sample_dataset):
        store = tmp_path / "sample.zarr"
        sample_dataset.to_zarr(store)
        source = IntakeZarrSource(str(store), combine="by_coords")
        xr.testing.assert_equal(source.reader.read()["tas"], sample_dataset["tas"])

    def test_missing_kerchunk_extra_raises_nodataerror(self, monkeypatch):
        # reference:: stores need the optional kerchunk extra (#3315): a missing backend
        # is reported as a NoDataError naming the extra, not as a bare ImportError
        def _no_backend(self, data, **kw):
            raise ImportError("fastparquet is required for parquet support")

        monkeypatch.setattr(XArrayDatasetReader, "_read", _no_backend)
        with pytest.raises(NoDataError, match=r"pip install aqua-core\[kerchunk\]"):
            IntakeZarrSource("reference::/elsewhere/combined.parq", consolidated=False).reader.read()

    def test_import_error_of_other_sources_is_kept(self, monkeypatch, tmp_path):
        def _no_backend(self, data, **kw):
            raise ImportError("some other missing module")

        monkeypatch.setattr(XArrayDatasetReader, "_read", _no_backend)
        with pytest.raises(ImportError, match="some other missing module"):
            IntakeZarrSource(str(tmp_path / "sample.zarr")).reader.read()


@pytest.mark.aqua
def test_aqua_core_imports_without_kerchunk_extra():
    """aqua.core imports without the kerchunk extra, also with the lazy imports of Python >= 3.15 turned off."""
    # Python >= 3.15: a filter returning False makes every import eager, so that a module-level
    # import listed in __lazy_modules__ cannot pass unnoticed (-X lazy_imports has no "off" value)
    code = (
        "import sys\n"
        "if hasattr(sys, 'set_lazy_imports_filter'):\n"
        "    sys.set_lazy_imports_filter(lambda *args: False)\n"
        "for name in ('kerchunk', 'fastparquet', 'h5py'):\n"
        "    sys.modules[name] = None\n"
        "import aqua.core\n"
        "from aqua.core.util import create_zarr_reference\n"
    )
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


@pytest.mark.aqua
def test_create_zarr_reference_without_kerchunk_names_the_extra(monkeypatch, tmp_path):
    """Without kerchunk, create_zarr_reference raises an ImportError naming the extra to install."""
    monkeypatch.setitem(sys.modules, "kerchunk.combine", None)
    with pytest.raises(ImportError, match=r"pip install aqua-core\[kerchunk\]"):
        create_zarr_reference([], tmp_path / "ref.json")


@pytest.mark.aqua
class TestXarrayKwargsPassthrough:
    """Catalog xarray_kwargs are exposed verbatim; time decoding is handled by the backend."""

    def test_xarray_kwargs_exposed_verbatim(self):
        # use_cftime and other kwargs are passed through untouched: the backend
        # (BackendIntakeXarray._setup_xarray_kwargs) is what decides time decoding
        source = IntakeNetCDFSource("dummy.nc", xarray_kwargs={"use_cftime": True})
        assert source.xarray_kwargs["use_cftime"] is True
        assert source.reader.kwargs["use_cftime"] is True

    def test_read_time_kwargs_keep_the_driver_defaults(self, netcdf_tree):
        # the backend re-reads with those kwargs, and BaseReader.read() merges them on top
        # of the reader ones: the engine and chunks defaults must survive that merge
        source = IntakeNetCDFSource(str(netcdf_tree / "one.nc"))
        data = source.reader.read(decode_times=xr.coders.CFDatetimeCoder(time_unit="s"))
        assert data["tas"].chunks is not None


@pytest.fixture(params=["netcdf", "netcdf-pattern", "zarr", "stac-netcdf", "stac-zarr"])
def kwargs_source_factory(request, tmp_path):
    """Construct each reader variant without creating or opening data files."""
    driver = request.param
    if driver.startswith("stac-"):
        is_zarr = driver == "stac-zarr"
        item = {
            "type": "Feature",
            "id": "kwargs-test",
            "assets": {
                "data": {
                    "href": "dummy.zarr" if is_zarr else "dummy.nc",
                    "type": "application/vnd+zarr" if is_zarr else "application/x-netcdf",
                }
            },
        }
        item_path = tmp_path / "item.json"
        item_path.write_text(json.dumps(item))
        return partial(IntakeSTACSource, urlpath=str(item_path))
    if driver == "zarr":
        return partial(IntakeZarrSource, "dummy.zarr")
    urlpath = "dummy_{year}.nc" if driver == "netcdf-pattern" else "dummy.nc"
    return partial(IntakeNetCDFSource, urlpath)


@pytest.mark.aqua
class TestXarrayKwargsPrecedence:
    """Source kwargs override catalog options and remain effective on backend reads."""

    @pytest.mark.parametrize(
        ("catalog_options", "user_options", "expected"),
        [
            ({}, {}, {"chunks": {}}),
            ({"chunks": {"time": 12}}, {}, {"chunks": {"time": 12}}),
            ({}, {"chunks": {"time": 1}}, {"chunks": {"time": 1}}),
            (
                {"chunks": {"time": 12, "lat": 2}, "decode_times": False},
                {"chunks": {"time": 1}},
                {"chunks": {"time": 1}, "decode_times": False},
            ),
            ({"chunks": {"time": 12}}, {"chunks": None}, {"chunks": None}),
            ({"decode_times": True}, {"decode_times": False}, {"chunks": {}, "decode_times": False}),
            ({"engine": "invalid"}, {"engine": "netcdf4"}, {"chunks": {}, "engine": "netcdf4"}),
        ],
        ids=["default", "catalog", "user", "override-chunks", "explicit-none", "override-false", "override-engine"],
    )
    def test_effective_options(self, kwargs_source_factory, catalog_options, user_options, expected):
        catalog_before, user_before = deepcopy(catalog_options), deepcopy(user_options)
        source = kwargs_source_factory(xarray_kwargs=catalog_options, **user_options)

        for key, value in expected.items():
            assert source.reader.kwargs[key] == value
            assert source.xarray_kwargs[key] == value
        assert catalog_options == catalog_before
        assert user_options == user_before

    @pytest.mark.parametrize("driver", ["netcdf", "stac"])
    @pytest.mark.parametrize("chunks", [{"time": 1}, None])
    def test_backend_read_preserves_override(self, stac_catalogue_dir, driver, chunks):
        item_path = os.path.join(stac_catalogue_dir, "items", "ifs", "ifs-long-regridded-r18x9.json")
        stac_source = IntakeSTACSource(urlpath=str(item_path))
        source_factory = (
            partial(IntakeNetCDFSource, stac_source.data.url)
            if driver == "netcdf"
            else partial(IntakeSTACSource, str(item_path))
        )
        source = source_factory(xarray_kwargs={"chunks": {"time": 2}}, chunks=chunks)

        # BackendIntakeXarray reads with these exposed options on top of the reader defaults.
        with source.reader.read(**source.xarray_kwargs) as data:
            if chunks is None:
                assert data.chunks == {}
            else:
                assert set(data.chunks["time"]) == {1}


@pytest.mark.aqua
class TestYAMLCatalog:
    """A v1 YAML catalog resolves to the AQUA sources, even with intake-xarray installed."""

    def test_netcdf_entry_end_to_end(self, tmp_path, sample_dataset):
        path = tmp_path / "sample.nc"
        sample_dataset.to_netcdf(path)
        catfile = tmp_path / "catalog.yaml"
        catfile.write_text(
            "sources:\n"
            "  sample:\n"
            "    driver: netcdf\n"
            "    args:\n"
            f'      urlpath: "{path}"\n'
            "      xarray_kwargs:\n"
            "        decode_times: true\n"
            "    metadata:\n"
            "      fixer_name: amazing_fixer\n"
        )
        cat = intake.open_catalog(str(catfile))
        source = cat.sample()
        assert isinstance(source, IntakeNetCDFSource)
        assert source.metadata["fixer_name"] == "amazing_fixer"
        assert source.xarray_kwargs["decode_times"] is True
        data = source.to_dask()
        xr.testing.assert_equal(data["tas"], sample_dataset["tas"])
