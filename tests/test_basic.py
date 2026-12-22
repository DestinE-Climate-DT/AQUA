import numpy as np
import pytest
import xarray as xr
from utils_tests import APPROX_REL, LOGLEVEL

from aqua import Reader
from aqua.core.backend.backend import Backend
from aqua.core.exceptions import NoRegridError


# aqua class for tests
@pytest.mark.aqua
class TestAqua:
    """Basic tests for AQUA"""

    def test_reader_init(self):
        """
        Test the initialization of the Reader class
        """
        reader = Reader(model="FESOM", exp="test-pi", source="original_2d", fix=False, loglevel=LOGLEVEL)
        assert reader.model == "FESOM"
        assert reader.exp == "test-pi"
        assert reader.source == "original_2d"
        assert reader.collection == "FESOM"
        assert reader.item == "test-pi"
        assert reader.asset == "original_2d"

    def test_reader_synonyms(self):
        """
        Test collection, item, asset synonyms in Reader
        """
        reader = Reader(collection="FESOM", item="test-pi", asset="original_2d", fix=False, loglevel=LOGLEVEL)
        assert reader.model == "FESOM"
        assert reader.exp == "test-pi"
        assert reader.source == "original_2d"
        assert reader.collection == "FESOM"
        assert reader.item == "test-pi"
        assert reader.asset == "original_2d"

        # Test data retrieval works end-to-end with synonyms
        data = reader.retrieve(var="a_ice")
        assert len(data) > 0
        assert data.a_ice.shape == (2, 3140)

        # Test setters
        reader.collection = "IFS"
        reader.item = "test-exp"
        reader.asset = "test-asset"
        assert reader.model == "IFS"
        assert reader.exp == "test-exp"
        assert reader.source == "test-asset"

        # Test conflict errors
        with pytest.raises(ValueError, match="Conflicting values provided for model"):
            Reader(model="FESOM", collection="IFS", exp="test-pi", source="original_2d", fix=False)
        with pytest.raises(ValueError, match="Conflicting values provided for exp"):
            Reader(model="FESOM", exp="test-pi", item="other-exp", source="original_2d", fix=False)
        with pytest.raises(ValueError, match="Conflicting values provided for source"):
            Reader(model="FESOM", exp="test-pi", source="original_2d", asset="other-asset", fix=False)

    def test_retrieve_data(self, fesom_test_pi_original_2d_r200_fixfalse_data):
        """
        Test if the retrieve method returns data with the expected shape
        """
        data = fesom_test_pi_original_2d_r200_fixfalse_data
        assert len(data) > 0
        assert data.a_ice.shape == (2, 3140)
        assert data.a_ice.attrs["AQUA_catalog"] == "ci"
        assert data.a_ice.attrs["AQUA_model"] == "FESOM"
        assert data.a_ice.attrs["AQUA_exp"] == "test-pi"
        assert data.a_ice.attrs["AQUA_source"] == "original_2d"

    def test_regrid_data(self, fesom_test_pi_original_2d_r200_fixfalse_reader, fesom_test_pi_original_2d_r200_fixfalse_data):
        """
        Test if the regrid method returns data with the expected
        shape and values
        """
        reader = fesom_test_pi_original_2d_r200_fixfalse_reader
        data = fesom_test_pi_original_2d_r200_fixfalse_data
        sstr = reader.regrid(data["sst"][0:2, :])
        assert sstr.shape == (2, 90, 180)
        assert np.nanmean(sstr[0, :, :].values) == pytest.approx(13.350324258783935, rel=APPROX_REL)
        assert np.nanmean(sstr[1, :, :].values) == pytest.approx(13.319154700343551, rel=APPROX_REL)

    def test_fldmean(self, fesom_test_pi_original_2d_r200_fixfalse_reader, fesom_test_pi_original_2d_r200_fixfalse_data):
        """
        Test if the fldmean method returns data with the expected
        shape and values
        """
        reader = fesom_test_pi_original_2d_r200_fixfalse_reader
        data = fesom_test_pi_original_2d_r200_fixfalse_data
        global_mean = reader.fldmean(data.sst[:2, :])
        assert global_mean.shape == (2,)
        assert global_mean.values[0] == pytest.approx(17.99434183, rel=APPROX_REL)
        assert global_mean.values[1] == pytest.approx(17.98060367, rel=APPROX_REL)

    def test_chunks(self):
        """
        Test that the Reader class correctly handles chunking
        """
        reader = Reader(model="IFS", exp="test-tco79", source="long", chunks={"time": 12}, loglevel=LOGLEVEL)
        data = reader.retrieve()
        assert set(data["2t"].chunksizes["time"]) == {12}
        reader = Reader(model="IFS", exp="test-tco79", source="long", chunks={"time": 1}, loglevel=LOGLEVEL)
        data = reader.retrieve()
        assert set(data["2t"].chunksizes["time"]) == {1}

    def test_single_file_source_is_lazy(self, nemo_test_e_orca1_short_3d_reader, nemo_test_e_orca1_short_3d_data):
        """
        Test that a source made of one single netcdf file is still dask-backed (#3064).
        Without the chunks default the intake reader routes it to xr.open_dataset,
        which returns numpy arrays and the backend can only report the failure.
        """
        reader = nemo_test_e_orca1_short_3d_reader
        data = nemo_test_e_orca1_short_3d_data
        assert reader.backend.esmcat.reader.kwargs["chunks"] == {}
        assert Backend.is_dask(data)
        assert data["avg_so"].chunks is not None

    def test_catalog_chunks_are_not_overridden(self, ifs_tco79_long_reader):
        """
        Test that a chunks entry defined in the catalog wins over the chunks default (#3064)
        """
        reader = ifs_tco79_long_reader
        assert reader.backend.esmcat.reader.kwargs["chunks"] == {"time": 24}

    def test_catalog_override(self):
        """
        Test the compact catalog override functionality
        """
        reader = Reader(model="IFS", exp="test-tco79", source="short_override", loglevel=LOGLEVEL)
        assert reader.backend.metadata["test-key"] == "test-value"  # from the default
        assert reader.src_grid_name == "tco79-nn"  # overwritten key

    def test_empty_dataset_error(self, fesom_test_pi_original_2d_r200_fixfalse_reader):
        """
        Test that an empty dataset is returned when nonexistent variable is retrieved
        Check that we get an empty dataset (not None)
        """
        reader = fesom_test_pi_original_2d_r200_fixfalse_reader
        result = reader.retrieve(var="nonexistent_variable")
        assert len(result.data_vars) == 0

    @pytest.mark.parametrize(
        "reader_fixture, year, steps",
        [
            pytest.param("ifs_tco79_long_reader", 2020, 744, id="year-2020"),
            pytest.param("ifs_tco79_long400_fixfalse_reader", 2420, 744, id="year-2420"),  # beyond the 2262 limit of numpy
        ],
    )
    def test_time_selection(self, request, reader_fixture, year, steps):
        """
        Test that time selection keeps exactly the hourly steps of March, also beyond 2262,
        and that a period without data gives an empty selection
        """
        reader = request.getfixturevalue(reader_fixture)

        data = reader.retrieve(startdate=f"{year}-03-01", enddate=f"{year}-03-31")

        assert "2t" in data
        assert len(data.time) == steps  # 31 days of 24 hourly steps
        assert str(data.time.values[0]).startswith(f"{year}-03-01T00:00")
        assert str(data.time.values[-1]).startswith(f"{year}-03-31T23:00")

        data = reader.retrieve(startdate="2300-03-01", enddate="2300-03-31")

        assert len(data.time) == 0

    def test_nemo_time_precision(self, nemo_test_e_orca1_long_2d_data):
        """
        NEMO times have a second precision: they are not converted to the nanoseconds of numpy
        (the other models, with and without regridding, are checked in test_regrid.py)
        """
        assert nemo_test_e_orca1_long_2d_data.time.values[0].dtype == "datetime64[s]"

    @pytest.mark.parametrize(
        "realization_input, expected_output, expected_exception, error_message",
        [
            ("r2", 2, None, None),
            (3, 3, None, None),
            (10, None, ValueError, "realization=10 is not one of the allowed values: 1,2,3"),
            ("rX", None, ValueError, "Realization rX format not recognized for type int"),
        ],
    )
    def test_realization_formatting_int(self, realization_input, expected_output, expected_exception, error_message):
        """
        Test that the realization parameter is correctly formatted or raises for bad input.
        """
        # If the Reader raises during __init__, wrap the constructor in the context manager.
        if expected_exception is not None:
            with pytest.raises(expected_exception, match=error_message):
                Reader(
                    model="ICON",
                    exp="test-healpix",
                    source="fake-ensemble-int",
                    loglevel=LOGLEVEL,
                    areas=False,
                    realization=realization_input,
                )
        else:
            reader = Reader(
                model="ICON",
                exp="test-healpix",
                source="fake-ensemble-int",
                loglevel=LOGLEVEL,
                areas=False,
                realization=realization_input,
            )
            assert reader.backend.kwargs["realization"] == expected_output

    def test_realization_formatting_str(self):
        """
        Test that the realization parameter is correctly formatted from string.
        """
        reader = Reader(
            model="ICON", exp="test-healpix", source="fake-ensemble-str", loglevel=LOGLEVEL, areas=False, realization="r2i1p1"
        )
        assert reader.kwargs["realization"] == "r2i1p1"

    def test_reader_no_area(self):
        """
        Test that the Reader class works when `source_grid_name` is set to False.
        """
        reader = Reader(catalog="ci", model="ERA5", exp="era5-hpz3", source="monthly-no-grid", regrid="r100")
        data = reader.retrieve(var="2t")
        assert reader.tgt_fldstat is None
        assert reader.regridder is None
        # time statistics do not depend on the grid
        assert reader.timmean(data, freq="YS").sizes["time"] > 0
        assert data.aqua.timmean(freq="YS").sizes["time"] > 0
        with pytest.raises(NoRegridError):
            reader.regrid(data)


@pytest.mark.aqua
def test_set_metadata_stringifies_dict_attrs(dummy_backend, tmp_path):
    """Dict attributes (e.g. `_earthkit`) are converted to str so the data can be written to NetCDF."""
    ds = xr.Dataset({"var": ("x", [1.0, 2.0])})
    ds["var"].attrs["_earthkit"] = {"bitsPerValue": 24}
    ds.attrs["extra"] = {"a": 1}
    ds = dummy_backend._set_metadata(ds, {"model": "m"})
    assert ds["var"].attrs["_earthkit"] == "{'bitsPerValue': 24}"
    assert isinstance(ds.attrs["extra"], str)
    ds.to_netcdf(tmp_path / "out.nc")
