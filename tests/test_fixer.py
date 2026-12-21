"""Test fixer functionality for Reader"""

import dask.array as da
import numpy as np
import pandas as pd
import pytest
import xarray as xr
from utils_tests import LOGLEVEL

from aqua import Reader
from aqua.core.fixer import EvaluateFormula, Fixer


@pytest.fixture(scope="module")
def data_ifs_tco79_long(ifs_tco79_long_data):
    return ifs_tco79_long_data


@pytest.fixture(scope="module")
def data_ifs_tco79_long_fixfalse(ifs_tco79_long_fixfalse_data):
    return ifs_tco79_long_fixfalse_data


@pytest.mark.aqua
def test_fixer_ifs_long(data_ifs_tco79_long, data_ifs_tco79_long_fixfalse):
    """Test basic fixing"""

    ntime = [10, 20, 1000]  # points in time to be checked (includes 1 month jump)
    data0 = data_ifs_tco79_long_fixfalse  # Retrieve not fixed data
    ttr0 = data0.ttr[ntime, 0, 0]
    tas0 = data0["2t"][ntime, 5, 5]

    # Preliminary - did we read the correct values?
    assert pytest.approx(tas0.values) == [289.78904636, 284.16920838, 284.00620338]
    assert pytest.approx(ttr0.values) == [-6969528.64626286, -14032413.9597565, -9054387.41655567]

    # Now let's fix
    data1 = data_ifs_tco79_long  # Retrieve fixed data
    # This is the decumulated ttr
    tnlwrf = data1.tnlwrf[ntime, 0, 0]
    tas1 = data1["skt"][ntime, 5, 5]
    mtntrf = data1.mtntrf[ntime, 0, 0]
    mtntrf2 = data1.mtntrf2[ntime, 0, 0]

    # Did decumulation work ?
    assert pytest.approx(tnlwrf.values) == [-193.92693374, -194.7589371, -159.28750829]

    # Did we get a correct derived variable specified with paramId ?
    assert pytest.approx(tas1.values) == tas0.values + 1.0

    # Did unit conversion work?
    assert pytest.approx(mtntrf.values) == [-193.92693374, -194.7589371, -159.28750829]

    # Did we get a correct derived variable specified with grib shortname ?
    assert pytest.approx(mtntrf2.values) == mtntrf.values * 2

    # Metadata checks

    # History logged
    assert "Variable var235, derived with 2t+1.0 by fixer" in tas1.attrs["history"]

    # paramId and other attrs
    assert tas1.attrs["paramId"] == "235"

    assert mtntrf.attrs["paramId"] == "172179"
    assert mtntrf.attrs["units_fixed"] == 1
    assert mtntrf.attrs["units"] == "W m**-2"

    assert mtntrf2.attrs["paramId"] == "999179"
    assert mtntrf2.attrs["units_fixed"] == 1
    assert mtntrf2.attrs["units"] == "W m-2"  # these were coded by hand
    assert mtntrf2.attrs["long_name"] == "Mean top net thermal radiation flux doubled"


@pytest.mark.aqua
def test_fixer_ifs_long_mindate():
    """Test fixing with a minimum date functionality"""

    reader = Reader(model="IFS", exp="test-tco79", source="long-mindate", fix=True, loglevel=LOGLEVEL)
    data = reader.retrieve(var="2t")

    data1 = data["2t"].sel(time="2020-07-31T00:00")[1, 1]
    data2 = data["2t"].sel(time="2020-08-01T00:00")[1, 1]

    assert np.isnan(data1.values)
    assert not np.isnan(data2.values)
    assert "mindate" in data["2t"].attrs
    assert data["2t"].attrs["mindate"] == "2020-08-01T00:00"


@pytest.mark.aqua
def test_fixer_ifs_names():
    """Check with fixer_name method"""

    reader = Reader(model="IFS", exp="test-tco79", source="short_masked", loglevel=LOGLEVEL)
    data = reader.retrieve(var=["2t"])
    assert data["2t"].attrs["donald"] == "duck"


@pytest.mark.aqua
@pytest.mark.parametrize(
    "var, stat, name, paramid",
    [
        ("2t", "max", "max_2t", "237167"),
        ("2t", "min", "min_2t", "238167"),
        ("2t", "std", "std_2t", "239167"),
        ("tprate", "max", "max_tprate", "237055"),
        ("tprate", "min", "min_tprate", "238055"),
        ("tprate", "std", "std_tprate", "239055"),
    ],
)
def test_fixer_stat_varname(var, stat, name, paramid):
    """Name and GRIB attributes of a variable after a time statistic come from the convention"""

    fixer = Fixer(fixer_name="IFS-default", loglevel=LOGLEVEL)
    newname, attributes = fixer.get_stat_varname(var, stat)
    assert newname == name
    assert attributes["paramId"] == paramid
    assert attributes["shortName"] == name
    assert "units" not in attributes


@pytest.mark.aqua
def test_fixer_stat_varname_undefined():
    """No new name when the convention does not define one"""

    fixer = Fixer(fixer_name="IFS-default", loglevel=LOGLEVEL)
    assert fixer.get_stat_varname("2t", "mean") is None
    assert fixer.get_stat_varname("2t", "sum") is None
    assert fixer.get_stat_varname("ttr", "max") is None


@pytest.mark.aqua
def test_fixer_stat_varname_convention_name(monkeypatch):
    """The name comes from the convention even if the eccodes shortName differs"""

    fixer = Fixer(fixer_name="IFS-default", loglevel=LOGLEVEL)
    monkeypatch.setattr(
        fixer, "_get_variables_grib_attributes", lambda _: ({"paramId": "237167", "shortName": "mx2t"}, "mx2t")
    )
    newname, attributes = fixer.get_stat_varname("2t", "max")
    assert newname == "max_2t"
    assert attributes["shortName"] == "max_2t"
    assert attributes["paramId"] == "237167"


@pytest.mark.aqua
def test_fixer_stat_varname_no_grib():
    """New name without a grib id: only the attributes from the fixes, units dropped"""

    fixer = Fixer(fixer_name="IFS-default", loglevel=LOGLEVEL)
    fixer.fixes = {
        "vars": {
            "foo": {"stats": {"max": "max_foo"}},
            "max_foo": {"attributes": {"long_name": "Max foo", "units": "K"}},
        }
    }
    newname, attributes = fixer.get_stat_varname("foo", "max")
    assert newname == "max_foo"
    assert attributes == {"long_name": "Max foo"}


@pytest.mark.aqua
def test_fixer_ifs_disable():
    """Check with fixer_name: False method"""

    reader = Reader(model="IFS", exp="test-tco79", source="short_disable_fix", loglevel=LOGLEVEL)
    assert reader.fix is False


@pytest.mark.aqua
def test_fixer_ifs_timeshift():
    """Check fixer for timeshift with both timestep and pandas"""

    reader = Reader(model="IFS", exp="test-tco79", source="long-shift-timestep", loglevel=LOGLEVEL)
    data = reader.retrieve()
    assert data.time[0].values == np.datetime64("2020-01-19T00:00:00")

    reader = Reader(model="IFS", exp="test-tco79", source="long-shift-pandas", loglevel=LOGLEVEL)
    data = reader.retrieve()
    assert data.time[0].values == np.datetime64("2020-01-01T00:00:00")


@pytest.mark.aqua
def test_fixer_ifs_coords():
    """Check with fixer_name and coords block"""

    reader = Reader(model="IFS", exp="test-tco79", source="short_masked-coord-test", loglevel=LOGLEVEL)
    data = reader.retrieve()
    assert "tempodipippo" in data.coords
    assert "cellspippo" in data.dims


@pytest.mark.aqua
def test_fixer_fesom_coords():
    """Check with fixer_name and coords block"""

    reader = Reader(model="FESOM", exp="test-pi", source="original_3d_coord_fix", datamodel=False, loglevel=LOGLEVEL)
    data = reader.retrieve()
    assert "level" in data.coords
    assert "a lot of water" in data.level.attrs["units"]


@pytest.mark.aqua
def test_fixer_fesom_names():
    """Check with fixer parent from fixer_name method"""

    reader = Reader(model="FESOM", exp="test-pi", source="original_2d_fix", loglevel=LOGLEVEL)
    data = reader.retrieve()
    assert data["mlotst125"].attrs["uncle"] == "scrooge"


@pytest.mark.aqua
def test_fixer_deltat(ifs_tco79_long_reader):
    """Check that output for deltat read from metadata and from fixes are the same"""

    reader1 = Reader(model="IFS", exp="test-tco79", source="long-deltat", loglevel=LOGLEVEL)
    data_metadata = reader1.retrieve(var="tnlwrf").isel(time=5)
    reader2 = ifs_tco79_long_reader
    data_fixer = reader2.retrieve(var="tnlwrf").isel(time=5)
    assert data_metadata.equals(data_fixer)
    assert reader1.fixer.deltat == 3600
    assert reader2.fixer.deltat == 3600


@pytest.mark.aqua
def test_fixer_monthly_repeated_retrievals(data_ifs_tco79_long_fixfalse):
    """Check that monthly deltat fixer stays immutable and computes days_in_month per retrieval."""
    base = data_ifs_tco79_long_fixfalse[["ttr"]].isel(time=slice(0, 1))

    def _make_month_ds(timestamp_str, days):
        ds = base.assign_coords(time=[pd.Timestamp(timestamp_str)])
        # Set value to days * 86400 J m-2 so that dividing by (86400 * days_in_month) yields 1.0 W m-2
        ds["ttr"] = xr.ones_like(ds["ttr"]) * (days * 86400.0)
        ds["ttr"].attrs = {"units": "J m**-2"}
        return ds

    ds_jan = _make_month_ds("2020-01-15", 31)  # 31 days
    ds_feb_leap = _make_month_ds("2020-02-15", 29)  # 29 days (leap year)
    ds_feb_nonleap = _make_month_ds("2021-02-15", 28)  # 28 days

    fixes_dict = {
        "fixer_name": {
            "monthly-test": {
                "convention": "eccodes",
                "deltat": "monthly",
                "vars": {
                    "tnlwrf": {
                        "source": "ttr",
                        "grib": True,
                    }
                },
            }
        }
    }

    shared_fixer = Fixer(fixer_name="monthly-test", fixes_dictionary=fixes_dict, loglevel=LOGLEVEL)

    # Forward order: Jan -> leap Feb -> non-leap Feb
    out_jan = shared_fixer.fixer(ds_jan.copy(deep=True), destvar=["tnlwrf"])
    assert shared_fixer.deltat == "monthly"
    assert shared_fixer.time_correction is False
    assert isinstance(out_jan["tnlwrf"].data, da.Array)

    out_feb_leap = shared_fixer.fixer(ds_feb_leap.copy(deep=True), destvar=["tnlwrf"])
    assert shared_fixer.deltat == "monthly"
    assert shared_fixer.time_correction is False
    assert isinstance(out_feb_leap["tnlwrf"].data, da.Array)

    out_feb_nonleap = shared_fixer.fixer(ds_feb_nonleap.copy(deep=True), destvar=["tnlwrf"])

    # Compare against fresh Fixer instances and reversed order
    fresh_feb_leap = Fixer(fixer_name="monthly-test", fixes_dictionary=fixes_dict, loglevel=LOGLEVEL).fixer(
        ds_feb_leap.copy(deep=True), destvar=["tnlwrf"]
    )
    fresh_jan = Fixer(fixer_name="monthly-test", fixes_dictionary=fixes_dict, loglevel=LOGLEVEL).fixer(
        ds_jan.copy(deep=True), destvar=["tnlwrf"]
    )

    assert out_jan["tnlwrf"].values == pytest.approx(1.0)
    assert out_feb_leap["tnlwrf"].values == pytest.approx(1.0)
    assert out_feb_nonleap["tnlwrf"].values == pytest.approx(1.0)
    assert out_feb_leap["tnlwrf"].equals(fresh_feb_leap["tnlwrf"])
    assert out_jan["tnlwrf"].equals(fresh_jan["tnlwrf"])


@pytest.fixture
def data_2t_tp(era5_hpz3_monthly_data):
    return era5_hpz3_monthly_data


@pytest.fixture
def data_2t_tp_float64(data_2t_tp):
    """The same fields in float64, for the oracles: EvaluateFormula turns its numeric constants into float64 arrays,
    so its results are float64 even if the data are float32 (plain xarray arithmetic keeps float32)."""
    return data_2t_tp[["2t", "tprate"]].astype("float64")


@pytest.mark.aqua
class TestEvaluateFormula:
    def test_evaluate_formula(self, data_2t_tp, data_2t_tp_float64):
        formula = "2t -273.15"
        convert = EvaluateFormula(
            data=data_2t_tp, formula=formula, units="Celsius", short_name="2t_celsius", long_name="2t converted to Celsius"
        ).evaluate()

        assert convert.attrs["short_name"] == "2t_celsius"
        assert convert.attrs["long_name"] == "2t converted to Celsius"
        assert convert.attrs["units"] == "Celsius"

        # every value, not only the mean of one time step: the oracle is plain xarray arithmetic
        assert convert.values == pytest.approx((data_2t_tp_float64["2t"] - 273.15).values)

    def test_complex_formula(self, data_2t_tp, data_2t_tp_float64):
        formula = "((2t - 273.15)^2)/2 +  (tprate / 1000)"
        convert = EvaluateFormula(
            data=data_2t_tp,
            formula=formula,
            units="Celsius^2 * hPa",
            short_name="complex_calc",
            long_name="Complex calculation",
        ).evaluate()

        assert convert.attrs["short_name"] == "complex_calc"
        assert convert.attrs["long_name"] == "Complex calculation"
        assert convert.attrs["units"] == "Celsius^2 * hPa"

        data = data_2t_tp_float64
        expected = ((data["2t"] - 273.15) ** 2) / 2 + (data["tprate"] / 1000)
        assert convert.values == pytest.approx(expected.values)

    def test_magnitude(self, data_2t_tp, data_2t_tp_float64):
        """Test magnitude calculation"""
        formula = "(2t^2 + 2t^2)^0.5"
        convert = EvaluateFormula(
            data=data_2t_tp, formula=formula, units="K", short_name="magnitude_2t", long_name="Magnitude of 2t vector"
        ).evaluate()

        assert convert.attrs["short_name"] == "magnitude_2t"
        assert convert.attrs["long_name"] == "Magnitude of 2t vector"
        assert convert.attrs["units"] == "K"
        data = data_2t_tp_float64
        expected = (data["2t"] ** 2 + data["2t"] ** 2) ** 0.5
        assert convert.values == pytest.approx(expected.values)

    def test_wrong_formula(self, data_2t_tp):
        """Test wrong parentheses handling"""
        formula = "(2t - 273.15)) + (tprate / 1000"
        with pytest.raises(ValueError, match="Mismatched parentheses: closing parenthesis without opening"):
            EvaluateFormula(data=data_2t_tp, formula=formula).evaluate()
        formula = "((2t - 273.15) + (tprate / 1000)"
        with pytest.raises(ValueError, match="Mismatched parentheses: unclosed opening parenthesis"):
            EvaluateFormula(data=data_2t_tp, formula=formula).evaluate()
        with pytest.raises(KeyError, match=r"Variable \+\+ not found in data"):
            EvaluateFormula(data=data_2t_tp, formula="2t ++ tprate").evaluate()
