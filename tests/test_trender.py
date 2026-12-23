"""Test cases for the Trender class."""

import dask
import numpy as np
import pandas as pd
import pytest
import xarray as xr


@pytest.mark.aqua
class TestTrender:
    """Test class for Trender functionality."""

    @pytest.fixture(scope="class")
    def reader(self, ifs_tco79_long_reader):
        return ifs_tco79_long_reader

    @pytest.fixture(scope="class")
    def data(self, reader):
        """Retrieve all data once for all tests in this class"""
        return reader.retrieve()

    def test_coeffs_dataset(self, reader, data):
        """Test for polynomial coefficients on Dataset"""
        block1 = data.isel(time=slice(0, 1000))
        coeffs = reader.trender.coeffs(block1, degree=1)
        avg = coeffs["2t"].sel(degree=1).mean().values
        assert float(avg) == pytest.approx(-7.91903731e-17)
        coeffs = reader.trender.coeffs(block1, degree=1, normalize=True)
        avg = coeffs["2t"].sel(degree=1).mean().values
        assert float(avg) == pytest.approx(-0.0002850853431)

    def test_coeffs_monthly_irregular(self, reader):
        """Test for polynomial coefficients normalization on monthly data with slightly irregular intervals."""
        # Monthly data centered around mid-month (e.g. 15th and 16th)
        times = pd.to_datetime(
            [
                "2020-01-15",
                "2020-02-15",
                "2020-03-16",
                "2020-04-15",
                "2020-05-16",
                "2020-06-15",
                "2020-07-15",
                "2020-08-16",
                "2020-09-15",
                "2020-10-16",
                "2020-11-15",
                "2020-12-15",
            ]
        )
        da = xr.DataArray(
            np.arange(len(times), dtype=float),
            coords={"time": times},
            dims=["time"],
            name="monthly_var",
        )
        coeffs = reader.trender.coeffs(da, degree=1, normalize=True)
        assert coeffs is not None
        # Degree 1 coefficient is about 1.0 (1 unit increase per month): the least-squares slope per day
        # times the mean month length of the (leap) year 2020, 366 / 12 days
        slope = coeffs.sel(degree=1).values
        days = (times - times[0]).days.values.astype(float)
        assert float(slope) == pytest.approx(np.polyfit(days, da.values, 1)[0] * 366 / 12)

    @pytest.mark.parametrize("method, time_chunks", [("coeffs", None), ("trend", (24,)), ("detrend", (24,))])
    def test_dask_chunks_within_chunk_size(self, reader, method, time_chunks):
        """Fails if a fit, or the detrend subtraction, runs on dask chunks spanning the whole horizontal grid (zarr LRA)."""
        times = pd.date_range("2000-01-01", periods=24, freq="MS")
        data = xr.DataArray(
            np.random.default_rng(0).random((24, 90, 180)), coords={"time": times}, dims=("time", "lat", "lon")
        )
        func = getattr(reader.trender, method)
        with dask.config.set({"array.chunk-size": "1MiB"}):
            result = func(data.chunk(time=1), skipna=True)
        chunks = result.chunksizes
        # time series of a horizontal chunk (the whole grid without rechunking, ~3 MiB)
        assert 24 * max(chunks["lat"]) * max(chunks["lon"]) * 8 <= 2**20
        # time in one chunk: detrend subtracts on the array it fitted (the coefficients have no time)
        assert chunks.get("time") == time_chunks
        xr.testing.assert_allclose(result, func(data, skipna=True))

    def test_trend_dataarray(self, reader, data):
        """Trivial test for trend on DataArray"""
        block1 = data["2t"].isel(time=slice(0, 1000))
        trend1 = reader.trender.trend(block1).aqua.fldmean()

        assert trend1.shape == (1000,)
        assert pytest.approx(trend1.values[300]) == 285.908

    def test_detrend_dataarray(self, reader, data):
        """Trivial test for detrending on DataArray"""
        block1 = data["2t"].isel(time=slice(0, 1000))
        det1 = reader.detrend(block1).aqua.fldmean()

        assert det1.shape == (1000,)
        assert pytest.approx(det1.values[300]) == 0.3778275

    def test_detrend_dataset(self, reader, data):
        """Second trivial test for detrending on Dataset"""
        block2 = data[["2t", "skt"]].isel(time=slice(0, 100))
        det2 = reader.detrend(block2, dim="time", degree=2)

        assert list(det2.data_vars) == ["2t", "skt"]
        assert pytest.approx(det2["skt"].isel(time=10, lon=2, lat=2).values) == -0.098381225331
