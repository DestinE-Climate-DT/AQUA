import os

import cartopy.crs as ccrs
import matplotlib.pyplot as plt
import numpy as np
import pytest
import xarray as xr
from dask.callbacks import Callback
from matplotlib.font_manager import FontProperties
from matplotlib.layout_engine import ConstrainedLayoutEngine
from utils_tests import DPI, LOGLEVEL

from aqua import Reader
from aqua.core.default import DEFAULT_FIGURE_WIDTH
from aqua.core.graphics import (
    boxplot,
    index_plot,
    indexes_plot,
    plot_gregory_annual,
    plot_gregory_monthly,
    plot_histogram,
    plot_hovmoller,
    plot_lat_lon_profiles,
    plot_maps,
    plot_maps_diff,
    plot_seasonal_lat_lon_profiles,
    plot_seasonalcycle,
    plot_seasonalcycle_difference,
    plot_single_map,
    plot_single_map_diff,
    plot_timeseries,
    plot_vertical_lines,
    plot_vertical_profile,
    plot_vertical_profile_diff,
)
from aqua.core.util import figure_size, legend_above


# Aliases with module scope for fixtures
@pytest.fixture(scope="module")
def reader_era5(era5_hpz3_monthly_reader):
    return era5_hpz3_monthly_reader


@pytest.fixture(scope="module")
def data_era5(era5_hpz3_monthly_data):
    return era5_hpz3_monthly_data


@pytest.fixture(scope="module")
def reader_era5_r100(era5_hpz3_monthly_r100_reader):
    return era5_hpz3_monthly_r100_reader


@pytest.fixture(scope="module")
def data_era5_r100(era5_hpz3_monthly_r100_data):
    return era5_hpz3_monthly_r100_data


@pytest.fixture(scope="module")
def fesom_r200_fixfalse_reader(fesom_test_pi_original_2d_r200_fixfalse_reader):
    return fesom_test_pi_original_2d_r200_fixfalse_reader


@pytest.fixture(scope="module")
def fesom_r200_fixfalse_data(fesom_test_pi_original_2d_r200_fixfalse_data):
    return fesom_test_pi_original_2d_r200_fixfalse_data


@pytest.fixture(scope="module")
def reader_ifs_tc():
    return Reader(model="IFS", exp="test-tco79", source="teleconnections", fix=True)


@pytest.fixture(scope="module")
def data_ifs_tc(reader_ifs_tc):
    return reader_ifs_tc.retrieve(var="skt")


@pytest.mark.graphics
class TestMaps:
    """Basic tests for the Single map functions"""

    def test_plot_single_map(self, tmp_path, fesom_r200_fixfalse_reader, fesom_r200_fixfalse_data):
        """
        Test the plot_single_map function
        """
        data_regrid = fesom_r200_fixfalse_reader.regrid(fesom_r200_fixfalse_data)
        plot_data = data_regrid["sst"].isel(time=0)
        fig, ax = plot_single_map(
            data=plot_data,
            proj=ccrs.PlateCarree(),
            contour=False,
            extent=[-180, 180, -90, 90],
            nlevels=5,
            vmin=-2.0,
            vmax=30.0,
            sym=True,
            cmap="viridis",
            display=False,
            return_fig=True,
            transform_first=False,
            title="Test plot",
            cbar_label="Sea surface temperature [°C]",
            dpi=DPI,
            ticks_rounding=1,
            cbar_ticks_rounding=1,
            loglevel=LOGLEVEL,
        )
        assert fig is not None
        assert ax is not None
        # Default size: common width, height of a single map
        assert tuple(fig.get_size_inches()) == pytest.approx(figure_size(0.8))
        # Default: at most 7 ticks per axis, at round values within the data range
        assert list(ax.get_xticks()) == pytest.approx([-180, -120, -60, 0, 60, 120, 180])
        assert list(ax.get_yticks()) == pytest.approx([-60, -30, 0, 30, 60])
        # sym=True ignores vmin/vmax: the 99th percentile 29.18 is rounded up so the 5 levels have round boundaries
        assert fig.axes[-1].get_xticks() == pytest.approx([-30, -18, -6, 6, 18, 30])

        fig.savefig(tmp_path / "test_plot_single_map.png")
        assert os.path.exists(tmp_path / "test_plot_single_map.png")

    def test_plot_single_map_sym_ignores_outliers(self):
        """Symmetric limits fitted to the maximum instead of the 99th percentile would include the outlier."""
        values = np.linspace(-1, 1, 200).reshape(10, 20)
        values[0, 0] = 50  # a single outlier, 0.5% of the points
        data = xr.DataArray(
            values, dims=["lat", "lon"], coords={"lat": np.linspace(-80, 80, 10), "lon": np.linspace(0, 342, 20)}
        )
        fig, _ = plot_single_map(data=data, sym=True, return_fig=True, loglevel=LOGLEVEL)
        # The 99th percentile of |data| is 0.99, rounded up so that the 11 levels are multiples of 0.1
        assert fig.axes[-1].get_xticks()[-1] == pytest.approx(1.1)
        plt.close(fig)

    def test_plot_single_map_hpx(self, tmp_path, data_era5):
        """
        Test the plot_single_map function with HPX data
        """
        data = data_era5["2t"].isel(time=0)
        fig, ax = plot_single_map(data=data, return_fig=True, loglevel=LOGLEVEL)
        assert fig is not None
        assert ax is not None

        fig.savefig(tmp_path / "test_plot_single_map_hpx.png")
        assert os.path.exists(tmp_path / "test_plot_single_map_hpx.png")

    def test_plot_single_map_diff(self, tmp_path, fesom_r200_fixfalse_reader, fesom_r200_fixfalse_data):
        """
        Test the plot_single_map_diff function
        """
        data_regrid = fesom_r200_fixfalse_reader.regrid(fesom_r200_fixfalse_data)
        plot_data = data_regrid["sst"].isel(time=0)
        data_regrid2 = fesom_r200_fixfalse_reader.regrid(fesom_r200_fixfalse_data)
        plot_data2 = data_regrid2["sst"].isel(time=1)

        fig, ax = plot_single_map_diff(
            data=plot_data,
            data_ref=plot_data2,
            nlevels=5,
            vmin_fill=-5.0,
            vmax_fill=5.0,
            sym=False,
            vmin_contour=-2.0,
            vmax_contour=30.0,
            sym_contour=True,
            cmap="viridis",
            display=False,
            return_fig=True,
            title="Test plot",
            cbar_label="Sea surface temperature [°C]",
            dpi=DPI,
            nxticks=5,
            nyticks=5,
            gridlines=True,
            loglevel=LOGLEVEL,
        )
        assert fig is not None
        assert ax is not None

        fig.savefig(tmp_path / "test_plot_single_map_diff.png")
        assert os.path.exists(tmp_path / "test_plot_single_map_diff.png")

    def test_plot_single_map_diff_hpx(self, tmp_path, data_era5):
        """
        Test the plot_single_map_diff function with HPX data
        """
        data = data_era5["2t"].isel(time=0)
        data_ref = data_era5["2t"].isel(time=1)
        fig, ax = plot_single_map_diff(data=data, data_ref=data_ref, return_fig=True, loglevel=LOGLEVEL)
        assert fig is not None
        assert ax is not None

        fig.savefig(tmp_path / "test_plot_single_map_diff_hpx.png")
        assert os.path.exists(tmp_path / "test_plot_single_map_diff_hpx.png")

    def test_plot_single_map_no_diff(self, fesom_r200_fixfalse_reader, fesom_r200_fixfalse_data):
        """
        Test the plot_single_map_diff function
        """
        data_regrid = fesom_r200_fixfalse_reader.regrid(fesom_r200_fixfalse_data)
        plot_data = data_regrid["sst"].isel(time=0)
        plot_data2 = plot_data.copy()

        fig, ax = plot_single_map_diff(data=plot_data, return_fig=True, data_ref=plot_data2, loglevel=LOGLEVEL)

        assert fig is not None
        assert ax is not None

    def test_maps(self, tmp_path, fesom_r200_fixfalse_reader, fesom_r200_fixfalse_data):
        """Test plot_maps function"""
        data_regrid = fesom_r200_fixfalse_reader.regrid(fesom_r200_fixfalse_data)
        plot_data = data_regrid["sst"].isel(time=0)
        data_regrid2 = fesom_r200_fixfalse_reader.regrid(fesom_r200_fixfalse_data)
        plot_data2 = data_regrid2["sst"].isel(time=1)
        fig = plot_maps(
            maps=[plot_data, plot_data2],
            nlevels=5,
            vmin=-2,
            vmax=30,
            sym=False,
            cmap="viridis",
            title="Test plot",
            titles=["Test plot 1", "Test plot 2"],
            cbar_label="Sea surface temperature [°C]",
            nxticks=5,
            nyticks=6,
            return_fig=True,
            loglevel=LOGLEVEL,
        )
        assert fig is not None

        fig.savefig(tmp_path / "test_plot_maps.png", dpi=DPI)
        assert os.path.exists(tmp_path / "test_plot_maps.png")

        fig2 = plot_maps_diff(
            maps=[plot_data, plot_data],
            maps_ref=[plot_data2, plot_data2],
            nlevels=5,
            vmin_fill=-2,
            vmax_fill=2,
            vmin_contour=-2,
            vmax_contour=30,
            sym=False,
            sym_contour=True,
            cmap="viridis",
            title="Test plot",
            titles=["Test plot 1", "Test plot 2"],
            cbar_label="Sea surface temperature [°C]",
            nxticks=5,
            nyticks=6,
            return_fig=True,
            loglevel=LOGLEVEL,
        )

        assert fig2 is not None

        fig2.savefig(tmp_path / "test_plot_maps_diff.png", dpi=DPI)
        assert os.path.exists(tmp_path / "test_plot_maps_diff.png")

    def test_maps_error(self):
        """Test plot_maps function with error"""
        with pytest.raises(ValueError):
            plot_maps(maps="test")

        with pytest.raises(ValueError):
            plot_maps_diff(maps="test", maps_ref="test")


@pytest.mark.graphics
class TestVerticalProfiles:
    """Basic tests for the Vertical Profile functions"""

    @pytest.fixture(autouse=True)
    def setup(self, reader_era5_r100, data_era5_r100):
        self.reader = reader_era5_r100
        self.data = data_era5_r100
        self.data = self.reader.regrid(self.data)

    def test_plot_vertical_profile(self, tmp_path):
        """Test the plot_vertical_profile function"""
        fig, ax = plot_vertical_profile(
            data=self.data["q"].isel(time=0).mean("lon"),
            var="q",
            vmin=-0.002,
            vmax=0.002,
            nlevels=8,
            title="Test vertical profile",
            return_fig=True,
            loglevel=LOGLEVEL,
        )

        assert fig is not None
        assert ax is not None
        # Without title_size the title follows the style title size, not the generic font.size
        assert ax.title.get_fontsize() == FontProperties(size=plt.rcParams["axes.titlesize"]).get_size_in_points()

        fig.savefig(tmp_path / "test_plot_vertical_profile.png", dpi=DPI)

        # Check the file was created
        assert os.path.exists(tmp_path / "test_plot_vertical_profile.png")

    def test_plot_vertical_profile_diff(self, tmp_path):
        """Test the plot_vertical_profile_diff function"""
        fig, ax = plot_vertical_profile_diff(
            data=self.data["q"].isel(time=0).mean("lon"),
            data_ref=self.data["q"].isel(time=1).mean("lon"),
            var="q",
            vmin=-0.002,
            vmax=0.002,
            vmin_contour=-0.002,
            vmax_contour=0.002,
            add_contour=True,
            nlevels=8,
            title="Test vertical profile diff",
            title_size=16,
            return_fig=True,
            loglevel=LOGLEVEL,
        )

        assert fig is not None
        assert ax is not None
        assert ax.title.get_fontsize() == 16

        fig.savefig(tmp_path / "test_plot_vertical_profile_diff.png", dpi=DPI)

        # Check the file was created
        assert os.path.exists(tmp_path / "test_plot_vertical_profile_diff.png")


@pytest.mark.graphics
class TestTimeseries:
    """Basic tests for the Timeseries functions"""

    def setup_method(self):
        """Setup method to retrieve data for testing"""
        model = "IFS"
        exp = "test-tco79"
        source = "teleconnections"
        var = "skt"
        self.reader = Reader(model=model, exp=exp, source=source, fix=True)
        data = self.reader.retrieve(var=var)

        self.t1 = data[var].isel(lat=1, lon=1)
        self.t2 = data[var].isel(lat=10, lon=10)

    def test_plot_timeseries(self, tmp_path):
        """Test the plot_timeseries function"""
        t1_yearly = self.reader.timmean(self.t1, freq="YS", center_time=True)
        t2_yearly = self.reader.timmean(self.t2, freq="YS", center_time=True)
        std_mon = self.t1.groupby("time.month").std("time")
        std_annual = t1_yearly.std(dim="time")

        data_labels = ["t1", "t2"]

        fig, ax = plot_timeseries(
            monthly_data=[self.t1, self.t2],
            annual_data=[t1_yearly, t2_yearly],
            ref_monthly_data=self.t1,
            ref_annual_data=t1_yearly,
            std_monthly_data=std_mon,
            std_annual_data=std_annual,
            ref_label=data_labels[0],
            title="Temperature at two locations",
            data_labels=data_labels,
        )

        assert fig is not None
        assert ax is not None
        # The figure created by the function uses constrained layout (margins fitted to the labels)
        assert isinstance(fig.get_layout_engine(), ConstrainedLayoutEngine)

        fig.savefig(tmp_path / "test_plot_timeseries.png", dpi=DPI)

        # Check the file was created
        assert os.path.exists(tmp_path / "test_plot_timeseries.png")

    def test_plot_timeseries_single_annual_point(self):
        """A one-point annual series is drawn as a marker; da.plot() would squeeze time and raise."""
        t1_yearly = self.reader.timmean(self.t1, freq="YS", center_time=True).isel(time=[0])

        _, ax = plot_timeseries(monthly_data=self.t1, annual_data=t1_yearly, ref_annual_data=t1_yearly, data_labels="t1")

        single = [line for line in ax.get_lines() if len(line.get_xdata()) == 1]
        assert len(single) == 2  # model and reference annual
        assert all(line.get_marker() == "o" for line in single)
        assert single[0].get_ydata()[0] == pytest.approx(float(t1_yearly.values[0]))
        plt.close()

    def test_plot_seasonalcycle(self, tmp_path):
        """Test the plot_seasonalcycle function"""
        t1_seasonal = self.t1.groupby("time.month").mean("time")
        t2_seasonal = self.t2.groupby("time.month").mean("time")
        std_data = self.t1.groupby("time.month").std("time")

        fig, ax = plot_seasonalcycle(
            data=t1_seasonal,
            ref_data=t2_seasonal,
            std_data=std_data,
            title="Seasonal cycle of temperature at two locations",
            data_labels="t1",
            ref_label="t2",
            loglevel=LOGLEVEL,
        )

        assert fig is not None
        assert ax is not None

        fig.savefig(tmp_path / "test_seasonalcycle.png", dpi=DPI)

        # Check the file was created
        assert os.path.exists(tmp_path / "test_seasonalcycle.png")

    def test_plot_ensemble(self, tmp_path):
        """Test the plot_timeseries function with ensemble data"""
        t1_yearly = self.reader.timmean(self.t1, freq="YS", center_time=True)
        t2_yearly = self.reader.timmean(self.t2, freq="YS", center_time=True)

        # Create ensemble mean and standard deviation (fake data for testing)
        ens_mon_mean = (t1_yearly + t2_yearly) / 2

        # simply using the mean here, the function will plot: mean +/- 2xSTD
        # NOTE: the STD is pointwise along time axis
        # ens_mon_std = ens_mon_mean.groupby('time.month').std(dim='time')
        ens_mon_std = ens_mon_mean
        ens_annual_mean = self.reader.timmean(ens_mon_mean, freq="YS", center_time=True)

        # NOTE: Similarly, we will use annual mean as STD for testing purposes
        # as done in the previous lines
        # ens_annual_std = ens_annual_mean.std(dim='time')
        ens_annual_std = ens_annual_mean.std(dim="time")

        fig, ax = plot_timeseries(
            monthly_data=[self.t1, self.t2],
            annual_data=[t1_yearly, t2_yearly],
            ens_monthly_data=ens_mon_mean,
            std_ens_monthly_data=ens_mon_std,
            ens_annual_data=ens_annual_mean,
            std_ens_annual_data=ens_annual_std,
            ens_label="Ensemble mean",
            title="Ensemble mean temperature at two locations",
        )

        assert fig is not None
        assert ax is not None

        fig.savefig(tmp_path / "test_plot_ensemble.png", dpi=DPI)

        # Check the file was created
        assert os.path.exists(tmp_path / "test_plot_ensemble.png")


@pytest.mark.graphics
class TestHovmoller:
    """Basic tests for the Hovmoller functions"""

    def setup_method(self):
        model = "IFS"
        exp = "test-tco79"
        source = "teleconnections"
        var = "skt"
        self.reader = Reader(model=model, exp=exp, source=source, fix=False)
        data = self.reader.retrieve(var=var)

        self.data = data[var]

    def test_plot_hovmoller(self, tmp_path):
        """Test the plot_hovmoller function"""
        fig2, ax2 = plot_hovmoller(
            data=self.data,
            return_fig=True,
            cmap="RdBu_r",
            invert_axis=True,
            invert_time=True,
            cbar_label="test-label",
            nlevels=10,
            sym=True,
            title="Test hovmoller",
            loglevel=LOGLEVEL,
        )

        assert fig2 is not None
        assert ax2 is not None

        fig2.savefig(tmp_path / "test_hovmoller2.png", dpi=DPI)
        assert os.path.exists(tmp_path / "test_hovmoller2.png")

        fig, _ = plot_hovmoller(
            data=self.data, return_fig=True, contour=False, cmap="RdBu_r", invert_time=True, loglevel=LOGLEVEL
        )

        assert fig is not None

        fig.savefig(tmp_path / "test_hovmoller3.png", dpi=DPI)

        assert os.path.exists(tmp_path / "test_hovmoller3.png")

    def test_plot_hovmoller_error(self):

        with pytest.raises(TypeError):
            plot_hovmoller(data="test")

    def test_plot_hovmoller_no_dim(self, tmp_path):
        """Test plot_hovmoller with dim=None"""
        # Reduce to 2D data (time, lat) for dim=None
        data_2d = self.data.isel(lon=0)

        fig, ax = plot_hovmoller(
            data=data_2d,
            return_fig=True,
            dim=None,
            loglevel=LOGLEVEL,
        )

        assert fig is not None
        assert ax is not None

        fig.savefig(tmp_path / "test_hovmoller_no_dim.png", dpi=DPI)
        assert os.path.exists(tmp_path / "test_hovmoller_no_dim.png")

    def test_plot_hovmoller_no_cbar(self, tmp_path):
        """Test plot_hovmoller with colorbar disabled"""
        fig, ax = plot_hovmoller(
            data=self.data,
            return_fig=True,
            cbar=False,
            cbar_label="explicit label",
            loglevel=LOGLEVEL,
        )

        assert fig is not None
        assert ax is not None

        fig.savefig(tmp_path / "test_hovmoller_no_cbar.png", dpi=DPI)
        assert os.path.exists(tmp_path / "test_hovmoller_no_cbar.png")

    def test_plot_hovmoller_vmin_vmax_sym(self, tmp_path):
        """Test plot_hovmoller with explicit vmin/vmax and sym=True"""
        fig, ax = plot_hovmoller(
            data=self.data,
            return_fig=True,
            vmin=-10.0,
            vmax=10.0,
            sym=True,
            loglevel=LOGLEVEL,
        )

        assert fig is not None
        assert ax is not None

        fig.savefig(tmp_path / "test_hovmoller_sym.png", dpi=DPI)
        assert os.path.exists(tmp_path / "test_hovmoller_sym.png")


@pytest.fixture
def depth_section():
    """Monthly (time, depth) field within (0, 1), NaN below the sea floor at the deepest level"""
    time = np.arange("2000-01", "2001-01", dtype="datetime64[M]")
    depth = [5.0, 100.0, 1000.0, 3000.0, 6000.0]
    values = np.random.default_rng(0).uniform(size=(time.size, len(depth)))
    values[:, -1] = np.nan
    return xr.DataArray(values, dims=("time", "depth"), coords={"time": time, "depth": ("depth", depth, {"units": "m"})})


@pytest.mark.graphics
def test_plot_hovmoller_space_axis(depth_section):
    """The space axis is labelled with its units and leaves out the NaN-only band"""
    _, ax = plot_hovmoller(data=depth_section, dim=None, invert_space_coord=True, return_fig=True, loglevel=LOGLEVEL)
    assert ax.get_ylabel() == "depth (m)"
    assert ax.get_ylim() == (3000.0, 5.0)


@pytest.mark.graphics
@pytest.mark.parametrize("vmin, vmax, extend", [(0, 1, "neither"), (0.2, 1, "min"), (0, 0.8, "max"), (0.2, 0.8, "both")])
def test_plot_hovmoller_extend(depth_section, vmin, vmax, extend):
    """The colorbar is extended only on the sides where the data exceed vmin/vmax"""
    _, ax = plot_hovmoller(data=depth_section, dim=None, vmin=vmin, vmax=vmax, return_fig=True, loglevel=LOGLEVEL)
    assert ax.collections[-1].extend == extend


@pytest.mark.graphics
def test_plot_hovmoller_levels(depth_section):
    """Uneven levels replace vmin, vmax and nlevels"""
    levels = [0.1, 0.2, 0.5, 0.9]
    _, ax = plot_hovmoller(data=depth_section, dim=None, levels=levels, return_fig=True, loglevel=LOGLEVEL)
    assert list(ax.collections[-1].levels) == levels
    assert ax.collections[-1].extend == "both"


@pytest.mark.graphics
class TestVerticalLines:
    """Basic tests for the Vertical Line functions"""

    @pytest.fixture(autouse=True)
    def setup(self, reader_era5, data_era5):
        self.reader = reader_era5
        self.data = data_era5["q"].isel(time=0, cells=0)

    def test_plot_vertical_lines(self, tmp_path):
        """Test the plot_vertical_lines function"""
        fig, ax = plot_vertical_lines(
            data=self.data,
            ref_data=self.data * 0.8,
            lev_name="plev",
            labels=["test"],
            ref_label="ref",
            title="Test vertical line",
            return_fig=True,
            invert_yaxis=True,
            loglevel=LOGLEVEL,
        )

        assert fig is not None
        assert ax is not None

        fig.savefig(tmp_path / "test_plot_vertical_lines.png", dpi=DPI)

        # Check the file was created
        assert os.path.exists(tmp_path / "test_plot_vertical_lines.png")


@pytest.mark.graphics
class TestLatLonProfiles:
    """Basic tests for the lat_lon_profiles function"""

    @pytest.fixture(autouse=True)
    def setup(self, data_ifs_tc):
        """Setup method to retrieve data for testing"""
        data = data_ifs_tc

        self.lat_profile = data["skt"].mean(dim="lon")
        self.lon_profile = data["skt"].mean(dim="lat")

    def _save_and_check(self, fig, tmp_path, filename):
        """Helper to save figure and verify file exists"""
        filepath = tmp_path / filename
        fig.savefig(filepath)
        assert os.path.exists(filepath)

    def test_plot_lat_lon_profiles_single(self, tmp_path):
        """Test plot_lat_lon_profiles with single DataArray"""
        fig, ax = plot_lat_lon_profiles(
            data=self.lat_profile.isel(time=0), title="Latitude profile test", data_labels=["Test data"], loglevel=LOGLEVEL
        )

        assert fig is not None
        assert ax is not None
        self._save_and_check(fig, tmp_path, "test_lat_profile.png")

    def test_plot_lat_lon_profiles_multiple(self, tmp_path):
        """Test plot_lat_lon_profiles with multiple DataArrays"""
        data_list = [self.lat_profile.isel(time=0), self.lat_profile.isel(time=1)]

        fig, ax = plot_lat_lon_profiles(
            data=data_list, data_labels=["Time 0", "Time 1"], title="Multiple latitude profiles", loglevel=LOGLEVEL
        )

        assert fig is not None
        assert ax is not None
        self._save_and_check(fig, tmp_path, "test_lat_profiles_multiple.png")

    def test_plot_lat_lon_profiles_with_ref(self, tmp_path):
        """Test plot_lat_lon_profiles with reference data"""
        data = self.lat_profile.isel(time=0)
        ref = self.lat_profile.isel(time=1)
        ref_std = self.lat_profile.std(dim="time")

        computes = []
        with Callback(start=computes.append):
            fig, ax = plot_lat_lon_profiles(
                data=data,
                ref_data=ref,
                ref_std_data=ref_std,
                data_labels=["Data"],
                ref_label="Reference",
                title="Profile with reference",
                loglevel=LOGLEVEL,
            )

        assert fig is not None
        assert ax is not None
        assert len(computes) == 1  # the lazy data are read once, not for each line and band
        self._save_and_check(fig, tmp_path, "test_lat_profile_with_ref.png")

    def test_plot_lon_profile(self, tmp_path):
        """Test plot_lat_lon_profiles with longitude profile"""
        fig, ax = plot_lat_lon_profiles(data=self.lon_profile.isel(time=0), title="Longitude profile test", loglevel=LOGLEVEL)

        assert fig is not None
        assert ax is not None
        self._save_and_check(fig, tmp_path, "test_lon_profile.png")

    def test_plot_lat_lon_profiles_no_spatial_coords(self, tmp_path):
        """Test plot_lat_lon_profiles with DataArray without spatial coordinates"""
        data_no_coords = xr.DataArray(np.random.rand(10), dims=["time"], coords={"time": range(10)})

        fig, ax = plot_lat_lon_profiles(data=data_no_coords, title="No spatial coordinates test", loglevel=LOGLEVEL)

        assert fig is not None
        assert ax is not None
        assert len(ax.lines) == 0  # No lines should be plotted
        self._save_and_check(fig, tmp_path, "test_lat_profile_no_coords.png")


@pytest.mark.graphics
class TestSeasonalMeans:
    """Basic tests for the Seasonal Means functions"""

    @pytest.fixture(autouse=True)
    def setup(self, data_ifs_tc):
        """Setup method to retrieve data for testing"""
        data = data_ifs_tc

        self.data_seasonal = data["skt"].mean(dim="lon")

        # Create seasonal data for DJF, MAM, JJA, SON
        # Using simple time slicing for testing purposes
        self.djf = self.data_seasonal.isel(time=slice(0, 3)).mean(dim="time")
        self.mam = self.data_seasonal.isel(time=slice(3, 6)).mean(dim="time")
        self.jja = self.data_seasonal.isel(time=slice(6, 9)).mean(dim="time")
        self.son = self.data_seasonal.isel(time=slice(9, 12)).mean(dim="time")

    def test_plot_seasonal_lat_lon_profiles(self, tmp_path):
        """Test plot_seasonal_lat_lon_profiles function"""

        seasonal_data = [self.djf, self.mam, self.jja, self.son]

        fig, axs = plot_seasonal_lat_lon_profiles(
            seasonal_data=seasonal_data, title="Seasonal Profiles Test", data_labels=["Test data"], loglevel=LOGLEVEL
        )

        assert fig is not None
        assert axs is not None
        assert len(axs) == 4

        fig.savefig(tmp_path / "test_seasonal_profiles.png", dpi=DPI)
        plt.close(fig)
        assert os.path.exists(tmp_path / "test_seasonal_profiles.png")

    def test_plot_seasonal_lat_lon_profiles_figsize(self):
        """Test the figsize argument of plot_seasonal_lat_lon_profiles"""

        seasonal_data = [self.djf, self.mam, self.jja, self.son]

        fig, _ = plot_seasonal_lat_lon_profiles(seasonal_data=seasonal_data, figsize=(10, 6.7), loglevel=LOGLEVEL)

        assert tuple(fig.get_size_inches()) == pytest.approx((10, 6.7))
        plt.close(fig)

    def test_plot_seasonal_lat_lon_profiles_with_ref(self, tmp_path):
        """Test plot_seasonal_lat_lon_profiles with reference data"""

        seasonal_data = [self.djf, self.mam, self.jja, self.son]
        # Use slightly modified data as reference
        ref_data = [self.djf * 0.95, self.mam * 0.95, self.jja * 0.95, self.son * 0.95]
        ref_std = [self.djf.std(), self.mam.std(), self.jja.std(), self.son.std()]

        computes = []
        with Callback(start=computes.append):
            fig, axs = plot_seasonal_lat_lon_profiles(
                seasonal_data=seasonal_data,
                ref_data=ref_data,
                ref_std_data=ref_std,
                title="Seasonal Profiles with Reference",
                data_labels=["Data"],
                ref_label="Reference",
                loglevel=LOGLEVEL,
            )

        assert fig is not None
        assert axs is not None
        assert len(computes) == 1  # the lazy data are read once for all the panels

        fig.savefig(tmp_path / "test_seasonal_profiles_with_ref.png", dpi=DPI)
        plt.close(fig)
        assert os.path.exists(tmp_path / "test_seasonal_profiles_with_ref.png")

    def test_plot_seasonal_lat_lon_profiles_multiple(self, tmp_path):
        """Test plot_seasonal_lat_lon_profiles with multiple models"""

        # Four slightly different models
        seasons = [self.djf, self.mam, self.jja, self.son]
        seasonal_data = [[season * factor for factor in (1, 1.05, 1.1, 1.15)] for season in seasons]

        fig, axs = plot_seasonal_lat_lon_profiles(
            seasonal_data=seasonal_data,
            title="Multiple Models Seasonal Profiles",
            data_labels=["Model 1", "Model 2", "Model 3", "Model 4"],
            loglevel=LOGLEVEL,
        )

        assert fig is not None
        assert axs is not None
        fig.draw_without_rendering()
        boxes = {text.get_text(): text.get_window_extent() for text in fig.legends[0].get_texts()}
        assert boxes["Model 1"].y0 == boxes["Model 3"].y0 > boxes["Model 4"].y0  # filled row by row

        fig.savefig(tmp_path / "test_seasonal_profiles_multiple.png", dpi=DPI)
        plt.close(fig)
        assert os.path.exists(tmp_path / "test_seasonal_profiles_multiple.png")

    def test_plot_seasonal_lat_lon_profiles_error(self):
        """Test plot_seasonal_lat_lon_profiles with invalid input"""

        # Test with wrong number of seasons
        with pytest.raises(ValueError):
            plot_seasonal_lat_lon_profiles(seasonal_data=[self.djf, self.mam])

        # Test with non-list input
        with pytest.raises(ValueError):
            plot_seasonal_lat_lon_profiles(seasonal_data=self.djf)

    def test_plot_seasonal_lat_lon_profiles_with_none_ref_std(self, tmp_path):
        """Test plot_seasonal_lat_lon_profiles with None in ref_std_data"""

        seasonal_data = [self.djf, self.mam, self.jja, self.son]
        ref_data = [self.djf * 0.95, self.mam * 0.95, self.jja * 0.95, self.son * 0.95]

        # Introduce None in ref_std_data
        ref_std = [None, self.mam.std(), None, self.son.std()]

        fig, axs = plot_seasonal_lat_lon_profiles(
            seasonal_data=seasonal_data,
            ref_data=ref_data,
            ref_std_data=ref_std,
            title="Seasonal with None ref_std",
            data_labels=["Data"],
            ref_label="Reference",
            loglevel=LOGLEVEL,
        )

        assert fig is not None
        assert axs is not None

        fig.savefig(tmp_path / "test_seasonal_none_ref_std.png", dpi=DPI)
        plt.close(fig)
        assert os.path.exists(tmp_path / "test_seasonal_none_ref_std.png")


@pytest.mark.graphics
class TestHistogram:
    """Basic tests for the Histogram functions"""

    def setup_method(self):
        """Setup method to create histogram data for testing"""
        # Create simple histogram data with center_of_bin dimension
        bins = np.linspace(0, 10, 20)
        values = np.random.exponential(scale=2, size=20)

        self.hist_data = xr.DataArray(values, dims=["center_of_bin"], coords={"center_of_bin": bins})
        self.hist_data.center_of_bin.attrs["units"] = "m/s"
        self.hist_data.attrs["units"] = "count"

    def test_plot_histogram_basic(self, tmp_path):
        """Test basic histogram plotting"""
        fig, ax = plot_histogram(data=self.hist_data, title="Test Histogram", loglevel=LOGLEVEL)

        assert fig is not None
        assert ax is not None

        fig.savefig(tmp_path / "test_histogram_basic.png", dpi=DPI)
        plt.close(fig)
        assert os.path.exists(tmp_path / "test_histogram_basic.png")

    def test_plot_histogram_multiple_with_ref(self, tmp_path):
        """Test histogram with multiple data and reference"""
        data_list = [self.hist_data, self.hist_data * 0.8]
        ref_data = self.hist_data * 1.2

        fig, ax = plot_histogram(
            data=data_list,
            ref_data=ref_data,
            data_labels=["Data 1", "Data 2"],
            ref_label="Reference",
            smooth=True,
            smooth_window=3,
            xlogscale=True,
            loglevel=LOGLEVEL,
        )

        assert fig is not None
        assert ax is not None
        assert len(ax.lines) == 3  # 2 data + 1 ref

        fig.savefig(tmp_path / "test_histogram_multi_ref.png", dpi=DPI)
        plt.close(fig)
        assert os.path.exists(tmp_path / "test_histogram_multi_ref.png")

    def test_plot_histogram_no_center_of_bin(self, tmp_path):
        """Test histogram with data missing center_of_bin dimension"""
        bad_data = xr.DataArray(np.random.rand(10), dims=["time"])

        fig, ax = plot_histogram(data=bad_data, loglevel=LOGLEVEL)

        assert fig is not None
        assert ax is not None
        assert len(ax.lines) == 0  # No lines plotted

        fig.savefig(tmp_path / "test_histogram_no_bins.png", dpi=DPI)
        plt.close(fig)
        assert os.path.exists(tmp_path / "test_histogram_no_bins.png")

    def test_plot_histogram_auto_labels(self):
        """Test automatic label generation for histogram and PDF"""
        # Test histogram (counts) - already has center_of_bin.units from setup
        fig, ax = plot_histogram(data=self.hist_data, loglevel=LOGLEVEL)
        assert "Counts" in ax.get_ylabel()
        assert "m" in ax.get_xlabel() or "s" in ax.get_xlabel()
        plt.close(fig)

        # Test PDF with inverse units
        pdf_data = self.hist_data.copy()
        pdf_data.attrs["units"] = "probability density"
        pdf_data.center_of_bin.attrs["long_name"] = "Wind Speed"

        fig, ax = plot_histogram(data=pdf_data, loglevel=LOGLEVEL)
        assert "Probability Density" in ax.get_ylabel()
        assert "Wind Speed" in ax.get_xlabel()
        plt.close(fig)

    def test_plot_histogram_custom_labels(self):
        """Test that custom labels override automatic ones"""
        fig, ax = plot_histogram(data=self.hist_data, xlabel="Custom X", ylabel="Custom Y", loglevel=LOGLEVEL)

        assert ax.get_xlabel() == "Custom X"
        assert ax.get_ylabel() == "Custom Y"
        plt.close(fig)

    def test_plot_histogram_labels_edge_cases(self):
        """Test edge cases for automatic label generation"""
        # var_name without units -> xlabel without units bracket
        data_no_units = self.hist_data.copy()
        data_no_units.center_of_bin.attrs = {"long_name": "Speed"}
        fig, ax = plot_histogram(data=data_no_units, loglevel=LOGLEVEL)
        assert ax.get_xlabel() == "Speed"
        plt.close(fig)

        # PDF without center_of_bin units -> ylabel without inverse units
        pdf_no_units = self.hist_data.copy()
        pdf_no_units.attrs["units"] = "probability density"
        pdf_no_units.center_of_bin.attrs = {}
        fig, ax = plot_histogram(data=pdf_no_units, loglevel=LOGLEVEL)
        assert ax.get_ylabel() == "Probability Density"
        plt.close(fig)


@pytest.mark.graphics
class TestBoxplot:
    """Basic tests for the boxplot function."""

    @staticmethod
    def _make_fldmean_dataset(tas_values, pr_values=None):
        data_vars = {
            "tas": xr.DataArray(np.array(tas_values), dims=["time"], attrs={"units": "K"}),
        }
        if pr_values is not None:
            data_vars["pr"] = xr.DataArray(np.array(pr_values), dims=["time"], attrs={"units": "mm/day"})
        return xr.Dataset(data_vars=data_vars)

    def test_boxplot_builds_figure_and_mean_lines(self, tmp_path):
        """Test figure creation and dashed mean lines."""
        fldmeans = [
            self._make_fldmean_dataset([280.0, 282.0, 281.0]),
            self._make_fldmean_dataset([279.0, 283.0, 280.0]),
        ]
        model_names = ["model_a", "model_b"]

        fig_no_mean, ax_no_mean = boxplot(
            fldmeans=fldmeans,
            model_names=model_names,
            variables=["tas"],
            variable_names=["Temperature"],
            add_mean_line=False,
            title="Boxplot test",
            loglevel=LOGLEVEL,
        )
        base_collections = len(ax_no_mean.collections)
        plt.close(fig_no_mean)

        fig, ax = boxplot(
            fldmeans=fldmeans,
            model_names=model_names,
            variables=["tas"],
            variable_names=["Temperature"],
            add_mean_line=True,
            title="Boxplot test",
            loglevel=LOGLEVEL,
        )

        assert fig is not None
        assert ax is not None
        assert ax.get_xlabel() == "Variables"
        assert ax.get_title() == "Boxplot test"
        assert len(ax.collections) >= base_collections + len(model_names)

        legend = ax.get_legend()
        assert legend is not None
        legend_labels = [text.get_text() for text in legend.get_texts()]
        assert legend_labels == model_names

        fig.savefig(tmp_path / "test_boxplot_basic.png", dpi=DPI)
        plt.close(fig)
        assert os.path.exists(tmp_path / "test_boxplot_basic.png")

    def test_boxplot_sets_mixed_units_ylabel(self):
        """Test fallback y-label for mixed units."""
        fldmeans = [
            self._make_fldmean_dataset([280.0, 282.0, 281.0], pr_values=[2.0, 3.0, 4.0]),
            self._make_fldmean_dataset([279.0, 283.0, 280.0], pr_values=[1.0, 2.0, 3.0]),
        ]

        fig, ax = boxplot(
            fldmeans=fldmeans,
            model_names=["model_a", "model_b"],
            variables=["tas", "pr"],
            variable_names=["Temperature", "Precipitation"],
            add_mean_line=False,
            loglevel=LOGLEVEL,
        )

        assert ax.get_ylabel() == "Values (various units)"
        plt.close(fig)

    def test_boxplot_legend_in_one_row_between_title_and_boxes(self):
        """The models are listed in one row above the boxes and below the title, never wider than the axes."""
        names = [f"a long model name {i}" for i in range(8)]
        fldmeans = [self._make_fldmean_dataset([280.0 + i, 282.0 + i, 281.0 + i]) for i in range(len(names))]

        fig, ax = boxplot(fldmeans=fldmeans, model_names=names, variables=["tas"], title="Boxplot test", loglevel=LOGLEVEL)
        fig.draw_without_rendering()
        legend, axes, title = (artist.get_window_extent() for artist in (ax.get_legend(), ax, ax.title))

        assert len({text.get_window_extent().y0 for text in ax.get_legend().get_texts()}) == 1
        assert 0.9 * axes.width <= legend.width <= axes.width  # shrunk only as needed (5% margin)
        assert axes.y1 <= legend.y0 and legend.y1 <= title.y0
        plt.close(fig)


@pytest.mark.graphics
@pytest.mark.parametrize("plot_func", [plot_gregory_monthly, plot_gregory_annual])
def test_gregory_time_colormap_is_applied_to_lines(plot_func):
    """Time colors should map consistently to trajectory segments and points."""
    times = np.array(["2000-01-01", "2001-01-01", "2002-01-01"], dtype="datetime64[D]")
    t2m = xr.DataArray([1.0, 2.0, 3.0], dims="time", coords={"time": times})
    net_toa = xr.DataArray([4.0, 2.0, 5.0], dims="time", coords={"time": times})

    fig, ax = plot_func(t2m, net_toa, cmap="viridis")

    assert len(ax.collections) == 2
    assert np.asarray(ax.collections[0].get_array()) == pytest.approx([0.25, 0.75])
    assert np.asarray(ax.collections[1].get_array()) == pytest.approx([0.0, 0.5, 1.0])
    assert len(fig.axes) == 1
    plt.close(fig)


@pytest.mark.graphics
@pytest.mark.parametrize("cmap", [None, "viridis"])
def test_plot_gregory_monthly_accepts_lists_of_model_data(cmap):
    """Each item in the monthly data lists should plot as a separate dataset."""
    times = np.array(["2000-01-01", "2001-01-01", "2002-01-01"], dtype="datetime64[D]")
    t2m = xr.DataArray([1.0, 2.0, 3.0], dims="time", coords={"time": times})
    net_toa = xr.DataArray([4.0, 2.0, 5.0], dims="time", coords={"time": times})

    fig, ax = plot_gregory_monthly(
        [t2m, t2m + 1],
        [net_toa, net_toa + 1],
        labels=["model-1", "model-2"],
        cmap=cmap,
    )

    assert ax.get_legend_handles_labels()[1] == ["model-1", "model-2"]
    assert len(ax.collections) == 4 if cmap else len(ax.lines) == 3
    plt.close(fig)


@pytest.mark.graphics
@pytest.mark.parametrize("cmap", [None, "viridis"])
def test_plot_gregory_annual_endpoint_triangles_follow_cmap(cmap):
    """Endpoint triangles are only needed when time coloring is disabled."""
    times = np.array(["2000-01-01", "2001-01-01", "2002-01-01"], dtype="datetime64[D]")
    t2m = xr.DataArray([1.0, 2.0, 3.0], dims="time", coords={"time": times})
    net_toa = xr.DataArray([4.0, 2.0, 5.0], dims="time", coords={"time": times})

    _, ax = plot_gregory_annual(t2m, net_toa, cmap=cmap)

    markers = [line.get_marker() for line in ax.lines]
    assert (">" in markers) is (cmap is None)
    assert ("<" in markers) is (cmap is None)
    plt.close(ax.figure)


@pytest.mark.graphics
class TestGregory:
    """Basic tests for the Gregory plot functions"""

    @pytest.fixture(autouse=True)
    def setup(self, data_ifs_tc):
        """Setup method to retrieve data for testing"""
        # Use spatial mean to get time series
        self.t2m = data_ifs_tc["skt"].mean(dim=["lat", "lon"])
        # Use a modified version as proxy for TOA radiation
        self.net_toa = self.t2m * 0.5 - 7.0

    def test_plot_gregory_monthly(self, tmp_path):
        """Test plot_gregory_monthly function"""
        fig, ax = plot_gregory_monthly(
            t2m_monthly_data=self.t2m,
            net_toa_monthly_data=self.net_toa,
            title="Monthly Gregory Plot",
            loglevel=LOGLEVEL,
        )

        assert fig is not None
        assert ax is not None

        fig.savefig(tmp_path / "test_gregory_monthly.png", dpi=DPI)
        assert os.path.exists(tmp_path / "test_gregory_monthly.png")

    def test_plot_gregory_monthly_with_ref(self, tmp_path):
        """Test plot_gregory_monthly with reference data"""
        fig, ax = plot_gregory_monthly(
            t2m_monthly_data=self.t2m,
            net_toa_monthly_data=self.net_toa,
            t2m_monthly_ref=self.t2m * 0.98,
            net_toa_monthly_ref=self.net_toa * 1.02,
            labels=["Model"],
            ref_label="Reference",
            title="Monthly Gregory Plot with Reference",
            loglevel=LOGLEVEL,
        )

        assert fig is not None
        assert ax is not None

        fig.savefig(tmp_path / "test_gregory_monthly_ref.png", dpi=DPI)
        assert os.path.exists(tmp_path / "test_gregory_monthly_ref.png")

    def test_plot_gregory_annual(self, tmp_path):
        """Test plot_gregory_annual function"""
        t2m_annual = self.t2m.resample(time="YS").mean()
        net_toa_annual = self.net_toa.resample(time="YS").mean()

        fig, ax = plot_gregory_annual(
            t2m_annual_data=t2m_annual,
            net_toa_annual_data=net_toa_annual,
            title="Annual Gregory Plot",
            loglevel=LOGLEVEL,
        )

        assert fig is not None
        assert ax is not None

        fig.savefig(tmp_path / "test_gregory_annual.png", dpi=DPI)
        assert os.path.exists(tmp_path / "test_gregory_annual.png")

    def test_plot_gregory_annual_with_ref(self, tmp_path):
        """Test plot_gregory_annual with reference data"""
        t2m_annual = self.t2m.resample(time="YS").mean()
        net_toa_annual = self.net_toa.resample(time="YS").mean()
        t2m_std = t2m_annual.std()
        net_toa_std = net_toa_annual.std()

        fig, ax = plot_gregory_annual(
            t2m_annual_data=t2m_annual,
            net_toa_annual_data=net_toa_annual,
            t2m_annual_ref=t2m_annual * 0.99,
            net_toa_annual_ref=net_toa_annual * 1.01,
            t2m_std=t2m_std,
            net_toa_std=net_toa_std,
            labels=["Model"],
            title="Annual Gregory Plot with Reference",
            loglevel=LOGLEVEL,
        )

        assert fig is not None
        assert ax is not None

        fig.savefig(tmp_path / "test_gregory_annual_ref.png", dpi=DPI)
        assert os.path.exists(tmp_path / "test_gregory_annual_ref.png")


@pytest.mark.graphics
class TestIndexPlot:
    """Basic tests for the index plot functions"""

    @pytest.fixture(autouse=True)
    def setup(self, data_ifs_tc):
        """Setup method to retrieve data for testing"""
        # Use spatial mean to get time series as index
        self.index = data_ifs_tc["skt"].mean(dim=["lat", "lon"])

    def test_index_plot(self, tmp_path):
        """Test index_plot function"""
        fig, ax = index_plot(
            index=self.index,
            thresh=0.5,
            title="Index Plot Test",
            ylabel="Temperature Index",
            label="SKT Index",
            loglevel=LOGLEVEL,
        )

        assert fig is not None
        assert ax is not None

        fig.savefig(tmp_path / "test_index_plot.png", dpi=DPI)
        assert os.path.exists(tmp_path / "test_index_plot.png")

    def test_index_plot_with_ylim(self, tmp_path):
        """Test index_plot with custom ylim"""
        fig, ax = index_plot(
            index=self.index,
            ylim=(-2, 2),
            title="Index Plot with ylim",
            loglevel=LOGLEVEL,
        )

        assert fig is not None
        assert ax is not None
        assert ax.get_ylim() == (-2, 2)

        fig.savefig(tmp_path / "test_index_plot_ylim.png", dpi=DPI)
        assert os.path.exists(tmp_path / "test_index_plot_ylim.png")

    def test_indexes_plot(self, tmp_path):
        """Test indexes_plot function"""
        index2 = self.index * 0.9

        fig, axs = indexes_plot(
            indexes=[self.index, index2],
            thresh=0.3,
            titles=["Index 1", "Index 2"],
            labels=["SKT", "SKT scaled"],
            suptitle="Multiple Indexes",
            ylabel="Index Value",
            loglevel=LOGLEVEL,
        )

        assert fig is not None
        assert axs is not None
        assert len(axs) == 2

        fig.savefig(tmp_path / "test_indexes_plot.png", dpi=DPI)
        plt.close(fig)
        assert os.path.exists(tmp_path / "test_indexes_plot.png")


# Small synthetic coordinates, enough for every plot function to build its default figure
TEST_COORDS = {
    "time": np.arange("2000-01", "2002-01", dtype="datetime64[M]").astype("datetime64[ns]"),
    "month": np.arange(1, 13),
    "lat": np.linspace(-90, 90, 19),
    "lon": np.arange(0, 360, 10.0),
    "plev": np.array([100000.0, 85000.0, 50000.0, 20000.0, 10000.0]),
    "center_of_bin": np.linspace(0, 10, 20),
}


def _field(*dims, seed=0):
    """Random DataArray over the given TEST_COORDS dimensions"""
    values = np.random.default_rng(seed).normal(size=[len(TEST_COORDS[d]) for d in dims])
    return xr.DataArray(
        values,
        dims=dims,
        coords={d: TEST_COORDS[d] for d in dims},
        name="tas",
        attrs={"long_name": "Test field", "units": "K"},
    )


# Every core plot function, called without fig, ax and figsize, so that it creates its default figure
DEFAULT_FIGURES = {
    "single_map": lambda: plot_single_map(_field("lat", "lon"), return_fig=True, loglevel=LOGLEVEL),
    "single_map_diff": lambda: plot_single_map_diff(
        _field("lat", "lon"), _field("lat", "lon", seed=1), return_fig=True, loglevel=LOGLEVEL
    ),
    "maps": lambda: plot_maps([_field("lat", "lon"), _field("lat", "lon", seed=1)], return_fig=True, loglevel=LOGLEVEL),
    "maps_diff": lambda: plot_maps_diff(
        [_field("lat", "lon"), _field("lat", "lon", seed=1)],
        [_field("lat", "lon", seed=2), _field("lat", "lon", seed=3)],
        return_fig=True,
        loglevel=LOGLEVEL,
    ),
    "timeseries": lambda: plot_timeseries(monthly_data=_field("time"), loglevel=LOGLEVEL),
    "seasonalcycle": lambda: plot_seasonalcycle(data=_field("month"), data_labels=["model"], loglevel=LOGLEVEL),
    "seasonalcycle_difference": lambda: plot_seasonalcycle_difference(
        data=_field("month"), ref_data=_field("month", seed=1), loglevel=LOGLEVEL
    ),
    "lat_lon_profiles": lambda: plot_lat_lon_profiles(data=_field("lat"), loglevel=LOGLEVEL),
    "seasonal_lat_lon_profiles": lambda: plot_seasonal_lat_lon_profiles(
        seasonal_data=[_field("lat", seed=s) for s in range(4)], loglevel=LOGLEVEL
    ),
    "histogram": lambda: plot_histogram(data=_field("center_of_bin"), loglevel=LOGLEVEL),
    "hovmoller": lambda: plot_hovmoller(data=_field("time", "lat", "lon"), return_fig=True, loglevel=LOGLEVEL),
    "vertical_profile": lambda: plot_vertical_profile(_field("plev", "lat"), var="tas", return_fig=True, loglevel=LOGLEVEL),
    "vertical_profile_diff": lambda: plot_vertical_profile_diff(
        _field("plev", "lat"), _field("plev", "lat", seed=1), var="tas", return_fig=True, loglevel=LOGLEVEL
    ),
    "vertical_lines": lambda: plot_vertical_lines(_field("plev"), labels=["model"], loglevel=LOGLEVEL),
    "boxplot": lambda: boxplot(fldmeans=[_field("time").to_dataset()], model_names=["model"], variables=["tas"]),
    "index_plot": lambda: index_plot(_field("time"), loglevel=LOGLEVEL),
    "indexes_plot": lambda: indexes_plot([_field("time"), _field("time", seed=1)], loglevel=LOGLEVEL),
    "gregory_monthly": lambda: plot_gregory_monthly(_field("time"), _field("time", seed=1), loglevel=LOGLEVEL),
    "gregory_annual": lambda: plot_gregory_annual(_field("time"), _field("time", seed=1), loglevel=LOGLEVEL),
}


@pytest.mark.graphics
@pytest.mark.parametrize("make_figure", DEFAULT_FIGURES.values(), ids=DEFAULT_FIGURES.keys())
def test_default_figure_width_and_layout(make_figure):
    """Every default figure has the common width and a constrained (or compressed) layout engine"""
    result = make_figure()
    fig = result[0] if isinstance(result, tuple) else result

    assert fig.get_figwidth() == DEFAULT_FIGURE_WIDTH
    assert isinstance(fig.get_layout_engine(), ConstrainedLayoutEngine)
    plt.close(fig)


# Core plot functions with a legend_fontsize argument, called with one labelled line
LEGEND_FIGURES = {
    "timeseries": lambda **kw: plot_timeseries(monthly_data=_field("time"), data_labels=["model"], loglevel=LOGLEVEL, **kw),
    "seasonalcycle": lambda **kw: plot_seasonalcycle(data=_field("month"), data_labels=["model"], loglevel=LOGLEVEL, **kw),
    "lat_lon_profiles": lambda **kw: plot_lat_lon_profiles(data=_field("lat"), data_labels=["model"], loglevel=LOGLEVEL, **kw),
    "histogram": lambda **kw: plot_histogram(data=_field("center_of_bin"), data_labels=["model"], loglevel=LOGLEVEL, **kw),
}


@pytest.mark.graphics
@pytest.mark.parametrize("make_figure", LEGEND_FIGURES.values(), ids=LEGEND_FIGURES.keys())
def test_legend_above_axes_and_fontsize(make_figure):
    """The legend is above the axes and inside the figure, also without a title, in the style size unless given"""
    fig, ax = make_figure()
    style_size = FontProperties(size=plt.rcParams["legend.fontsize"]).get_size_in_points()
    assert ax.get_legend().get_texts()[0].get_fontsize() == style_size
    fig.draw_without_rendering()
    legend = ax.get_legend().get_window_extent()
    assert ax.get_window_extent().y1 <= legend.y0 and legend.y1 <= fig.bbox.y1
    plt.close(fig)

    fig, ax = make_figure(legend_fontsize="medium")
    assert ax.get_legend().get_texts()[0].get_fontsize() == FontProperties(size="medium").get_size_in_points()
    plt.close(fig)


@pytest.mark.graphics
def test_legend_above_fills_rows_first():
    """With fewer columns than entries the rows are filled one after the other, not the columns as in matplotlib"""
    fig, ax = plt.subplots(layout="constrained")
    for i in range(5):
        ax.plot([0, 1], label=str(i))
    legend_above(fig, ax, ncol=3)
    fig.draw_without_rendering()

    boxes = {text.get_text(): text.get_window_extent() for text in ax.get_legend().get_texts()}
    assert boxes["0"].y0 == boxes["2"].y0 > boxes["3"].y0 == boxes["4"].y0
    assert boxes["0"].x0 < boxes["1"].x0 < boxes["2"].x0 and boxes["3"].x0 == boxes["0"].x0
    plt.close(fig)


@pytest.mark.graphics
def test_plot_seasonalcycle_difference_values():
    """The bottom panel draws data minus reference, in the same colour as the top panel, around a zero line"""
    data, ref = _field("month"), _field("month", seed=1)
    fig, (ax, ax_diff) = plot_seasonalcycle_difference(
        data=data,
        ref_data=ref,
        std_data=_field("month", seed=2) ** 2,
        data_labels=["model"],
        ref_label="obs",
        loglevel=LOGLEVEL,
    )

    # Lines are cycle-extended: December first, January last
    diff_line, zero_line = ax_diff.get_lines()
    assert diff_line.get_ydata()[1:13] == pytest.approx((data - ref).values)
    assert zero_line.get_ydata() == pytest.approx(np.zeros(14))
    assert diff_line.get_color() == ax.get_lines()[0].get_color()
    assert ax_diff.get_title() == "Difference from obs"
    assert ax_diff.get_legend() is None
    assert ax.get_legend().get_window_extent().y0 >= ax.get_window_extent().y1  # above the top panel
    plt.close(fig)
