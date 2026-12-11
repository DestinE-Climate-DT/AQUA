import pytest
import xarray as xr
from dask.distributed import Client, LocalCluster
from utils_tests import LOGLEVEL
from utils_tests.polytope import polytope_retrieve

from aqua import Reader
from aqua.core.backend.backend_factory import BackendFactory
from aqua.core.configurer import ConfigContext
from aqua.core.intake_drivers.fdb.openers import open_gsv
from aqua.core.intake_drivers.fdb.openers.gsv_source import GSVSource, gsv_available

if not gsv_available:
    pytest.skip("Skipping GSV tests: FDB5 libraries not available", allow_module_level=True)

# pytestmark groups tests that run sequentially on the same worker to avoid conflicts
pytestmark = [pytest.mark.fdb, pytest.mark.xdist_group(name="dask_operations")]

"""Tests for GSV in AQUA. Requires FDB library installed and an FDB repository."""

# Used to create the ``GSVSource`` if no request provided.
DEFAULT_GSV_PARAMS = {
    "request": {
        "domain": "g",
        "stream": "oper",
        "class": "ea",
        "type": "an",
        "expver": "0001",
        "param": "130",
        "levtype": "pl",
        "levelist": ["1000"],
        "date": "20080101",
        "time": "1200",
        "step": "0",
    },
    "data_start_date": "20080101T1200",
    "data_end_date": "20080101T1200",
    "timestep": "h",
    "timestyle": "date",
}

FDB_HOME = "/app"

# to enable for local testing on Lumi
if ConfigContext().get_machine() == "lumi":
    FDB_HOME = "/pfs/lustrep3/projappl/project_465000454/padavini/FDB-TEST"


@pytest.fixture()
def gsv(request) -> GSVSource:
    """A fixture to create an instance of ``GSVSource``."""
    if not hasattr(request, "param"):
        request = DEFAULT_GSV_PARAMS
    else:
        request = request.param
    return GSVSource(**request, metadata={"fdb_home": FDB_HOME})


class TestGsv:
    """Pytest marked class to test GSV."""

    # Low-level tests
    def test_gsv_constructor(self) -> None:
        """Simplest test, to check that we can create it correctly."""
        print(DEFAULT_GSV_PARAMS["request"])
        source = GSVSource(
            DEFAULT_GSV_PARAMS["request"],
            "20080101",
            "20080101",
            timestep="h",
            chunks="S",
            var="167",
            metadata={"fdb_home": FDB_HOME},
            engine="gsv",
        )
        assert source is not None

    def test_gsv_constructor_bridge(self) -> None:
        """Test bridge"""
        print(DEFAULT_GSV_PARAMS["request"])
        source = GSVSource(
            DEFAULT_GSV_PARAMS["request"],
            "20080101",
            "20080101",
            timestep="h",
            chunks="S",
            var="167",
            bridge_end_date="complete",
            metadata={"fdb_home_bridge": FDB_HOME},
            engine="gsv",
        )
        assert source is not None

    def test_gsv_constructor_raise(self) -> None:
        """Test raise for missing fdbhome"""
        print(DEFAULT_GSV_PARAMS["request"])
        with pytest.raises(ValueError):
            open_gsv(
                DEFAULT_GSV_PARAMS["request"],
                data_start_date="20080101",
                data_end_date="20080101",
                timestep="h",
                chunks="S",
                var="167",
                engine="gsv",
            )

    def test_gsv_constructor_raise_bridge(self) -> None:
        """Test raise for missing fdbhome"""
        print(DEFAULT_GSV_PARAMS["request"])
        with pytest.raises(ValueError):
            open_gsv(
                DEFAULT_GSV_PARAMS["request"],
                data_start_date="20080101",
                data_end_date="20080101",
                timestep="h",
                chunks="S",
                var="167",
                bridge_end_date="complete",
                engine="gsv",
            )

    def test_gsv_constructor_raise_path_not_exists(self) -> None:
        """Test raise when fdbhome path is specified but does not exist"""
        print(DEFAULT_GSV_PARAMS["request"])
        with pytest.raises(FileNotFoundError, match="fdbhome path .* does not exist"):
            open_gsv(
                DEFAULT_GSV_PARAMS["request"],
                data_start_date="20080101",
                data_end_date="20080101",
                timestep="h",
                chunks="S",
                var="167",
                engine="gsv",
                metadata={"fdb_home": "/path/that/does/not/exist"},
            )

    def test_gsv_constructor_raise_bridge_path_not_exists(self) -> None:
        """Test raise when bridge path is specified but does not exist"""
        print(DEFAULT_GSV_PARAMS["request"])
        with pytest.raises(FileNotFoundError, match="fdbhome_bridge path .* does not exist"):
            open_gsv(
                DEFAULT_GSV_PARAMS["request"],
                data_start_date="20080101",
                data_end_date="20080101",
                timestep="h",
                chunks="S",
                var="167",
                bridge_end_date="complete",
                engine="gsv",
                metadata={"fdb_home_bridge": "/path/that/does/not/exist"},
            )

    @pytest.mark.parametrize(
        "gsv",
        [
            {
                "request": {
                    "domain": "g",
                    "stream": "oper",
                    "class": "ea",
                    "type": "an",
                    "expver": "0001",
                    "param": "130",
                    "levtype": "pl",
                    "levelist": ["1000"],
                    "date": "20080101",
                    "time": "1200",
                    "step": "0",
                },
                "data_start_date": "20080101T1200",
                "data_end_date": "20080101T1200",
                "timestep": "h",
                "timestyle": "date",
                "var": 130,
            }
        ],
        indirect=True,
    )
    def test_gsv_read_chunked(self, gsv: GSVSource) -> None:
        """Test that the ``GSVSource`` is able to read data from FDB."""
        data = gsv.read_chunked()
        dd = next(data)
        assert len(dd) > 0, "GSVSource could not load data"

    # High-level, integrated test

    # z3fdb does not use GRIB_paramId, so no need to run it with this test
    def test_reader(self) -> None:
        """Simple test, to check that catalog access works and reads correctly"""

        reader = Reader(model="IFS", exp="test-fdb", source="fdb", loglevel=LOGLEVEL)
        data = reader.retrieve(startdate="20080101T1200", enddate="20080101T1200", var="t")
        assert data.t.GRIB_paramId == 130, "Wrong GRIB param in data"

    def test_reader_novar(self) -> None:
        """Simple test, to check that catalog access works and reads correctly, no var"""

        reader = Reader(model="IFS", exp="test-fdb", source="fdb", loglevel=LOGLEVEL)
        data = reader.retrieve()
        assert data.t.GRIB_paramId == 130, "Wrong GRIB param in data"

    @pytest.mark.parametrize("engine", ["gsv", "z3fdb"])
    def test_reader_xarray(self, engine) -> None:
        """Reading directly into xarray"""

        reader = Reader(model="IFS", exp="test-fdb", source="fdb", loglevel=LOGLEVEL, engine=engine)
        data = reader.retrieve()
        assert isinstance(data, xr.Dataset), "Does not return a Dataset"
        assert data.t.mean().data == pytest.approx(279.3509), "Field values incorrect"

    @pytest.mark.parametrize("engine", ["gsv", "z3fdb"])
    @pytest.mark.parametrize("config_fdb_type", ["dir", "file"])
    def test_reader_config_fdb(self, engine, config_fdb_type) -> None:
        """Test reading data with config_fdb passed to Reader as a directory or config file."""
        config = FDB_HOME if config_fdb_type == "dir" else f"{FDB_HOME}/etc/fdb/config.yaml"
        reader = Reader(model="IFS", exp="test-fdb", source="fdb", config_fdb=config, loglevel=LOGLEVEL, engine=engine)
        assert reader.backend.kwargs.get("config_fdb") == config
        data = reader.retrieve()
        assert isinstance(data, xr.Dataset), "Does not return a Dataset"
        assert data.t.mean().data == pytest.approx(279.3509), "Field values incorrect"

    def test_reader_paramid(self) -> None:
        """
        Reading with the variable paramid, we use '130' instead of 't'
        """

        reader = Reader(model="IFS", exp="test-fdb", source="fdb", loglevel=LOGLEVEL)
        data = reader.retrieve(var="130")
        assert isinstance(data, xr.Dataset), "Does not return a Dataset"
        assert data.t.mean().data == pytest.approx(279.3509), "Field values incorrect"
        data = reader.retrieve(var=130)  # test numeric argument
        assert data.t.mean().data == pytest.approx(279.3509), "Field values incorrect"

    # z3fdb does not convert codes to shortnames
    def test_reader_paramid_z3fdb(self) -> None:
        """
        Reading with the variable paramid, we use '130' instead of 't'
        """

        reader = Reader(model="IFS", exp="test-fdb", source="fdb", loglevel=LOGLEVEL, engine="z3fdb")
        data = reader.retrieve(var="130")
        assert isinstance(data, xr.Dataset), "Does not return a Dataset"
        assert data.var130.mean().data == pytest.approx(279.3509), "Field values incorrect"
        data = reader.retrieve(var=130)  # test numeric argument
        assert data.var130.mean().data == pytest.approx(279.3509), "Field values incorrect"

    @pytest.mark.parametrize("engine", ["gsv", "z3fdb"])
    def test_reader_3d(self, engine) -> None:
        """Testing 3D access"""

        reader = Reader(model="IFS", exp="test-fdb", source="fdb-levels", loglevel=LOGLEVEL, engine=engine)
        data = reader.retrieve()
        # coordinates read from levels key
        assert all(data.t.coords["plev"].data == [99999.0, 89999.0, 79999.0]), "Wrong coordinates from levels metadata key"
        # can read second level
        assert data.t.isel(plev=1).mean().values == pytest.approx(274.79095), "Field values incorrect"

        data = reader.retrieve(level=[900, 800])  # Read only two levels
        assert data.t.isel(plev=1).mean().values == pytest.approx(271.2092), "Field values incorrect"

        reader = Reader(model="IFS", exp="test-fdb", source="fdb-nolevels", loglevel=LOGLEVEL, engine=engine)
        data = reader.retrieve()
        # coordinates read from levels key
        assert all(data.t.coords["plev"].data == [100000, 90000, 80000]), "Wrong level info"
        # can read second level
        assert data.t.isel(plev=1).mean().values == pytest.approx(274.79095), "Field values incorrect"

    @pytest.mark.parametrize("chunk_key", ["vertical", "level"])
    @pytest.mark.parametrize("engine", ["gsv", "z3fdb"])
    def test_reader_3d_chunks(self, engine, chunk_key) -> None:
        """Testing 3D access with vertical chunking"""

        reader = Reader(
            model="IFS",
            exp="test-fdb",
            source="fdb-levels",
            chunks={"time": "h", chunk_key: 1},
            loglevel=LOGLEVEL,
            engine=engine,
        )
        data = reader.retrieve()
        assert data.t.chunksizes["plev"] == (1, 1, 1), "Vertical dimension is not chunked correctly"

        # can read second level
        assert data.t.isel(plev=1).mean().values == pytest.approx(274.79095), "Field values incorrect"

        data = reader.retrieve(level=[900, 800])  # Read only two levels
        assert data.t.chunksizes["plev"] == (1, 1), "Subsetted vertical dimension is not chunked correctly"
        assert data.t.isel(plev=1).mean().values == pytest.approx(271.2092), "Field values incorrect"

        # Test custom chunk size with FixedSizeChunk (z3fdb) or vertical chunk size (gsv)
        reader2 = Reader(
            model="IFS",
            exp="test-fdb",
            source="fdb-levels",
            chunks={"time": "h", chunk_key: 2},
            loglevel=LOGLEVEL,
            engine=engine,
        )
        data_chunk2 = reader2.retrieve(level=[900, 800])
        assert data_chunk2.t.chunksizes["plev"] == (2,), "Fixed size vertical chunking is incorrect"

    @pytest.mark.parametrize("engine", ["gsv", "z3fdb"])
    def test_reader_bridge(self, engine) -> None:
        """
        Reading from a datasource using bridge
        """

        reader = Reader(model="IFS", exp="test-fdb", source="fdb-bridge", loglevel=LOGLEVEL, engine=engine)
        data = reader.retrieve()
        # Test if the correct dates have been found
        assert "1990-01-01T00:00" in str(data.time[0].values)
        assert "1990-01-02T00:00" in str(data.time[-1].values)
        # Test if the data can actually be read and contain the expected values
        assert data.tcc.isel(time=0).values.mean() == pytest.approx(65.30221138649116)  # This is from HPC
        assert data.tcc.isel(time=15).values.mean() == pytest.approx(65.62109108718757)  # This is from the bridge
        assert data.tcc.isel(time=-1).values.mean() == pytest.approx(66.87973267265382)  # This is from HPC again

    # The auto option is not implemented for z3fdb
    def test_reader_auto(self) -> None:
        """
        Reading from a datasource using new operational schema and auto dates
        """

        reader = Reader(model="IFS", exp="test-fdb", source="fdb-auto", loglevel=LOGLEVEL, engine="gsv")
        data = reader.retrieve()
        # Test if the correct dates have been found
        assert "1990-01-01T00:00" in str(data.time[0].values)
        assert "1990-01-01T23:00" in str(data.time[-1].values)
        # Test if the data can actually be read and contain the expected values
        assert data.tcc.isel(time=0).values.mean() == pytest.approx(65.30221138649116)
        assert data.tcc.isel(time=-1).values.mean() == pytest.approx(66.79689864974151)

    @pytest.mark.polytope
    @pytest.mark.parametrize(
        "model, exp, bridge",
        [
            ("IFS-FESOM-10km", "story-nudging-cont", "mn5"),
            ("IFS-FESOM-10km", "story-nudging-Tplus2K", "mn5"),
            ("IFS-NEMO-5km", "projections-ssp370", "mn5"),
            ("IFS-FESOM-5km", "baseline-hist", None),
        ],
    )
    def test_polytope_databridge_routing(self, model, exp, bridge) -> None:
        """
        The catalog 'machine' sets the polytope databridge (none: polytope default, lumi); offline, no bridge contacted
        """
        factory = BackendFactory(
            configurer=ConfigContext(),
            catalog="climatedt-gen2",
            model=model,
            exp=exp,
            source="hourly-hpz7-sfc",
            loglevel=LOGLEVEL,
        )
        factory.select_backend()
        backend = factory.create_backend(engine="polytope", loglevel=LOGLEVEL)
        if bridge is None:
            assert "databridge" not in backend.kwargs
        else:
            assert "databridge" in backend.kwargs
            # the catalog 'machine' may be uppercase (e.g. 'MN5')
            assert backend.kwargs["databridge"].lower() == bridge

    @pytest.mark.polytope
    def test_reader_polytope(self, record_property) -> None:
        """
        Reading SSP370 from a remote databridge using polytope, from MN5 (IFS-NEMO) or else from LUMI (IFS-FESOM)
        """
        # Mean of 2t at 2021-01-01T01 on each bridge
        expected = {"mn5": 285.1543, "lumi": 285.65736850549}
        ssp370 = {
            "catalog": "climatedt-gen2",
            "exp": "projections-ssp370",
            "startdate": "20210101T0000",
            "enddate": "20210101T2300",
        }
        bridge, _, data = polytope_retrieve(
            [("mn5", {**ssp370, "model": "IFS-NEMO-5km"}), ("lumi", {**ssp370, "model": "IFS-FESOM-5km"})],
            var="2t",
            source="hourly-hpz7-sfc",
            loglevel=LOGLEVEL,
            chunks="h",
        )
        record_property("databridge", bridge)
        assert data.isel(time=1)["2t"].mean().values == pytest.approx(expected[bridge])

    @pytest.mark.polytope
    def test_reader_polytope_default_dates(self, record_property) -> None:
        """
        Reading from polytope without dates (MN5, or else LUMI): dates come from the catalog
        """
        # Mean of 2t at time index 20, counted from the first date of the data (MN5: 2017-01-01, LUMI: 1990-01-01)
        expected = {"mn5": 286.9244, "lumi": 285.4475366633851}
        bridge, _, data = polytope_retrieve(
            [
                ("mn5", {"catalog": "climatedt-gen2", "model": "IFS-FESOM-10km", "exp": "story-nudging-Tplus2K"}),
                ("lumi", {"catalog": "climatedt-gen2", "model": "IFS-FESOM-5km", "exp": "baseline-hist"}),
            ],
            var="2t",
            source="hourly-hpz7-sfc",
            loglevel=LOGLEVEL,
            areas=False,
        )
        record_property("databridge", bridge)
        assert data.isel(time=20)["2t"].mean().values == pytest.approx(expected[bridge])

    def test_fdb_from_file(self) -> None:
        """
        Reading fdb dates from a file.
        First test with a file that contains both data and bridge dates.
        Second test with a file that contains only data dates.
        """

        # test the dummy_run situation for intake_gsv
        source = GSVSource(
            DEFAULT_GSV_PARAMS["request"],
            "20080101",
            "20080101",
            metadata={"fdb_info_file": "tests/catgen/fdb_info_file.yaml"},
            loglevel=LOGLEVEL,
        )

        assert source.data_start_date == "19900101T0000"

        source = GSVSource(
            DEFAULT_GSV_PARAMS["request"],
            "20080101",
            "20080101",
            metadata={"fdb_home": FDB_HOME, "fdb_home_bridge": FDB_HOME, "fdb_info_file": "tests/catgen/fdb_info_file.yaml"},
            engine="gsv",
            loglevel=LOGLEVEL,
        )

        assert source.data_start_date == "19900101T0000"
        assert source.data_end_date == "19900103T2300"
        assert source.bridge_start_date == "19900101T0000"
        assert source.bridge_end_date == "19900102T2300"

        source = GSVSource(
            DEFAULT_GSV_PARAMS["request"],
            "20080101",
            "20080101",
            metadata={
                "fdb_home": FDB_HOME,
                "fdb_home_bridge": FDB_HOME,
                "fdb_info_file": "tests/catgen/fdb_info_hpc-only.yaml",
            },
            engine="gsv",
            loglevel=LOGLEVEL,
        )

        assert source.data_start_date == "19900101T0000"
        assert source.data_end_date == "19900103T2300"

    @pytest.mark.parametrize("engine", ["gsv", "z3fdb"])
    def test_reader_dask(self, engine) -> None:
        """
        Reading in parallel with a dask cluster
        LocalCluster is created with dashboard_address=None to avoid dashboard port conflicts under pytest-xdist
        """
        with LocalCluster(threads_per_worker=1, n_workers=2, dashboard_address=None) as cluster:
            with Client(cluster):
                reader = Reader(model="IFS", exp="test-fdb", source="fdb-bridge", loglevel=LOGLEVEL, engine=engine)
                data = reader.retrieve()
                # Test if the correct dates have been found
                assert "1990-01-01T00:00" in str(data.time[0].values)
                assert "1990-01-02T00:00" in str(data.time[-1].values)
                # Test if the data can actually be read and contain the expected values
                assert data.tcc.isel(time=0).mean().compute().item() == pytest.approx(65.30221138649115)
                assert data.tcc.isel(time=-1).mean().compute().item() == pytest.approx(66.8797378540039)


# Additional tests for the GSVSource class
def test_fdb_home_bridge_logs(capsys):
    # Prepare test metadata ensuring we have fdbhome_bridge
    metadata = {"fdb_home_bridge": FDB_HOME, "fdb_home": FDB_HOME}

    source = GSVSource(
        DEFAULT_GSV_PARAMS["request"],
        data_start_date="20080101T1200",
        data_end_date="20080101T1200",
        metadata=metadata,
        loglevel=LOGLEVEL,
    )

    # No assert in the following because we cannot check the stderr logs. This is just for coverage.

    source.chk_type = [1]  # Force chunk type to be bridge
    source._get_partition(ii=0)

    source.chk_type = [0]
    source._get_partition(ii=0)

    metadata = {"fdb_path_bridge": FDB_HOME + "/etc/fdb/config.yaml", "fdb_path": FDB_HOME + "/etc/fdb/config.yaml"}
    source = GSVSource(
        DEFAULT_GSV_PARAMS["request"],
        data_start_date="20080101T1200",
        data_end_date="20080101T1200",
        metadata=metadata,
        loglevel=LOGLEVEL,
    )

    source.chk_type = [1]
    source._get_partition(ii=0)

    source.chk_type = [0]
    source._get_partition(ii=0)


def test_z3fdb_reader_before_bridge_period() -> None:
    """Test Z3FDBDatasetReader period splitting with a start date before the bridge."""
    from aqua.core.intake_drivers.fdb.datatypes import Z3FDB
    from aqua.core.intake_drivers.fdb.readers import Z3FDBDatasetReader

    metadata = {
        "fdb_home": FDB_HOME,
        "fdb_home_bridge": FDB_HOME,
    }
    data = Z3FDB(
        request={
            "class": "d1",
            "dataset": "climate-dt",
            "activity": "CMIP6",
            "experiment": "hist",
            "generation": 1,
            "model": "IFS-NEMO",
            "realization": 1,
            "resolution": "standard",
            "expver": "a0h3",
            "type": "fc",
            "stream": "clte",
            "date": 19900101,
            "time": "0000",
            "param": 164,
            "levtype": "sfc",
        },
        metadata=metadata,
        data_start_date="19900101T0000",
        data_end_date="19900103T2300",
        bridge_start_date="19900102T0000",
        bridge_end_date="19900102T2300",
        startdate="19900101T0000",
        enddate="19900102T2300",
        var=["tcc"],
        level=None,
        engine="z3fdb",
    )
    reader = Z3FDBDatasetReader(data)
    ds = reader._read(data)
    assert "time" in ds.dims
