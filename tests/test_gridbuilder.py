"""Tests for the GridBuilder class."""

import os

import pytest
from utils_tests import LOGLEVEL
from utils_tests.polytope import POLYTOPE_BRIDGES, polytope_retrieve

from aqua import GridBuilder, Reader
from aqua.core.configurer import ConfigContext
from aqua.core.gridbuilder.gridentrymanager import GridEntryManager
from aqua.core.util import load_yaml

pytestmark = [pytest.mark.xdist_group(name="grid_builder")]


class TestPolytopeGridBuilder:
    """Test the GridBuilder class."""

    pytestmark = [pytest.mark.polytope]

    grid_dir = os.path.join(ConfigContext().get_config_dir(), "grids", "custom")

    # Original resolution of the HEALPix data on each bridge
    original_resolution = {
        "mn5": {"IFS": "tco1279", "FESOM": "ng5"},
        "lumi": {"IFS": "tco2559", "FESOM": "ng5"},
    }

    @pytest.mark.parametrize(
        "source, var, chunks, model_name",
        [("hourly-hpz7-sfc", "2t", {"time": "h"}, "IFS"), ("daily-hpz7-o2d", "tos", {"time": "D"}, "FESOM")],
        ids=["atm2d", "ocean2d"],
    )
    def test_grid_healpix_polytope(self, tmp_path, record_property, source, var, chunks, model_name):
        """Build a HEALPix grid from polytope data, from MN5 or else from LUMI."""
        bridge, _, data = polytope_retrieve(
            [("mn5", POLYTOPE_BRIDGES["mn5"]), ("lumi", POLYTOPE_BRIDGES["lumi"])],
            var=var,
            source=source,
            areas=False,
            chunks=chunks,
            loglevel=LOGLEVEL,
        )
        record_property("databridge", bridge)
        grid_builder = GridBuilder(
            outdir=tmp_path,
            model_name=model_name,
            original_resolution=self.original_resolution[bridge][model_name],
        )
        grid_builder.build(data, verify=True, create_yaml=False)


class TestBasicGridBuilder:
    """Test the GridBuilder class."""

    pytestmark = [pytest.mark.aqua]

    grid_dir = os.path.join(ConfigContext().get_config_dir(), "grids", "custom")

    @pytest.mark.parametrize("rebuild", [False, True])
    def test_grid_regular(self, tmp_path, rebuild, ifs_tco79_long_areasfalse_fixfalse_reader):
        """Test the GridBuilder class with a regular grid."""
        data = ifs_tco79_long_areasfalse_fixfalse_reader.retrieve()
        grid_builder = GridBuilder(outdir=tmp_path, original_resolution="tco79")
        grid_builder.build(data, verify=True, rebuild=rebuild, create_yaml=True)
        assert os.path.exists(f"{self.grid_dir}/regular.yaml")

    def test_grid_curvilinear(self, tmp_path):
        """Test the GridBuilder class with a regular grid."""
        reader = Reader(model="ECE4-FAST", exp="test", source="monthly-oce", loglevel=LOGLEVEL, areas=False)
        data = reader.retrieve()
        grid_builder = GridBuilder(outdir=tmp_path, model_name="nemo", grid_name="ORCA2")
        grid_builder.build(data, verify=False, create_yaml=True)  # set to False since it is very heavy
        assert os.path.exists(f"{self.grid_dir}/nemo-curvilinear.yaml")
        grid = load_yaml(f"{self.grid_dir}/nemo-curvilinear.yaml")
        assert set(grid["grids"]["nemo-ORCA2-2d"]["space_coord"]) == set(["y", "x"])
        assert grid["grids"]["nemo-ORCA2-2d"]["remap_method"] == "bil"

    def test_grid_unstructured(self, tmp_path):
        """Test the GridBuilder class with an unstructured grid."""
        reader = Reader(model="ECE4-FAST", exp="test", source="monthly-atm", loglevel=LOGLEVEL, areas=False)
        data = reader.retrieve()
        grid_builder = GridBuilder(outdir=tmp_path, model_name="ifs", grid_name="tl63")
        grid_builder.build(data, verify=True, create_yaml=True)  # this is not working yet
        assert os.path.exists(f"{self.grid_dir}/ifs-unstructured.yaml")

    def test_grid_healpix(self, tmp_path):
        """Test the GridBuilder class with a HEALPix grid."""
        reader = Reader(model="ERA5", exp="era5-hpz3", source="monthly", loglevel=LOGLEVEL, areas=False)
        data = reader.retrieve()
        grid_builder = GridBuilder(outdir=tmp_path, original_resolution="N320")
        grid_builder.build(data, verify=True, create_yaml=False)


class TestGridEntryManager:
    """Test the GridEntryManager class."""

    pytestmark = [pytest.mark.aqua]

    @pytest.mark.parametrize(
        "model,aquagrid,cdogrid,original,kind",
        [
            ("IFS", "hpz7-nested", "hp32_nested", "tco79", "healpix"),
            ("IFS", "tco79", None, None, "unstructured"),
            ("IFS", "r100", "r180x90", "tco79", "regular"),
            ("NEMO", "eORCA1", None, None, "curvilinear"),
        ],
    )
    def test_gem_basic(self, model, aquagrid, cdogrid, original, kind):
        """Test the GridEntryManager class without mask"""
        gem = GridEntryManager(model_name=model, original_resolution=original, grid_name=aquagrid)
        filename = gem.get_gridfilename(cdogrid, kind)
        basename = gem.get_basename(aquagrid, cdogrid)
        if cdogrid:
            assert f"{kind}.yaml" == os.path.basename(filename)
            assert aquagrid == basename
        else:
            assert f"{model.lower()}-{kind}.yaml" == os.path.basename(filename)
            assert f"{model.lower()}_{aquagrid}" == basename

        entry = gem.create_grid_entry_name(aquagrid, cdogrid)
        assert basename.replace("_", "-") == entry

    def test_gem_curvilinear(self):
        """Test the GridEntryManager class with a curvilinear grid."""
        gem = GridEntryManager(model_name="nemo", grid_name="ORCA2")

        filename = gem.get_gridfilename(cdogrid=None, gridkind="curvilinear")
        assert os.path.basename(filename) == "nemo-curvilinear.yaml"
        basename = gem.get_basename(aquagrid="orca2", cdogrid=None, masked="oce", vert_coord="depth")
        assert basename == "nemo_orca2_3d_depth"
        entry = gem.create_grid_entry_name(aquagrid="orca2", cdogrid=None, masked="oce", vert_coord="depth")
        assert "nemo-orca2-3d-depth" == entry

        block = gem.create_grid_entry_block(
            path="orca2_oce_depth_v1.nc", horizontal_dims="cells", cdo_options="-f nc", remap_method="bil", vert_coord="depth"
        )
        assert block["space_coord"] == "cells"
        assert block["vert_coord"] == "depth"
        assert block["cdo_options"] == "-f nc"
        assert block["remap_method"] == "bil"
        assert block["path"]["depth"] == "orca2_oce_depth_v1.nc"


@pytest.mark.aqua
def test_grid_entry_of_core_is_not_written_in_custom(tmp_path):
    """Fails if the grid builder writes in the custom layer an entry that core defines (r100 is in grids/core): every
    reading of the grids would then fail on the duplicate. Rebuilding it there is an error."""
    gem = GridEntryManager(loglevel=LOGLEVEL)
    gridfile = os.path.join(gem.gridpath, "test-core-entry.yaml")

    gem.create_grid_entry(gridfile, "r100", {"path": "r100.nc"})
    assert not os.path.exists(gridfile)

    with pytest.raises(ValueError, match="r100 is defined by aqua-core or by the active project"):
        gem.create_grid_entry(gridfile, "r100", {"path": "r100.nc"}, rebuild=True)
