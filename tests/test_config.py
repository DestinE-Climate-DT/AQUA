import os
import shutil
import subprocess
import sys

import matplotlib
import pytest

from aqua import show_catalog_content
from aqua.core.configurer import ConfigCatalog, ConfigContext
from aqua.core.util import dump_yaml


def isolated_env(tmp_path):
    """Subprocess environment with AQUA config and HOME in tmp_path, reusing the matplotlib font cache."""
    # An empty HOME alone makes every subprocess rebuild the font cache, which is slow enough to hit the timeout
    return {**os.environ, "AQUA_CONFIG": str(tmp_path), "HOME": str(tmp_path), "MPLCONFIGDIR": matplotlib.get_configdir()}


@pytest.mark.aqua
def test_config_plain():
    config = ConfigContext()
    assert "config-aqua.yaml" == os.path.basename(config.config_file)
    assert "ci" in config.config_dict["catalog"]


@pytest.mark.aqua
def test_config_paths():
    configfile = "tests/config/config-aqua-custom.yaml"

    configdir = ConfigContext().get_config_dir()

    # Copy the file to the config directory
    shutil.copy(configfile, configdir)

    config = ConfigCatalog(catalog="ci", configcontext=ConfigContext(filename="config-aqua-custom.yaml", configdir=configdir))
    paths, _ = config.get_machine_info()

    assert paths["paths"]["grids"] == "pluto"

    # Remove the copied file
    os.remove(f"{configdir}/config-aqua-custom.yaml")


@pytest.mark.aqua
def test_show_catalog_content_basic():
    """Test show_catalog_content with no filters."""
    results = show_catalog_content()

    assert isinstance(results, dict)
    # Check structure: catalog -> model -> exp -> list of sources
    for _, catalog_data in results.items():
        assert isinstance(catalog_data, dict)
        for _, model_data in catalog_data.items():
            assert isinstance(model_data, dict)
            for _, sources in model_data.items():
                assert isinstance(sources, list)


@pytest.mark.aqua
@pytest.mark.parametrize("first_import", ["import aqua", "from aqua.core.util import to_list"], ids=["public", "util"])
@pytest.mark.parametrize(
    "location,overrides",
    [
        ("missing", None),
        ("env", None),
        ("env", {}),
        ("env", {"DEFAULT_NA_THRES": "auto"}),
        ("env", {"DEFAULT_ENGINE": None, "DEFAULT_NPROC": "8", "DEFAULT_NA_THRES": -1}),
        ("env", {"DEFAULT_NPROC": 8, "DEFAULT_NA_THRES": 0}),
        ("lower", {"DEFAULT_ENGINE": "z3fdb", "DEFAULT_NPROC": 8, "DEFAULT_NA_THRES": 0.25}),
        ("home", {"DEFAULT_DATAMODEL": False, "DEFAULT_NA_THRES": 1}),
        (
            "short",
            {
                "DEFAULT_DATAMODEL": "custom-datamodel",
                "DEFAULT_CONVENTION": "custom-convention",
                "DEFAULT_REGRID_METHOD": "bil",
                "DEFAULT_ENGINE": "z3fdb",
                "DEFAULT_NPROC": 2,
                "DEFAULT_DROP_GRID": "lon-lat-r025",
                "DEFAULT_DROP_CHUNK_TARGET": "256MiB",
                "DEFAULT_NA_THRES": 0.75,
            },
        ),
    ],
)
def test_config_defaults_at_import(tmp_path, location, overrides, first_import):
    """Every entry point must load configured values before consumers capture defaults."""
    configdir = tmp_path / ".aqua" if location == "home" else tmp_path
    if location != "missing":
        if location == "lower":
            configured = {name.lower(): value for name, value in overrides.items()}
        elif location == "short":
            configured = {name.removeprefix("DEFAULT_").lower(): value for name, value in overrides.items()}
        else:
            configured = overrides
        dump_yaml(str(configdir / "config-aqua.yaml"), {} if configured is None else {"defaults": configured})
    expected = {
        "DEFAULT_DATAMODEL": "aqua",
        "DEFAULT_CONVENTION": "eccodes",
        "DEFAULT_REGRID_METHOD": "ycon",
        "DEFAULT_ENGINE": "gsv",
        "DEFAULT_NPROC": 4,
        "DEFAULT_DROP_GRID": "lon-lat-r050-skipna",
        "DEFAULT_DROP_CHUNK_TARGET": "128MiB",
        "DEFAULT_NA_THRES": "auto",
        "DEFAULT_REALIZATION": "r1",
    }
    if location != "missing" and overrides:
        expected.update(overrides)
    script = (
        f"{first_import}\nexpected = {expected!r}\n"
        + """
import importlib
from inspect import signature

from aqua import Drop, Fixer, Reader
from aqua.core.drop.catalog_entry_builder import CatalogEntryBuilder

for module, names in {
    "default": expected,
    "backend.backend_factory": ("DEFAULT_DATAMODEL", "DEFAULT_CONVENTION"),
    "regridder.regridder": ("DEFAULT_REGRID_METHOD", "DEFAULT_NA_THRES"),
    "console.drop": ("DEFAULT_DROP_CHUNK_TARGET",),
    "drop.drop": ("DEFAULT_DROP_GRID",),
}.items():
    consumer = importlib.import_module("aqua.core." + module)
    assert {name: getattr(consumer, name) for name in names} == {name: expected[name] for name in names}, module
for function, argument, name in (
    (Reader, "nproc", "DEFAULT_NPROC"),
    (Reader, "engine", "DEFAULT_ENGINE"),
    (Fixer, "convention", "DEFAULT_CONVENTION"),
    (Drop, "chunk_target", "DEFAULT_DROP_CHUNK_TARGET"),
    (CatalogEntryBuilder.define_optimal_chunks, "chunk_target", "DEFAULT_DROP_CHUNK_TARGET"),
    (CatalogEntryBuilder.create_entry_details, "source_grid_name", "DEFAULT_DROP_GRID"),
):
    assert signature(function).parameters[argument].default == expected[name]
"""
    )
    env = isolated_env(tmp_path)
    result = subprocess.run([sys.executable, "-c", script], env=env, capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, result.stderr


@pytest.mark.aqua
@pytest.mark.parametrize(
    "config,error",
    [
        ([], "config-aqua.yaml must contain a mapping"),
        ({"defaults": []}, "defaults must be a mapping"),
        ({"defaults": None}, "defaults must be a mapping"),
        ({"defaults": {"default_realization": "r2"}}, "unsupported default 'DEFAULT_REALIZATION'"),
        ({"defaults": {"realization": "r2"}}, "unsupported default 'DEFAULT_REALIZATION'"),
        ({"defaults": {1: "r2"}}, "unsupported default 1"),
    ],
)
def test_config_defaults_reject_invalid_config(tmp_path, config, error):
    """An invalid defaults section must fail at import instead of changing unrelated constants."""
    dump_yaml(str(tmp_path / "config-aqua.yaml"), config)
    env = isolated_env(tmp_path)
    result = subprocess.run([sys.executable, "-c", "import aqua"], env=env, capture_output=True, text=True, timeout=60)
    assert result.returncode != 0
    last_line = result.stderr.strip().splitlines()[-1]
    assert last_line.startswith("ValueError: ")
    assert error in last_line


def _project_install(root, project=None, folders=("analysis/diagnostics", "analysis/claima", "collections")):
    """Write a minimal installation under ``root``, with the project key only if given (``""`` for an empty key):
    a name, or the list of the installed projects with the active one first."""
    config = {"machine": "ci"} if project is None else {"machine": "ci", "project": project or None}
    dump_yaml(os.path.join(root, "config-aqua.yaml"), config)
    for folder in folders:
        os.makedirs(os.path.join(root, folder))
    return str(root)


@pytest.mark.aqua
@pytest.mark.parametrize(
    "key, env, expected, subpath",
    [
        ("diagnostics", None, "diagnostics", "analysis/diagnostics"),
        (["claima", "diagnostics"], None, "claima", "analysis/claima"),
        (["diagnostics", "claima"], "claima", "claima", "analysis/claima"),
    ],
)
def test_project_folder_follows_env_then_key(tmp_path, monkeypatch, key, env, expected, subpath):
    """Fails if the active project is not the first of the installed ones, if AQUA_PROJECT does not win over it,
    or the folder is not the project subfolder."""
    if env is None:
        monkeypatch.delenv("AQUA_PROJECT", raising=False)
    else:
        monkeypatch.setenv("AQUA_PROJECT", env)
    context = ConfigContext(configdir=_project_install(tmp_path, project=key))

    assert context.project == expected
    assert context.get_project_folder("analysis") == os.path.join(str(tmp_path), subpath)


@pytest.mark.aqua
@pytest.mark.parametrize("key, installed", [("diagnostics", "diagnostics"), ("", "none")])
def test_project_folder_refuses_project_not_listed(tmp_path, monkeypatch, key, installed):
    """Fails if AQUA_PROJECT selects a project that is not listed as installed, even with its folder there."""
    monkeypatch.setenv("AQUA_PROJECT", "claima")
    context = ConfigContext(configdir=_project_install(tmp_path, project=key))

    assert context.projects == ([key] if key else [])
    with pytest.raises(FileNotFoundError, match=rf"Project 'claima' is not installed \(installed: {installed}\)"):
        context.get_project_folder("analysis")


@pytest.mark.aqua
@pytest.mark.parametrize(
    "project, env, match",
    [
        ("climatedt", None, r"collections folder for project 'climatedt' in .*collections/climatedt"),
        (None, None, r"No project set in .*config-aqua.yaml: this installation predates project support, run `aqua install`"),
        (None, "claima", r"No project set in .*config-aqua.yaml: this installation predates project support"),
    ],
)
def test_project_folder_refuses_missing_folder_and_flat_layout(tmp_path, monkeypatch, project, env, match):
    """Fails if a missing folder falls back to another project or the flat layout, if AQUA_PROJECT gives a project
    to an installation without project key, or if the error is not explicit."""
    if env is None:
        monkeypatch.delenv("AQUA_PROJECT", raising=False)
    else:
        monkeypatch.setenv("AQUA_PROJECT", env)
    # collections/ exists flat, but there is no collections/<project>: neither layout falls back to it
    context = ConfigContext(configdir=_project_install(tmp_path, project=project))

    assert context.project == project
    with pytest.raises(FileNotFoundError, match=match):
        context.get_project_folder("collections")


@pytest.mark.aqua
def test_tools_is_not_a_project_folder(tmp_path, monkeypatch):
    """Fails if tools is still looked up per project: it is a shared folder, <configdir>/tools/<tool>, whatever the
    active project."""
    monkeypatch.delenv("AQUA_PROJECT", raising=False)
    context = ConfigContext(configdir=_project_install(tmp_path, project="diagnostics"))

    with pytest.raises(ValueError, match="'tools' is not a project folder, choose among analysis, collections"):
        context.get_project_folder("tools")


@pytest.mark.aqua
def test_project_folder_with_empty_key_does_not_suggest_reinstalling(tmp_path, monkeypatch):
    """Fails if an installation whose last project was removed (empty key) is told to run `aqua install`, which
    would wipe it, instead of adding or selecting a project."""
    monkeypatch.delenv("AQUA_PROJECT", raising=False)
    _project_install(tmp_path)
    dump_yaml(os.path.join(tmp_path, "config-aqua.yaml"), {"machine": "ci", "project": None})
    context = ConfigContext(configdir=str(tmp_path))

    assert context.has_project_layout()
    with pytest.raises(FileNotFoundError, match=r"No active project in .*`aqua project add <name>`") as excinfo:
        context.get_project_folder("analysis")
    assert "predates" not in str(excinfo.value)


@pytest.mark.aqua
@pytest.mark.parametrize("name", ["catgen", "fixes", "analysis/diagnostics"])
def test_project_folder_rejects_non_project_folders(tmp_path, name):
    """Fails if a folder that is not project-scoped (catgen included) is accepted."""
    context = ConfigContext(configdir=_project_install(tmp_path, project="diagnostics"))

    with pytest.raises(ValueError, match=f"'{name}' is not a project folder"):
        context.get_project_folder(name)


@pytest.mark.aqua
@pytest.mark.parametrize(
    "env, project, expected",
    [
        (None, None, ["core", "claima", "custom"]),
        ("diagnostics", None, ["core", "custom"]),  # active, without a layer of its own
        ("core", None, None),  # a layer name is never a project
        ("custom", None, None),
        ("other", None, None),  # not installed, even with a folder on disk
        (None, "diagnostics", ["core", "custom"]),
        (None, "other", ["core", "other", "custom"]),  # given explicitly, e.g. a project being installed
    ],
)
def test_layered_folders_core_project_custom(tmp_path, monkeypatch, env, project, expected):
    """Fails if the layers are not core, the active (or given) installed project and custom, in this order, or if
    an AQUA_PROJECT naming a project that is not installed does not stop the readers (instead of reading core alone)."""
    folders = [f"grids/{layer}" for layer in ("core", "claima", "custom", "other")]
    context = ConfigContext(configdir=_project_install(tmp_path, project=["claima", "diagnostics"], folders=folders))
    if env:
        monkeypatch.setenv("AQUA_PROJECT", env)

    if expected is None:
        with pytest.raises(FileNotFoundError, match=rf"Project '{env}' is not installed \(installed: claima, diagnostics\)"):
            context.get_layered_folders("grids", project=project)
        return
    layers = context.get_layered_folders("grids", project=project)
    assert layers == [os.path.join(str(tmp_path), "grids", layer) for layer in expected]


@pytest.mark.aqua
def test_layered_folders_refuse_flat_layout_and_flat_reads(tmp_path):
    """Fails if an installation without the core layer is read, without saying how to upgrade it, or if a layered
    folder can still be read as a flat one."""
    context = ConfigContext(configdir=_project_install(tmp_path, project="claima", folders=("grids",)))

    with pytest.raises(FileNotFoundError, match="made before the layers .* `aqua install`.* `aqua grids add`"):
        context.get_layered_folders("grids")
    with pytest.raises(ValueError, match="fixes is read in layers"):
        context.get_folder("fixes")
    with pytest.raises(ValueError, match="'catgen' is not a layered folder"):
        context.get_layered_folders("catgen")


def _layered_install(source, target, kind, entries, projects=("layered",)):
    """A copy of the test installation ``source`` (links to its folders) in ``target``, where ``projects`` are installed
    (the first active) and the project ``layered`` has a layer of ``kind`` holding ``entries``, e.g.
    ``{"grids": {"name": {...}}}``."""
    target.mkdir(parents=True)
    for name in os.listdir(source):
        if name not in ("config-aqua.yaml", kind):
            os.symlink(os.path.join(source, name), target / name)
    (target / kind).mkdir()
    os.symlink(os.path.join(source, kind, "core"), target / kind / "core")
    (target / kind / "layered").mkdir()
    dump_yaml(str(target / kind / "layered" / "layered.yaml"), entries)
    config = ConfigContext(configdir=source).config_dict
    dump_yaml(str(target / "config-aqua.yaml"), {**config, "project": list(projects)})
    return str(target)


@pytest.mark.aqua
@pytest.mark.parametrize(
    "kind, section, name",
    [("grids", "grids", "r100"), ("fixes", "fixer_name", "ifs-destine-v1")],
)
def test_reader_reads_the_project_layer_and_refuses_duplicates(tmp_path, monkeypatch, kind, section, name):
    """Fails if the Reader does not read the layer of the active project, or accepts an entry of the project layer
    that core defines too (grids for regrid and areas, fixes for the fixer)."""
    from aqua.core import Reader

    source = ConfigContext().configdir
    monkeypatch.setenv("AQUA_CONFIG", _layered_install(source, tmp_path / "new", kind, {section: {"layered-entry": {}}}))
    reader = Reader(model="IFS", exp="test-tco79", source="short", loglevel="WARNING")
    if kind == "grids":
        assert reader.grids_folders == [os.path.join(str(tmp_path / "new"), "grids", layer) for layer in ("core", "layered")]

    monkeypatch.setenv("AQUA_CONFIG", _layered_install(source, tmp_path / "dup", kind, {section: {name: {}}}))
    with pytest.raises(ValueError, match=f"'{name}' in section '{section}' is defined in both"):
        Reader(model="IFS", exp="test-tco79", source="short", loglevel="WARNING")


@pytest.mark.aqua
@pytest.mark.parametrize("env", [None, "layered"])
def test_aqua_project_selects_the_grids_of_reader_and_drop(tmp_path, monkeypatch, env):
    """Fails if AQUA_PROJECT does not select, for the Reader and for DROP (which regrids through a Reader), the grids
    layer of an installed project that is not the active one: its copy of the core grid r100 must then stop both,
    while without AQUA_PROJECT the active project has no layer and the grids of core alone are read."""
    from aqua.core import Reader
    from aqua.core.drop import Drop

    source = ConfigContext().configdir
    target = _layered_install(source, tmp_path / "aqua", "grids", {"grids": {"r100": {}}}, projects=("first", "layered"))
    monkeypatch.setenv("AQUA_CONFIG", target)
    if env:
        monkeypatch.setenv("AQUA_PROJECT", env)
    else:
        monkeypatch.delenv("AQUA_PROJECT", raising=False)
    drop = Drop(
        catalog="ci", model="IFS", exp="test-tco79", source="short", var="2t", resolution="r100",
        tmpdir=str(tmp_path / "tmp"), outdir=str(tmp_path / "out"), loglevel="WARNING",
    )  # fmt: skip

    if env:
        for build in (lambda: Reader(model="IFS", exp="test-tco79", source="short", regrid="r100"), drop.retrieve):
            with pytest.raises(ValueError, match="'r100' in section 'grids' is defined in both"):
                build()
    else:
        drop.retrieve()
        assert drop.reader.grids_folders == [os.path.join(target, "grids", "core")]
