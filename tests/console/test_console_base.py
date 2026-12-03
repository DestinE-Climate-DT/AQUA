"""Module for tests for AQUA cli"""

import logging
import os
import shutil
import subprocess

import pytest

from aqua import __path__ as pypath
from aqua import __version__ as version
from aqua.core.util import load_yaml, to_list

MACHINE = "github"

pytestmark = pytest.mark.console


class TestAquaConsole:
    """Class for AQUA console tests"""

    def test_console_install(self):
        """Test for CLI call"""
        # test version
        result = subprocess.run(["aqua", "--version"], check=False, capture_output=True, text=True)
        assert result.stdout.strip() == f"aqua v{version}"

        # test path
        result = subprocess.run(["aqua", "--path"], check=False, capture_output=True, text=True)
        assert pypath[0] == result.stdout.strip()

    # base set of tests
    def test_console_base(self, tmp_path, set_home, run_aqua, run_aqua_console_with_input, fake_github):
        """Basic tests

        Args:
            tmp_path (Path): temporary directory
            set_home (fixture): fixture to modify the HOME environment variable
            run_aqua (fixture): fixture to run AQUA console with some interactive command
            run_aqua_console_with_input (fixture): fixture to run AQUA console with some interactive command
        """

        # getting fixture
        mydir = str(tmp_path)
        set_home(mydir)

        # aqua install
        run_aqua(["install", MACHINE])
        assert os.path.isdir(os.path.join(mydir, ".aqua"))
        assert os.path.isfile(os.path.join(mydir, ".aqua", "config-aqua.yaml"))

        # do it twice!
        run_aqua_console_with_input(["-vv", "install", MACHINE], "yes")
        assert os.path.exists(os.path.join(mydir, ".aqua"))
        for folder in ["fixes", "data_model", "grids"]:
            assert os.path.isdir(os.path.join(mydir, ".aqua", folder))

        # add unexesting catalog from path
        with pytest.raises(SystemExit) as excinfo:
            run_aqua(["catalog", "add", "config/ueeeeee/ci"])
        assert excinfo.value.code == 1

        # add non existing catalog from default
        with pytest.raises(SystemExit) as excinfo:
            run_aqua(["-v", "catalog", "add", "antani"])
        assert excinfo.value.code == 1

        # add from wrongly formatted repository
        with pytest.raises(SystemExit) as excinfo:
            run_aqua(["-v", "catalog", "add", "pippo", "--repository", "thisisnotauserandrepo"])
        assert excinfo.value.code == 1

        # add existing folder which is not a catalog
        with pytest.raises(SystemExit) as excinfo:
            run_aqua(["catalog", "add", "config/fixes"])
        assert excinfo.value.code == 1

        # create a test for DROP
        with pytest.raises(SystemExit):
            run_aqua(["drop"])

        # create a test for catgen
        with pytest.raises(FileNotFoundError, match="ERROR: config.yaml not found: you need to have this configuration file!"):
            run_aqua(["catgen", "--config", "config.yaml"])

        # uninstall and say no
        with pytest.raises(SystemExit) as excinfo:
            run_aqua_console_with_input(["uninstall"], "no")
        assert excinfo.value.code is None
        assert os.path.exists(os.path.join(mydir, ".aqua"))

        # uninstall and say yes
        run_aqua_console_with_input(["uninstall"], "yes")
        assert not os.path.exists(os.path.join(mydir, ".aqua"))

    def test_console_core_only_install(self, tmp_path, set_home, run_aqua, run_aqua_console_with_input):
        """Test a core-only installation via the console."""

        mydir = str(tmp_path)
        set_home(mydir)

        run_aqua(["install", MACHINE, "--core"])
        assert os.path.isdir(os.path.join(mydir, ".aqua"))
        assert os.path.isfile(os.path.join(mydir, ".aqua", "config-aqua.yaml"))

        run_aqua_console_with_input(["uninstall"], "yes")
        assert not os.path.exists(os.path.join(mydir, ".aqua"))

    def test_console_advanced(self, tmp_path, run_aqua, set_home, run_aqua_console_with_input, catalog_copy_path, aqua_caplog):
        """Advanced tests for editable installation, editable catalog, catalog update,
        add a wrong catalog, uninstall

        Args:
            tmp_path (pathlib.Path): temporary directory
            run_aqua (fixture): fixture to run AQUA console with some interactive command
            set_home (fixture): fixture to modify the HOME environment variable
            run_aqua_console_with_input (fixture): fixture to run AQUA console with some interactive command
        """

        # getting fixture
        mydir = str(tmp_path)
        set_home(mydir)

        # check unexesting installation
        with pytest.raises(SystemExit) as excinfo:
            run_aqua_console_with_input(["uninstall"], "yes")
        assert excinfo.value.code == 1

        # a new install
        run_aqua(["install", MACHINE])
        assert os.path.exists(os.path.join(mydir, ".aqua"))

        # add catalog again and error
        run_aqua(["-v", "catalog", "add", "ci", "-e", catalog_copy_path])
        caplog = aqua_caplog(logging.getLogger("AQUA"))
        with pytest.raises(SystemExit) as excinfo:
            run_aqua(["-v", "catalog", "add", "ci", "-e", catalog_copy_path])
        assert excinfo.value.code == 1
        # the catalog exists: it is not a path that is missing
        assert any("Catalog ci is already installed" in message for message in caplog.messages)

        # a local folder and a repository are two sources: only one can be given
        with pytest.raises(SystemExit) as excinfo:
            run_aqua(["catalog", "add", "obs", "-e", catalog_copy_path, "-r", "user/repo"])
        assert excinfo.value.code == 2
        assert os.path.exists(os.path.join(mydir, ".aqua/catalogs/ci"))

        # error for updating a missing catalog
        with pytest.raises(SystemExit) as excinfo:
            run_aqua(["-v", "catalog", "update", "antani"])
        assert excinfo.value.code == 1

        # add non existing catalog editable
        with pytest.raises(SystemExit) as excinfo:
            run_aqua(["-v", "catalog", "add", "ci", "-e", "config/catalogs/baciugo"])
        assert excinfo.value.code == 1
        assert not os.path.exists(os.path.join(mydir, ".aqua/catalogs/baciugo"))

        # remove existing catalog from link
        run_aqua(["catalog", "remove", "ci"])
        assert not os.path.exists(os.path.join(mydir, ".aqua/catalogs/ci"))

    def test_console_with_links(self, tmp_path, set_home, run_aqua_console_with_input):
        """Advanced tests for installation from path with symlinks"""

        # getting fixture
        mydir = str(tmp_path)
        set_home(mydir)

        # check unexesting installation
        with pytest.raises(SystemExit) as excinfo:
            run_aqua_console_with_input(["-v", "install", MACHINE, "-p", "environment.yml"], "yes")
        assert excinfo.value.code == 1

        # install from path
        run_aqua_console_with_input(["-v", "install", MACHINE, "-p", os.path.join(mydir, "vicesindaco")], "yes")
        assert os.path.exists(os.path.join(mydir, "vicesindaco"))
        # ~/.aqua is a link to the installation path, which holds the files
        assert os.path.islink(os.path.join(mydir, ".aqua"))
        assert os.path.realpath(os.path.join(mydir, ".aqua")) == os.path.realpath(os.path.join(mydir, "vicesindaco"))
        assert os.path.isfile(os.path.join(mydir, "vicesindaco", "config-aqua.yaml"))

        # uninstall everything again
        run_aqua_console_with_input(["uninstall"], "yes")
        assert not os.path.exists(os.path.join(mydir, ".aqua"))

    def test_console_editable(self, tmp_path, run_aqua, set_home, run_aqua_console_with_input):
        """Advanced tests for editable installation from path with editable mode"""

        # getting fixture
        mydir = str(tmp_path)
        set_home(mydir)

        # find the correct AQUA root and config paths
        aqua_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))  # /path/to/AQUA
        # config_dir = os.path.join(aqua_root, 'config')  # /path/to/AQUA/config

        # install from path with grids
        run_aqua(["-vv", "install", MACHINE, "--core", aqua_root])
        assert os.path.exists(os.path.join(mydir, ".aqua"))
        for folder in ["fixes/core", "data_model", "grids/core"]:
            assert os.path.islink(os.path.join(mydir, ".aqua", folder))
        assert os.path.isdir(os.path.join(mydir, ".aqua", "catalogs"))

        # install from path in editable mode
        run_aqua_console_with_input(
            ["-vv", "install", MACHINE, "--core", aqua_root, "--path", os.path.join(mydir, "vicesindaco2")], "yes"
        )
        assert os.path.islink(os.path.join(mydir, ".aqua"))
        run_aqua_console_with_input(["uninstall"], "yes")

        # install from path in editable mode but without aqua link
        run_aqua_console_with_input(
            ["-vv", "install", MACHINE, "--core", aqua_root, "--path", os.path.join(mydir, "vicesindaco1")], "no"
        )
        assert not os.path.exists(os.path.join(mydir, ".aqua"))
        assert os.path.isdir(os.path.join(mydir, "vicesindaco1", "catalogs"))

        # uninstall everything again, using AQUA_CONFIG env variable
        original_aqua_config = os.environ.get("AQUA_CONFIG")
        os.environ["AQUA_CONFIG"] = os.path.join(mydir, "vicesindaco1")
        try:
            run_aqua_console_with_input(["uninstall"], "yes")
            assert not os.path.exists(os.path.join(mydir, "vicesindaco1"))
        finally:
            if original_aqua_config is None:
                os.environ.pop("AQUA_CONFIG", None)
            else:
                os.environ["AQUA_CONFIG"] = original_aqua_config

        assert not os.path.exists(os.path.join(mydir, ".aqua"))

    def test_console_without_home(self, delete_home, run_aqua, tmp_path, run_aqua_console_with_input):
        """Basic tests without HOME environment variable"""

        # getting fixture
        delete_home()
        mydir = str(tmp_path)

        print(f"HOME is set to: {os.environ.get('HOME')}")

        # check unexesting installation
        with pytest.raises(SystemExit) as excinfo:
            run_aqua(["install", MACHINE])
        assert excinfo.value.code == 1

        # install from path without home
        if os.path.exists(os.path.join(mydir, "vicesindaco")):
            shutil.rmtree(os.path.join(mydir, "vicesindaco"))
        run_aqua_console_with_input(["-v", "install", MACHINE, "-p", os.path.join(mydir, "vicesindaco")], "yes")
        assert os.path.isdir(os.path.join(mydir, "vicesindaco"))
        assert os.path.isfile(os.path.join(mydir, "vicesindaco", "config-aqua.yaml"))
        assert not os.path.exists(os.path.join(mydir, ".aqua"))

    def test_console_first_catalog_no_warning(self, tmp_path, set_home, run_aqua, run_aqua_console_with_input, capfd):
        """Adding the first catalog on a fresh installation must not emit warnings (#3212)"""
        mydir = str(tmp_path)
        set_home(mydir)
        run_aqua(["install", MACHINE])
        capfd.readouterr()

        run_aqua(["catalog", "add", "ci", "-e", "AQUA_tests/catalog_copy"])
        out, err = capfd.readouterr()
        assert "WARNING" not in out + err
        assert os.path.islink(os.path.join(mydir, ".aqua/catalogs/ci"))

        run_aqua_console_with_input(["uninstall"], "yes")

    def test_console_add_invalid_editable_catalog(self, tmp_path, set_home, run_aqua, run_aqua_console_with_input):
        """An editable folder without catalog/machine files must be rejected and cleaned up"""
        mydir = str(tmp_path)
        set_home(mydir)
        run_aqua(["install", MACHINE])

        notacatalog = tmp_path / "notacatalog"
        notacatalog.mkdir()
        with pytest.raises(SystemExit) as excinfo:
            run_aqua(["catalog", "add", "notacatalog", "-e", str(notacatalog)])
        assert excinfo.value.code == 1
        assert not os.path.lexists(os.path.join(mydir, ".aqua/catalogs/notacatalog"))
        config = load_yaml(os.path.join(mydir, ".aqua", "config-aqua.yaml"))
        assert "notacatalog" not in to_list(config.get("catalog"))

        run_aqua_console_with_input(["uninstall"], "yes")
