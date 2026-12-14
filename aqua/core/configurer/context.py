"""Configuration path helpers for AQUA.

This module resolves the configuration directory/file, the machine name and the
active project. It knows nothing about catalogs - that responsibility lives entirely in
`config_catalog.ConfigCatalog`, since "catalog" is an intake concept in AQUA.

Example:
    >>> from aqua.core.configurer import ConfigContext
    >>> context = ConfigContext()
    >>> context.projects  # all the installed projects, the active one first, e.g. ["diagnostics", "climatedt"]
    >>> context.project  # only the active one, e.g. "diagnostics", or None for an installation without project
    >>> context.get_project_folder("analysis")  # ~/.aqua/analysis/<project>
    >>> context.get_layered_folders("grids")  # ~/.aqua/grids/{core,<project>,custom}, those present
"""

import os
from functools import cached_property

from aqua.core.logger import log_configure
from aqua.core.util.util import to_list
from aqua.core.util.yaml import load_yaml

from .locator import ConfigLocator
from .packages import ConfigPackages

CATALOG_KEY = "catalog"
"""Key of ``config-aqua.yaml`` holding the installed catalogs, the default one first."""
PROJECT_KEY = "project"
"""Key of ``config-aqua.yaml`` holding the installed projects, the active one first (as ``catalog`` does)."""
PROJECT_ENV = "AQUA_PROJECT"
"""Environment variable overriding the active project."""
PROJECT_FOLDERS = ("analysis", "collections")
"""Configuration folders with one subfolder per project (catgen is not project-scoped)."""
LAYERED_FOLDERS = ("fixes", "grids", "styles")
"""Configuration folders read in layers: core, the active project and custom."""
CORE_LAYER = "core"
"""Subfolder of a layered folder installed by aqua-core, always read."""
CUSTOM_LAYER = "custom"
"""Subfolder of a layered folder holding the user files (``aqua <noun> add``), read if present."""
PRE_PROJECT_MESSAGE = (
    f"No {PROJECT_KEY} set in {{config_file}}: this installation predates project support, run `aqua install` to upgrade it"
)
"""Error for an installation without the project key, formatted with its ``config_file``."""


class ConfigContext:
    """
    Resolves the AQUA configuration directory/file and the machine name.
    Provides access to configuration folders for AQUA utilities (e.g., reader, fixer, regrid).
    This class is intended to be used by all AQUA utilities that need to know the configuration context
    """

    def __init__(
        self,
        configdir: str | None = None,
        filename: str = "config-aqua.yaml",
        loglevel: str = "warning",
        locator: ConfigLocator | None = None,
        packages: ConfigPackages | None = None,
    ):
        """
        Initialize the ConfigContext instance.

        Args:
            configdir (str | None): The directory where the configuration file is located.
                                        If None, it is determined by the `get_config_dir` method.
            filename (str): The name of the configuration file. Defaults to 'config-aqua.yaml'.
            loglevel (str): The logging level. Defaults to 'warning'.
            locator (ConfigLocator | None): An optional ConfigLocator instance.
        """

        # set up logger
        self.logger = log_configure(log_level=loglevel, log_name="ConfigContext")

        # get the configuration directory and its file
        self.locator = locator or ConfigLocator(filename=filename, configdir=configdir, logger=self.logger)
        self.packages = packages or ConfigPackages(logger=self.logger)
        self.configdir = self.locator.configdir
        self.config_file = self.locator.config_file
        self.logger.debug("Configuration file found in %s", self.config_file)
        self.config_dict = load_yaml(self.config_file)

    def get_config_dir(self) -> str:
        """
        Return the path to the configuration directory.
        """
        return self.configdir

    @cached_property
    def machine(self) -> str:
        """
        Extract the name of the machine from the configuration file.
        Cached automatically on first access.

        Returns:
            str: Resolved machine name, or "unknown" when detection fails.
        """
        machine_name = self.config_dict.get("machine")

        if machine_name:
            self.logger.debug("Machine found in configuration file, set to %s", machine_name)
            return machine_name

        self.logger.warning("No machine entry found in configuration file, set to unknown")
        return "unknown"

    @cached_property
    def project(self) -> str | None:
        """
        Name of the active project. Cached automatically on first access.

        The ``project`` key of the configuration file decides whether the installation has the
        project layout: without it (installation predating project support, refused by
        ``get_project_folder``) there is no project, whatever ``AQUA_PROJECT`` says. With it,
        the active project is the first of ``projects``, unless the environment variable
        ``AQUA_PROJECT`` selects another one.

        Returns:
            str | None: Active project name, or None for an installation without project.
        """
        if not self.has_project_layout():
            self.logger.debug("No %s key in %s", PROJECT_KEY, self.config_file)
            return None

        project = os.environ.get(PROJECT_ENV)
        if project:
            self.logger.info("Project set to %s by the %s environment variable", project, PROJECT_ENV)
            return project

        project = self.projects[0] if self.projects else None
        self.logger.debug("Project found in configuration file, set to %s", project)
        return project

    @cached_property
    def projects(self) -> list[str]:
        """
        Installed projects, as listed by the ``project`` key of the configuration file: the active one first.

        Returns:
            list[str]: Installed project names (the key may hold a single name), empty if there is none.
        """
        return to_list(self.config_dict.get(PROJECT_KEY))

    def has_project_layout(self) -> bool:
        """
        Whether the configuration file has the ``project`` key, i.e. the installation has per-project folders.

        The key may be empty (no active project) once every project has been removed.

        Returns:
            bool: False for an installation that predates project support.
        """
        return PROJECT_KEY in self.config_dict

    def get_project_folder(self, name: str) -> str:
        """
        Return the path of a project-scoped configuration folder.

        The path is ``<configdir>/<name>/<project>``. The flat ``<configdir>/<name>`` layout
        of installations predating project support is not supported, and there is no
        fallback from one project to another.

        Args:
            name (str): Folder name, one of ``analysis``, ``collections``.

        Returns:
            str: Path of the folder.

        Raises:
            ValueError: If ``name`` is not a project-scoped folder.
            FileNotFoundError: If no project is active (or the installation predates project support), the project
                is not installed or the folder does not exist.
        """
        if name not in PROJECT_FOLDERS:
            raise ValueError(f"'{name}' is not a project folder, choose among {', '.join(PROJECT_FOLDERS)}")

        if self.project is None:
            if self.has_project_layout():
                raise FileNotFoundError(
                    f"No active project in {self.config_file}: add one with `aqua project add <name>` "
                    "(`aqua install -d` for diagnostics) "
                    "or select an installed one with `aqua project set <name>`"
                )
            raise FileNotFoundError(PRE_PROJECT_MESSAGE.format(config_file=self.config_file))

        self._check_project_installed()
        folder = os.path.join(self.configdir, name, self.project)
        if not os.path.isdir(folder):
            raise FileNotFoundError(f"Cannot find the {name} folder for project '{self.project}' in {folder}")
        return folder

    def get_machine(self) -> str:
        """
        Convenience getter for machine name to maintain backwards compatibility.

        Returns:
            str: Resolved machine name or "unknown".
        """
        return self.machine

    def _check_project_installed(self):
        """Raise FileNotFoundError if the active project, which only ``AQUA_PROJECT`` can set so, is not installed."""
        if self.project is not None and self.project not in self.projects:
            raise FileNotFoundError(
                f"Project '{self.project}' is not installed (installed: {', '.join(self.projects) or 'none'}): "
                f"add it with `aqua project add` (`aqua install -d` for diagnostics), or fix {PROJECT_ENV}"
            )

    def get_layered_folders(self, name: str, project: str | None = None) -> list[str]:
        """
        Return the layers of a layered configuration folder, in reading order.

        The layers are ``<configdir>/<name>/core`` (always), then ``<configdir>/<name>/<project>`` for the active
        (or given) project, and ``<configdir>/<name>/custom``, each only if present. An entry defined
        in more than one layer is an error for the readers: there is no priority between layers.

        Args:
            name (str): Folder name, one of ``fixes``, ``grids``, ``styles``.
            project (str, optional): Project whose layer is read, e.g. one being installed. Defaults to the active
                project, which must be installed.

        Returns:
            list[str]: Paths of the existing layers, core first.

        Raises:
            ValueError: If ``name`` is not a layered folder.
            FileNotFoundError: If the core layer is missing (installation made before the layers), or if the active
                project is not installed (e.g. a wrong ``AQUA_PROJECT``).
        """
        if name not in LAYERED_FOLDERS:
            raise ValueError(f"'{name}' is not a layered folder, choose among {', '.join(LAYERED_FOLDERS)}")

        core = os.path.join(self.configdir, name, CORE_LAYER)
        if not os.path.isdir(core):
            raise FileNotFoundError(
                f"Cannot find {core}: {self.configdir} has the flat {name} folder of an installation made before the "
                f"layers of grids, fixes and styles (core, project, custom). Create it again with `aqua install`, "
                f"after saving your own {name} files, then add them back with `aqua {name} add`"
            )
        if project is None:
            # a wrong AQUA_PROJECT (core and custom included) stops the readers, instead of dropping the project layer
            self._check_project_installed()
            project = self.project
        layers = [project] if project else []
        layers = [os.path.join(self.configdir, name, layer) for layer in [*layers, CUSTOM_LAYER]]
        return [core] + [layer for layer in layers if os.path.isdir(layer)]

    def get_folder(self, name: str) -> str:
        """
        Extract the filenames for the configuration folders

        Args:
            name (str): name of the folder to be extracted

        Returns:
            str: path of the folder
        """
        if name in LAYERED_FOLDERS:
            raise ValueError(f"{name} is read in layers: use get_layered_folders('{name}')")
        config_folder = os.path.join(self.configdir, name)
        if not os.path.exists(config_folder):
            raise FileNotFoundError(f"Cannot find the {name} folder in {self.configdir}")
        return config_folder
