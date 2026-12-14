#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
AQUA files operations mixin
"""

import os
import shutil
import sys

from aqua.core.configurer.context import CUSTOM_LAYER, LAYERED_FOLDERS
from aqua.core.gridbuilder import GridDeployer
from aqua.core.lock import SafeFileLock
from aqua.core.util import create_folder, dump_yaml, load_multi_yaml, load_yaml


class FilesMixin:
    """Mixin for AQUA file operations"""

    def file_add(self, args):
        """Add a grids, fixes or styles file, as given by the noun of the command

        Args:
            args (argparse.Namespace): arguments from the command line
        """
        # _check_file logs the reason: as for the other nouns, nothing added is a failure
        if not self._check_file(kind=args.command, file=args.file):
            sys.exit(1)
        self._file_add(kind=args.command, file=args.file, link=args.editable)

    def file_list(self, args):
        """List the grids, fixes or styles files read by AQUA, layer by layer: core, active project, custom

        Args:
            args (argparse.Namespace): arguments from the command line
        """
        self._check()
        for folder in self.configurer.get_layered_folders(args.command):
            print(f"AQUA current installed {args.command} in {folder}:")
            self._list_folder(folder)

    def grids_path(self, args):
        """
        Set the grids (and concurrently the weights and areas) paths in the config-aqua.yaml
        This will override the grids paths defined in the individual catalogs

        Args:
            args (argparse.Namespace): arguments from the command line
        """
        self._check()
        grids_path = args.path + "/grids"
        areas_path = args.path + "/areas"
        weights_path = args.path + "/weights"

        self.logger.info(
            "Setting grids path to %s, weights path to %s and areas path to %s", grids_path, weights_path, areas_path
        )

        # Check if the paths exist and if not create them
        for path in [grids_path, areas_path, weights_path]:
            if not os.path.exists(path):
                self.logger.info("Creating path %s", path)
                os.makedirs(path, exist_ok=True)

        filename = os.path.join(self.configpath, self.configfile)
        with SafeFileLock(filename + ".lock", loglevel=self.loglevel):
            cfg = load_yaml(filename)
            path_dict = {"paths": {"grids": grids_path, "areas": areas_path, "weights": weights_path}}

            # If the paths already exist, we just update them
            if "paths" in cfg:
                self.logger.info("Updating existing paths in %s", self.configfile)
                cfg["paths"].update(path_dict["paths"])
            else:
                self.logger.info("Adding new paths to %s", self.configfile)
                cfg["paths"] = path_dict["paths"]

            dump_yaml(filename, cfg)

    def grids_deploy(self, args):
        """
        Deploy the grids selected by the user, which can specify a source_grid_name.

        Since by default every catalog has is own grids folder,
        this utility allows to deploy the grids only if the grids_path method has been
        used to set the grids path in the config-aqua.yaml file.

        Args:
            args (argparse.Namespace): arguments from the command line
        """
        grid_deployer = GridDeployer(loglevel=self.loglevel)
        grid_deployer.deploy(source_grid_name=args.source_grid_name)

    def _file_add(self, kind, file, link=False):
        """Add a personalized file to the fixes/grids/styles folder

        Args:
            kind (str): the kind of file to be added: 'fixes', 'grids' or 'styles'
            file (str): the file to be added
            link (bool): whether to add the file as a link or not
        """

        file = os.path.abspath(file)
        self._check()
        basefile = os.path.basename(file)
        pathfile = os.path.join(self.configpath, kind, CUSTOM_LAYER, basefile)
        if not os.path.exists(pathfile):
            create_folder(os.path.dirname(pathfile))
            if link:
                self.logger.info("Linking %s to %s", file, pathfile)
                os.symlink(file, pathfile)
            else:
                self.logger.info("Installing %s to %s", file, pathfile)
                shutil.copy(file, pathfile)
        else:
            self.logger.error("%s for file %s already installed, or a file with the same name exists", kind, file)
            sys.exit(1)

    def file_remove(self, args):
        """Remove a grids, fixes or styles file, as given by the noun of the command

        Args:
            args (argparse.Namespace): arguments from the command line
        """

        self._check()
        kind = args.command
        file = os.path.basename(args.file)
        pathfile = os.path.join(self.configpath, kind, CUSTOM_LAYER, file)
        # lexists: an editable file whose source is gone is a dangling link, still to be removed
        if os.path.lexists(pathfile):
            self._remove_target(pathfile)
        else:
            self.logger.error("%s file %s is not installed in AQUA, cannot remove it", kind, file)
            sys.exit(1)

    def _check_file(self, kind, file):
        """
        Check if a new file can be added to the custom layer: it must exist (a matplotlib ``.mplstyle`` file for
        styles), and no entry, or style name, may then be defined twice for any installed project.

        Args:
            kind (str): the kind of file to be added: 'fixes', 'grids' or 'styles'
            file (str): the file to be added
        """
        if kind not in LAYERED_FOLDERS:
            raise ValueError(f"Kind must be one of {', '.join(LAYERED_FOLDERS)}")

        self._check()
        if not os.path.isfile(file) or (kind == "styles" and not file.endswith(".mplstyle")):
            self.logger.error("%s is not a valid %s file!", file, "matplotlib style (.mplstyle)" if kind == "styles" else kind)
            return False
        errors = self._layer_clashes(kind=kind, file=file)
        for error in errors:
            self.logger.error("Cannot add %s: %s", file, error)
        return not errors

    def _layer_clashes(self, projects=None, kind=None, file=None):
        """What reading grids, fixes and styles would refuse: entries (or style files) defined in more than one layer.

        Args:
            projects (list, optional): projects whose layer is read in turn; default: every installed one, or none.
            kind (str, optional): layered folder where ``file`` is added to the custom layer.
            file (str, optional): a file about to be added.

        Returns:
            list: one error message per folder and project
        """
        errors = []
        for project in projects if projects is not None else self._installed_projects() or [None]:
            for folder in LAYERED_FOLDERS:
                try:
                    layers = self.configurer.get_layered_folders(folder, project=project)
                except FileNotFoundError as e:  # an installation made before the layers
                    errors.append(str(e))
                    continue
                new = [file] if file and folder == kind else []
                if folder == "styles":
                    names = [os.path.basename(f) for f in new]
                    names += [name for layer in layers for name in os.listdir(layer) if name.endswith(".mplstyle")]
                    twice = sorted({name for name in names if names.count(name) > 1})
                    error = f"style {', '.join(twice)} defined in more than one layer" if twice else None
                else:
                    try:
                        load_multi_yaml(folder_path=layers, filenames=new or None, check_duplicates=True)
                        error = None
                    except Exception as e:  # a duplicated entry, or a file that cannot be merged
                        error = str(e)
                if error:
                    errors.append(f"{folder}{f' with project {project}' if project else ''}: {error}")
        return errors

    def _exit_on_layer_clashes(self, what, **kwargs):
        """Exit with the errors of ``_layer_clashes``, if any, each prefixed by ``what``."""
        errors = self._layer_clashes(**kwargs)
        for error in errors:
            self.logger.error("%s: %s", what, error)
        if errors:
            sys.exit(1)
