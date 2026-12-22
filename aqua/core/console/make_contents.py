#!/usr/bin/env python

# This script creates content.yaml and content.json files for each experiment in the content/png directory.

import argparse
import json
import os
import sys
import xml.etree.ElementTree as ET
from fnmatch import fnmatch

import yaml
from PIL import Image
from pypdf import PdfReader

from aqua.core.logger import log_configure
from aqua.core.util import to_list


def deep_merge_dicts(d1, d2):
    """
    Merge two dictionaries modifying the first one.
    Values are assumed to be either dictionaries or lists.
    """

    for key, val in d2.items():
        if key not in d1:
            d1[key] = val
        else:
            if isinstance(d1[key], dict) and isinstance(val, dict):
                deep_merge_dicts(d1[key], val)
            elif isinstance(d1[key], list):
                # Ensure val behaves like a list
                items = val if isinstance(val, list) else [val]
                for item in items:
                    if item not in d1[key]:
                        d1[key].append(item)
            else:
                d1[key] = val


def convert_to_new_structure(data):
    """
    Converts the experiments dictionary from a 3-level structure (list of experiments)
    to a 4-level structure (dictionary of experiments with a list of realizations).
    If the structure is already 4-level, it remains unchanged.
    """
    if data:
        for catalog, models in data.items():
            if isinstance(models, dict):
                for model, experiments in models.items():
                    if isinstance(experiments, list):
                        # Old structure found: {model: [exp1, exp2]}
                        new_experiments_dict = {exp: ["r1"] for exp in experiments}
                        # Replace the list with the new dictionary
                        models[model] = new_experiments_dict
    return data


def has_valid_key(d, key):
    return key in d and d[key] is not None


def is_excluded(path, exclude):
    """Tell if a figure path matches any pattern of the ``exclude`` list (or single pattern) of the grouping config."""
    return any(fnmatch(path, f"*{pattern}*") for pattern in to_list(exclude))


def make_content(
    catalog,
    model,
    exp,
    realization,
    diagnostics,
    config_experiments,
    force,
    content_dir=".",
    loglevel="WARNING",
    exclude=None,
):
    """
    Create content.yaml and content.json files for a specific experiment.

    Args:
        catalog (str): The catalog name
        model (str): The model name
        exp (str): The experiment name
        realization (str): The realization name (optional, can be None)
        diagnostics (dict): A dictionary of diagnostics and their groupings
        config_experiments (dict): A dictionary of experiment descriptions
        force (bool): Create content.yaml and content.json even if they exist already
        content_dir (str or path-like): Directory containing experiment folders, defaulting to the current directory.
        loglevel (str): AQUA logging level. Defaults to WARNING.
        exclude (list[str], optional): Figure path patterns left out of the content. Defaults to None.
    """
    logger = log_configure(log_level=loglevel, log_name="make_contents")

    # All figure formats share the index one level above their content directories.
    content_dir = os.fspath(content_dir)
    experiments_file = os.path.join(content_dir, "..", "experiments.yaml")
    if not os.path.exists(experiments_file):
        if realization:
            experiments = {catalog: {model: {exp: [realization]}}}
        else:
            experiments = {catalog: {model: [exp]}}
    else:
        with open(experiments_file) as file:
            experiments = yaml.safe_load(file)

        if realization:
            add = {catalog: {model: {exp: [realization]}}}
            experiments = convert_to_new_structure(experiments)  # Convert to new structure if necessary
        else:
            add = {catalog: {model: [exp]}}

        deep_merge_dicts(experiments, add)

    # Place the file at the "./contents" level
    with open(experiments_file, "w") as file:
        yaml.dump(experiments, file, default_flow_style=False)

    # Make content.yaml/json

    path = os.path.join(catalog, model, exp)
    if realization:
        path = os.path.join(path, realization)

    experiment_dir = os.path.join(content_dir, path)
    if (
        not os.path.exists(os.path.join(experiment_dir, "content.yaml"))
        or not os.path.exists(os.path.join(experiment_dir, "content.json"))
        or force
    ):
        logger.debug("Generating content files for %s (force=%s)", path, force)

        experiment_file = os.path.join(experiment_dir, "experiment.yaml")
        if os.path.exists(experiment_file):
            logger.debug("Found experiment.yaml for %s", path)
            with open(experiment_file) as file:
                experiment = yaml.safe_load(file)

                # Older experiment files nest display fields under dashboard.
                if "dashboard" in experiment:
                    experiment.update(experiment.pop("dashboard"))

                # rename legacy keys
                if "exp" in experiment:
                    experiment["experiment"] = experiment.pop("exp")
                if "expver" in experiment:
                    experiment["expid"] = experiment.pop("expver")
                if "resolution" in experiment:
                    experiment["resolution_id"] = experiment.pop("resolution")

                # Build title based on resolution and expid if available
                if has_valid_key(experiment, "menu"):
                    experiment["title"] = experiment["menu"]
                else:
                    experiment["title"] = exp

                info_parts = []
                if has_valid_key(experiment, "resolution_id"):
                    info_parts.append(experiment["resolution_id"])
                if has_valid_key(experiment, "expid"):
                    info_parts.append(experiment["expid"])
                if info_parts:
                    experiment["title"] += f" ({','.join(info_parts)})"
                # If realization is already specified in experiment.yaml, keep it.
                if not has_valid_key(experiment, "realization"):
                    experiment["realization"] = realization if realization else "r1"

        else:
            # No experiment file. Check if some info is still in the config.yaml (legacy, will be removed)
            logger.warning("No experiment.yaml found for %s. Using legacy info from config.", path)
            exp_metadata = config_experiments.get(f"{catalog}_{model}_{exp}")
            experiment = {"catalog": catalog, "model": model, "experiment": exp}
            # Default realization if not specified, does not harm
            experiment["realization"] = realization if realization else "r1"

            if exp_metadata:
                experiment["title"] = exp_metadata.get("title", f"{exp}")
                experiment["description"] = exp_metadata.get("description", "")
                experiment["note"] = exp_metadata.get("note", "")

        if "title" in experiment:  # Duplicate to future proof (ultimately we want to switch to 'label')
            experiment["label"] = experiment["title"]

        # Retrieve the date of the latest commit
        infile = os.path.join(experiment_dir, "last_update.txt")
        if os.path.exists(infile):
            with open(infile) as file:
                experiment["last_update"] = file.read().strip()
        else:
            logger.debug("File %s not found.", infile)

        content = {}
        content["experiment"] = experiment

        filename_list = []
        properties = {}

        for fn in os.listdir(experiment_dir):
            if realization:
                fn_line = f"{catalog}/{model}/{exp}/{realization}/{fn}"
            else:
                fn_line = f"{catalog}/{model}/{exp}/{fn}"
            if is_excluded(fn_line, exclude):
                logger.debug("Excluding %s", fn_line)
                continue

            if fn.endswith(".png"):
                with Image.open(os.path.join(experiment_dir, fn)) as img:
                    metadata = img.info
                properties[fn_line] = metadata
                filename_list.append(fn_line)
            elif fn.endswith(".pdf"):
                with PdfReader(os.path.join(experiment_dir, fn)) as pdf_reader:
                    metadata = pdf_reader.metadata
                properties[fn_line] = metadata
                filename_list.append(fn_line)
            elif fn.endswith(".svg"):
                root = ET.parse(os.path.join(experiment_dir, fn)).getroot()
                # SVG elements use the XML namespace, including desc.
                desc = root.find("{http://www.w3.org/2000/svg}desc")
                metadata = {}
                if desc is not None and desc.text:
                    for line in desc.text.strip().split("\n"):
                        if ": " in line:
                            key, value = line.split(": ", 1)
                            metadata[key] = value
                properties[fn_line] = metadata
                filename_list.append(fn_line)

        grouping = {}
        for key, val in diagnostics.items():
            if isinstance(val, list):
                grouping[key] = [fn for fn in filename_list for v in val if fnmatch(fn, f"*{v}*")]
            else:
                grouping[key] = [fn for fn in filename_list if fnmatch(fn, f"*{val}*")]

        # Add other diagnostics to the grouping
        diagnostics_vals = []
        for key, val in diagnostics.items():
            if isinstance(val, str):
                diagnostics_vals.append(val)
            elif isinstance(val, list):
                diagnostics_vals.extend(val)

        other_group = [fn for fn in filename_list if all(not fnmatch(fn, f"*{val}*") for val in diagnostics_vals)]
        if other_group:
            grouping["Other diagnostics"] = other_group

        content["files"] = {}
        content["diagnostics"] = []
        for key, val in grouping.items():
            if val:
                content["diagnostics"].append(key)
            for v in val:
                content["files"][v] = {"grouping": str(key)}
                prop = properties.get(v, {})
                if prop:
                    for kk, vv in prop.items():
                        # PDF metadata keys start with /; normalize keys for content files.
                        keystr = str(kk).lstrip("/").lower()
                        content["files"][v][keystr] = str(vv)

        with open(os.path.join(experiment_dir, "content.yaml"), "w") as file:
            yaml.dump(content, file, default_style='"')
        logger.debug("Successfully wrote %s/content.yaml", path)

        # Convert content to JSON
        content_json = json.dumps(content, indent=4)

        # Write content JSON to file
        with open(os.path.join(experiment_dir, "content.json"), "w") as file:
            file.write(content_json)
        logger.debug("Successfully wrote %s/content.json", path)

    else:
        logger.info("Content files for %s already exist. Skipping. Use --force to overwrite.", path)


def main(force=False, experiment=None, configfile="config.yaml", ensemble=True, loglevel="WARNING", format="png", root="."):
    """
    Main function to create content.yaml and content.json files for each experiment in the content/png directory.

    Args:
        force (bool): Create content.yaml and content.json even if they exist already
        ensemble (bool): If True, assumes a new structure with 4 levels (catalog/model/experiment/realization).
        experiment (str): Specific experiment for which to create content (in format "$catalog/$model/$experiment")
        configfile (str): Alternate confg file path (default "config.yaml" - used by aqua-web)
        loglevel (str): The logging level to use (e.g., 'WARNING', 'DEBUG'). Defaults to WARNING.
        format (str): Image format subdirectory to process.
        root (str or path-like): Root of the content directory. Defaults to the current directory.
    """

    logger = log_configure(log_level=loglevel, log_name="make_contents")

    try:
        with open(configfile, "r") as file:
            config = yaml.safe_load(file)
    except FileNotFoundError as exc:
        raise FileNotFoundError(f"Configuration file not found: {configfile}") from exc

    content_dir = os.path.join(root, "content", format)
    logger.info(
        "Generating %s content for %s in %s",
        format,
        experiment or "all experiments",
        content_dir,
    )

    diagnostics = config.get("diagnostics", {})
    if not diagnostics:
        logger.warning("No 'diagnostics' section found in config file.")
    config_experiments = config.get("experiments", {})
    exclude = config.get("exclude", [])

    if experiment:
        parts = experiment.split("/")

        if len(parts) == 3:
            catalog, model, exp = parts
            realization = None
        elif len(parts) == 4:
            catalog, model, exp, realization = parts
        else:
            raise ValueError("Experiment must be in the format $catalog/$model/$experiment[/realization]")

        make_content(
            catalog,
            model,
            exp,
            realization,
            diagnostics,
            config_experiments,
            force,
            content_dir,
            loglevel=loglevel,
            exclude=exclude,
        )
    else:  # run through all subdirs
        experiments_file = os.path.join(os.path.dirname(content_dir), "experiments.yaml")
        if os.path.exists(experiments_file):  # Let's start fresh
            logger.info("Removing existing experiments.yaml to start fresh.")
            os.unlink(experiments_file)

        for catalog in os.listdir(content_dir):
            catalog_path = os.path.join(content_dir, catalog)
            if not os.path.isdir(catalog_path):
                continue
            logger.debug("Scanning catalog: %s", catalog)
            for model in os.listdir(catalog_path):
                model_path = os.path.join(catalog_path, model)
                if not os.path.isdir(model_path):
                    continue
                logger.debug("Scanning model: %s", model)
                for exp in os.listdir(model_path):
                    exp_path = os.path.join(model_path, exp)
                    if not os.path.isdir(exp_path):
                        continue
                    logger.debug("Scanning experiment: %s", exp)

                    if ensemble:  # If new structure, iterate through 4 levels
                        for realization in os.listdir(exp_path):
                            realization_path = os.path.join(exp_path, realization)
                            if not os.path.isdir(realization_path):
                                continue
                            logger.debug("Processing ensemble member: %s/%s/%s/%s", catalog, model, exp, realization)
                            make_content(
                                catalog,
                                model,
                                exp,
                                realization,
                                diagnostics,
                                config_experiments,
                                force,
                                content_dir,
                                loglevel=loglevel,
                                exclude=exclude,
                            )
                    else:
                        logger.debug("Processing experiment: %s/%s/%s", catalog, model, exp)
                        make_content(
                            catalog,
                            model,
                            exp,
                            None,
                            diagnostics,
                            config_experiments,
                            force,
                            content_dir,
                            loglevel=loglevel,
                            exclude=exclude,
                        )


def parse_arguments(arguments):
    """
    Parse command line arguments
    """

    parser = argparse.ArgumentParser(
        description="Create content.yaml and content.json files for each experiment in the content/<format> directory."
    )

    parser.add_argument(
        "-n",
        "--no-ensemble",
        action="store_false",
        dest="ensemble",
        help=(
            "When processing all subdirectories, revert to old structure with 3 levels "
            "(catalog/model/experiment) instead of default 4 levels "
            "(catalog/model/experiment/realization)."
        ),
    )
    parser.add_argument(
        "-f", "--force", action="store_true", help="Create content.yaml and content.json even if they exist already"
    )
    parser.add_argument(
        "-e",
        "--experiment",
        type=str,
        help=(
            "Specific experiment for which to create content in "
            "format $catalog/$model/$experiment/$realization. Realization is optional."
        ),
    )
    parser.add_argument("-c", "--config", type=str, default="config.yaml", help="Alternate config file")
    parser.add_argument(
        "-l",
        "--loglevel",
        type=str,
        default="WARNING",
        help="Set the logging level (e.g., DEBUG, INFO, WARNING). Default is WARNING.",
    )
    parser.add_argument(
        "--format", type=str, default="png", help="Input data formats to work on (png, pdf or svg). Default: png"
    )

    return parser.parse_args(arguments)


def cli_main(argv=None):
    """Run content generation from its standalone script."""
    args = parse_arguments(sys.argv[1:] if argv is None else argv)
    try:
        main(
            force=args.force,
            experiment=args.experiment,
            configfile=args.config,
            ensemble=args.ensemble,
            loglevel=args.loglevel,
            format=args.format,
        )
    except (FileNotFoundError, ValueError) as exc:
        logger = log_configure(log_level=args.loglevel, log_name="make_contents")
        logger.error("Content generation failed: %s", exc)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(cli_main())
