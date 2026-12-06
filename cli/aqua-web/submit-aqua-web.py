#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
AQUA cli tool to submit parallel aqua-web slurm jobs
"""

import argparse
import os
import re
import subprocess
import sys
import uuid
from tempfile import NamedTemporaryFile

from jinja2 import Template
from ruamel.yaml import YAML

from aqua.core.configurer import ConfigContext
from aqua.core.logger import log_configure
from aqua.core.util import format_realization, get_arg


class Submitter:
    """
    Class to submit AQUA jobs to the slurm queue with logging
    """

    def __init__(
        self,
        loglevel="INFO",
        config="config.aqua-web.yaml",
        template=None,
        template_push=None,
        dryrun=False,
        serial=True,
        ensemble=True,
        native=False,
        fresh=False,
        jobname=None,
    ):
        """
        Initialize the Submitter class

        args:
            loglevel: logging level
            config: yaml configuration file base name
            template: jinja template file base name
            template_push: jinja template file base name for push job
            dryrun: perform a dry run (no job submission)
            serial: run in serial mode (no dask cluster will be created)
            ensemble: process ensemble experiments/new folder structure.
            native: use the native AQUA version (default is the container version)
            fresh: use a fresh (new) output directory, do not recycle original one
            jobname: alternative prefix for job name
        """

        if dryrun:
            loglevel = "debug"

        self.logger = log_configure(log_level=loglevel, log_name="aqua-web")

        self.config, self.template, self.template_push = self.find_config_files(config, template, template_push)

        self.jobname = jobname
        self.dryrun = dryrun
        self.serial = serial
        self.native = native
        self.ensemble = ensemble
        if fresh:
            self.fresh = f"/tmp{str(uuid.uuid4())[:13]}"
        else:
            self.fresh = ""

    def is_job_running(self, job_name, username):
        """verify that a job name is not already submitted in the slurm queue"""
        # Run the squeue command to get the list of jobs
        output = subprocess.run(["squeue", "-u", username, "--format", "%j"], capture_output=True, check=True)
        output = output.stdout.decode("utf-8").splitlines()[1:]

        # Parse the output to check if the job name is in the list
        return job_name in output

    def submit_sbatch(self, catalog, model, exp, realization, kind, source=None, dependency=None):
        """
        Submit a sbatch script with basic options

        args:
            catalog: catalog for experiment
            model: model to be processed
            exp: experiment to be processed
            realization: realization to be processed
            kind: kind of the experiment
            source: source to be processed
            dependency: jobid on which dependency of slurm is built

        Return
            jobid
        """

        yaml = YAML(typ="rt")
        with open(self.config, "r", encoding="utf-8") as file:
            definitions = yaml.load(file)

        if realization:
            definitions["realization"] = realization
        else:
            realization = definitions.get("realization", "r1")
        if catalog:
            definitions["catalog"] = catalog
        else:
            catalog = definitions["catalog"]
        if model:
            definitions["model"] = model
        else:
            model = definitions["model"]
        if exp:
            definitions["exp"] = exp
        else:
            exp = definitions["exp"]
        if kind:
            definitions["kind"] = f"-k {kind}"
        else:
            definitions["kind"] = ""
        if source:
            definitions["source"] = source
        else:
            source = definitions["source"]
        if self.serial:
            definitions["serial"] = "--serial"
        else:
            definitions["serial"] = ""
        if self.native:
            definitions["nativeaqua"] = "true"
        else:
            definitions["nativeaqua"] = "false"
        if self.ensemble:
            definitions["ensemble"] = "true"
        else:
            definitions["ensemble"] = "false"

        definitions["fresh"] = self.fresh

        username = definitions["username"]
        if self.jobname:
            jobname = self.jobname
        else:
            jobname = definitions["analysis"].get("jobname", "aqua-web")
        # create identifier for each model-exp-source-var tuple
        full_job_name = jobname + "_" + "_".join([catalog, model, exp, realization, source])
        definitions["job_name"] = full_job_name

        definitions["partition"] = definitions["analysis"]["partition"]
        definitions["nodes"] = definitions["analysis"]["nodes"]
        definitions["ntasks_per_node"] = definitions["analysis"]["ntasks_per_node"]
        definitions["time"] = definitions["analysis"]["time"]
        definitions["memory"] = definitions["analysis"]["memory"]

        definitions["output"] = full_job_name + "_%j.out"
        definitions["error"] = full_job_name + "_%j.err"

        definitions["push"] = "false"

        with open(self.template, "r", encoding="utf-8") as file:
            rendered_job = Template(file.read()).render(definitions)

        with NamedTemporaryFile("w", delete=False) as tempfile:
            tempfile.write(rendered_job)
            job_temp_path = tempfile.name

        if self.dryrun:
            self.logger.debug("SLURM job:\n %s", rendered_job)

        sbatch_cmd = ["sbatch"]

        if dependency is not None:
            sbatch_cmd.append("--dependency=afterany:" + str(dependency))

        sbatch_cmd.append(job_temp_path)
        self.logger.debug("sbatch command: %s", sbatch_cmd)

        if not self.dryrun and self.is_job_running(full_job_name, username):
            self.logger.info("The job %s is already running, will not resubmit", full_job_name)
            return "0"

        if not self.dryrun:
            if self.ensemble:
                self.logger.info("Submitting %s %s %s %s", model, exp, source, realization)
            else:
                self.logger.info("Submitting %s %s %s", model, exp, source)
            result = subprocess.run(sbatch_cmd, capture_output=True, check=True).stdout.decode("utf-8")
            jobid = re.findall(r"\b\d+\b", result)[-1]
            return jobid
        else:
            self.logger.debug("SLURM job name: %s", full_job_name)
            return "0"

    def submit_push(self, jobid_list, listfile):
        """
        Submit a sbatch script for pushing to aqua-web

        Args:
            jobid_list: list of jobids for dependency
            listfile: file with list of experiments or "$model$/$exp" string
        """

        self.logger.info("Creating push job %s", listfile)

        yaml = YAML(typ="rt")
        with open(self.config, "r", encoding="utf-8") as file:
            definitions = yaml.load(file)

        username = definitions["username"]
        full_job_name = definitions.get("jobname", "aqua-web.push")

        definitions["job_name"] = full_job_name
        definitions["output"] = full_job_name + "_%j.out"
        definitions["error"] = full_job_name + "_%j.err"

        definitions["partition"] = definitions["push"]["partition"]
        definitions["nodes"] = definitions["push"]["nodes"]
        definitions["ntasks_per_node"] = definitions["push"]["ntasks_per_node"]
        definitions["time"] = definitions["push"]["time"]
        # default keeps configs without push.memory working; 1 task on debug gets 896M, too little for aqua push
        definitions["memory"] = definitions["push"].get("memory", "8G")

        definitions["push"] = "true"
        definitions["explist"] = listfile
        if self.native:
            definitions["nativeaqua"] = "true"
        else:
            definitions["nativeaqua"] = "false"
        if self.ensemble:
            definitions["ensemble"] = "true"
        else:
            definitions["ensemble"] = "false"

        definitions["fresh"] = self.fresh

        with open(self.template_push, "r", encoding="utf-8") as file:
            rendered_job = Template(file.read()).render(definitions)

        with NamedTemporaryFile("w", delete=False) as tempfile:
            tempfile.write(rendered_job)
            job_temp_path = tempfile.name

        if self.dryrun:
            self.logger.debug("SLURM job:\n %s", rendered_job)

        sbatch_cmd = ["sbatch"]

        sbatch_cmd.append("--dependency=afterany:" + ":".join(jobid_list))

        sbatch_cmd.append(job_temp_path)
        self.logger.debug("sbatch command: %s", sbatch_cmd)

        if not self.dryrun and self.is_job_running(full_job_name, username):
            self.logger.info("The job is %s is already running, will not resubmit", full_job_name)
            return "0"

        if not self.dryrun:
            self.logger.info("Submitting push job")
            result = subprocess.run(sbatch_cmd, capture_output=True, check=True).stdout.decode("utf-8")
            jobid = re.findall(r"\b\d+\b", result)[-1]
            return jobid
        else:
            self.logger.debug("SLURM job name: %s", full_job_name)
            return "0"

    def find_config_files(self, config, template, template_push):
        """
        Find the configuration and template files
        """

        # Find the AQUA config directory
        configurer = ConfigContext()

        script_location = os.path.dirname(os.path.abspath(__file__))
        search_paths = [configurer.get_config_dir(), ".", script_location]

        # If the config file does not exists find it either in the AQUA config dir, the location of the script or here
        if not os.path.isfile(config):
            found_config = False
            for path in search_paths:
                config_path = os.path.join(path, config)
                if os.path.exists(config_path):
                    config = config_path
                    found_config = True
                    break
            if not found_config:
                raise FileNotFoundError(f"Config file '{config}' not found in search paths: {search_paths}")

        yaml = YAML(typ="rt")
        with open(config, "r", encoding="utf-8") as file:
            config_dict = yaml.load(file)

        if template is None:
            template = config_dict.get("analysis", {}).get("template")
        if not template:
            template = "aqua-web.job.j2"

        if template_push is None:
            template_push = config_dict.get("push", {}).get("template")
        if not template_push:
            template_push = "aqua-web.push.job.j2"

        if not os.path.isfile(template):
            found_config = False
            for path in search_paths:
                template_path = os.path.join(path, template)
                if os.path.exists(template_path):
                    template = template_path
                    found_config = True
                    break
            if not found_config:
                raise FileNotFoundError(f"Template file '{config}' not found in search paths: {search_paths}")

        if not os.path.isfile(template_push):
            found_config = False
            for path in search_paths:
                template_push_path = os.path.join(path, template_push)
                if os.path.exists(template_push_path):
                    template_push = template_push_path
                    found_config = True
                    break
            if not found_config:
                raise FileNotFoundError(f"Template file '{template_push}' not found in search paths: {search_paths}")

        self.logger.debug("Using configuration file: %s", config)
        self.logger.debug("Using analysis job template: %s", template)
        self.logger.debug("Using push job template: %s", template_push)
        return config, template, template_push


def parse_arguments(arguments):
    """
    Parse command line arguments
    """

    parser = argparse.ArgumentParser(description="AQUA aqua-web CLI tool to submit parallel diagnostic jobs")

    parser.add_argument("-c", "--config", type=str, help="yaml configuration file")
    parser.add_argument("-m", "--model", type=str, help="model to be processed")
    parser.add_argument("--catalog", type=str, help="catalog for experiment")
    parser.add_argument("-e", "--exp", type=str, help="experiment to be processed")
    parser.add_argument("-k", "--kind", type=str, help="experiment kind to be passed to aqua analysis")
    parser.add_argument("--realization", type=str, help="realization to be processed. If not specified r1 is assumed")
    parser.add_argument(
        "--no-ensemble",
        action="store_false",
        dest="ensemble",
        help="Assume old 3-level folder structure.",
    )
    parser.add_argument("-s", "--source", type=str, help="source to be processed")
    parser.add_argument("--serial", action="store_true", help="run in serial mode (only one core)")
    parser.add_argument("--no-kind", action="store_true", help="use legacy list files with no kind")
    parser.add_argument("-x", "--max", type=int, help="max number of jobs to submit without dependency")
    parser.add_argument("-t", "--template", type=str, help="template jinja file for analysis slurm job")
    parser.add_argument("--template-push", type=str, help="template jinja file for push slurm job")
    parser.add_argument("-d", "--dry", action="store_true", help="perform a dry run (no job submission)")
    parser.add_argument("-l", "--loglevel", type=str, help="logging level")
    parser.add_argument("-p", "--push", action="store_true", help="flag to push to aqua-web")
    parser.add_argument("-j", "--jobname", type=str, help="alternative prefix for job name")
    parser.add_argument(
        "-n", "--native", action="store_true", help="use the native (native) AQUA version (default is the container version)"
    )
    parser.add_argument(
        "-f", "--fresh", action="store_true", help="use a fresh (new) output directory, do not recycle original one"
    )

    # List of experiments is a positional argument
    parser.add_argument("list", nargs="?", type=str, help="list of experiments in format: model, exp, source")

    return parser.parse_args(arguments)


if __name__ == "__main__":
    args = parse_arguments(sys.argv[1:])

    catalog = get_arg(args, "catalog", None)
    model = get_arg(args, "model", None)
    exp = get_arg(args, "exp", None)
    source = get_arg(args, "source", None)
    config = get_arg(args, "config", "config.aqua-web.yaml")
    serial = get_arg(args, "serial", False)
    no_kind = get_arg(args, "no_kind", False)
    listfile = get_arg(args, "list", None)
    dependency = get_arg(args, "max", None)
    dryrun = get_arg(args, "dry", False)
    loglevel = get_arg(args, "loglevel", "info")
    push = get_arg(args, "push", False)
    native = get_arg(args, "native", False)
    fresh = get_arg(args, "fresh", False)
    kind = get_arg(args, "kind", None)
    jobname = get_arg(args, "jobname", None)

    ensemble = args.ensemble  # not get_arg, which would replace the False of --no-ensemble with the default
    realization = get_arg(args, "realization", None)
    if realization:
        realization = format_realization(realization)  # same spelling as the analysis output directory (3 -> r3)
        ensemble = True  # Specifying a realization implies ensemble mode
    elif ensemble and not realization:
        realization = "r1"  # Default realization for ensemble mode

    template = get_arg(args, "template", None)
    template_push = get_arg(args, "template_push", None)

    submitter = Submitter(
        config=config,
        template=template,
        template_push=template_push,
        dryrun=dryrun,
        serial=serial,
        native=native,
        ensemble=ensemble,
        fresh=fresh,
        loglevel=loglevel,
        jobname=jobname,
    )

    if ensemble:
        submitter.logger.debug("Running in ensemble mode")

    count = 0
    parent_job = None
    jobid = None

    jobid_list = []

    if listfile:
        with open(listfile, "r") as file:
            for line in file:
                line = line.strip()
                if not line or line.startswith("#"):
                    continue

                if ensemble:
                    if no_kind:
                        catalog, model, exp, realization, *source = re.split(r",|\s+|\t+", line.strip())
                        kind = None
                    else:
                        catalog, model, exp, realization, kind, *source = re.split(r",|\s+|\t+", line.strip())
                else:
                    if no_kind:
                        catalog, model, exp, *source = re.split(r",|\s+|\t+", line.strip())
                        kind = None
                    else:
                        catalog, model, exp, kind, *source = re.split(r",|\s+|\t+", line.strip())  # split by comma, space, tab

                # Convert source list to string or None
                if len(source) == 0:
                    source = None
                elif len(source) == 1:
                    source = source[0]  # Extract the single source string
                else:
                    source = "_".join(source)  # Join multiple sources with underscore

                if dependency and (count % dependency == 0) and count != 0:
                    submitter.logger.info("Updating parent job to %s", str(jobid))
                    parent_job = str(jobid)

                count = count + 1

                jobid = submitter.submit_sbatch(catalog, model, exp, realization, kind, source=source, dependency=parent_job)
                jobid_list.append(jobid)

        if push:
            submitter.submit_push(jobid_list, listfile)

    else:
        jobid = submitter.submit_sbatch(catalog, model, exp, realization, kind, source=source, dependency=parent_job)
        if push:
            # aqua push needs catalog/model/exp[/realization]: fill what is missing from the config file as the analysis does
            with open(submitter.config, "r", encoding="utf-8") as file:
                defaults = YAML(typ="rt").load(file)
            experiment = [catalog or defaults["catalog"], model or defaults["model"], exp or defaults["exp"]]
            if ensemble:
                experiment.append(realization)
            submitter.submit_push([jobid], "/".join(experiment))
