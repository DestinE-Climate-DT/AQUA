"""
DROP (Data Reduction OPerator) class

This class provides comprehensive data processing capabilities for climate datasets,
including regridding, temporal averaging, regional extraction.
It handles multiple file formats and uses Dask for parallel processing of large datasets.

Main features:
- Regridding to arbitrary resolutions
- Temporal resampling with various statistics (mean, std, max, min, sum)
- Regional data extraction
- Automatic catalog entry generation
- Parallel processing with Dask
- Memory-efficient chunked processing
"""

import os
import re
import shutil
from time import time

import dask
import pandas as pd

from aqua.core.configurer import ConfigContext
from aqua.core.daskcluster import DaskCluster
from aqua.core.default import DEFAULT_DROP_CHUNK_TARGET, DEFAULT_DROP_GRID
from aqua.core.lock import SafeFileLock
from aqua.core.logger import log_configure, log_history
from aqua.core.reader import Reader
from aqua.core.timstat import TimStat
from aqua.core.util import dump_yaml, load_yaml
from aqua.core.util.io_util import create_folder
from aqua.core.util.string import generate_random_string

from .catalog_entry_builder import CatalogEntryBuilder
from .drop_util import move_tmp_files
from .drop_writer_icechunk import IcechunkWriter
from .drop_writer_netcdf import NetCDFWriter
from .drop_writer_zarr import ZarrWriter

# available statistics are synchronized with the TimStat class
available_stats = TimStat().available_stats


class Drop:
    """
    Class to generate DROP outputs at required frequency/resolution
    """

    @property
    def dask(self):
        """Check if dask is needed"""
        return self.nworkers > 1

    def __init__(
        self,
        catalog=None,
        model=None,
        exp=None,
        source=None,
        var=None,
        configdir=None,
        resolution=None,
        frequency=None,
        fix=True,
        startdate=None,
        enddate=None,
        level=None,
        outdir=None,
        tmpdir=None,
        nworkers=1,
        nthreads=1,
        loglevel=None,
        region=None,
        drop=False,
        overwrite=False,
        definitive=False,
        validate_existing=True,
        performance_reporting=False,
        rebuild=False,
        regrid_first=False,
        exclude_incomplete=False,
        stat="mean",
        stat_kwargs={},
        compact="xarray",
        engine="gsv",
        output_format="netcdf",
        chunk_target=DEFAULT_DROP_CHUNK_TARGET,
        **kwargs,
    ):
        """
        Initialize the DROP class

        Args:
            catalog (string):        The catalog you want to read. If None, guessed by the reader.
            model (string):          The model name from the catalog
            exp (string):            The experiment name from the catalog
            source (string):         The sourceid name from the catalog
            var (str, list):         Variable(s) to be processed and archived.
            resolution (string):     The target resolution for the DROP output. If None,
                                     no regridding is performed.
            frequency (string,opt):  The target frequency for averaging the
                                     DROP output, if no frequency is specified,
                                     no time average is performed
            fix (bool, opt):         True to fix the data, default is True
            startdate (string,opt): Start date for the data to be processed,
                                     format YYYYMMDD, default is None
            enddate (string,opt):   End date for the data to be processed,
                                     format YYYYMMDD, default is None
            level (int, float, or list, opt): Level(s) to be processed, default is None (all levels)
            outdir (string):         Where the DROP output is stored.
            tmpdir (string):         Where to store temporary files,
                                     default is None.
                                     Necessary for dask.distributed
            configdir (string):      Configuration directory where the catalog
                                     are found
            nworkers (int, opt):     Number of workers to use. default is 1
            nthreads (int, opt):     Number of threads per worker to use. default is 1
            loglevel (string, opt):  Logging level
            region (dict, opt):      Region to be processed, default is None,
                                     meaning 'global'.
                                     Requires 'name' (str), 'lon' (list) and 'lat' (list)
            drop (bool, opt):        Drop the missing values in the region selection. Default is False
            overwrite (bool, opt):   True to overwrite existing files, default is False
            definitive (bool, opt):  True to create the output file,
                                     False to just explore the reader
                                     operations, default is False
            validate_existing (bool, opt): True to validate existing output files before skipping them,
                                     invalid ones are regenerated (only reported in a dry run). Default is True.
            performance_reporting (bool, opt): True to save an html report of the
                                               dask usage, default is False. This will run a single month
                                               to collect the performance data.
            exclude_incomplete (bool,opt)   : True to remove incomplete chunk
                                            when averaging, default is false.
            rebuild (bool, opt):     Rebuild the weights when calling the reader
            regrid_first (bool, opt): If True, perform regridding before applying time statistics.
                                       Useful when time-statistics can remove spatial coords.
            stat (string, opt):      Statistic to compute. Can be 'mean', 'std', 'max', 'min', 'sum' or 'histogram'.
                Default is 'mean'.
            stat_kwargs (dict, opt):  kwargs to be sent to the statistic function, as 'bins' for histogram.
                Default is empty dict.
            compact (string, opt):   Compact data into yearly files. NetCDF supports "xarray" or "cdo";
                                     Zarr supports "xarray" only. If set to None, no compacting is performed.
                                     Default is "xarray"
            engine (string, opt):    Engine to be used by the Reader. Default is 'gsv'.
            output_format (string, opt): Output format: 'netcdf', 'zarr' or 'icechunk'.
                                         Default is 'netcdf'. When set to 'icechunk',
                                         catalog entry generation is skipped.
            chunk_target (str, opt): Target size of the read chunks defined in a new catalog
                                     entry, e.g. '128MiB' or '0.2GiB', or 'auto' for Dask auto chunking.
                                     Existing entries are not modified. For zarr output it also sets the
                                     size of the shards on disk, so that each read chunk is one shard.
                                     Default is DEFAULT_DROP_CHUNK_TARGET ('128MiB').
            **kwargs:                kwargs to be sent to the Reader, as 'zoom' or 'realization'
        """

        # Check mandatory parameters
        self.catalog = self._require_param(catalog, "catalog")
        self.model = self._require_param(model, "model")
        self.exp = self._require_param(exp, "experiment")
        self.source = self._require_param(source, "source")
        self.var = self._require_param(var, "variable string or list.")

        # General settings
        self.engine = engine
        self.logger = log_configure(loglevel, "DROP")
        self.loglevel = loglevel

        # save parameters
        self.resolution = resolution
        self.frequency = frequency
        self.overwrite = overwrite
        self.exclude_incomplete = exclude_incomplete
        self.definitive = definitive
        self.validate_existing = validate_existing
        self.nworkers = int(nworkers)
        self.nthreads = int(nthreads)
        self.rebuild = rebuild
        self.kwargs = kwargs
        self.fix = fix

        # configure retrieve parameters
        self.startdate = startdate
        self.enddate = enddate
        self._validate_date(startdate, enddate)
        self.level = level

        # configure statistics
        self.stat = stat
        if self.stat not in available_stats:
            raise ValueError(f"Please specify a valid statistic: {available_stats}.")
        if not isinstance(stat_kwargs, dict):
            raise TypeError("stat_kwargs must be a dictionary.")
        self.stat_kwargs = stat_kwargs

        # configure regional selection
        self._configure_region(region, drop)

        # Validate and set outdir early (needed by other validations)
        if outdir is None:
            raise KeyError("Please specify outdir.")
        self.basedir = outdir

        # configure output format and compacting
        self.output_format = output_format
        self.compact = compact
        self.chunk_target = chunk_target

        # whether to regrid before time statistics
        self.regrid_first = regrid_first

        # validate parameters and raise errors if needed
        self._issue_info_raise()

        # print some info about the settings
        self._issue_info_warning()

        # configure tmpdir
        self.tmpdir = self._configure_tmpdir(tmpdir, self.basedir)
        configpath = ConfigContext(configdir=configdir)
        self.configdir = configpath.get_config_dir()

        # get default grids
        core_grids = configpath.get_layered_folders("grids")[0]
        self.default_grids = load_yaml(os.path.join(core_grids, "default.yaml"))

        # add the performance report
        self.performance_reporting = performance_reporting

        # Create output folders
        self.catbuilder = CatalogEntryBuilder(
            catalog=self.catalog,
            model=self.model,
            exp=self.exp,
            resolution=self.resolution,
            frequency=self.frequency,
            region=self.region_name,
            stat=self.stat,
            loglevel=self.loglevel,
            **self.kwargs,
        )
        # Create output path builder from the catalog entry builder
        self.outbuilder = self.catbuilder.opt
        self.outdir = os.path.join(self.basedir, self.outbuilder.build_directory())

        create_folder(self.outdir, loglevel=self.loglevel)
        create_folder(self.tmpdir, loglevel=self.loglevel)

        # Initialize variables used by methods
        self.data = None
        self.dask_cluster = DaskCluster(loglevel=loglevel)
        self.reader = None

        # Initialize writer (dask_client will be set later if needed)
        self._set_writer()

        # for data reading from FDB

        # stats file written in basedir (timestamped, with run details to avoid overwrites)
        _ts = pd.Timestamp.now().strftime("%Y%m%d_%H%M%S")
        self.stats_file = os.path.join(
            self.basedir,
            f"drop_stats_{self.catalog}_{self.model}_{self.exp}_{self.source}_{output_format}_{_ts}.txt",
        )

    @staticmethod
    def _require_param(param, name, msg=None):
        if param is not None:
            return param
        raise KeyError(msg or f"Please specify {name}.")

    @staticmethod
    def _validate_date(startdate, enddate):
        """Validate date format for startdate and enddate"""

        if startdate is not None:
            try:
                pd.to_datetime(startdate)
            except (ValueError, TypeError):
                raise ValueError("startdate must be a valid date string (YYYY-MM-DD or YYYYMMDD)")

        if enddate is not None:
            try:
                pd.to_datetime(enddate)
            except (ValueError, TypeError):
                raise ValueError("enddate must be a valid date string (YYYY-MM-DD or YYYYMMDD)")

    def _issue_info_warning(self):
        """
        Print information about the DROP settings
        """

        if self.startdate is not None or self.enddate is not None:
            self.logger.info("startdate is %s, enddate is %s", self.startdate, self.enddate)
            self.logger.info("startdate or enddate are set, please be sure to process one experiment at the time.")

        if self.level is not None:
            self.logger.info("Level(s) to be processed: %s", self.level)

        if not self.frequency:
            self.logger.info("Frequency not specified, no time averaging will be performed.")
        else:
            self.logger.info("Frequency: %s", self.frequency)

        if self.overwrite:
            self.logger.warning("File will be overwritten if already existing.")

        if self.exclude_incomplete:
            self.logger.info("Exclude incomplete for time averaging activated!")

        if not self.definitive:
            self.logger.warning("IMPORTANT: no file will be created, this is a dry run")

        if self.dask:
            self.logger.info(
                "Running dask.distributed with %s workers and %s threads per worker", self.nworkers, self.nthreads
            )

        if self.rebuild:
            self.logger.info("rebuild=True! DROP will rebuild weights and areas!")

        self.logger.info("Variable(s) to be processed: %s", self.var)
        self.logger.info("Fixing data: %s", self.fix)
        self.logger.info("Resolution: %s", self.resolution)
        self.logger.info("Statistic to be computed: %s", self.stat)
        if self.regrid_first:
            self.logger.info("Regrid before time statistics: True")
        if self.stat_kwargs is not None and self.stat_kwargs != {}:
            self.logger.info("Additional kwargs for the statistic: %s", self.stat_kwargs)
        self.logger.info("Domain selection: %s", self.region_name)

    def _issue_info_raise(self):
        """
        Validate parameters and raise errors if invalid
        """
        # Validate output format
        if self.output_format not in ["netcdf", "zarr", "icechunk"]:
            raise ValueError("output_format must be 'netcdf', 'zarr' or 'icechunk'")

        # Validate compact method
        if self.output_format == "zarr" and self.compact not in ["xarray", None]:
            self.logger.error("Invalid compact option '%s' for zarr output; disabling compaction.", self.compact)
            self.compact = None
        elif self.compact not in ["xarray", "cdo", None]:
            raise KeyError("Please specify a valid compact method: xarray, cdo or None.")

        # Zarr/icechunk do not support post-write compact (they write in-place)
        if self.output_format == "icechunk":
            if self.compact is not None:
                self.logger.warning("compact option ignored for %s output", self.output_format)
                self.compact = None

    def _configure_tmpdir(self, tmpdir, outdir):
        """
        Configure temporary directory for intermediate files

        Args:
            tmpdir: User-specified tmpdir or None
            outdir: Output directory

        Returns:
            str: Configured tmpdir path with random suffix
        """
        if tmpdir is None:
            self.logger.warning("No tmpdir specified, will use outdir/tmp")
            tmpdir = os.path.join(outdir, "tmp")

        # Add random suffix to avoid conflicts
        return os.path.join(tmpdir, f"DROP_{generate_random_string(10)}")

    def _configure_region(self, region, drop):
        """Configure the region for regional selection, and the drop option"""

        if region is not None:
            self.region = region
            if self.region["name"] is None:
                raise KeyError("Please specify name in region.")
            if self.region["lon"] is None and self.region["lat"] is None:
                raise KeyError(f"Please specify at least one between lat and lon for {region['name']}.")
            self.region_name = self.region["name"]
            self.logger.info(
                "Regional selection active! region: %s, lon: %s and lat: %s...",
                self.region["name"],
                self.region["lon"],
                self.region["lat"],
            )
            self.drop = drop if self.region.get("drop") is None else self.region["drop"]
        else:
            self.region = None
            self.region_name = None
            self.drop = drop

    def retrieve(self):
        """
        Retrieve data from the catalog
        """

        # Initialize the reader
        self.reader = Reader(
            model=self.model,
            exp=self.exp,
            source=self.source,
            regrid=self.resolution if self.resolution != "native" else None,
            catalog=self.catalog,
            loglevel=self.loglevel,
            rebuild=self.rebuild,
            startdate=self.startdate,
            enddate=self.enddate,
            fix=self.fix,
            engine=self.engine,
            **self.kwargs,
        )

        self.logger.info("Accessing catalog for %s-%s-%s...", self.model, self.exp, self.source)

        if self.catalog is None:
            self.logger.info("Assuming catalog from the reader so that is %s", self.reader.catalog)
            self.catalog = self.reader.catalog

        self.logger.info("Retrieving data...")
        self.data = self.reader.retrieve(var=self.var, level=self.level)

        self.logger.debug(self.data)

    def drop_generator(self):
        """
        Generate DROP output
        """
        self.logger.info("Generating DROP output...")

        # Set up dask cluster if parallel execution
        if self.dask:  # self.nworkers > 1
            self.dask_cluster.setup(nworkers=self.nworkers, nthreads=self.nthreads, tmpdir=self.tmpdir)
            self.dask_cluster.activate_client()
        else:
            dask.config.set(scheduler="synchronous")

        # Write stats file header
        self._write_stats_header()

        if isinstance(self.var, list):
            for var in self.var:
                self._write_var(var)

        else:  # Only one variable
            self._write_var(self.var)

        self.logger.info("Move tmp files from %s to output directory %s", self.tmpdir, self.outdir)
        # Move temporary files to output directory
        move_tmp_files(self.tmpdir, self.outdir)

        # Cleaning
        self.data.close()
        if self.dask_cluster.client_active:
            self.dask_cluster.close()
        self._remove_tmpdir()

        self.logger.info("Finished generating DROP output.")

    def _define_source_grid_name(self):
        """
        Define the source grid name of a new catalog entry based on the resolution:

        - global r050 data: DEFAULT_DROP_GRID (lon-lat-r050-skipna, unless overridden in config-aqua.yaml);
        - other global data: the lon-lat-<resolution>-skipna grid file if defined (e.g. lon-lat-r100-skipna);
        - regular lon-lat grids (rNxM, given directly or through default.yaml, e.g. r200: r180x90),
          regional subsets included: lon-lat-skipna, grid read from the data;
        - native: the grid of the original source;
        - any other grid (e.g. F256, hpz7-nested): the resolution itself.
        """
        if self.region is None:
            if self.resolution == "r050":
                return DEFAULT_DROP_GRID
            # global data with their own grid file, regridded with skipna (e.g. lon-lat-r100-skipna)
            lonlat_grid = f"lon-lat-{self.resolution}-skipna"
            if lonlat_grid in self.default_grids["grids"]:
                return lonlat_grid

        # Definition of the resolution in default.yaml: a CDO grid string for the shortcuts (e.g. r200: r180x90),
        # a dictionary for the AQUA grids (e.g. lon-lat-r100). A resolution not defined there is kept as it is:
        # a CDO grid (e.g. r360x180, F256) or a grid of another grids file (e.g. hpz7-nested).
        grid_definition = self.default_grids["grids"].get(self.resolution, self.resolution)

        # Regular lon-lat CDO grid, r<nlon>x<nlat>: the grid is read from the data, which works for regional subsets too
        if isinstance(grid_definition, str) and re.fullmatch(r"r\d+x\d+", grid_definition):
            return "lon-lat-skipna"

        # Native data keep the grid of the original source, known only after retrieve()
        if self.resolution == "native":
            try:
                return self.reader.src_grid_name
            except AttributeError:
                self.logger.warning("No reader available to get the native grid, source grid name set to False")
                return False

        # Any other grid (e.g. F256 or hpz7-nested): its own name
        return self.resolution

    def create_catalog_entry(self):
        """
        Create an entry in the catalog for DROP
        """
        # find the catalog of my experiment and load it
        catalogfile = os.path.join(self.configdir, "catalogs", self.catalog, "catalog", self.model, self.exp + ".yaml")

        with SafeFileLock(catalogfile + ".lock", loglevel=self.loglevel):
            cat_file = load_yaml(catalogfile)

            # define the entry name
            entry_name = self.catbuilder.create_entry_name(output_format=self.output_format)
            sgn = self._define_source_grid_name()

            if entry_name in cat_file["sources"]:
                catblock = cat_file["sources"][entry_name]
            else:
                catblock = None

            block = self.catbuilder.create_entry_details(
                basedir=self.basedir,
                catblock=catblock,
                output_format=self.output_format,
                source_grid_name=sgn,
                chunk_target=self.chunk_target,
            )

            cat_file["sources"][entry_name] = block

            # dump the update file
            dump_yaml(outfile=catalogfile, cfg=cat_file)

    def _set_writer(self):
        """
        Initialize the appropriate writer based on output_format.
        """
        if self.output_format == "netcdf":
            self.writer = NetCDFWriter(
                tmpdir=self.tmpdir,
                outdir=self.outdir,
                compact=self.compact,
                filename_builder=self.outbuilder,
                loglevel=self.loglevel,
            )
            self.logger.info("Using NetCDF writer")
        elif self.output_format == "zarr":
            self.writer = ZarrWriter(
                tmpdir=self.tmpdir,
                outdir=self.outdir,
                compact=self.compact,
                chunk_target=self.chunk_target,
                filename_builder=self.outbuilder,
                loglevel=self.loglevel,
            )
            self.logger.info("Using Zarr writer (metadata consolidation enabled on yearly archives)")
        elif self.output_format == "icechunk":
            self.writer = IcechunkWriter(
                tmpdir=self.tmpdir,
                outdir=self.outdir,
                filename_builder=self.outbuilder,
                loglevel=self.loglevel,
            )
            self.logger.info("Using IcechunkWriter (git-like versioning, single-store zarr)")

    def _remove_tmpdir(self):
        """
        Remove temporary directory
        """
        self.logger.info("Removing temporary directory %s", self.tmpdir)
        shutil.rmtree(self.tmpdir)

    def get_filename(self, var, year=None, month=None, level=None, tmp=False):
        """Create output filenames (delegates to writer)"""
        return self.writer.get_filename(var, year=year, month=month, level=level, tmp=tmp)

    def _remove_regridded(self, data):
        """Remove regridded attribute to avoid issues with Reader on output files."""
        if hasattr(data, "attrs"):
            data.attrs.pop("AQUA_regridded", None)
            for var in getattr(data, "data_vars", {}).values():
                var.attrs.pop("AQUA_regridded", None)
        return data

    def _apply_regrid(self, data):
        """Apply regridding if requested and supported."""
        # We could have None data after time statistics, so we check before applying regrid.
        if data is None:
            self.logger.warning("No data to regrid, skipping regridding step...")
            return None
        if self.resolution and self.resolution != "native":
            data = self.reader.regrid(data)
        return data

    def _apply_time_stat(self, data):
        """Apply time statistic if requested."""
        if self.frequency:
            data = self.reader.timstat(
                data,
                self.stat,
                freq=self.frequency,
                exclude_incomplete=self.exclude_incomplete,
                func_kwargs=self.stat_kwargs,
            )
            # data could be empty after time statistics if everything was excluded
            if "time" in data.coords and len(data.time) == 0:
                self.logger.warning("No data available after time statistics, skipping...")
                return None
        return data

    def _rename_for_stat(self, data, var):
        """
        Rename a variable after a time statistic when the convention defines its name
        (e.g. 2t becomes max_2t for stat max), setting the corresponding attributes.

        Args:
            data (xr.DataArray): data after the time statistic
            var (str): original variable name

        Returns:
            The data and the name to be used to write them
        """
        fixer = self.reader.fixer
        if not self.frequency or fixer is None:
            return data, var
        renamed = fixer.get_stat_varname(var, self.stat)
        if renamed is None:
            return data, var
        newname, attributes = renamed
        self.logger.info("Variable %s renamed to %s after statistic %s", var, newname, self.stat)
        data = data.rename(newname)
        data.attrs.update(attributes)
        return data, newname

    def _apply_region(self, data):
        """Apply regional selection if requested."""
        if data is None:
            self.logger.warning("No data to apply regional selection, skipping regional selection step...")
            return None
        if self.region:
            data = self.reader.select_area(data, lon=self.region["lon"], lat=self.region["lat"], drop=self.drop)
        return data

    def _write_var(self, var):
        """
        Write variable to file

        Args:
            var (str): variable name
        """
        t_beg = time()

        self.logger.info("Processing variable %s...", var)
        temp_data = self.data[var]

        # Processing pipeline: allow regrid to happen either before or after time statistics
        if self.regrid_first:
            temp_data = self._apply_regrid(temp_data)
            temp_data = self._apply_region(temp_data)
            temp_data = self._apply_time_stat(temp_data)
        else:
            temp_data = self._apply_time_stat(temp_data)
            temp_data = self._apply_regrid(temp_data)
            temp_data = self._apply_region(temp_data)

        # The check on empty data is done in _apply_time_stat,
        # but if regrid_first is True, we need to check again after regridding
        if temp_data is None:
            self.logger.warning("No data to write for variable %s, skipping...", var)
            return

        # Rename the variable if the statistic changes its meaning (e.g. 2t -> max_2t)
        temp_data, var = self._rename_for_stat(temp_data, var)

        # Apply history once to the dataset (xarray preserves it during slicing)
        temp_data = self.append_history(temp_data)

        # Remove regridded attribute before persisting to avoid issues with Reader on output files
        temp_data = self._remove_regridded(temp_data)

        self.writer.write_variable(
            data=temp_data,
            var=var,
            level=self.level,
            overwrite=self.overwrite,
            definitive=self.definitive,
            validate_existing=self.validate_existing,
            dask=self.dask,
            performance_reporting=self.performance_reporting,
            stats_file=self.stats_file if self.definitive else None,
        )

        del temp_data

        t_end = time()
        self.logger.info("Process took %.4f seconds", t_end - t_beg)
        self._append_stats(var, t_beg, t_end)

    def _write_stats_header(self):
        """Write a run header block to the stats file."""
        if not self.definitive:
            return
        now = pd.Timestamp.now().strftime("%Y-%m-%d %H:%M:%S")
        header = (
            "\n=== DROP Performance Stats ===\n"
            f"Model: {self.model} | Exp: {self.exp} | Source: {self.source} |"
            f"Stat: {self.stat} | Started: {now} | Workers: {self.nworkers} | Threads: {self.nthreads}\n"
            "================================================\n"
        )
        with open(self.stats_file, "a", encoding="utf-8") as fh:
            fh.write(header)
        self.logger.info("Stats file: %s", self.stats_file)

    def _append_stats(self, var, t_beg, t_end):
        """Append a variable summary line to the stats file (chunk lines already written inline)."""
        if not self.definitive:
            return
        chunk_stats = getattr(self.writer, "_chunk_stats", [])
        total_time = t_end - t_beg
        ts = pd.Timestamp.now().strftime("%Y-%m-%d %H:%M:%S")
        line = f"[{ts}] SUMMARY  var={var}  total_time={total_time:.2f}s  chunks={len(chunk_stats)}\n"
        with open(self.stats_file, "a", encoding="utf-8") as fh:
            fh.write(line)
        # Clear collected stats for the next variable
        if hasattr(self.writer, "_chunk_stats"):
            self.writer._chunk_stats = []

    def append_history(self, data):
        """
        Append comprehensive processing history to the data attributes

        Args:
            data: xarray Dataset or DataArray to append history to

        Returns:
            data: Input data with updated history attribute
        """
        history_list = ["DROP"]

        # Add regridding information
        if self.resolution:
            history_list.append(f"regridded from {self.reader.src_grid_name} to {self.resolution}")
        if self.frequency and self.stat:
            history_list.append(
                f"resampled from frequency {self.reader.timemodule.orig_freq} to {self.frequency} using {self.stat} statistic"
            )
        if self.region and self.region_name:
            region_info = f"regional selection applied ({self.region_name})"
            history_list.append(region_info)

        # Build the complete sentence
        if len(history_list) == 1:
            history = history_list[0]
        else:
            history = history_list[0] + ": " + ", ".join(history_list[1:])

        log_history(data, history)

        return data
