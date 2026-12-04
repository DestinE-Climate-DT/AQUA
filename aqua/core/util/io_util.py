"""Module containing I/O utilities and managing file paths, formats, or metadata fir AQUA."""

import os
import re
from glob import glob

import numpy as np
import pandas as pd
import xarray as xr

from aqua.core.logger import log_configure
from aqua.core.version import __version__ as version

from .timedim import resolve_time_dim
from .util import to_list


def files_exist(path):
    """
    Verify that a list or path includes files
    """

    # Iterate over each pattern and check for the existence of matching files
    for p in to_list(path):
        if glob(p):  # If glob finds at least one match, return True
            return True

    return False


def create_folder(folder, loglevel="WARNING"):
    """
    Create a folder if it does not exist

    Args:
        folder (str): the folder to create
        loglevel (str): the log level

    Returns:
        None
    """
    logger = log_configure(loglevel, "create_folder")

    if not os.path.exists(folder):
        logger.info("Creating folder %s", folder)
        os.makedirs(folder, exist_ok=True)
    else:
        logger.info("Folder %s already exists", folder)


def file_is_complete(filename, loglevel="WARNING", dim=None, min_months=None):
    """
    Check if a file or store exists and contains valid, non-NaN data.

    Supports NetCDF files and Zarr stores (directories with '.zarr' in the path,
    including intermediate '.zarr.tmp' stores).  The same validation logic is applied
    to both formats after format detection: the opener is the only format-specific step.

    Args:
        filename: Path to a NetCDF file or Zarr store.
        loglevel: Logging level.
        dim: Name of the time dimension. Defaults to the data model time coordinate.
        min_months (int, optional): Minimum number of distinct calendar months the time axis must span
            (e.g. 12 for a yearly file). Not checked if None.

    Returns:
        bool: True if the file/store is complete and valid, False otherwise.
    """
    logger = log_configure(loglevel, "file_is_complete")
    dim = resolve_time_dim(dim)

    # Detect format: Zarr store is a directory whose path contains '.zarr'
    is_zarr = os.path.isdir(filename) and ".zarr" in str(filename)

    # Check existence
    if is_zarr:
        logger.info("Zarr store %s found...", filename)
    elif os.path.isfile(filename):
        logger.info("File %s found...", filename)
    else:
        logger.info("File %s not found...", filename)
        return False

    try:
        xfield = xr.open_zarr(filename, consolidated=False) if is_zarr else xr.open_dataset(filename)

        # Check variables
        if len(xfield.data_vars) == 0:
            logger.error("File %s has no variables!", filename)
            return False

        # Time dimension is required
        if dim not in xfield.dims:
            logger.error("File %s has no time dimension!", filename)
            return False

        # Time sanity checks
        if len(xfield[dim]) == 0:
            logger.error("File %s has empty time dimension!", filename)
            return False
        if len(xfield[dim]) != len(set(xfield[dim].values)):
            logger.error("File %s has duplicate time steps!", filename)
            return False
        if len(xfield[dim]) > 1 and not (xfield[dim].diff(dim) > np.timedelta64(0, "ns")).all():
            logger.error("File %s has unsorted time steps!", filename)
            return False
        if min_months is not None:
            n_months = pd.DatetimeIndex(xfield[dim].values).to_period("M").nunique()
            if n_months < min_months:
                logger.error("File %s spans only %d months, expected at least %d!", filename, n_months, min_months)
                return False

        # NaN check on first variable
        varname = list(xfield.data_vars)[0]

        if xfield[varname].isnull().all():
            mindate = xfield[varname].attrs.get("mindate")
            if mindate is not None:
                logger.warning("All NaN and mindate found: %s", mindate)
                if xfield[varname][dim].max() < np.datetime64(mindate):
                    logger.info("File %s is full of NaN but it is ok according to mindate", filename)
                    return True
                logger.error("File %s is full of NaN and not ok according to mindate", filename)
                return False
            logger.error("File %s is empty or full of NaN! Recomputing...", filename)
            return False

        # Check NaN pattern is consistent across time steps
        mydims = [d for d in xfield[varname].dims if d != dim]
        nan_count = np.isnan(xfield[varname]).sum(dim=mydims)
        if all(value == nan_count[0] for value in nan_count):
            logger.info("File %s seems ok!", filename)
            return True

        # Partial NaN with mindate
        mindate = xfield[varname].attrs.get("mindate")
        if mindate is not None:
            logger.warning("Some NaN and mindate found: %s", mindate)
            last_nan = xfield[dim][np.where(nan_count == nan_count[0])].max()
            if pd.Timestamp(mindate) > last_nan:
                logger.info(
                    "File %s has some NaN up to %s but it is ok according to mindate %s",
                    filename,
                    last_nan.values,
                    mindate,
                )
                return True
            logger.error("File %s has some NaN but it is not ok according to mindate", filename)
            return False

        logger.error("File %s has at least one time step with NaN! Recomputing...", filename)
        return False

    except Exception as e:
        logger.error("Something wrong with file %s! Recomputing... Error: %s", filename, e)
        return False


def normalize_key(key: str) -> str:
    """
    Normalize metadata key by removing leading '/' and converting to lowercase.
    """
    return key.lstrip("/").lower()


def normalize_value(value):
    """
    Normalize metadata values. If the value is a dictionary or dictionary-like string, normalize its keys.

    Args:
        value: Metadata value to normalize.

    Returns:
        Normalized value.
    """
    # Check if value is a dictionary, normalize its keys
    if isinstance(value, dict):
        return {normalize_key(k): normalize_value(v) for k, v in value.items()}

    # Check if value is a string that looks like a dictionary-like structure
    if isinstance(value, str):
        if re.match(r"^\{.*\}$", value.strip()):
            try:
                # Convert dictionary-like string into an actual dictionary
                parsed_value = eval(value, {"__builtins__": None}, {})
                if isinstance(parsed_value, dict):
                    # Normalize the keys if it is a dictionary
                    return {normalize_key(k): normalize_value(v) for k, v in parsed_value.items()}
            except Exception as e:
                # Log parsing errors and return the original string if parsing fails
                log_configure("WARNING", "normalize_value").warning(f"Failed to parse string as dictionary: {e}")

    # Return the value as-is if it can't be processed further
    return value


def update_metadata(metadata: dict = None, additional_metadata: dict = None) -> dict:
    """
    Update the provided metadata dictionary with the current date, time, aqua package version,
    and additional diagnostic information.

    Args:
        metadata (dict, optional): The original metadata dictionary.
        additional_metadata (dict, optional): A dictionary containing additional
            metadata fields (e.g., diagnostic, model, experiment, etc.).

    Returns:
        dict: The updated metadata dictionary.
    """
    if metadata is None:
        metadata = {}

    # Add current date and time to metadata
    now = pd.Timestamp.now()
    date_now = now.strftime("%Y-%m-%d %H:%M:%S")
    metadata["timestamp"] = date_now
    metadata["aqua_version"] = version

    # Add additional metadata fields
    if additional_metadata:
        metadata.update(additional_metadata)

    return metadata
