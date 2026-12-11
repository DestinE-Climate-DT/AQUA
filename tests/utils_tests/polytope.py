"""Polytope helpers: read from the first data bridge (MN5 or LUMI) that answers."""

import logging
import warnings

import pytest

from aqua import Reader

logger = logging.getLogger(__name__)

# Experiments hosted on each data bridge. The bridge comes from the catalog 'machine' metadata
# (IFS-FESOM-10km: mn5; IFS-FESOM-5km has none, so polytope uses its default, lumi).
POLYTOPE_BRIDGES = {
    "mn5": {
        "catalog": "climatedt-gen2",
        "model": "IFS-FESOM-10km",
        "exp": "story-nudging-cont",
        "startdate": "20200101T0000",
        "enddate": "20200131T2300",
    },
    "lumi": {
        "catalog": "climatedt-gen2",
        "model": "IFS-FESOM-5km",
        "exp": "baseline-hist",
        "startdate": "19900101T0000",
        "enddate": "19900102T0000",
    },
}


def polytope_retrieve(candidates, var, **reader_kwargs):
    """Retrieve ``var`` from the first polytope data bridge that works.

    Args:
        candidates (list[tuple[str, dict]]): ordered (bridge, Reader kwargs) pairs, e.g. MN5 first, LUMI second.
        var (str): variable to retrieve.
        **reader_kwargs: Reader kwargs shared by all candidates.

    Returns:
        tuple[str, Reader, xarray.Dataset]: the bridge that answered, its Reader and the data.

    A failure on one bridge (e.g. login refused, bridge offline) is reported as a warning and the
    next bridge is tried; the test fails only when every bridge fails.
    """
    errors = []
    for bridge, kwargs in candidates:
        try:
            reader = Reader(engine="polytope", **{**reader_kwargs, **kwargs})
            data = reader.retrieve(var=var)
        except Exception as err:  # noqa: BLE001 - any bridge failure moves on to the next bridge
            errors.append(f"{bridge}: {type(err).__name__}: {err}")
            warnings.warn(f"Polytope bridge {bridge} failed, trying the next one: {err}", UserWarning, stacklevel=2)
            continue
        # The catalog routes the request to the expected bridge (polytope defaults to lumi)
        assert reader.backend.kwargs.get("databridge", "lumi") == bridge
        logger.info("Polytope data for %s retrieved from the %s bridge", var, bridge)
        return bridge, reader, data
    pytest.fail("All polytope data bridges failed:\n" + "\n".join(errors))
