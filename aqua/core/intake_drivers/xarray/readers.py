"""AQUA specialization of the intake 2 xarray reader."""

from intake.readers.readers import XArrayDatasetReader

from aqua.core.exceptions import NoDataError

# kwargs accepted by xr.open_mfdataset but not by xr.open_dataset, which is what
# XArrayDatasetReader calls when the url resolves to a single file. They all control
# how *multiple* datasets are combined, so they are meaningless (and safely dropped)
# for a single one — there is nothing to combine. Only these actually appear in the
# AQUA catalogs: combine (75 entries) and compat (6); the rest are listed for safety.
MFDATASET_ONLY_KWARGS = (
    "combine",
    "concat_dim",
    "preprocess",
    "parallel",
    "join",
    "compat",
    "coords",
    "data_vars",
    "combine_attrs",
)


# fsspec protocols whose backend is an optional extra of aqua-core
PROTOCOL_EXTRAS = {"reference": "kerchunk"}


def _missing_extra(url):
    """Return the aqua-core extra serving the fsspec protocol of url (str or list of str), if any."""
    urls = url if isinstance(url, (list, tuple, set)) else [url]
    for item in urls:
        if isinstance(item, str) and ":" in item:
            extra = PROTOCOL_EXTRAS.get(item.split(":", 1)[0])
            if extra:
                return extra
    return None


class TolerantXArrayDatasetReader(XArrayDatasetReader):
    """XArrayDatasetReader tolerating multi-file kwargs on single-file reads.

    AQUA catalog entries routinely carry ``xr.open_mfdataset``-only kwargs
    (e.g. ``combine: by_coords``) while their url may resolve to a single file
    (glob expansion, date filtering): the stock reader routes such reads to
    ``xr.open_dataset``, which rejects those kwargs and raises. This subclass only
    strips those kwargs and delegates the actual open to ``super()._read`` — the
    ``xr.open_dataset`` / ``xr.open_mfdataset`` dispatch stays entirely in intake.

    An ``ImportError`` raised while opening a source whose protocol is served by an
    optional extra (``reference::`` stores need ``aqua-core[kerchunk]``) is re-raised
    as :class:`~aqua.core.exceptions.NoDataError` naming the extra to install.
    """

    def _read(self, data, **kw):
        url = data.url
        single = (isinstance(url, str) and "*" not in url) or (isinstance(url, (list, tuple, set)) and len(url) == 1)
        if single:
            kw = {k: v for k, v in kw.items() if k not in MFDATASET_ONLY_KWARGS}
        try:
            return super()._read(data, **kw)
        except ImportError as err:
            extra = _missing_extra(url)
            if extra is None:
                raise
            raise NoDataError(
                f"Cannot open {url}: a backend of this source is missing ({err}). "
                f"Install it with `pip install aqua-core[{extra}]`"
            ) from err
