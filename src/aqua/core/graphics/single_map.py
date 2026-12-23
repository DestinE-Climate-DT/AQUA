"""
Module to plot a single map of a variable.
Contains the following functions:

    - plot_single_map: Plot a single map of a variable.
    - plot_single_map_diff: Plot the difference of two variables as a map and add the data as a contour plot.

Author: Matteo Nurisso
Date: Feb 2024
"""

__lazy_modules__ = ["astropy_healpix", "cartopy.crs", "cartopy.feature", "matplotlib.pyplot"]
from typing import Optional

import cartopy.crs as ccrs
import cartopy.feature as cfeature
import matplotlib.pyplot as plt
import numpy as np
import xarray as xr
from astropy_healpix import healpy as hp

from aqua.core.logger import log_configure
from aqua.core.util import (
    add_cyclic_lon,
    cbar_get_label,
    coord_names,
    evaluate_colorbar_limits,
    figure_size,
    generate_colorbar_ticks,
    healpix_resample,
    set_map_title,
    set_ticks,
)
from aqua.core.util.graphics import add_contour_labels, get_decimals, isnpixok, prettify_levels, prettify_limit

from .gridlines import draw_manual_gridlines
from .styles import ConfigStyle


def plot_single_map(
    data: xr.DataArray,
    contour: bool = True,
    sym: bool = False,
    proj: ccrs.Projection = ccrs.Robinson(),
    gridlines: bool = False,
    extent: Optional[list] = None,
    coastlines: bool = True,
    style: Optional[str] = None,
    figsize: Optional[tuple] = None,
    nlevels: int = 11,
    vmin: Optional[float] = None,
    vmax: Optional[float] = None,
    cmap: str = "RdBu_r",
    cbar: bool = True,
    cbar_label: Optional[str] = None,
    norm: Optional[object] = None,
    title: Optional[str] = None,
    title_size: Optional[int] = None,
    transform_first: bool = False,
    cyclic_lon: bool = True,
    add_land: bool = False,
    fig: Optional[plt.Figure] = None,
    ax: Optional[plt.Axes] = None,
    ax_pos: tuple = (1, 1, 1),
    return_fig: bool = False,
    loglevel="WARNING",
    **kwargs,
):
    """
    Plot contour or pcolormesh map of a single variable. By default the contour map is plotted.

    Args:
        data (xr.DataArray):         Data to plot.
        contour (bool, optional):    If True, plot a contour map, otherwise a pcolormesh. Defaults to True.
        sym (bool, optional):        If True, the colorbar is symmetric around zero, with limits from the 99th
                                     percentile of the absolute values, rounded. vmin and vmax are ignored.
                                     Defaults to False.
        proj (cartopy.crs.Projection, optional): Projection to use. Defaults to ccrs.Robinson().
        gridlines (bool, optional):  If True, add gridlines. Defaults to False
        extent (list, optional):     Extent of the map to limit the projection. Defaults to None.
        coastlines (bool, optional): If True, add coastlines. Defaults to True.
        style (str, optional):       Style to use. Defaults to None (aqua style).
        figsize (tuple, optional):   Figure size. Defaults to figure_size(0.8), with the common width.
        nlevels (int, optional):     Number of levels for the contour map. Defaults to 11.
        vmin (float, optional):      Minimum value for the colorbar. Defaults to None.
        vmax (float, optional):      Maximum value for the colorbar.
                                     Defaults to None.
        cmap (str, optional):        Colormap. Defaults to 'RdBu_r'.
        norm (matplotlib.colors.Normalize, optional): Normalization to use for the colormap.
        cbar (bool, optional):       If True, add a colorbar. Defaults to True.
        cbar_label (str, optional):  Colorbar label. Defaults to None.
        title (str, optional):       Title of the figure. Defaults to None.
        title_size (int, optional):   Title size. Defaults to None (style title size).
        transform_first (bool, optional): If True, transform the data before plotting. Defaults to False.
        cyclic_lon (bool, optional): If True, add cyclic longitude. Defaults to True.
        add_land (bool, optional):   If True, add land to the map. Defaults to False.
        fig (plt.Figure, optional):  Figure to plot on. By default a new figure is created.
        ax (plt.Axes, optional):     Axes to plot on. By default a new axes is created.
        ax_pos (list, optional):     Axes position. Used if the axes has to be created. Defaults to (1, 1, 1).
        return_fig (bool, optional): If True, return the figure and axes. Defaults to False.
        loglevel (str, optional):    Log level. Defaults to 'WARNING'.

    Keyword Args:
        nxticks (int, optional):     Maximum number of x ticks. Defaults to 7.
        nyticks (int, optional):     Maximum number of y ticks. Defaults to 7.
        ticks_rounding (int, optional):  Number of digits to round the ticks.
                                         Defaults to 0 for full map, 1 if min-max < 10,
                                         2 if min-max < 1.
        cbar_ticks_rounding (int, optional): Number of digits to round the colorbar ticks.
                                            Default is no rounding.

    Returns:
        tuple: Figure and axes.
    """
    logger = log_configure(loglevel, "plot_single_map")
    ConfigStyle(style=style, loglevel=loglevel)

    # Check if the data is in HEALPix format
    npix = data.size  # Number of cells in the data
    nside = hp.npix2nside(npix) if isnpixok(npix) else None

    if nside is not None and nside > 0:
        logger.debug(f"Data has {npix} cells, nside={nside}")
        logger.info(f"Input data is in HEALPix format with nside={nside}.")
        data = healpix_resample(data, loglevel=loglevel)

    # We load in memory the data, to speed up the plotting, Dask is slow with matplotlib
    logger.debug("Loading data in memory")
    data = data.load(keep_attrs=True)

    if cyclic_lon:
        logger.debug("Adding cyclic longitude")
        try:
            data = add_cyclic_lon(data)
        except Exception as e:
            logger.error("Cannot add cyclic longitude: %s", e)

    if fig is None:
        # compressed layout: margins fitted to the labels, without the empty space around maps of fixed aspect
        figsize = figure_size(0.8) if figsize is None else figsize
        fig = plt.figure(figsize=figsize, layout="compressed")
    if ax is None:
        ax = fig.add_subplot(ax_pos[0], ax_pos[1], ax_pos[2], projection=proj)

    # For certain projections, we may need to set the extent
    if extent:
        logger.debug("Setting extent to %s", extent)
        ax.set_extent(extent, ccrs.PlateCarree())

    # Evaluate vmin and vmax if not given
    if sym:
        if vmin is not None and vmax is not None:
            logger.warning("sym=True, vmin and vmax given will be ignored")
        # The 1% most extreme values saturate, so a few outliers do not wash out the map
        limit = np.nanpercentile(np.abs(data), 99)
        if not limit > 0:  # more than 99% of zeros: fall back to the maximum
            limit = float(np.abs(data).max())
        vmax = prettify_limit(limit, nlevels=nlevels)
        vmin = -vmax
    elif vmin is None or vmax is None:
        vmin, vmax = evaluate_colorbar_limits(maps=[data], sym=sym)

    logger.debug("Setting vmin to %s, vmax to %s", vmin, vmax)
    if contour:
        levels = np.linspace(vmin, vmax, nlevels + 1)

    if np.allclose(data, 0):
        logger.error("The map is zero! You are trying to plot an empty dataset")
        contour = False  # Disable contour if map is zero

    # Plot the data
    common_plot_kwargs = {
        "transform": ccrs.PlateCarree(),
        "cmap": cmap,
        "norm": norm,
        "vmin": vmin if norm is None else None,
        "vmax": vmax if norm is None else None,
        "add_colorbar": False,
    }
    if contour:
        try:
            cs = data.plot.contourf(ax=ax, **common_plot_kwargs, levels=levels, extend="both", transform_first=transform_first)
        except ValueError as e:
            logger.error("Cannot plot contourf: %s", e)
            logger.warning(f"Trying with transform_first={not transform_first}")
            cs = data.plot.contourf(
                ax=ax, **common_plot_kwargs, levels=levels, extend="both", transform_first=not transform_first
            )
    else:
        cs = data.plot.pcolormesh(ax=ax, **common_plot_kwargs)

    if coastlines:
        logger.debug("Adding coastlines")
        ax.coastlines()

    if add_land:
        logger.debug("Adding land")
        ax.add_feature(cfeature.LAND, facecolor="#efebd7", edgecolor="k", zorder=3)

    # Longitude labels
    # Evaluate the longitude ticks
    if proj == ccrs.PlateCarree():
        lon_name, lat_name = coord_names(data)
        nxticks = kwargs.get("nxticks", 7)
        nyticks = kwargs.get("nyticks", 7)
        ticks_rounding = kwargs.get("ticks_rounding", None)
        if ticks_rounding:
            logger.debug(f"Setting ticks rounding to {ticks_rounding}")

        fig, ax = set_ticks(
            data=data,
            fig=fig,
            ax=ax,
            nticks=(nxticks, nyticks),
            ticks_rounding=ticks_rounding,
            lon_name=lon_name,
            lat_name=lat_name,
            proj=proj,
            loglevel=loglevel,
        )
    else:
        if gridlines:
            if isinstance(proj, ccrs.Robinson):
                # Standard behavior for global projs (e.g. sshVariability)
                gl = ax.gridlines(draw_labels=True, color="none")
                gl.top_labels = False
                gl.right_labels = False
            else:
                # Customized behavior for polar/other projs (e.g. SeaIce)
                gl = ax.gridlines(draw_labels="x", color="none")  # draw only lon (x) labels, no lat labels
                gl.rotate_labels = False
                gl.xlabel_style = {"size": "x-small"}
            draw_manual_gridlines(ax=ax, lon_interval=30, lat_interval=10, zorder=50)

    if cbar:
        cbar_label = cbar_get_label(data, cbar_label=cbar_label, loglevel=loglevel)
        logger.debug(f"Setting colorbar label to {cbar_label}")

        # Colorbar below the map, attached to its axes so that the layout engine places it.
        # contourf already extends both ends; a symmetric pcolormesh saturates too, so show it
        extend = "both" if sym and not contour else None
        cbar = fig.colorbar(cs, ax=ax, location="bottom", shrink=0.8, aspect=40, label=cbar_label, extend=extend)

        cbar_ticks_rounding = kwargs.get("cbar_ticks_rounding", None)
        cbar_ticks = generate_colorbar_ticks(
            vmin=vmin, vmax=vmax, sym=sym, nlevels=nlevels, ticks_rounding=cbar_ticks_rounding, loglevel=loglevel
        )
        cbar.set_ticks(cbar_ticks)
        cbar.ax.ticklabel_format(style="sci", axis="x", scilimits=(-3, 3))

    # Set x-y labels
    ax.set_xlabel("Longitude [deg]")
    ax.set_ylabel("Latitude [deg]")

    # Set title
    title = set_map_title(data, title=title, loglevel=loglevel)

    if title:
        logger.debug("Setting title to %s", title)
        ax.set_title(title, fontsize=title_size or plt.rcParams["axes.titlesize"])

    if return_fig:
        logger.debug("Returning figure and axes")
        return fig, ax


def plot_single_map_diff(
    data: xr.DataArray,
    data_ref: xr.DataArray,
    proj: ccrs.Projection = ccrs.Robinson(),
    extent: Optional[list] = None,
    vmin_fill: Optional[float] = None,
    vmax_fill: Optional[float] = None,
    vmin_contour: Optional[float] = None,
    vmax_contour: Optional[float] = None,
    norm=None,
    sym_contour: bool = False,
    sym: bool = True,
    add_contour: bool = True,
    add_land=False,
    line_levels: Optional[int] = 10,
    cyclic_lon: bool = True,
    return_fig: bool = False,
    fig: Optional[plt.Figure] = None,
    ax: Optional[plt.Axes] = None,
    title: Optional[str] = None,
    title_size: Optional[int] = None,
    gridlines: bool = False,
    loglevel: str = "WARNING",
    **kwargs,
):
    """
    Plot the difference of data-data_ref as map and add the data
    as a contour plot.

    Args:
        data (xr.DataArray):            Data to plot.
        data_ref (xr.DataArray):        Reference data to plot the difference.
        proj (cartopy.crs.Projection,   optional): Projection to use. Defaults to PlateCarree.
        extent (list, optional):        Extent of the map to limit the projection. Defaults to None.
        vmin_fill (float, optional):    Minimum value for the colorbar of the fill.
        vmax_fill (float, optional):    Maximum value for the colorbar of the fill.
        vmin_contour (float, optional): Minimum value for the colorbar of the contour.
        vmax_contour (float, optional): Maximum value for the colorbar of the contour.
        norm (matplotlib.colors.Normalize, optional): Normalization to use for the colormap.
        sym_contour (bool, optional)    If True, set the contour levels to be symmetrical.  Default to False
        sym (bool, optional):           If True, set the colorbar for the diff to be symmetrical. Default to True
        add_contour (bool, optional):   If True, add the contour plot. Defaults to True.
        add_land (bool, optional):      If True, add land to the map. Defaults to False.
        line_levels (int, optional):    Number of contour levels. Defaults to 10.
        cyclic_lon (bool, optional):    If True, add cyclic longitude. Defaults to True.
        return_fig (bool, optional):    If True, return the figure and axes. Defaults to False.
        fig (plt.Figure, optional):     Figure to plot on. By default a new figure is created.
        ax (plt.Axes, optional):        Axes to plot on. By default a new axes is created.
        title (str, optional):          Title of the figure. Defaults to None.
        title_size (int, optional):     Title size. Defaults to None (style title size).
        gridlines (bool, optional):     If True, add gridlines. Defaults to False.
        loglevel (str, optional):       Log level. Defaults to 'WARNING'.
        **kwargs:                       Keyword arguments for plot_single_map.
                                        Check the docstring of plot_single_map.

    Keyword Args:
        contour (bool, optional):  Plot the difference as contour. False to plot a pcolormesh
        coastlines (bool, optional): If True, add coastlines. Defaults to True.

    Raise:
        ValueError: If data or data_ref is not a DataArray.
    """
    logger = log_configure(loglevel, "plot_single_map_diff")

    # Check if the data is in HEALPix format
    npix = data.size  # Number of cells in the data
    nside = hp.npix2nside(npix) if isnpixok(npix) else None

    if nside is not None and nside > 0:
        logger.debug(f"Data has {npix} cells, nside={nside}")
        logger.info(f"Input data is in HEALPix format with nside={nside}.")
        data = healpix_resample(data, loglevel=loglevel)
        logger.debug("resampling HEALPix data")

    # Check if the data is in HEALPix format
    npix_ref = data_ref.size  # Number of cells in the data
    nside_ref = hp.npix2nside(npix_ref) if isnpixok(npix_ref) else None

    if nside_ref is not None:
        logger.info(f"Reference data is in HEALPix format with nside={nside_ref}.")
        data_ref = healpix_resample(data_ref)
        logger.debug("resampling HEALPix data_ref")

    if isinstance(data_ref, xr.DataArray) is False or isinstance(data, xr.DataArray) is False:
        raise ValueError("Both data and data_ref must be an xarray.DataArray")

    # Evaluate the difference
    diff_map = data - data_ref

    if np.array_equal(np.nan_to_num(data.values), np.nan_to_num(data_ref.values)):
        logger.warning("The values are exactly the same (ignoring NaNs), no difference to plot")
        figsize = figure_size(0.8) if kwargs.get("figsize") is None else kwargs["figsize"]
        fig = plt.figure(figsize=figsize, layout="compressed")
        ax = fig.add_subplot(111, projection=proj)
    else:
        fig, ax = plot_single_map(
            diff_map,
            cyclic_lon=cyclic_lon,
            proj=proj,
            extent=extent,
            fig=fig,
            ax=ax,
            sym=sym,
            vmin=vmin_fill,
            vmax=vmax_fill,
            norm=norm,
            add_land=add_land,
            loglevel=loglevel,
            return_fig=True,
            gridlines=gridlines,
            **kwargs,
        )

    logger.debug("Plotting the map")
    data = data.load(keep_attrs=True)

    if cyclic_lon:
        logger.debug("Adding cyclic longitude to the difference map")
        try:
            data = add_cyclic_lon(data)
        except Exception as e:
            logger.error("Cannot add cyclic longitude: %s", e)
            logger.warning("Cyclic longitude can be set to False with cyclic_lon")

    logger.debug("Plotting the map as contour")

    # Evaluate vmin and vmax of the contour
    if vmin_contour is None or vmax_contour is None:
        vmin_contour, vmax_contour = evaluate_colorbar_limits(maps=[data], sym=sym_contour)
    else:
        if sym_contour:
            logger.warning("sym_contour=True, vmin_map and vmax_map given will be ignored")
            vmin_contour, vmax_contour = evaluate_colorbar_limits(maps=[data], sym=sym_contour)

    logger.debug("Setting contour vmin to %s, vmax to %s", vmin_contour, vmax_contour)

    if add_contour:
        pretty_levels = prettify_levels(vmin_contour, vmax_contour, line_levels)
        logger.debug("Pretty contour levels: %s", pretty_levels)

        ds = data.plot.contour(
            ax=ax,
            transform=ccrs.PlateCarree(),
            levels=pretty_levels,
            colors="k",
            linewidths=0.5,
        )

        # Label format: integer if step >= 1, otherwise minimum required decimal places
        step = pretty_levels[1] - pretty_levels[0] if len(pretty_levels) > 1 else 1
        decimals = get_decimals(step)
        fmt = {}
        for level in ds.levels:
            if abs(level) >= 1000 or (abs(level) < 0.01 and level != 0):
                fmt[level] = f"{level:.2e}"
            else:
                fmt[level] = f"{level:.{decimals}f}"

        add_contour_labels(ds, loglevel=loglevel, fmt=fmt, fontsize="xx-small", inline=True)

    if title:
        logger.debug("Setting title to %s", title)
        ax.set_title(title, fontsize=title_size or plt.rcParams["axes.titlesize"])

    if return_fig:
        return fig, ax
