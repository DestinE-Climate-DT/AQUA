"""
Function to plot timeseries and reference data,
both with monthly and annual aggregation options
"""

__lazy_modules__ = ["matplotlib.pyplot"]
import textwrap
from typing import Optional

import matplotlib.pyplot as plt
import xarray as xr

from aqua.core.logger import log_configure
from aqua.core.util import figure_size, legend_above, to_list

from .styles import ConfigStyle
from .util_timeseries import _plot_lx, plot_timeseries_data, plot_timeseries_ensemble, plot_timeseries_ref_data


def plot_timeseries(
    monthly_data: list[xr.DataArray] | xr.DataArray = None,
    annual_data: list[xr.DataArray] | xr.DataArray = None,
    ref_monthly_data: Optional[xr.DataArray] = None,
    ref_annual_data: Optional[xr.DataArray] = None,
    std_monthly_data: Optional[xr.DataArray] = None,
    std_annual_data: Optional[xr.DataArray] = None,
    ens_monthly_data: Optional[xr.DataArray] = None,
    ens_annual_data: Optional[xr.DataArray] = None,
    std_ens_monthly_data: Optional[xr.DataArray] = None,
    std_ens_annual_data: Optional[xr.DataArray] = None,
    data_labels: Optional[list] = None,
    suffix: Optional[bool] = False,
    ref_label: Optional[str] = None,
    ens_label: Optional[str] = None,
    legend: Optional[bool] = True,
    legend_fontsize: Optional[str | float] = None,
    style: Optional[str] = None,
    fig: Optional[plt.Figure] = None,
    ax: Optional[plt.Axes] = None,
    figsize: Optional[tuple] = None,
    title: Optional[str] = None,
    colors: Optional[list] = None,
    loglevel: str = "WARNING",
):
    """
    monthly_data and annual_data are list of xr.DataArray
    that are plot as timeseries together with their reference
    data and standard deviation.

    Args:
        monthly_data (list of xr.DataArray): monthly data to plot
        annual_data (list of xr.DataArray): annual data to plot
        ref_monthly_data (xr.DataArray): reference monthly data to plot
        ref_annual_data (xr.DataArray): reference annual data to plot
        std_monthly_data (xr.DataArray): standard deviation of the reference monthly data
        std_annual_data (xr.DataArray): standard deviation of the reference annual data
        ens_monthly_data (xr.DataArray): ensemble monthly data to plot
        ens_annual_data (xr.DataArray): ensemble annual data to plot
        std_ens_monthly_data (xr.DataArray): standard deviation of the ensemble monthly data
        std_ens_annual_data (xr.DataArray): standard deviation of the ensemble annual data
        data_labels (list of str): labels for the data
        suffix (bool): whether to add a suffix to the label based on the kind (monthly or annual). Default is False.
                       If False, only one label is used for both monthly and annual data.
        ref_label (str): label for the reference data
        ens_label (str): label for the ensemble data
        legend (bool): whether to show the legend, above the axes in a figure created here. Default is True.
        legend_fontsize (str or float): font size of the legend. Defaults to None, the style legend size.
        style (str): style to use for the plot. By default the schema specified in the configuration file is used.
        fig (plt.Figure): figure object to plot on
        ax (plt.Axes): axis object to plot on
        figsize (tuple): size of the figure. Defaults to figure_size(0.55), with the common width.
        title (str): title of the plot
        colors (list of str): colors to use for the plot lines
        loglevel (str): logging level

    Returns:
        fig, ax (tuple): tuple containing the figure and axis objects
    """
    logger = log_configure(loglevel, "plot_timeseries")
    ConfigStyle(style=style, loglevel=loglevel)
    realization = False

    new_figure = fig is None and ax is None
    if new_figure:
        figsize = figure_size(0.55) if figsize is None else figsize  # 0.05 for the legend above the axes
        fig, ax = plt.subplots(1, 1, figsize=figsize, layout="constrained")  # margins fitted to the labels

    if (monthly_data is not None and ens_monthly_data is not None) or (
        annual_data is not None and ens_annual_data is not None
    ):
        logger.info("monthly_data and annual_data will be considered as realizations of an ensemble")
        realization = True

    # Label generation
    # First we make sure that data_labels is a list
    empty_label = {"monthly": None, "annual": None}
    if data_labels is not None:
        data_labels = to_list(data_labels)
        if suffix:
            data_labels = {
                "monthly": [f"{label} monthly" for label in data_labels],
                "annual": [f"{label} annual" for label in data_labels],
            }
        else:
            if monthly_data is not None and annual_data is None:
                data_labels = {"monthly": data_labels, "annual": None}
            else:
                data_labels = {"monthly": None, "annual": data_labels}
    else:
        data_labels = empty_label

    # Same for ref_label and ens_label, but they are strings
    if ref_label is not None and suffix:
        ref_label = {"monthly": f"{ref_label} monthly", "annual": f"{ref_label} annual"}
    elif ref_label is not None:
        if ref_monthly_data is not None:
            ref_label = {"monthly": ref_label, "annual": None}
        else:
            ref_label = {"monthly": None, "annual": ref_label}
    else:
        ref_label = empty_label

    if ens_label is not None and suffix:
        ens_label = {"monthly": f"{ens_label} monthly", "annual": f"{ens_label} annual"}
    elif ens_label is not None:
        if ens_monthly_data is not None:
            ens_label = {"monthly": ens_label, "annual": None}
        else:
            ens_label = {"monthly": None, "annual": ens_label}
    else:
        ens_label = empty_label

    if monthly_data is not None:
        lines = plot_timeseries_data(
            ax=ax,
            data=monthly_data,
            kind="monthly",
            data_labels=data_labels["monthly"],
            realization=realization,
            lw=2.5 if not realization else 0.8,
            colors=to_list(colors) or None,
        )
        # Extract the color used for each monthly line
        used_colors = [line.get_color() for line in lines]
    else:
        used_colors = None

    if annual_data is not None:
        plot_timeseries_data(
            ax=ax,
            data=annual_data,
            kind="annual",
            data_labels=data_labels["annual"],
            realization=realization,
            lw=2.5 if not realization else 0.8,
            colors=used_colors,
        )

    if ref_monthly_data is not None:
        plot_timeseries_ref_data(
            ax=ax, ref_data=ref_monthly_data, std_data=std_monthly_data, ref_label=ref_label["monthly"], lw=0.8, kind="monthly"
        )

    if ref_annual_data is not None:
        plot_timeseries_ref_data(
            ax=ax, ref_data=ref_annual_data, std_data=std_annual_data, ref_label=ref_label["annual"], lw=0.8, kind="annual"
        )

    if ens_monthly_data is not None:
        plot_timeseries_ensemble(
            ax=ax,
            data=ens_monthly_data,
            std_data=std_ens_monthly_data,
            data_label=ens_label["monthly"],
            lw=0.8,
            kind="monthly",
        )

    if ens_annual_data is not None:
        plot_timeseries_ensemble(
            ax=ax, data=ens_annual_data, std_data=std_ens_annual_data, data_label=ens_label["annual"], lw=0.8, kind="annual"
        )

    ax.grid(True, axis="y", linestyle="-", color="silver", alpha=0.8)

    if title:
        wrapped_title = textwrap.fill(title, width=70, break_on_hyphens=False)
        ax.set_title(wrapped_title)
    else:
        ax.set_title("")

    if legend and (data_labels != empty_label or ref_label != empty_label or ens_label != empty_label):
        if new_figure:  # after the title, raised above the legend
            legend_above(ax, fontsize=legend_fontsize)
        else:
            ax.legend(fontsize=legend_fontsize)

    return fig, ax


def plot_seasonalcycle(
    data: list[xr.DataArray] | xr.DataArray,
    ref_data: Optional[xr.DataArray] = None,
    std_data: Optional[xr.DataArray] = None,
    data_labels: Optional[list] = None,
    ref_label: Optional[str] = None,
    style: Optional[str] = None,
    figsize: Optional[tuple] = None,
    title: Optional[str] = None,
    fig: plt.Figure = None,
    ax: plt.Axes = None,
    legend: bool = True,
    legend_fontsize: Optional[str | float] = None,
    loglevel: str = "WARNING",
):
    """
    Plot the seasonal cycle of the data and the reference data.

    Args:
        data (list of xr.DataArray): data to plot
        ref_data (xr.DataArray): reference data to plot
        std_data (xr.DataArray): standard deviation of the reference data
        data_labels (list of str): labels for the data
        ref_label (str): label for the reference data
        style (str): style to use for the plot. By default the schema specified in the configuration file is used.
        figsize (tuple): size of the figure. Defaults to figure_size(0.7), with the common width.
        title (str): title of the plot. Defaults to None.
        fig (plt.Figure): figure object to plot on
        ax (plt.Axes): axis object to plot on
        legend (bool): whether to show the legend, above the axes in a figure created here. Defaults to True.
        legend_fontsize (str or float): font size of the legend. Defaults to None, the style legend size.
        loglevel (str): logging level. Defaults to 'WARNING'.

    Returns:
        fig, ax (tuple): tuple containing the figure and axis objects
    """

    logger = log_configure(loglevel, "PlotSeasonalCycle")
    ConfigStyle(style=style, loglevel=loglevel)

    new_figure = fig is None
    if new_figure:
        figsize = figure_size(0.7) if figsize is None else figsize
        fig = plt.figure(figsize=figsize, layout="constrained")  # margins fitted to the labels
    if ax is None:
        ax = fig.add_subplot(1, 1, 1)

    months_numeric = range(0, 13 + 1)  # Numeric months
    months_names = ["", "J", "F", "M", "A", "M", "J", "J", "A", "S", "O", "N", "D", ""]

    if data is not None:
        if isinstance(data, xr.DataArray):
            data = [data]
        for i in range(len(data)):
            label = data_labels[i] if data_labels else None
            mon_data = _extend_cycle(data[i], loglevel)
            _plot_lx(mon_data, ax, label=label, lw=3)

    if ref_data is not None:
        try:
            ref_data = _extend_cycle(ref_data, loglevel)
            _plot_lx(ref_data, ax, label=ref_label, color="black", lw=0.8)
            if std_data is not None:
                std_data = _extend_cycle(std_data, loglevel)
                std_data.compute()
                ax.fill_between(
                    ref_data.month, ref_data - 2.0 * std_data, ref_data + 2.0 * std_data, facecolor="grey", alpha=0.5
                )
        except Exception as e:
            logger.debug(f"Error plotting std data: {e}")

    ax.set_xticks(months_numeric)
    ax.set_xticklabels(months_names)
    ax.set_xlim(0.5, 12.5)
    ax.set_axisbelow(True)
    ax.grid(True, axis="y", linestyle="-", color="silver", alpha=0.8)

    if title is not None:
        wrapped_title = textwrap.fill(title, width=70, break_on_hyphens=False)
        ax.set_title(wrapped_title)
    else:
        ax.set_title("")

    if legend:
        if new_figure:  # after the title, raised above the legend
            legend_above(ax, fontsize=legend_fontsize)
        else:
            ax.legend(fontsize=legend_fontsize)

    return fig, ax


def plot_seasonalcycle_difference(
    data: list[xr.DataArray] | xr.DataArray,
    ref_data: xr.DataArray,
    std_data: Optional[xr.DataArray] = None,
    data_labels: Optional[list] = None,
    ref_label: Optional[str] = None,
    style: Optional[str] = None,
    figsize: Optional[tuple] = None,
    title: Optional[str] = None,
    legend_fontsize: Optional[str | float] = None,
    loglevel: str = "WARNING",
):
    """
    Plot the seasonal cycle of the data and the reference data (top panel)
    above the difference of the data from the reference (bottom panel).

    Args:
        data (list of xr.DataArray): data to plot
        ref_data (xr.DataArray): reference data to plot and to compute the difference from
        std_data (xr.DataArray): standard deviation of the reference data, shown as a band in both panels
        data_labels (list of str): labels for the data
        ref_label (str): label for the reference data
        style (str): style to use for the plot. By default the schema specified in the configuration file is used.
        figsize (tuple): size of the figure. Defaults to figure_size(1.0), with the common width.
        title (str): title of the top panel. Defaults to None.
        legend_fontsize (str or float): font size of the legend, above the top panel. Defaults to None, the style legend size.
        loglevel (str): logging level. Defaults to 'WARNING'.

    Returns:
        fig, (ax, ax_diff) (tuple): figure and the two axis objects
    """
    figsize = figure_size(1.0) if figsize is None else figsize
    fig, (ax, ax_diff) = plt.subplots(2, 1, figsize=figsize, height_ratios=[2, 1], sharex=True, layout="constrained")

    plot_seasonalcycle(
        data=data,
        ref_data=ref_data,
        std_data=std_data,
        data_labels=data_labels,
        ref_label=ref_label,
        style=style,
        title=title,
        fig=fig,
        ax=ax,
        legend=False,
        loglevel=loglevel,
    )
    # The month axis is shared: labels and tick marks only on the bottom panel
    ax.set_xlabel("")
    ax.tick_params(axis="x", bottom=False)
    # The reference becomes the zero line, so its std band is drawn around it
    plot_seasonalcycle(
        data=[d - ref_data for d in to_list(data)],
        ref_data=xr.zeros_like(ref_data),
        std_data=std_data,
        style=style,
        title=f"Difference from {ref_label or 'reference'}",
        fig=fig,
        ax=ax_diff,
        legend=False,
        loglevel=loglevel,
    )
    legend_above(ax, fontsize=legend_fontsize)

    return fig, (ax, ax_diff)


def _extend_cycle(data: xr.DataArray, loglevel: str = "WARNING"):
    """
    Add december value at the beginning and january value at the end of the data
    for a cyclic plot

    Args:
        data (xr.DataArray): data to extend
        loglevel (str): logging level. Default is 'WARNING'
    Returns:
        data (xr.DataArray): extended data (if possible)
    """
    if data is None:
        raise ValueError("No data provided")

    logger = log_configure(loglevel, "ExtendCycle")

    try:
        left_data = data.isel(month=11)
        right_data = data.isel(month=0)
    except IndexError:
        logger.debug("No data for January or December")
        return data

    left_data["month"] = 0
    right_data["month"] = 13

    return xr.concat([left_data, data, right_data], dim="month", coords="different", compat="equals")
