__lazy_modules__ = ["matplotlib.pyplot"]
import matplotlib.pyplot as plt
import numpy as np
import xarray as xr

from aqua.core.logger import log_configure
from aqua.core.util import figure_size, legend_above, to_list, unit_to_latex

from .styles import ConfigStyle


def plot_histogram(
    data: xr.DataArray | list[xr.DataArray],
    ref_data: xr.DataArray | None = None,
    data_labels: list | None = None,
    ref_label: str | None = None,
    style: str | None = None,
    fig: plt.Figure | None = None,
    ax: plt.Axes | None = None,
    figsize: tuple | None = None,
    title: str | None = None,
    xlabel: str | None = None,
    ylabel: str | None = None,
    xlogscale: bool = False,
    ylogscale: bool = True,
    xmax: float | None = None,
    xmin: float | None = None,
    ymax: float | None = None,
    ymin: float | None = None,
    smooth: bool = False,
    smooth_window: int = 5,
    labelsize: int | None = None,
    legend_fontsize: str | float | None = None,
    loglevel: str = "WARNING",
):
    """
    Plot histogram or PDF data.

    Args:
        data (xr.DataArray | list[xr.DataArray]): Histogram data to plot.
            Must be xarray DataArrays with 'center_of_bin' dimension.
        ref_data (xr.DataArray, optional): Reference histogram data to plot.
        data_labels (list | None, optional): Labels for the data.
        ref_label (str | None, optional): Label for the reference data.
        style (str | None, optional): Style for the plot.
        fig (plt.Figure | None, optional): Matplotlib figure object.
        ax (plt.Axes | None, optional): Matplotlib axes object.
        figsize (tuple, optional): Figure size of a new figure. Defaults to figure_size(0.54), with the common width.
        title (str | None, optional): Title for the plot.
        xlabel (str | None, optional): Label for x-axis.
        ylabel (str | None, optional): Label for y-axis.
        xlogscale (bool, optional): Use logarithmic scale for x-axis.
        ylogscale (bool, optional): Use logarithmic scale for y-axis.
        xmax (float | None, optional): Maximum value for x-axis.
        xmin (float | None, optional): Minimum value for x-axis.
        ymax (float | None, optional): Maximum value for y-axis.
        ymin (float | None, optional): Minimum value for y-axis.
        smooth (bool, optional): Apply smoothing to the data.
        smooth_window (int, optional): Window size for smoothing.
        labelsize (int | None, optional): Font size for labels. Defaults to the style one.
        legend_fontsize (str | float | None, optional): Font size of the legend, above the axes in a figure created here.
            Defaults to the style one.
        loglevel (str, optional): Logging level.

    Returns:
        tuple: Matplotlib figure and axes objects.
    """
    logger = log_configure(loglevel, "plot_histogram")
    ConfigStyle(style=style, loglevel=loglevel)

    # Convert data to list
    data_list = to_list(data)

    # Create figure if needed
    new_figure = fig is None
    if new_figure:
        figsize = figure_size(0.55) if figsize is None else figsize  # 0.05 for the legend above the axes
        fig = plt.figure(figsize=figsize, layout="constrained")  # margins fitted to the labels
    if ax is None:
        ax = fig.add_subplot(1, 1, 1)

    logger.debug(f"Plotting {len(data_list)} histograms")

    # Plot data
    for i, d in enumerate(data_list):
        if "center_of_bin" not in d.dims:
            logger.warning(f"Data {i} has no 'center_of_bin' dimension, skipping")
            continue

        x = d.center_of_bin.values
        y = d.values

        # Apply smoothing if requested
        if smooth:
            y = _smooth_data(y, window_size=smooth_window)

        label = data_labels[i] if data_labels and i < len(data_labels) else None
        ax.plot(x, y, label=label, linewidth=2, zorder=3)

    # Handle reference data
    if ref_data is not None:
        if "center_of_bin" in ref_data.dims:
            x_ref = ref_data.center_of_bin.values
            y_ref = ref_data.values

            # Apply smoothing if requested
            if smooth:
                y_ref = _smooth_data(y_ref, window_size=smooth_window)

            ax.plot(
                x_ref,
                y_ref,
                label=ref_label if ref_label else "Reference",
                color="black",
                linestyle="-",
                linewidth=2,
                alpha=1.0,
                zorder=1,
            )

    # Set scales
    if xlogscale:
        ax.set_xscale("log")
    if ylogscale:
        ax.set_yscale("log")

    # Set limits
    if xmin is not None or xmax is not None:
        ax.set_xlim(left=xmin, right=xmax)
    if ymin is not None or ymax is not None:
        ax.set_ylim(bottom=ymin, top=ymax)

    # Finalize plot
    ax.grid(True, linestyle="-", alpha=0.3)

    # Set labels
    first_data = data_list[0]

    if xlabel is None:
        # Get a descriptive name from center_of_bin attributes
        if "center_of_bin" in first_data.dims:
            var_name = (
                getattr(first_data.center_of_bin, "long_name", None)
                or getattr(first_data.center_of_bin, "standard_name", None)
                or "Value"
            )
            var_units = getattr(first_data.center_of_bin, "units", None)

            if var_units and var_name:
                xlabel = f"{var_name} [{unit_to_latex(var_units)}]"
            elif var_name:
                xlabel = var_name
            else:
                xlabel = "Value"
        else:
            xlabel = "Value"

    ax.set_xlabel(xlabel, fontsize=labelsize or plt.rcParams["axes.labelsize"])

    if ylabel is None:
        # Determine if this is a PDF or histogram based on data units attribute
        is_pdf = hasattr(first_data, "units") and "probability" in str(first_data.units).lower()

        if is_pdf:
            # For PDF, try to get the inverse units from center_of_bin
            if hasattr(first_data, "center_of_bin") and hasattr(first_data.center_of_bin, "units"):
                bin_units = first_data.center_of_bin.units
                ylabel = f"Probability Density [1/({unit_to_latex(bin_units)})]"
            else:
                ylabel = "Probability Density"
        else:
            ylabel = "Counts"

    ax.set_ylabel(ylabel, fontsize=labelsize or plt.rcParams["axes.labelsize"])

    # Set title if provided
    if title:
        ax.set_title(title)

    if data_labels or ref_label:
        if new_figure:  # after the title, raised above the legend
            legend_above(ax, fontsize=legend_fontsize)
        else:
            ax.legend(loc="upper right", fontsize=legend_fontsize)

    return fig, ax


def _smooth_data(data, window_size=5):
    """
    Apply moving average smoothing to data.

    Args:
        data (array): Data to smooth.
        window_size (int): Size of smoothing window.

    Returns:
        array: Smoothed data.
    """
    if window_size < 2:
        return data

    # Simple moving average
    kernel = np.ones(window_size) / window_size
    smoothed = np.convolve(data, kernel, mode="same")

    # Fix edges
    for i in range(window_size // 2):
        smoothed[i] = np.mean(data[: i + window_size // 2 + 1])
        smoothed[-(i + 1)] = np.mean(data[-(i + window_size // 2 + 1) :])

    return smoothed
