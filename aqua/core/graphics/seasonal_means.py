__lazy_modules__ = ["matplotlib.pyplot"]
import dask
import matplotlib.pyplot as plt
import xarray as xr

from aqua.core.util import figure_size

from .lat_lon_profiles import plot_lat_lon_profiles
from .styles import ConfigStyle


def plot_seasonal_lat_lon_profiles(
    seasonal_data,
    ref_data=None,
    ref_std_data=None,
    style: str = None,
    loglevel="WARNING",
    data_labels: list = None,
    title: str = None,
    ref_label: str = None,
    figsize: tuple | None = None,
):
    """
    Plot seasonal lat-lon profiles in a 2x2 subplot layout for the four meteorological seasons.

    This function creates exactly 4 subplots arranged in a 2x2 grid, each showing lat-lon
    profiles for a specific season. The seasons are hardcoded and must be provided in the
    exact order: [DJF, MAM, JJA, SON].

    Args:
        seasonal_data (list): List of exactly 4 elements, one for each season.
            Must be in order: [DJF, MAM, JJA, SON].
            Each element can be either:
            - A single xarray DataArray (for single model)
            - A list of xarray DataArrays (for multiple models)

            Examples:
            Single model: [djf_data, mam_data, jja_data, son_data]
            Multiple models: [[model1_djf, model2_djf], [model1_mam, model2_mam], ...]

            DJF = December-January-February (Winter)
            MAM = March-April-May (Spring)
            JJA = June-July-August (Summer)
            SON = September-October-November (Autumn)
        ref_data (list, optional): Reference data for each season, same structure as seasonal_data.
        ref_std_data (list, optional): Reference standard deviation data for each season.
        style (str, optional): Style configuration for the plot.
        loglevel (str): Logging level.
        data_labels (list, optional): List of data_labels for each subplot. If provided, must have 4 elements.
        title (str, optional): Overall title for the 2x2 subplot figure.
        ref_label (str, optional): Label for the reference data in the legend.
        figsize (tuple, optional): Figure size in inches. Default is figure_size(0.67), with the common width.

    Returns:
        fig, axs: Matplotlib figure and axes objects (2x2 subplot layout).

    Raises:
        ValueError: If seasonal_data is not a list of exactly 4 elements.
    """
    ConfigStyle(style=style, loglevel=loglevel)

    # Validate seasonal_data structure
    if not isinstance(seasonal_data, list) or len(seasonal_data) != 4:
        raise ValueError("seasonal_data must be a list of 4 elements: [DJF, MAM, JJA, SON]")

    # Validate and prepare data labels
    for i, season_data in enumerate(seasonal_data):
        if isinstance(season_data, list):
            if not all(isinstance(d, xr.DataArray) for d in season_data):
                raise ValueError(f"Season {i} contains non-DataArray elements")
        elif not isinstance(season_data, xr.DataArray):
            raise ValueError(f"Season {i} must be DataArray or list of DataArrays")

    # One compute for all the panels, which would otherwise read lazy data again for each line and band
    seasonal_data, ref_data, ref_std_data = dask.compute(seasonal_data, ref_data, ref_std_data)

    figsize = figure_size(0.67) if figsize is None else figsize
    fig, axs = plt.subplots(2, 2, figsize=figsize, layout="constrained")
    axs = axs.flatten()
    season_names = ["DJF", "MAM", "JJA", "SON"]

    # Plot the 4 seasonal subplots
    for i, ax in enumerate(axs):
        season_data = seasonal_data[i]
        season_title = season_names[i]
        season_ref_data = ref_data[i] if ref_data is not None and i < len(ref_data) else None
        season_ref_std_data = ref_std_data[i] if ref_std_data is not None and i < len(ref_std_data) else None

        _, _ = plot_lat_lon_profiles(
            data=season_data,
            ref_data=season_ref_data,
            ref_std_data=season_ref_std_data,
            ref_label=ref_label,
            data_labels=data_labels,
            style=style,
            fig=fig,
            ax=ax,
            loglevel=loglevel,
        )

        ax.set_title(season_title)
        ax.grid(True, linestyle="--", alpha=0.7)
        if ax.get_legend():
            ax.get_legend().remove()

    # One legend for the whole figure, below the panels, so that it never covers the profiles
    handles, labels = axs[0].get_legend_handles_labels()
    if handles:
        ncol = min(len(labels), 3)  # more entries in one row would be wider than the figure
        # matplotlib fills the columns first: reorder the entries so that they read row by row
        order = [i for col in range(ncol) for i in range(col, len(labels), ncol)]
        handles, labels = [handles[i] for i in order], [labels[i] for i in order]
        fig.legend(handles, labels, loc="outside lower center", ncol=ncol, frameon=False, fontsize="medium")

    # Add overall title if provided (placed by the constrained layout, as the legend)
    if title:
        fig.suptitle(title)

    return fig, axs
