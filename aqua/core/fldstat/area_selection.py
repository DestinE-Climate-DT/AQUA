import numpy as np
import regionmask
import xarray as xr

from aqua.core.data_model import AquaCoordNames
from aqua.core.default import DEFAULT_COORDS, DEFAULT_DATAMODEL
from aqua.core.logger import log_configure, log_history
from aqua.core.util import check_coordinates, to_list


class AreaSelection:
    """Class to select an area from an xarray Dataset."""

    def __init__(self, loglevel: str = "WARNING", data_model: str = DEFAULT_DATAMODEL):
        """
        Initialize the AreaSelection.

        Args:
            loglevel (str, optional): The logging level. Default is "WARNING".
            data_model (str, optional): Data model providing the coordinate names. Default is "aqua".
        """
        self.logger = log_configure(log_level=loglevel, log_name="AreaSelection")
        self.coords = AquaCoordNames(data_model)

    def select_area(
        self,
        data: xr.Dataset | xr.DataArray,
        lon: list | None = None,
        lat: list | None = None,
        box_brd: bool = True,
        drop: bool = False,
        lat_name: str = None,
        lon_name: str = None,
        region: regionmask.Regions | None = None,
        region_sel: str | int | list | None = None,
        mask_kwargs: dict = {},
        default_coords: dict | None = None,
        to_180: bool = True,
        frac_threshold: float | None = None,
    ) -> xr.Dataset | xr.DataArray:
        """
        Select a specific area from the dataset based on longitude and
        latitude ranges.

        Args:
            data (xr.Dataset or xr.DataArray): The input dataset or data array.
            lon (list, optional): The longitude range to select.
            lat (list, optional): The latitude range to select.
            box_brd (bool, optional): Whether to include box boundaries.
                Default is True.
            drop (bool, optional): Whether to drop non-selected data.
                Default is False.
            lat_name (str, optional): Name of latitude coordinate.
                Default is data_model AQUA_LATITUDE.
            lon_name (str, optional): Name of longitude coordinate.
                Default is data_model AQUA_LONGITUDE.
            region (regionmask.Regions, optional): A regionmask Regions object defining a class regions.
            region_sel (str, int or list, optional): The region(s) to select by name or number from the region object.
            mask_kwargs (dict, optional): Additional keyword arguments passed to region.mask().
            default_coords (dict, optional): Default coordinate ranges.
                If omitted, the longitude convention is inferred from the
                dataset coordinates and latitude defaults to [-90, 90].
            to_180 (bool, optional): Whether to convert the longitude convention of regionmask and
                box selections. For regionmask selections, the convention (-180..180 or 0..360) in which
                the selected region spans the smaller longitude range is used. Default is True.
            frac_threshold (float, optional): If set, select all cells whose fractional coverage by the
                selected regions is above this value (e.g. 0.0 keeps every cell touching the region),
                instead of only the cells whose center falls inside. Default is None (cell-center selection).

        Returns:
            xr.Dataset or None: The selected area dataset or None if no
            area is selected.
        """
        # By default we work with the AQUA data_model but we keep the
        # flexibility to adapt to other data models.
        lat_name = lat_name if lat_name is not None else self.coords.lat
        lon_name = lon_name if lon_name is not None else self.coords.lon
        if lat_name not in data.coords or lon_name not in data.coords:
            raise KeyError(
                f"Latitude or Longitude coordinates not found. Expected '{lat_name}' and '{lon_name}'."
                f"Found: {list(data.coords)}"
            )

        # Case1: Regionmask selection
        if region is not None:
            self.logger.info("A region was provided for area selection, lon/lat selection will be ignored.")

            if region_sel is None:
                raise ValueError("`region_sel` must be specified when using region argument.")

            # Normalize input to list
            region_sel = to_list(region_sel)

            # Convert region names to numbers if necessary
            region_numbers = [region.map_keys(name) if isinstance(name, str) else name for name in region_sel]

            # Masks are built on the original longitude convention: converting
            # beforehand would split regions crossing the dateline (e.g. New Zealand)
            if frac_threshold is None:
                # Default: select cells whose center falls inside the region
                mask = region.mask(data[lon_name], data[lat_name], **mask_kwargs)

                # Combine masks for selected regions
                reg_mask = xr.zeros_like(mask, dtype=bool)
                for rn in region_numbers:
                    reg_mask = reg_mask | (mask == rn)

                reg_mask = reg_mask.fillna(False)  # handle NaNs from regionmask
            else:
                # Select cells touching the region, based on the fractional coverage of each cell
                # Subset polygons before the eager, oversampled masks are allocated.
                mask_regions = region[region_numbers] if region_numbers else region
                frac = mask_regions.mask_3D_frac_approx(data[lon_name], data[lat_name], **mask_kwargs)
                reg_mask = frac.sel(region=region_numbers).sum("region") > frac_threshold

            selected = data.where(reg_mask, drop=drop)

            # Regions crossing Greenwich (e.g. Europe) or the dateline (e.g. New Zealand)
            # are split across the two ends of the longitude array in one of the two
            # conventions, and `.where(..., drop=True)` leaves a huge gap that plotting
            # renders as a band across the globe. Pick the convention in which the
            # selected region spans the smaller longitude range.
            if to_180:
                lon_sel = data[lon_name].values[reg_mask.any(lat_name).values]
                if lon_sel.size > 0:
                    span_180 = np.ptp((lon_sel + 180) % 360 - 180)
                    span_360 = np.ptp(lon_sel % 360)
                    if span_180 <= span_360:  # tie: keep the [-180, 180] behaviour
                        selected = self._to_180_and_sort(selected, lon_name)
                    else:
                        selected = self._to_360_and_sort(selected, lon_name)

            region_sel = [region.names[rs] if isinstance(rs, int) else rs for rs in region_sel]
            region_str = ", ".join([str(rs) for rs in region_sel])

            selected = log_history(selected, f"Regionmask selection: {region_str}")

            return selected

        # Case2: Coordinate-based selection

        # If both lon and lat are None, no selection is needed
        if lon is None and lat is None:
            return data

        default_coords = self._resolve_default_coords(data, lon_name=lon_name, default_coords=default_coords)

        lon, lat = check_coordinates(lon, lat, default_coords)

        # Detect whether the requested longitude selection crosses the
        # Greenwich meridian in the 0..360 system (e.g. lon becomes
        # [280, 30]). In that case we convert the final selected
        # longitudes to [-180, 180] and sort them so the selection is
        # contiguous for plotting.
        crossing_greenwich = default_coords.get("lon_min") == 0 and default_coords.get("lon_max") == 360 and lon[0] > lon[1]

        # Building the mask
        lat_condition = (
            (data[lat_name] >= lat[0]) & (data[lat_name] <= lat[1])
            if box_brd
            else (data[lat_name] > lat[0]) & (data[lat_name] < lat[1])
        )

        lon_condition = self._lon_condition(
            data, lon_name=lon_name, lon0=lon[0], lon1=lon[1], box_brd=box_brd, default_coords=default_coords
        )

        # Apply the selection on data
        selected = data.where(lat_condition & lon_condition, drop=drop)

        # If the selection crosses Greenwich in a 0..360 coordinate
        # system, optionally convert the selected lon coordinates to
        # [-180,180] and sort them so the chosen region is contiguous
        # for plotting. Use xarray operations where possible to stay
        # dask-friendly.
        if to_180 and crossing_greenwich and lon_name in selected.coords:
            # sort longitudes so they are ascending (-80 .. 30)
            selected = self._to_180_and_sort(selected, lon_name)

        selected = log_history(selected, f"Area selection: lat={lat}, lon={lon}")

        return selected

    def _resolve_default_coords(
        self,
        data: xr.Dataset | xr.DataArray,
        lon_name: str,
        default_coords: dict | None,
    ) -> dict:
        """Resolve coordinate defaults, inferring lon convention when needed."""
        if default_coords is not None:
            return default_coords

        inferred_coords = DEFAULT_COORDS.copy()
        lon_coord = data[lon_name]
        lon_min = float(lon_coord.min(skipna=True).values)
        lon_max = float(lon_coord.max(skipna=True).values)

        if lon_min < 0:
            inferred_coords["lon_min"] = -180
            inferred_coords["lon_max"] = 180

        self.logger.debug(
            "Resolved default coordinates %s from longitude range [%s, %s]",
            inferred_coords,
            lon_min,
            lon_max,
        )

        return inferred_coords

    def _to_180_and_sort(
        self,
        data: xr.Dataset | xr.DataArray,
        lon_name: str,
    ) -> xr.Dataset | xr.DataArray:
        """Convert a longitude coordinate from [0, 360] to [-180, 180] and sort by it.

        Used to keep a selection contiguous in index space when it crosses
        the Greenwich meridian in the original 0..360 convention (for both
        the regionmask-based and the box-based selection paths).
        """
        lon_da = data[lon_name]
        lon_conv = xr.where(lon_da > 180, lon_da - 360, lon_da)
        return data.assign_coords({lon_name: lon_conv}).sortby(lon_name)

    def _to_360_and_sort(
        self,
        data: xr.Dataset | xr.DataArray,
        lon_name: str,
    ) -> xr.Dataset | xr.DataArray:
        """Convert a longitude coordinate to [0, 360] and sort by it."""
        lon_conv = data[lon_name] % 360
        return data.assign_coords({lon_name: lon_conv}).sortby(lon_name)

    def _lon_condition(
        self,
        data,
        lon_name: str,
        lon0: float,
        lon1: float,
        box_brd: bool = True,
        default_coords: dict | None = None,
    ):
        """
        Build longitude selection condition. Support selections that
        cross the coordinate wrap (e.g. across Greenwich).

            Args:
                data: The dataset containing the longitude values.
                lon_name: The name of the longitude variable in the dataset.
                lon0: The first longitude value.
                lon1: The second longitude value.
                box_brd: Whether to include the boundaries in the selection.
                default_coords: The default coordinate system boundaries.

            Returns:
                A boolean mask for selecting the appropriate longitude values.
        """
        default_coords = default_coords or DEFAULT_COORDS

        lon = data[lon_name]

        # Normal case
        if lon0 <= lon1:
            return (lon >= lon0) & (lon <= lon1) if box_brd else (lon > lon0) & (lon < lon1)
        else:
            # Across Greenwich
            return (
                ((lon >= lon0) & (lon <= default_coords["lon_max"])) | ((lon >= default_coords["lon_min"]) & (lon <= lon1))
                if box_brd
                else ((lon > lon0) & (lon <= default_coords["lon_max"])) | ((lon >= default_coords["lon_min"]) & (lon < lon1))
            )
