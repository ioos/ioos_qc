"""Tests based on the IOOS QARTOD manuals."""

from __future__ import annotations

import logging
import warnings
from collections import namedtuple
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence
    from numbers import Real

import numpy as np
import pandas as pd
import shapely

try:
    from numba.core.errors import NumbaTypeError
except ImportError:
    NumbaTypeError = TypeError

from ioos_qc.utils import (
    add_flag_metadata,
    great_circle_distance,
    isfixedlength,
    isnan,
    mapdates,
)

L = logging.getLogger(__name__)


class QartodFlags:
    """Primary flags for QARTOD."""

    GOOD = 1
    UNKNOWN = 2
    SUSPECT = 3
    FAIL = 4
    MISSING = 9


FLAGS = QartodFlags  # Default name for all check modules
NOTEVAL_VALUE = QartodFlags.UNKNOWN

WEEK_PERIODS = [
    "week",
    "weekofyear",
]

span = namedtuple("Span", "minv maxv")  # noqa: PYI024


def check_span(arr: Sequence[Real]) -> span:
    """Check that a span has 2 values and return it sorted as a Span(minv, maxv)."""
    isfixedlength(arr, 2)
    return span(*sorted(arr))


@add_flag_metadata(
    standard_name="aggregate_quality_flag",
    long_name="Aggregate Quality Flag",
    aggregate=True,
)
def aggregate(results: list) -> np.ma.MaskedArray:
    """Runs qartod_compare against all other qartod tests in results."""
    all_tests = [r.results for r in results]
    return qartod_compare(all_tests)


def qartod_compare(
    vectors: Sequence[Sequence[Real]],
) -> np.ma.MaskedArray:
    """Aggregates an array of flags by precedence into a single array.

    Parameters
    ----------
    vectors
        An array of uniform length arrays representing individual flags

    Returns
    -------
    flag_arr
        A masked array of aggregated flag data.

    """
    shapes = [v.shape[0] for v in vectors]
    if not all(v.ndim == 1 for v in vectors) or not all(s == shapes[0] for s in shapes):
        msg = f"Vectors are not the same size.\n{vectors=}"
        raise ValueError(msg)

    result = np.ma.empty(shapes[0])
    result.fill(QartodFlags.MISSING)

    priorities = [
        QartodFlags.MISSING,
        QartodFlags.UNKNOWN,
        QartodFlags.GOOD,
        QartodFlags.SUSPECT,
        QartodFlags.FAIL,
    ]
    # For each of the priorities in order, set the resultant array to the the
    # flag where that flag exists in each of the vectors.
    for p in priorities:
        for v in vectors:
            idx = np.where(v == p)[0]
            result[idx] = p
    return result.astype("uint8")


@add_flag_metadata(
    standard_name="location_test_quality_flag",
    long_name="Location Test Quality Flag",
)
def location_test(
    lon: Sequence[Real],
    lat: Sequence[Real],
    range_max: Real | None = None,
    range_method: str = "haversine",
) -> np.ma.core.MaskedArray:
    """Checks that a location is within reasonable bounds.

    Checks that longitude and latitude are within reasonable bounds of
    lon = [-180, 180] and lat = [-90, 90]. Points outside of these bounds
    are flagged as FAIL.

    Optionally, check for a maximum range parameter in great circle
    distance (meters) between points. If this amount is exceeded, data
    are flagged as SUSPECT. If this range is specified, it defaults to the
    'haversine' algorithm for quick distance estimates.

    Missing data are flagged as MISSING. All other points are flagged as
    PASS.

    Note that this test returns flags based on both latitude and longitude
    but does not flag the individual streams.

    To check flags within a designated area, see the `location_bounds_test`.
    To check for locations on land, see the `location_on_land_test`.

    Parameters
    ----------
    lon
        Longitudes as a numeric numpy array or list of numbers.
    lat
        Latitudes as a numperic numpy array or list of numbers.
    range_max
        The maximum allowed distance between points as expressed in meters [optional].
    range_method
        Algorithm 'haversine' or 'wgs84` for calculating distance between points.
        Defaults to `haversine` for speed. Choose `wgs84` for higher accuracy [optional].

    Returns
    -------
    flag_arr
        A masked array of flag values equal in size to that of the input.

    """
    lon = np.ma.masked_invalid(np.array(lon).astype(np.float64))
    lat = np.ma.masked_invalid(np.array(lat).astype(np.float64))

    if lon.shape != lat.shape:
        msg = f"Longitude ({lon.shape}) and latitude ({lat.shape}) are different sizes."
        raise ValueError(msg)

    # Save original shape
    original_shape = lon.shape
    lon = lon.flatten()
    lat = lat.flatten()

    # Initialize flags as all passing, to be overwritten as the tests continue
    flag_arr = np.ma.ones(lon.size, dtype="uint8")

    # If *either* lat or lon are masked, set the flag to MISSING for the point
    mloc = lon.mask | lat.mask
    flag_arr[mloc] = QartodFlags.MISSING

    # Reassign points where only one of lat/lon are missing to FAIL
    mismatch = lon.mask != lat.mask
    flag_arr[mismatch] = QartodFlags.FAIL

    # Points that are otherwise impossible, flagged as FAIL at the end
    lat_max = 90
    lon_max = 180
    out_of_bounds = ((np.abs(lat) > lat_max) | (np.abs(lon) > lon_max)).filled(fill_value=False)

    # Optional check for distance between points
    if range_max is not None and lon.size > 1:
        # Impossible positions can't produce meaningful distances; treat them like missing
        lat_d = np.where(out_of_bounds, np.nan, lat.filled(np.nan))
        lon_d = np.where(out_of_bounds, np.nan, lon.filled(np.nan))
        if range_method.lower() == "wgs84":
            # High accuracy at the cost of speed
            d = great_circle_distance(lat_d, lon_d)
        elif range_method.lower() == "haversine":
            # High speed at the cost of accuracy
            try:
                import gsw  # noqa: PLC0415
            except ImportError as err:
                msg = "'gsw' is missing from the current environment. See 'extras' dependencies in pyproject.toml"
                raise ImportError(msg) from err
            d = np.insert(gsw.geostrophy.distance(lat=lat_d, lon=lon_d), 0, 0)
        else:
            msg = f"Unknown value for range_method: '{range_method}'.Expected 'wgs84' or 'haversine'."
            raise ValueError(msg)
        flag_arr[(d > range_max) & (flag_arr == QartodFlags.GOOD)] = QartodFlags.SUSPECT

    # All points that are otherwise impossible are flagged as FAIL to overwrite results from optional checks.
    flag_arr[out_of_bounds] = QartodFlags.FAIL

    return flag_arr.reshape(original_shape)


@add_flag_metadata(
    standard_name="location_on_land_quality_flag",
    long_name="Location on Land Quality Flag",
)
def location_on_land_test(
    lon: Sequence[Real],
    lat: Sequence[Real],
) -> np.ma.core.MaskedArray:
    """Checks that the location is not on land.

    Checks that the coordinates given in latitude and
    longitude are not on land using the University of Hawaii
    GSHHG database.

    https://www.soest.hawaii.edu/pwessel/gshhg/

    Coordinates identified to be on land are flagged as FAIL.
    Otherwise, flags are returned as PASS.

    Parameters
    ----------
    lon
        Longitudes as a numeric numpy array or list of numbers.
    lat
        Latitudes as a numperic numpy array or list of numbers.

    Returns
    -------
    flag_arr
        A masked array of flag values.

    Example
    -------
    Given 5 points, where indexes 0 and 3 are on land:

    >>> lat = np.array([61.4, 0, 38.045286,  38.244164,  29.282811])
    >>> lon = np.array([87.4, 0, 141.287681, 140.838304, -94.779981])
    >>> flags = location_on_land_test(lon=lon, lat=lat)
    >>> flags
    masked_array(data=[4, 1, 1, 4, 1],
                 mask=[False, False, False, False, False],
           fill_value=np.uint64(999999),
                dtype=uint8)

    """
    try:
        from roaring_landmask import RoaringLandmask  # noqa: PLC0415
    except ImportError as err:
        msg = "'roaring_landmask' missing from environment. See 'extras' dependencies in pyproject.toml"
        raise ImportError(msg) from err

    landmask = RoaringLandmask.new()

    lon = np.asarray(lon)
    lat = np.asarray(lat)

    flag_arr = np.ma.ones(lon.size, dtype="uint8")

    on_land = landmask.contains_many(lon, lat)
    flag_arr.mask = on_land
    flag_arr[flag_arr.mask] = QartodFlags.FAIL
    return flag_arr


@add_flag_metadata(
    standard_name="location_bounds_test_quality_flag",
    long_name="Location Bounds Test Quality Flag",
)
def location_bounds_test(
    lon: Sequence[Real],
    lat: Sequence[Real],
    shape: shapely.Polygon | Sequence[tuple[Real, Real]],
    flag_area: str = "outside",
) -> np.ma.MaskedArray:
    """Checks the locations against a defined shape.

    Given vectors of longitude and latitude of equal size, this test will flag inside
    (flag_area = "inside") or outside (flag_area = "outside") of a designated area (shape).

    Items found to violate this rule are flagged as FAIL. If NaNs are found in either
    the longitude or latitude, the point is flagged as MISSING. Otherwise, the point is
    flagged as PASS.

    Points that fall exactly on a shape's border are considered "outside" the shape, unless
    flag_area is set to "inside".

    Parameters
    ----------
    lon
        Longitudes as a numeric numpy array or list of numbers.
    lat
        Latitudes as a numperic numpy array or list of numbers.
    shape
        A shapely.Polygon object or sequence of tuples defining the geographic bounds for flagging.
        These shapes are constructed using (lon, lat) pairs.
    flag_area
        Instructions for flagging the "inside" or "outside" of the shape, as a string.
        Defaults to "outside".

    Returns
    -------
    flag_arr
        A masked array of flag values.

    Example
    -------
    When flagging outside of a designated area, where the first and last point are outside:

    >>> shape = Polygon(((-78.696116, 24.562267),(-77.844899, 23.543749),(-77.506013, 24.707798)))
    >>> lat = np.array([25.169938,  24.316908,  24.316908,])
    >>> lon = np.array([-78.680106, -78.151764, -77.167128,])
    >>> flags = location_bounds_test(lon=lon, lat=lat, shape=shape, flag_area="outside")
    >>> flags
    masked_array(data=[4, 1, 4],
             mask=False,
       fill_value=np.uint64(999999),
            dtype=uint8)

    Flagging inside the designated area can be done by changing `flag_area` to 'inside'.

    >>> flags = location_bounds_test(lon=lon, lat=lat, shape=shape, flag_area="inside")
    >>> flags
    masked_array(data=[1, 4, 1],
             mask=False,
       fill_value=np.uint64(999999),
            dtype=uint8)

    """
    #   Check on the shape's properties
    if isinstance(shape, tuple):
        min_size = 3
        if len(shape) < min_size:
            err = "Polygons require at least 3 points."
            raise ValueError(err)
        shape = shapely.Polygon(shape)
    elif isinstance(shape, list):
        bbox_dimension = 4
        if len(shape) == bbox_dimension:
            #   Attempt to build the legacy `bbox` into a rectangle
            minx, miny, maxx, maxy = shape
            shape = shapely.Polygon(
                [
                    (minx, miny),
                    (maxx, miny),
                    (maxx, maxy),
                    (minx, maxy),
                ],
            )

    #   Turn the other inputs into numpy arrays
    lon = np.ma.masked_invalid(np.array(lon).astype(np.float64))
    lat = np.ma.masked_invalid(np.array(lat).astype(np.float64))
    if lon.shape != lat.shape:
        msg = f"Longitude ({lon.shape}) and latitude ({lat.shape}) are different sizes."
        raise ValueError(msg)
    lon = lon.flatten()
    lat = lat.flatten()

    #   Init flags to 1
    flag_arr = np.ma.ones(lon.size, dtype="uint8")

    #   Define the valid points for using the test on
    nan_mask = np.isnan(lon) | np.isnan(lat)
    flag_arr[nan_mask] = QartodFlags.MISSING
    valid = ~nan_mask

    #   Demarcate what is inside the shape and what is not
    inside = shapely.contains_xy(shape, lon, lat)
    if flag_area == "outside":
        #   flag the areas outside of the shape
        bad_pts = ~inside
    elif flag_area == "inside":
        bad_pts = inside
    else:
        err = f"Unknown setting for 'flag_area': {flag_area}"
        raise ValueError(err)
    flag_arr[bad_pts & valid] = QartodFlags.FAIL
    return flag_arr


@add_flag_metadata(
    standard_name="gross_range_test_quality_flag",
    long_name="Gross Range Test Quality Flag",
)
def gross_range_test(
    inp: Sequence[Real],
    fail_span: tuple[Real, Real],
    suspect_span: tuple[Real, Real] | None = None,
) -> np.ma.core.MaskedArray:
    """Checks that values are within reasonable range bounds.

    Given a 2-tuple of minimum/maximum values, flag data outside of the given
    range as FAIL data.  Optionally also flag data which falls outside of a user
    defined range as SUSPECT. Missing and masked data is flagged as MISSING.

    Parameters
    ----------
    inp
        Input data as a numeric numpy array or a list of numbers.
    fail_span
        2-tuple range which to flag outside data as FAIL.
    suspect_span
        2-tuple range which to flag outside data as SUSPECT. [optional]

    Returns
    -------
    flag_arr
        A masked array of flag values equal in size to that of the input.

    Examples
    --------
    Note that any input `inp` should be a sequence of numerical values that can be converted to numpy.

    >>> flags = gross_range_test(inp=[1, 2, 3, 4, 8], fail_span=(0, 5), suspect_span=(1, 4))
    >>> flags
    masked_array(data=[1, 1, 1, 1, 4],
                mask=False,
        fill_value=np.uint64(999999),
                dtype=uint8)

    """
    #   Fail or "sensor" span
    sspan = check_span(arr=fail_span)

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        inp = np.ma.masked_invalid(np.array(inp).astype(np.float64))

    # Save original shape
    original_shape = inp.shape
    inp = inp.flatten()
    # Start with everything as passing (1)
    flag_arr = np.ma.ones(inp.size, dtype="uint8")

    # If the value is masked set the flag to MISSING
    flag_arr[inp.mask] = QartodFlags.MISSING

    if suspect_span is not None:
        #   Suspect or "user" span
        uspan = check_span(arr=suspect_span)
        if uspan.minv < sspan.minv or uspan.maxv > sspan.maxv:
            msg = f"Suspect {uspan} must fall within the Fail {sspan}"
            raise ValueError(msg)
        # Flag suspect outside of user span
        with np.errstate(invalid="ignore"):
            flag_arr[(inp < uspan.minv) | (inp > uspan.maxv)] = QartodFlags.SUSPECT

    # Flag suspect outside of sensor span
    with np.errstate(invalid="ignore"):
        flag_arr[(inp < sspan.minv) | (inp > sspan.maxv)] = QartodFlags.FAIL

    return flag_arr.reshape(original_shape)


@add_flag_metadata(
    standard_name="percentile_range_test_quality_flag",
    long_name="Percentile Range Test Quality Flag",
)
def percentile_range_test(
    inp: Sequence[Real],
    low_percentile: Real = 5,
    hi_percentile: Real = 95,
    pad: Real = 0.0,
) -> np.ma.core.MaskedArray:
    """Checks for statistically abnormal values in the array.

    Given an array of numeric values, this test identifies abnormal high and low
    values at statistical percentiles. These default to the 5th and 95th percentiles
    for the data if not user-defined. In addition, the user may specify a padding
    value for additional coverage.

    If the point's (value < low_percentile_value - pad) or
    (high_percentile value + pad < value) then the point is flagged as SUSPECT.
    Points within the data which are NaN are flagged as MISSING. Otherwise, points
    are flagged as PASS.

    Parameters
    ----------
    inp
        Input array as a numeric numpy array or list of real numbers.
    low_percentile
        A user-defined low-percentile numeric bound, defaults to 5 (optional).
    hi_percentile
        A user-defined high-percentile numeric bound, defaults to 95 (optional).
    pad
        A user-defined, numeric padding value for adding atop the hi/low percentile
        values. Defaults to 0 (optional).

    Returns
    -------
    flag_arr
        A masked array of flag values equal in size to that of the input `inp`.

    Examples
    --------
    Say we have some values that we are expecting to be clusered around a specific
    range and we want to flag potential outliers that exceed the largest values
    in the data array including a little wiggle room.

    >>> data = np.array([4.1, 4.0, 4.3, 4.5, 6.1, 6.2])
    >>> flags = percentile_range_test(data)
    >>> flags
    masked_array(data=[1, 3, 1, 1, 1, 3],
             mask=False,
       fill_value=np.uint64(999999),
            dtype=uint8)

    This has flagged the statistically lowest and highest value as SUSPECT with no
    padding specified.

    """
    original_shape = inp.shape
    inp = np.ma.asarray(inp, dtype=float).flatten()
    flag_arr = np.ma.ones(inp.size, dtype="uint8")

    inp.mask = np.isnan(inp.data)
    flag_arr[inp.mask] = QartodFlags.MISSING
    valid = ~inp.mask

    low, hi = np.percentile(inp.data[valid], [low_percentile, hi_percentile])
    bound_low = low - pad
    bound_hi = hi + pad

    flag_arr[(inp < bound_low) | (inp > bound_hi)] = QartodFlags.SUSPECT
    return flag_arr.reshape(original_shape)


class ClimatologyConfig:
    """Legacy config object for the climatology test.

    Parameters
    ----------
    tspan
        2-tuple range.
        If period is defined, then this is a numeric range.
        If period is not defined, then its a date range.
    fspan
        (optional) 2-tuple range of valid values. This is passed in as the fail_span to the gross_range_test.
    vspan
        2-tuple range of valid values. This is passed in as the suspect_span to the gross_range test.
    zspan
        (optional) Vertical (depth) range, in meters positive down
    period
        (optional) The unit the tspan argument is in. Defaults to datetime object
        but can also be any attribute supported by a pandas Timestamp object.

        See: https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.Timestamp.html

        Options:
            * year
            * week / weekofyear
            * day_of_year
            * day_of_week
            * quarter

    """

    mem = namedtuple(  # noqa: PYI024
        "window",
        [
            "tspan",
            "fspan",
            "vspan",
            "zspan",
            "period",
        ],
    )

    def __init__(self, members=None) -> None:
        members = members or []
        self._members = members

    @property
    def members(self):
        return self._members

    def values(self, tind: pd.Timestamp, zind=None):
        """Parameters
        ----------
        tind
            Value to test for inclusion between time bounds

        """
        span = (None, None)
        for m in self._members:
            # If a period is defined, extract the attribute from the
            # pd.Timestamp object before comparison. The min and max
            # values are in this period unit already.
            # If a period isn't defined, make a new Timestamp object
            # to align with the above name 'tind_copy'
            tind_copy = getattr(tind, m.period) if m.period is not None else tind

            # If we are between times
            if tind_copy > m.tspan.minv and tind_copy <= m.tspan.maxv:
                if not isnan(zind) and not isnan(m.zspan):
                    # If we are between depths
                    if zind > m.zspan.minv and zind <= m.zspan.maxv:
                        span = m.vspan
                elif isnan(zind) and isnan(m.zspan):
                    span = m.vspan
        return span

    def add(
        self,
        tspan: tuple[Real, Real],
        vspan: tuple[Real, Real],
        fspan: tuple[Real, Real] | None = None,
        zspan: tuple[Real, Real] | None = None,
        period: str | None = None,
    ) -> None:
        if not isfixedlength(tspan, 2):
            msg = f"{tspan=}, expected 2."
            raise ValueError(msg)
        # If period is defined, tspan is a numeric
        # if it isn't defined, its a parsable date
        tspan = span(*sorted(tspan)) if period is not None else span(*sorted([pd.Timestamp(tspan[0]), pd.Timestamp(tspan[1])]))

        if not isfixedlength(vspan, 2):
            msg = f"{vspan=}, expected 2."
            raise ValueError(msg)
        vspan = span(*sorted(vspan))

        if fspan is not None:
            if not isfixedlength(fspan, 2):
                msg = f"{fspan=}, expected 2."
                raise ValueError(msg)
            fspan = span(*sorted(fspan))

        if zspan is not None:
            if not isfixedlength(zspan, 2):
                msg = f"{zspan=}, expected 2."
                raise ValueError(msg)
            zspan = span(*sorted(zspan))

        if period is not None:
            # Test to make sure this is callable on a Timestamp
            try:
                getattr(pd.Timestamp.now(), period)
            except AttributeError as err:
                msg = f'The period "{period}" is not recognized'
                raise ValueError(msg) from err

        self._members.append(
            self.mem(
                tspan,
                fspan,
                vspan,
                zspan,
                period,
            ),
        )

    def check(self, tinp, inp, zinp):
        # Start with everything as UNKNOWN (2)
        flag_arr = np.ma.empty(inp.size, dtype="uint8")
        flag_arr.fill(QartodFlags.UNKNOWN)

        # If the value is masked set the flag to MISSING
        flag_arr[inp.mask] = QartodFlags.MISSING

        # Iterate over each member and apply its spans on the input data.
        # Member spans are applied in order and any data points that fall into
        # more than one member are flagged by each one.
        for m in self._members:
            if m.period is not None:
                # If a period is defined, extract the attribute from the
                # pd.DatetimeIndex object before comparison. The min and max
                # values are in this period unit already.
                if m.period in WEEK_PERIODS:
                    # The weekofyear accessor was deprecated
                    tinp_copy = pd.Index(
                        tinp.isocalendar().week,
                        dtype="int64",
                    )
                else:
                    tinp_copy = getattr(tinp, m.period).to_series()
            else:
                # If a period isn't defined, make a new Timestamp object
                # to align with the above name 'tinp_copy'
                tinp_copy = tinp

            # If a zspan is defined but we don't have z input (zinp), skip this member
            if not isnan(m.zspan) and not zinp.count():
                continue

            # Indexes that align with the T
            t_idx = (tinp_copy >= m.tspan.minv) & (tinp_copy <= m.tspan.maxv)

            # Indexes that align with the Z
            if not isnan(m.zspan):
                # Only test non-masked values between the min and max.
                # Ignore warnings about comparing masked values
                with np.errstate(invalid="ignore"):
                    z_idx = (~zinp.mask) & (zinp >= m.zspan.minv) & (zinp <= m.zspan.maxv)
            else:
                # If there is no z data in the config, don't try to filter by depth!
                # Set z_idx to all True to prevent filtering
                # Must use inp.data to create masked array so that the masked value is ignored when we assign the FAIL, SUSPECT, and GOOD flags
                z_idx = np.ma.array(
                    data=~np.isnan(inp.data),
                    mask=inp.mask,
                    fill_value=999999,
                )

            # Combine the T and Z indexes
            values_idx = t_idx & z_idx

            # Failed and suspect data for this value span. Combining fail_idx or
            # suspect_idx with values_idx represents the subsets of data that should be
            # fail and suspect respectively.
            fail_idx = (inp < m.fspan.minv) | (inp > m.fspan.maxv) if not isnan(m.fspan) else np.zeros(inp.size, dtype=bool)

            suspect_idx = (inp < m.vspan.minv) | (inp > m.vspan.maxv)

            with np.errstate(invalid="ignore"):
                flag_arr[(values_idx & fail_idx)] = QartodFlags.FAIL
                flag_arr[(values_idx & ~fail_idx & suspect_idx)] = QartodFlags.SUSPECT
                flag_arr[(values_idx & ~fail_idx & ~suspect_idx)] = QartodFlags.GOOD

        return flag_arr

    @staticmethod
    def convert(config):
        # Create a ClimatologyConfig object if one was not passed in
        if isinstance(config, ClimatologyConfig):
            return config

        c = ClimatologyConfig()
        for climate_config_dict in config:
            c.add(**climate_config_dict)
        return c


def climatology_config(
    config: Sequence[dict],
) -> list[dict]:
    """Validate and normalise a climatology configuration.

    Each entry ("window") of the config is a dict with the keys below. The
    returned list has the same shape, with every span sorted into a
    `Span(minv, maxv)` namedtuple and missing optional keys set to `None`.

    Note: If the user specifies a legacy `ClimatologyConfig` object, it will also be
    accepted.

    Parameters
    ----------
    config
        A sequence of dicts, one per climatology window:
            * `tspan` - 2-tuple time range (inclusive). Dates if `period` is
                not given, otherwise numbers in units of `period`.
            * `vspan` - 2-tuple range of valid values. Outside is SUSPECT.
            * `fspan` - (optional) 2-tuple range. Outside is FAIL. Must contain `vspan`.
            * `zspan` - (optional) 2-tuple depth range (inclusive), meters positive down.
            * `period` - (optional) Any `pandas.DatetimeIndex` attribute:
                month, quarter, day_of_year, day_of_week,
                year, or week/weekofyear (ISO week).

    Returns
    -------
    windows
        A list of validated window dicts.

    """
    #   Accept the legacy ClimatologyConfig object (anything with .members) by turning it to
    #   a dictionary
    if hasattr(config, "members"):
        config = [m._asdict() for m in config.members]

    good_args = {"tspan", "vspan", "fspan", "zspan", "period"}
    windows = []
    for window in config:
        #   Typo checking
        unknown = set(window) - good_args
        if unknown:
            msg = f"Potential typo in climatology test: {unknown}"
            raise ValueError(msg)

        period = window.get("period")
        if period is not None and not hasattr(pd.Timestamp(0), period):
            msg = f"The period ({period}) is not recognized. Check input params."
            raise ValueError(msg)

        #   Check tspan against a period
        tspan = window["tspan"]
        if period is None:
            #   No period means tspan is a pair of dates
            isfixedlength(tspan, 2)
            tspan = [pd.Timestamp(t) for t in tspan]

        #   Bulk sanitize the rest of our spans, using .get for the optional params
        tspan = check_span(tspan)
        vspan = check_span(window["vspan"])
        fspan = window.get("fspan")
        if fspan is not None:
            fspan = check_span(fspan)
        zspan = window.get("zspan")
        if zspan is not None:
            zspan = check_span(zspan)

        if fspan is not None and (vspan.minv < fspan.minv or vspan.maxv > fspan.maxv):
            msg = f"vspan {vspan} must fall within fspan {fspan}."
            raise ValueError(msg)

        windows.append(
            {"tspan": tspan, "vspan": vspan, "fspan": fspan, "zspan": zspan, "period": period},
        )
    return windows


@add_flag_metadata(
    standard_name="climatology_test_quality_flag",
    long_name="Climatology Test Quality Flag",
)
def climatology_test(
    config: Sequence[dict],
    inp: Sequence[Real],
    tinp: Sequence[Real],
    zinp: Sequence[Real] | None = None,
) -> np.ma.core.MaskedArray:
    """Checks that values fall within seasonal (and optionally depth-dependent) ranges.

    Each window of the config selects the points that fall within its `tspan`
    (and `zspan`, if given) and runs the `gross_range_test` on them, using
    `vspan` as the suspect span and `fspan` (if given) as the fail span.
    Windows are applied in order, so a point covered by more than one window
    keeps the flag from the last one.

    Parameters
    ----------
    config
        A sequence of dicts, one per climatology window. See `climatology_config` for the accepted keys.
    inp
        Input data as a numeric numpy array or a list of numbers.
    tinp
        Time data as a sequence of datetime objects compatible with pandas DatetimeIndex.
        This includes numpy datetime64, python datetime objects and pandas Timestamp object.
        If anything else is passed in the format is assumed to be seconds since the unix epoch.
    zinp
        (optional) Z (depth) data, in meters positive down, as a numeric numpy
        array or a list of numbers. Windows with a `zspan` only flag points with a valid depth.

    Returns
    -------
    flag_arr
        A masked array of flag values equal in size to that of the input (GOOD, UNKNOWN, SUSPECT, FAIL, MISSING).

    Examples
    --------
    Define your config for temporal and (optionally) depth ranges. In this example: The winter and spring
    months for the first 100 m.

    >>> config = [
    ...     {"tspan": (1, 3), "period": "month", "vspan": (10, 13), "zspan": (0, 100)},
    ...     {"tspan": (4, 6), "period": "month", "vspan": (11, 14), "fspan": (5, 20), "zspan": (0, 100)},
    ... ]
    >>> tinp = ["2024-02-01", "2024-02-01", "2024-05-01", "2024-05-01", "2024-08-01", "2024-02-01"]
    >>> climatology_test(
    ...     config,
    ...     inp=[12, 14, 12, 25, 12, np.nan],
    ...     tinp=np.array(tinp, dtype="datetime64[ns]"),
    ...     zinp=[5, 5, 5, 5, 5, 5],
    ... )
    masked_array(data=[1, 3, 1, 4, 2, 9],
                 mask=False,
           fill_value=np.uint64(999999),
                dtype=uint8)

    """
    windows = climatology_config(config)

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        inp = np.ma.masked_invalid(np.array(inp).astype(np.float64))
        if zinp is None:
            zinp = np.full(inp.shape, np.nan)
        zinp = np.ma.masked_invalid(np.array(zinp).astype(np.float64))

    original_shape = inp.shape
    inp = inp.flatten()
    zinp = zinp.flatten()
    tinp = pd.DatetimeIndex(mapdates(tinp).flatten())  #   DatetimeIndex comes with things like .month

    #   Start with everything UNKNOWN, missing values are MISSING
    flag_arr = np.ma.masked_array(np.full(inp.size, QartodFlags.UNKNOWN, dtype="uint8"))
    flag_arr[inp.mask] = QartodFlags.MISSING

    week_periods = ("week", "weekofyear")

    def time_component(period):
        """Helper function for handling iso weeks for a particular window."""
        if period is None:
            return tinp
        if period in week_periods:
            return tinp.isocalendar().week.to_numpy(dtype="int64")
        return getattr(tinp, period)

    for w in windows:
        t = time_component(w["period"])
        idx = np.asarray((t >= w["tspan"].minv) & (t <= w["tspan"].maxv))

        if w["zspan"] is not None:
            with np.errstate(invalid="ignore"):
                idx &= ~np.ma.getmaskarray(zinp) & (zinp.data >= w["zspan"].minv) & (zinp.data <= w["zspan"].maxv)

        if not idx.any():
            continue

        #   No fspan means nothing can FAIL, so use an unbounded fail span
        fail_span = w["fspan"] or (-np.inf, np.inf)
        flag_arr[idx] = gross_range_test(
            inp=inp[idx].filled(np.nan),
            fail_span=tuple(fail_span),
            suspect_span=tuple(w["vspan"]),
        )

    return flag_arr.reshape(original_shape)


@add_flag_metadata(
    standard_name="spike_test_quality_flag",
    long_name="Spike Test Quality Flag",
)
def spike_test(
    inp: Sequence[Real],
    suspect_threshold: Real | None = None,
    fail_threshold: Real | None = None,
    method: str = "average",
) -> np.ma.core.MaskedArray:
    """Check for spikes by checking neighboring data against thresholds.

    Determine if there is a spike at data point n-1 by subtracting
    the midpoint of n and n-2 and taking the absolute value of this
    quantity, and checking if it exceeds a low or high threshold (default).
    Values which do not exceed either threshold are flagged GOOD,
    values which exceed the low threshold are flagged SUSPECT,
    and values which exceed the high threshold are flagged FAIL.
    Missing and masked data is flagged as UNKNOWN.

    Parameters
    ----------
    inp
        Input data as a numeric numpy array or a list of numbers.
    suspect_threshold
        The SUSPECT threshold value, in observations units.
    fail_threshold
        The FAIL threshold value, in observations units.
    method
        ['average'(default),'differential'] optional input to assign the method used to detect spikes.
            * "average": Determine if there is a spike at data point n-1 by subtracting
                        the midpoint of n and n-2 and taking the absolute value of this
                        quantity, and checking if it exceeds a low or high threshold.
            * "differential": Determine if there is a spike at data point n by calculating the difference
                              between n and n-1 and n+1 and n variation. To considered, (n - n-1)*(n+1 - n) should
                              be smaller than zero (in opposite direction).

    Returns
    -------
    flag_arr
        A masked array of flag values equal in size to that of the input.

    """
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        inp = np.ma.masked_invalid(np.array(inp).astype(np.float64))

    # Save original shape
    original_shape = inp.shape
    inp = inp.flatten()

    # Apply different method
    if method == "average":
        # Calculate the average of n-2 and n
        ref = np.ma.zeros(inp.size, dtype=np.float64)
        ref[1:-1] = (inp[0:-2] + inp[2:]) / 2
        ref = np.ma.masked_invalid(ref)

        # Calculate the (n-1 - ref) difference
        diff = np.abs(inp - ref)
    elif method == "differential":
        ref = np.ma.diff(inp)

        # Find the minimum variation prior and after the n value
        diff = np.ma.zeros(inp.size, dtype=np.float64)
        diff[1:-1] = np.minimum(np.abs(ref[:-1]), np.abs(ref[1:]))

        # Make sure that only the record (n) where the difference prior and after are opposite are considered
        with np.errstate(invalid="ignore"):
            diff[1:-1][ref[:-1] * ref[1:] >= 0] = 0

        # this is necessary to make sure that the mask value is a boolean array and not the nomask value (if all values are not masked)
        diff = np.ma.masked_invalid(diff)
    else:
        msg = f'Unknown method: "{method}", only "average" and "differential" methods are available'
        raise ValueError(
            msg,
        )

    # Start with everything as passing (1)
    flag_arr = np.ma.ones(inp.size, dtype="uint8")

    # If n-1 - ref is greater than the low threshold, SUSPECT test
    if suspect_threshold:
        with np.errstate(invalid="ignore"):
            flag_arr[diff > suspect_threshold] = QartodFlags.SUSPECT

    # If n-1 - ref is greater than the high threshold, FAIL test
    if fail_threshold:
        with np.errstate(invalid="ignore"):
            flag_arr[diff > fail_threshold] = QartodFlags.FAIL

    # test is undefined for first and last values
    flag_arr[0] = QartodFlags.UNKNOWN
    flag_arr[-1] = QartodFlags.UNKNOWN

    # Check if the original data was masked
    for i in range(inp.size):
        # Check if inp is masked (original data missing)
        if inp.mask[i]:
            flag_arr[i] = QartodFlags.MISSING

        # Check if diff is masked but not in inp (this indicates that original data is not missing,
        # but the data point got masked in diff when applying the average or differential methods
        # due to trying to calculate a value using a valid value and a missing value;
        # and because of that, we are not able to apply QARTOD thus the UNKNOWN flag)
        elif diff.mask[i] and not inp.mask[i]:
            flag_arr[i] = QartodFlags.UNKNOWN

    return flag_arr.reshape(original_shape)


@add_flag_metadata(
    standard_name="rate_of_change_test_quality_flag",
    long_name="Rate of Change Test Quality Flag",
)
def rate_of_change_test(
    inp: Sequence[Real],
    tinp: Sequence[Real],
    threshold: float,
    fail_threshold: float | None = None,
) -> np.ma.core.MaskedArray:
    """Checks the first order difference of a series of values to see if
    there are any values exceeding a threshold defined by the inputs.
    These are then marked as SUSPECT.  It is up to the test operator
    to determine an appropriate threshold value for the absolute difference not to
    exceed. Threshold is expressed as a rate in observations units per second.
    There is an optional fail_threshold parameter that can be set by the user.
    If the first order difference of a series of values exceeds this higher threshold,
    the data point is marked as FAIL.
    Missing and masked data is flagged as UNKNOWN.

    Parameters
    ----------
    inp
        Input data as a numeric numpy array or a list of numbers.
    tinp
        Time data as a sequence of datetime objects compatible with pandas DatetimeIndex.
        This includes numpy datetime64, python datetime objects and pandas Timestamp object.
        ie. pd.DatetimeIndex([datetime.utcnow(), np.datetime64(), pd.Timestamp.now()])
        If anything else is passed in the format is assumed to be seconds since the unix epoch.
    threshold
        A float value representing a rate of change over time, in observation units per second.
        Rates exceeding this will be flagged as SUSPECT.
    fail_threshold
        A float value representing a rate of change over time, in observation units per second.
        Rates exceeding this will be flagged as FAIL.

    Returns
    -------
    flag_arr
        A masked array of flag values equal in size to that of the input.

    """
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        inp = np.ma.masked_invalid(np.array(inp).astype(np.float64))

    # Save original shape
    original_shape = inp.shape
    inp = inp.flatten()

    # Start with everything as passing (1)
    flag_arr = np.ma.ones(inp.size, dtype="uint8")

    # calculate rate of change in units/second
    roc = np.ma.zeros(inp.size, dtype="float")

    tinp = mapdates(tinp).flatten()
    roc[1:] = np.abs(
        np.diff(inp) / np.diff(tinp).astype("timedelta64[s]").astype(float),
    )

    with np.errstate(invalid="ignore"):
        flag_arr[roc > threshold] = QartodFlags.SUSPECT

    # the fail threshold is optional and only required for some use cases
    if fail_threshold is not None:
        with np.errstate(invalid="ignore"):
            flag_arr[roc > fail_threshold] = QartodFlags.FAIL

    # If the value is masked set the flag to MISSING
    flag_arr[inp.mask] = QartodFlags.MISSING

    return flag_arr.reshape(original_shape)


@add_flag_metadata(
    standard_name="multi_variate_test_quality_flag",
    long_name="Multi-Variate Test Quality Flag",
)
def multi_variate_test(
    inp: Sequence[Real],
    secondary: Sequence[Real],
    threshold: float,
    secondary_threshold: float,
) -> np.ma.MaskedArray:
    """Compare paired absolute steps (QARTOD Temperature and Salinity, test 9).

    Supply aligned one-dimensional series and nonnegative thresholds in
    each variable's units (e.g. N_DEV times its reference standard deviation).
    A primary step above its threshold without a corresponding secondary step
    is SUSPECT. Following the manual's strict inequalities, equal steps do
    not trigger the test. This suggested test defines no PASS or FAIL flag.
    Other observations are UNKNOWN, except missing primary values (MISSING).
    """
    primary = np.ma.masked_invalid(np.ma.asarray(inp, dtype=float))
    other = np.ma.masked_invalid(np.ma.asarray(secondary, dtype=float))
    if primary.ndim != 1 or primary.shape != other.shape:
        msg = "Expected two aligned one-dimensional series"
        raise ValueError(msg)
    limits = np.asarray([threshold, secondary_threshold], dtype=float)
    if not np.isfinite(limits).all() or (limits < 0).any():
        msg = "Thresholds must be finite and nonnegative"
        raise ValueError(msg)

    flags = np.ma.array(np.full(primary.shape, QartodFlags.UNKNOWN, dtype="uint8"))
    suspect = (np.abs(np.ma.diff(primary)) > threshold) & (
        np.abs(np.ma.diff(other)) < secondary_threshold
    )
    flags[1:][suspect.filled(fill_value=False)] = QartodFlags.SUSPECT
    flags[np.ma.getmaskarray(primary)] = QartodFlags.MISSING
    return flags


@add_flag_metadata(
    standard_name="flat_line_test_quality_flag",
    long_name="Flat Line Test Quality Flag",
)
def flat_line_test(
    inp: Sequence[Real],
    tinp: Sequence[Real],
    suspect_threshold: int,
    fail_threshold: int,
    tolerance: Real = 0,
) -> np.ma.MaskedArray:
    """Check for consecutively repeated values within a tolerance.
    Missing and masked data is flagged as UNKNOWN.
    More information: https://github.com/ioos/ioos_qc/pull/11.

    Parameters
    ----------
    inp
        Input data as a numeric numpy array or a list of numbers.
    tinp
        Time data as a sequence of datetime objects compatible with pandas DatetimeIndex.
        This includes numpy datetime64, python datetime objects and pandas Timestamp object.
        ie. pd.DatetimeIndex([datetime.utcnow(), np.datetime64(), pd.Timestamp.now()])
        If anything else is passed in the format is assumed to be seconds since the unix epoch.
    suspect_threshold
        The number of seconds within `tolerance` to allow before being flagged as SUSPECT.
    fail_threshold
        The number of seconds within `tolerance` to allow before being flagged as FAIL.
    tolerance
        The tolerance that should be exceeded between consecutive values.
        To determine if the current point `n` should be flagged, we use a rolling window, with endpoint at
        point `n`, and calculate the range of values in the window. If that range is less than `tolerance`,
        then the point is flagged.

    Returns
    -------
    flag_arr
        A masked array of flag values equal in size to that of the input.

    """
    # input as numpy arr
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        inp = np.ma.masked_invalid(np.array(inp).astype(np.float64))

    # Save original shape
    original_shape = inp.shape
    inp = inp.flatten()

    # Start with everything as passing
    flag_arr = np.full((inp.size,), QartodFlags.GOOD)

    # if we have fewer than 3 points, we can't run the test, so everything passes
    min_inp_size = 3
    if len(inp) < min_inp_size:
        return flag_arr.reshape(original_shape)

    # determine median time interval
    tinp = mapdates(tinp).flatten()

    # The thresholds are in seconds so we round make sure the interval is also in seconds
    time_interval = np.median(np.diff(tinp)).astype("timedelta64[s]").astype(float)

    def rolling_window(a, window):
        """https://rigtorp.se/2011/01/01/rolling-statistics-numpy.html."""
        if len(a) < window:
            return np.ma.MaskedArray(np.empty((0, window + 1)))
        shape = *a.shape[:-1], *(a.shape[-1] - window + 1, window + 1)
        strides = (*a.strides, a.strides[-1])
        arr = np.lib.stride_tricks.as_strided(a, shape=shape, strides=strides)
        return np.ma.masked_invalid(arr[:-1, :])

    def run_test(test_threshold, flag_value) -> None:
        # convert time thresholds to number of observations
        count = (int(test_threshold) / time_interval).astype(int)

        # calculate actual data ranges for each window
        window = rolling_window(inp, count)
        data_min = np.min(window, 1)
        data_max = np.max(window, 1)
        data_range = np.abs(data_max - data_min)

        # find data ranges that are within threshold and flag them
        test_results = np.ma.filled(data_range < tolerance, fill_value=False)
        # data points before end of first window should pass
        n_fill = min(len(inp), count)
        test_results = np.insert(test_results, 0, np.full((n_fill,), fill_value=False))
        flag_arr[test_results] = flag_value

    run_test(suspect_threshold, QartodFlags.SUSPECT)
    run_test(fail_threshold, QartodFlags.FAIL)

    # If the value is masked set the flag to MISSING
    flag_arr[inp.mask] = QartodFlags.MISSING

    return flag_arr.reshape(original_shape)


@add_flag_metadata(
    standard_name="attenuated_signal_test_quality_flag",
    long_name="Attenuated Signal Test Quality Flag",
)
def attenuated_signal_test(  # noqa: PLR0913, PLR0917
    inp: Sequence[Real],
    tinp: Sequence[Real],
    suspect_threshold: Real,
    fail_threshold: Real,
    test_period: Real | None = None,
    min_obs: Real | None = None,
    min_period: int | None = None,
    check_type: str = "std",
) -> np.ma.MaskedArray:
    """Check for near-flat-line conditions using a range or standard deviation.

    Missing and masked data is flagged as UNKNOWN.

    Parameters
    ----------
    inp
        Input data as a numeric numpy array or a list of numbers.
    tinp
        Time input data as a numpy array of dtype `datetime64`.
    suspect_threshold
        Any calculated value below this amount will be flagged as SUSPECT.
        In observations units.
    fail_threshold
        Any calculated values below this amount will be flagged as FAIL.
        In observations units.
    test_period
        Length of time to test over in seconds [optional].
        Otherwise, will test against entire `inp`.
    min_obs
        Minimum number of observations in window required to calculate a result [optional].
        Otherwise, test will start at beginning of time series.
        Note: you can specify either `min_obs` or `min_period`, but not both.
    min_period
        Minimum number of seconds in test_period required to calculate a result [optional].
        Otherwise, test will start at beginning of time series.
        Note: you can specify either `min_obs` or `min_period`, but not both.
    check_type
        Either 'std' (default) or 'range', depending on the type of check you wish to perform.

    Returns
    -------
    flag_arr
        A masked array of flag values equal in size to that of the input.
        This array will always contain only a single unique value since all
        input data is flagged together.

    """
    # window_func: Applied to each window when `time_period` is supplied
    # check_func: Applied to a flattened numpy array when no `time_period` is supplied
    # These are split for performance reasons
    if check_type == "std":
        window_func = lambda x: x.std(ddof=0)  # noqa: E731
        check_func = np.ma.std
    elif check_type == "range":

        def window_func(w):
            # When pandas>=1.0 and numba are installed, this is about twice as fast
            try:
                return w.apply(np.ptp, raw=True, engine="numba")
            except (ImportError, TypeError, NumbaTypeError):
                return w.apply(np.ptp, raw=True)

        check_func = np.ma.ptp
    else:
        msg = f'Check type "{check_type}" is not one of ["std", "range"]'
        raise ValueError(msg)

    tinp = mapdates(tinp)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        inp = np.ma.masked_invalid(np.array(inp).astype(np.float64))

    # Save original shape
    original_shape = inp.shape

    # Start with everything as not tested (0)
    flag_arr = np.full((inp.size,), QartodFlags.UNKNOWN)

    if test_period:
        if min_obs is not None:
            min_periods = min_obs
        elif min_period is not None:
            time_interval = np.median(np.diff(tinp)).astype("timedelta64[s]").astype(float)
            min_periods = (min_period / time_interval).astype(int)
        else:
            min_periods = None
        series = pd.Series(inp.flatten(), index=tinp.flatten())
        windows = series.rolling(f"{test_period}s", min_periods=min_periods)
        check_val = window_func(windows)
    else:
        # applying np.ptp to Series causes warnings, this is a workaround
        series = inp.flatten()
        check_val = np.ones_like(flag_arr) * check_func(series)

    flag_arr[check_val >= suspect_threshold] = QartodFlags.GOOD
    flag_arr[check_val < suspect_threshold] = QartodFlags.SUSPECT
    flag_arr[np.isnan(check_val)] = QartodFlags.UNKNOWN
    flag_arr[check_val < fail_threshold] = QartodFlags.FAIL
    flag_arr[inp.mask] = QartodFlags.MISSING

    return flag_arr.reshape(original_shape)


@add_flag_metadata(
    standard_name="pressure_test_quality_flag",
    long_name="Pressure Test Quality Flag",
)
def pressure_test(
    inp: Sequence[Real],
    direction: str,
    pad: float = 0.01,
    *,
    assess_floating: bool = False,
    breakout: float = 0.025,
) -> np.ma.core.MaskedArray:
    """Checks for for continuous monotonic sequences in the provided data.

    Intended for use on the pressure array, `inp`. The input array is differentiated
    and values that do not increase or decrease (specified in `direction`) by at least
    the tolerance value `pad` are flagged as SUSPECT. Any NaNs found in the input are
    flagged MISSING. Otherwise, values in the array are flagged as PASS.

    If the input is relatively unchanging (i.e., neutral buoyancy, at rest), these
    values should fall within the user-designated `pad` parameter. An optional test
    can be performed by setting `assess_floating` to True, which uses `breakout` as
    the designated 'breakout' requirement.

    Input arrays should be for a single PROFILE_NUMBER, be it the "downglide" or
    "upglide" (see the OG1.0 methodology documentation for more information:
    https://oceangliderscommunity.github.io/OG-format-user-manual/OG_Format.html)

    Parameters
    ----------
    inp
        Data vector to be flagged, as an array-like sequence of real numbers.
    direction
        String that declares which direction the glider is going. Options of
        "down" (pressure increasing), "up" (pressure decreasing)
    pad
        Float of "unmoving allowance". If `inp` changes by more than pad, it is
        considered moving and flagging changes. Defaults to 0.01.
    assess_floating
        Bool, specifying whether to run an additional flagging routine (optional)
        Defaults to False.
    breakout
        Float representing the required change in the `inp` variable to break
        the assess_floating routine (optional). Defaults to 0.025.

    Returns
    -------
    flag_arr
        A masked array of flag values equal in size to that of the input.

    Examples
    --------
    >>> arr = np.array([1, 1.009, 1.02, 2, np.nan, 2.001, 7, 0, 2])
    >>> print(np.diff(arr))
    [ 0.009  0.011  0.98     nan    nan  4.999 -7.     2.   ]

    When using the default pressure test settings (pad=0.1, float test is off)
    we expect points to be flagged if they are not exceeding a pres. tolerance.
    >>> flags = pressure_test(arr, "down")
    >>> print(flags)
    [3 3 1 1 9 1 1 3 1]

    Meanwhile, a more strict padding will flag more points
    >>> flags = pressure_test(arr, "down", pad=0.1)
    >>> print(flags)
    [3 3 3 1 9 1 1 3 1]

    To look for a purely monotonic sequence, where pressure is simply
    increasing/decreasing, remove the padding altogether by setting it to 0.
    >>> flags = pressure_test(arr, "down", pad=0.0)
    >>> print(flags)
    [1 1 1 1 9 1 1 3 1]

    An extra (optional) test can be performed to detect periods where the array
    is floating or unchanging with a second, stricter tolerance. As per the first
    example:
    >>> flags = pressure_test(arr, "down", assess_floating=True)
    >>> print(flags)
    [3 3 3 1 9 1 1 3 1]

    """
    original_shape = inp.shape
    inp = np.ma.asarray(inp, dtype=float).flatten()
    flag_arr = np.ma.ones(inp.size, dtype="uint8")

    inp.mask = np.isnan(inp.data)
    flag_arr[inp.mask] = QartodFlags.MISSING
    valid = ~inp.mask

    #   Assign first point to be basically unchanging
    diff_inp = np.ma.zeros(inp.size, dtype=float)
    diff_inp[1:] = np.diff(inp)
    if direction == "down":
        #   Glider is sinking, flag points that are less than 0 w/ pad
        flag_arr[valid & (diff_inp < pad)] = QartodFlags.SUSPECT
    elif direction == "up":
        #   Glider is rising, flag points that are more than 0 w/ pad
        flag_arr[valid & (diff_inp > -pad)] = QartodFlags.SUSPECT
    else:
        msg = f"Missing or unclear definition for `direction`: {direction}.\nShould be 'down' or 'up'."
        raise ValueError(msg)
    #   Reassign first point
    flag_arr[0] = flag_arr[1]

    if assess_floating:
        #   When a flag is triggered as suspect, set a condition for a tougher breakout padding value.
        #   Init boolean is(1)/isnot(0) floating array
        floating_ix = np.zeros(diff_inp.size, dtype=bool)

        is_floating = False
        for i, val in enumerate(diff_inp):
            if not is_floating:
                if flag_arr[i] == QartodFlags.SUSPECT:
                    is_floating = True
                    floating_ix[i] = True
            elif (direction == "down" and val >= breakout) or (direction == "up" and val <= -breakout):
                is_floating = False
            else:
                floating_ix[i] = True
        flag_arr[valid & floating_ix] = QartodFlags.SUSPECT

    return flag_arr.reshape(original_shape)


@add_flag_metadata(
    standard_name="density_inversion_test_flag",
    long_name="Density Inversion Test Flag",
)
def density_inversion_test(
    inp: Sequence[Real],
    zinp: Sequence[Real],
    suspect_threshold: float | None = None,
    fail_threshold: float | None = None,
) -> np.ma.core.MaskedArray:
    """With few exceptions, potential water density will increase with increasing pressure. When
    vertical profile data is obtained, this test is used to flag as failed T, C, and SP observations, which
    yield densities that do not sufficiently increase with pressure. A small operator-selected density
    threshold (DT) allows for micro-turbulent exceptions. This test can be run on downcasts, upcasts,
    or down/up cast results produced in real time.

    Both Temperature and Salinity should be flagged based on the result of this test.

    Ref: Manual for Real-Time Quality Control of in-situ Temperature and Salinity Data, Version 2.0, January 2016

    Parameters
    ----------
    inp
        Potential density values as a numeric numpy array or a list of numbers.
    zinp
        Corresponding depth/pressure values for each density.
    suspect_threshold
        A float value representing a maximum potential density(or sigma0)
        variation to be tolerated, downward density variation exceeding this will be flagged as SUSPECT.
    fail_threshold
        A float value representing a maximum potential density(or sigma0)
        variation to be tolerated, downward density variation exceeding this will be flagged as FAIL.

    Returns
    -------
    flag_arr
        A masked array of flag values equal in size to that of the input.

    Example
    -------
    Because this test does not know if the first or second point exceeds is responsible when a change in density
    is triggered, it flags both points surrounding said change in density. The same goes for NaN values.

    >>> pressure = [0,    5,     10,   15,    20,     25,   20,    15,   10,   5,     0   ]
    >>> sigma0 =   [14.5, 14.52, 15.1, 15.15, np.nan, 15.7, 15.65, 15.0, 16.1, 15.12, 14.5]
    >>> flags = qartod.density_inversion_test(sigma0, pressure, suspect_threshold=0.03, fail_threshold=0.01)
    >>> flags
    masked_array(data=[3, 3, 1, 1, 9, 9, 1, 4, 4, 1, 1],
             mask=False,
       fill_value=999999)

    Flags are applied in the order PASS, SUSPECT, FAIL, and MISSING. Due to multiple flags being written,
    it is possible for flags to be overwritten (1 --> 3 --> 4).

    >>> sigma0 =   [14.5, 14.52, 15.1, 15.15, np.nan, 15.7, 15.65, 15.0, 16.1, 16.08, 14.5]
    >>> flags = qartod.density_inversion_test(sigma0, pressure, suspect_threshold=0.03, fail_threshold=0.01)
    >>> flags
    masked_array(data=[3, 3, 1, 1, 9, 9, 1, 4, 4, 3, 1],
             mask=False,
       fill_value=999999)

    """
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        inp = np.ma.masked_invalid(np.array(inp).astype(np.float64))
        zinp = np.ma.masked_invalid(np.array(zinp).astype(np.float64))

    # Make sure both inputs are the same size.
    if inp.shape != zinp.shape:
        msg = f"Density ({inp.shape}) and depth ({zinp.shape}) must be the same shape"
        raise ValueError(msg)

    # Start with everything as passing
    flag_arr = QartodFlags.GOOD * np.ma.ones(inp.size, dtype="uint8")

    # If no data or just one record, return respectively an empty mask array or UNKNOWN
    if inp.size == 0:
        return np.ma.masked_array([])
    inp_size = 2
    if inp.size < inp_size:
        flag_arr[0] = QartodFlags.UNKNOWN
        return flag_arr

    # Compute the vertical density variability along zinp and flip delta according to zinp variation direction
    delta = np.sign(np.diff(zinp)) * np.diff(inp)

    if suspect_threshold is not None:
        is_suspect = delta < suspect_threshold
        if any(is_suspect):
            flag_arr[:-1][is_suspect == True] = QartodFlags.SUSPECT  # noqa:E712 - Previous value
            flag_arr[1:][is_suspect == True] = QartodFlags.SUSPECT  # noqa:E712 - Reversed value

    if fail_threshold is not None:
        is_fail = delta < fail_threshold
        if any(is_fail):
            flag_arr[:-1][is_fail == True] = QartodFlags.FAIL  # noqa:E712 - Previous value
            flag_arr[1:][is_fail == True] = QartodFlags.FAIL  # noqa:E712 - Reversed Value

    # If the value or depth is masked set the flag to MISSING for this record and the following one.
    is_missing = inp.mask | zinp.mask
    flag_arr[is_missing] = QartodFlags.MISSING
    flag_arr[1:][is_missing[:-1]] = QartodFlags.MISSING
    return flag_arr


@add_flag_metadata(
    standard_name="impossible_date_test_flag",
    long_name="Impossible Date Test Flag",
)
def impossible_date_test(
    tinp: Sequence[Real],
    fail_span: tuple[Real, Real] | None = None,
) -> np.ma.core.MaskedArray:
    """Confirms that the date and time for the data are reasonable.

    Given an array of time data, this test breaks the data down into a series of sub-tests.
    These tests are similar to those outlined in test 1.2 of the GTSPP RTQC Manual (IOC, 2010).
    * The year is either present or in the past.
    * (Optional) The time data is within a user-defined tolerance.
    Data deemed to have failed any or all of these tests are flagged as FAIL. Any missing and masked data is flagged as UNKNOWN.

    Parameters
    ----------
    tinp
        Time input data as a numeric numpy array or list of real numbers.
    fail_span
        2-tuple range which to flag outside data as FAIL. [optional]

    Returns
    -------
    flag_arr
        A masked array of flag values equal in size to that of the input `tinp`.

    """
    #   Init
    original_shape = tinp.shape
    tinp = np.ma.asarray(tinp, dtype="datetime64[ns]").flatten()
    flag_arr = np.ma.ones(tinp.size, dtype="uint8")  #   Init to flag 1 "good"

    tinp.mask = np.isnat(tinp.data)
    flag_arr[tinp.mask] = QartodFlags.MISSING  #   Init missing timestamps to the missing flag
    valid = ~tinp.mask  #   Define where the data point are not missing, such that we can index them and keep those flags.

    #   Check for time travelers
    now = np.datetime64("now")
    flag_arr[valid & (tinp.data > now)] = QartodFlags.FAIL

    #   Span test
    if fail_span is not None:
        #   Convert if not already
        low, high = np.datetime64(fail_span[0]), np.datetime64(fail_span[1])
        flag_arr[valid & ((tinp.data < low) | (tinp.data > high))] = QartodFlags.FAIL

    return flag_arr.reshape(original_shape)


@add_flag_metadata(
    standard_name="data_reception_test_flag",
    long_name="Data Reception Test Flag",
)
def data_reception_test(
    tinp: Sequence[Real],
    fail_span: Real = 6,
    from_time: Real | None = None,
) -> np.ma.core.MaskedArray:
    """Checks for data timestamps to be within a certain amount of time of present.

    For most use cases, this test is intended for data centers or streams.

    Timestamps that are further away in time from the `from_time` variable than that designated
    by `fail_span` are flagged as FAIL. Data points that are newer than `from_time` are not considered
    for this test and are passed through as GOOD. Any missing and masked data is flagged as UNKNOWN.

    Parameters
    ----------
    tinp
        Time input data as a numeric numpy array or list of real numbers.
    fail_span
        A numeric value in hours which, if data is older than, is flagged as FAIL.
    from_time
        A timestamp which, if defined, is used to anchor measurements against. Defaults to current date and time. [optional]

    Returns
    -------
    flag_arr
        A masked array of flag values equal in size to that of the input `tinp`.

    """
    #   Init
    from_time = np.datetime64("now") if from_time is None else np.datetime64(from_time)

    original_shape = tinp.shape
    tinp = np.ma.asarray(tinp, dtype="datetime64[ns]").flatten()
    flag_arr = np.ma.ones(tinp.size, dtype="uint8")  #   Init to flag 1 "good"

    tinp.mask = np.isnat(tinp.data)
    flag_arr[tinp.mask] = QartodFlags.MISSING  #   Init missing timestamps to the missing flag
    valid = ~tinp.mask  #   Define where the data point are not missing, such that we can index them and keep those flags.

    fail_span = np.timedelta64(int(fail_span * 3600), "s")
    diff_time = from_time - tinp.data
    flag_arr[valid & (diff_time > fail_span)] = QartodFlags.FAIL

    return flag_arr.reshape(original_shape)


@add_flag_metadata(
    standard_name="time_gap_test_flag",
    long_name="Time Gap Test Flag",
)
def time_gap_test(
    tinp: Sequence[Real],
    fail_span: Real = 2,
) -> np.ma.core.MaskedArray:
    """Checks for gaps in the data time that exceed a specific threshold.

    The data `tinp` is differentiated and those changes in time are compared against the time threshold
    `fail_span`. If the difference in time between points exceeds the value of `fail_span`, the following
    data point is flagged as FAIL. The first point inherits the flag of the second point, unless the
    second point is UNKNOWN or MISSING. Any missing and masked data is flagged as UNKNOWN.

    Parameters
    ----------
    tinp
        Time input data as a numeric numpy array or list of real numbers.
    fail_span
        A numeric value for time duration in hours which, if timestamps jump by more than between points, flags following data point as FAIL.

    Returns
    -------
    flag_arr
        A masked array of flag values equal in size to that of the input `tinp`.

    """
    original_shape = tinp.shape
    tinp = np.ma.asarray(tinp, dtype="datetime64[ns]").flatten()
    flag_arr = np.ma.ones(tinp.size, dtype="uint8")  #   Init to flag 1 "good"

    tinp.mask = np.isnat(tinp.data)
    flag_arr[tinp.mask] = QartodFlags.MISSING  #   Init missing timestamps to the missing flag
    valid = ~tinp.mask

    diff_time = np.ma.zeros(tinp.size, dtype="timedelta64[ns]")  #   Guarantee that the array is the same size
    diff_time[1:] = tinp.data[1:] - tinp.data[:-1]

    #   NaT testing - guarantee that the previous entry isn't NaT
    prev_valid = np.r_[False, valid[:-1]]
    pair_valid = valid & prev_valid
    diff_time.mask = np.isnat(diff_time.data)

    fail_span = np.timedelta64(int(fail_span * 3600), "s")
    flag_arr[pair_valid & (diff_time > fail_span)] = QartodFlags.FAIL
    flag_arr[valid & diff_time.mask] = QartodFlags.UNKNOWN  #   Fix points following NaTs

    #   Handle the first point - if second point is NaT but first point is not
    if tinp.mask[1] & ~tinp.mask[0]:
        flag_arr[0] = QartodFlags.UNKNOWN
    else:
        flag_arr[0] = flag_arr[1]

    return flag_arr.reshape(original_shape)


@add_flag_metadata(
    standard_name="syntax_test_quality_flag",
    long_name="Syntax Test Quality Flag",
)
def syntax_test(
    inp: Sequence[str],
    nchar: Real,
    lentype: str = "char",
    delimiter: str | None = None,
) -> np.ma.core.MaskedArray:
    """Checks for raw data formatting and flags if data are the incorrect length.

    For an array of raw data (either a single line or rows of messages), it loops through the number of lines
    and assigns a flag GOOD (1) if nchar equals the specified length of length type `lentype` or flag FAIL (4) if
    not equal. If a delimiter string is specified, it instead uses the number of items present in line.

    Parameters
    ----------
    inp
        Raw data sequence to be counted. Must have a `shape` attribute.
    nchar
        Designated tolerance or number of characters expected for testing.
    lentype
        A string designating either "char" or "byte" to clarify unit for counting. Defaults to "char".
    delimiter
        A string describing the delimiter in each line, if any. Leave blank if not delimited.

    Returns
    -------
    flag_arr
        A masked array of flag values equal in size to that of the input.

    Example
    -------
    Not specifying a `lentype`, the test defaults to count characters. A flag value of 1 passes.

    >>> data = np.array(["data,string"])
    >>> flags = qartod.syntax_test(data, nchar=11)
    >>> flags
    masked_array(data=[1],
                mask=False,
        fill_value=np.uint64(999999),
                dtype=uint8)

    For working with HEX ASCII bytes, specify `lentype` to be `byte`.

    >>> data2 = np.array(["0AEE61"])
    >>> flags = qartod.syntax_test(data2, nchar=3, lentype="byte")
    >>> flags
    masked_array(data=[1],
                mask=False,
        fill_value=np.uint64(999999),
                dtype=uint8)

    For the same data, specifying a delimiter now has the test count elements.

    >>> flags = qartod.syntax_test(data, nchar=2, delimiter=",")
    >>> flags
    masked_array(data=[1],
                mask=False,
        fill_value=np.uint64(999999),
                dtype=uint8)

    """
    #   Start by finding out the dimensions of the input - it could be a single line of HEX chars or rows of lines of HEX chars
    original_shape = inp.shape
    inp = np.ma.asarray(inp, dtype=str).flatten()  #   Type
    flag_arr = np.ma.ones(inp.size, dtype="uint8")

    lentype = lentype.strip().lower()
    if lentype not in ("char", "byte"):
        msg = f"lentype must be 'char' or 'byte', got: {lentype}"
        raise ValueError(msg)

    for i in range(inp.shape[0]):
        rec_char = len(inp[i])
        if lentype == "byte":
            #   HEX is 2 characters - don't run if odd number
            if rec_char % 2 != 0:
                flag_arr[i] = QartodFlags.FAIL
                continue
            rec_char = rec_char / 2
        if delimiter:
            rec_char = len(inp[i].split(delimiter))
        #   else it's "char" and we keep the same length
        if nchar == rec_char:
            flag_arr[i] = QartodFlags.GOOD
        else:
            flag_arr[i] = QartodFlags.FAIL

    return flag_arr.reshape(original_shape)
