import logging
import unittest
import warnings
from types import SimpleNamespace

import numpy as np
import numpy.testing as npt
import pandas as pd
import pytest
import shapely
import xarray as xr

from ioos_qc import qartod

L = logging.getLogger("ioos_qc")
L.setLevel(logging.INFO)
L.handlers = [logging.StreamHandler()]


def dask_arr(vals):
    """If dask is enabled for this environment, return dask array of values. Otherwise, return values."""
    try:
        import dask.array as da  # noqa: PLC0415

        return da.from_array(vals, chunks=2)
    except ImportError:
        return vals


class QartodLocationTest(unittest.TestCase):
    def test_location(self):
        """Ensure that longitudes and latitudes are within reasonable bounds."""
        lon = [80.0, -78.5, 500.500]
        lat = [np.nan, 50.0, -60.0]

        npt.assert_array_equal(
            qartod.location_test(lon=lon, lat=lat),
            np.ma.array([4, 1, 4]),
        )

        lon = np.array(lon)
        lat = np.array(lat)
        npt.assert_array_equal(
            qartod.location_test(lon=lon, lat=lat),
            np.ma.array([4, 1, 4]),
        )

        lon = dask_arr(lon)
        lat = dask_arr(lat)
        npt.assert_array_equal(
            qartod.location_test(lon=lon, lat=lat),
            np.ma.array([4, 1, 4]),
        )

    def test_single_location_none(self):
        # Masked/None/NaN values return "UNKNOWN"
        lon = [None]
        lat = [None]
        npt.assert_array_equal(
            qartod.location_test(lon=lon, lat=lat),
            np.ma.array([9]),
        )

        lon = np.array(lon)
        lat = np.array(lat)
        npt.assert_array_equal(
            qartod.location_test(lon=lon, lat=lat),
            np.ma.array([9]),
        )

        lon = dask_arr(lon)
        lat = dask_arr(lat)
        npt.assert_array_equal(
            qartod.location_test(lon=lon, lat=lat),
            np.ma.array([9]),
        )

    def test_single_location_nan(self):
        lon = [np.nan]
        lat = [np.nan]
        npt.assert_array_equal(
            qartod.location_test(lon=lon, lat=lat),
            np.ma.array([9]),
        )

        lon = np.array(lon)
        lat = np.array(lat)
        npt.assert_array_equal(
            qartod.location_test(lon=lon, lat=lat),
            np.ma.array([9]),
        )

        # Test dask nan input
        lon = dask_arr(lon)
        lat = dask_arr(lat)
        npt.assert_array_equal(
            qartod.location_test(lon=lon, lat=lat),
            np.ma.array([9]),
        )

    def test_location_bad_input(self):
        match = "could not convert string to float:"
        # Wrong type lon
        with pytest.raises(ValueError, match=match):
            qartod.location_test(lon="hello", lat=70)

        # Wrong type lat
        with pytest.raises(ValueError, match=match):
            qartod.location_test(lon=70, lat="foo")

        # Different sizes of lat and lon
        with pytest.raises(ValueError, match="are different sizes"):
            qartod.location_test(lon=[70, 70], lat=[70])

        # Unknown method for getting distance
        with pytest.raises(ValueError, match="Unknown value for range_method"):
            qartod.location_test(lon=[70, 71], lat=[20, 20], range_max=1, range_method="something")

    def test_location_distance_threshold(self):
        """Tests a user defined distance threshold between successive points."""
        lon = np.array([-71.05, -71.06, -80.0])
        lat = np.array([41.0, 41.02, 45.05])

        npt.assert_array_equal(
            qartod.location_test(lon, lat),
            np.array([1, 1, 1]),
        )
        npt.assert_array_equal(
            qartod.location_test(lon, lat, range_max=3000.0),
            np.ma.array([1, 1, 3]),
        )

        # Test the different methods
        lon = np.array([16.35126686, 16.35320091, 16.3208847, 16.25503349, 16.0045681])
        lat = np.array([55.57051468, 55.57044983, 55.54106522, 55.49047089, 55.26551819])

        npt.assert_array_equal(
            qartod.location_test(lon, lat, range_max=7000, range_method="haversine"),
            np.ma.array([1, 1, 1, 1, 3]),
        )

        npt.assert_array_equal(
            qartod.location_test(lon, lat, range_max=7000, range_method="wgs84"),
            np.ma.array([1, 1, 1, 3, 3]),
        )


lat = np.array([61.4, 0, 38.045286, 38.244164, 29.282811])
lon = np.array([87.4, 0, 141.287681, 140.838304, -94.779981])


@pytest.mark.parametrize(
    ("lat", "lon", "expected_flags"),
    [
        (lat, lon, [4, 1, 1, 4, 1]),
        (xr.DataArray(lat, dims="NUM_ELEMENTS"), xr.DataArray(lon, dims="NUM_ELEMENTS"), [4, 1, 1, 4, 1]),
    ],
)
def test_location_on_land(lat, lon, expected_flags):
    flags = qartod.location_on_land_test(lon=lon, lat=lat)
    assert flags.data.tolist() == expected_flags


def test_location_on_land_names():
    assert qartod.location_on_land_test.standard_name == "location_on_land_quality_flag"
    assert qartod.location_on_land_test.long_name == "Location on Land Quality Flag"


lat = np.array([25.169938, 24.316908, 24.316908])
lon = np.array([-78.680106, -78.151764, -77.167128])
shape_coords = ((-78.696116, 24.562267), (-77.844899, 23.543749), (-77.506013, 24.707798))


@pytest.mark.parametrize(
    ("shape", "lat", "lon", "flag_area", "expected_flags"),
    [
        (shape_coords, lat, lon, "outside", [4, 1, 4]),
        (shape_coords, lat, lon, "inside", [1, 4, 1]),
        ([-100, -40, 100, 40], lat, lon, "outside", [1, 1, 1]),
        (shapely.Polygon(shape_coords), lat, lon, "outside", [4, 1, 4]),
        (shapely.Polygon(shape_coords), lat, lon, "inside", [1, 4, 1]),
    ],
)
def test_location_bound(lat, lon, shape, flag_area, expected_flags):
    flags = qartod.location_bounds_test(lon=lon, lat=lat, shape=shape, flag_area=flag_area)
    assert flags.data.tolist() == expected_flags


def test_location_bound_default():
    flags = qartod.location_bounds_test(lon=lon, lat=lat, shape=shape_coords)
    assert flags.data.tolist() == [4, 1, 4]


def test_location_bound_errors():
    with pytest.raises(ValueError, match=r"Polygons require at least 3 points."):
        qartod.location_bounds_test(lon=lon, lat=lat, shape=shape_coords[0:2])

    with pytest.raises(ValueError, match=r"Unknown setting for"):
        qartod.location_bounds_test(lon=lon, lat=lat, shape=shape_coords, flag_area="I don't know")

    with pytest.raises(ValueError, match=r"are different sizes."):
        qartod.location_bounds_test(lon=lon, lat=np.append(lat, 0), shape=shape_coords)


class QartodGrossRangeTest(unittest.TestCase):
    def test_gross_range_check(self):
        """See if user and sensor ranges are picked up."""
        fail_span = (10, 50)
        suspect_span = (20, 40)
        vals = [
            5,
            10,  # Sensor range.
            15,  # User range.
            20,
            25,
            30,
            35,
            40,  # Valid
            45,  # User range.
            51,  # Sensor range.
        ]
        result = np.ma.array(
            [
                4,
                3,
                3,
                1,
                1,
                1,
                1,
                1,
                3,
                4,
            ],
        )

        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            inputs = [
                vals,
                np.array(vals, dtype=int),
                np.array(vals, dtype=np.float64),
                dask_arr(np.array(vals, dtype=int)),
                dask_arr(np.array(vals, dtype=np.float64)),
            ]

        for i in inputs:
            npt.assert_array_equal(
                qartod.gross_range_test(
                    inp=i,
                    fail_span=fail_span,
                    suspect_span=suspect_span,
                ),
                result,
            )

    def test_gross_range_bad_input(self):
        match = "Required: list/tuple"
        with pytest.raises(TypeError, match=match):
            qartod.gross_range_test(
                inp=np.array([5]),
                fail_span=10,
                suspect_span=(1, 1),
            )

        with pytest.raises(TypeError, match=match):
            qartod.gross_range_test(
                inp=np.array([5]),
                fail_span=(1, 1),
                suspect_span=10,
            )

        with pytest.raises(ValueError, match="Suspect Span"):
            qartod.gross_range_test(
                inp=np.array([5]),
                fail_span=(1, 1),
                suspect_span=(2, 2),
            )

    def test_gross_range_check_masked(self):
        """See if user and sensor ranges are picked up."""
        fail_span = (10, 50)
        suspect_span = (20, 40)
        vals = [
            None,  # None
            10,  # Sensor range.
            15,  # User range.
            20,
            25,
            30,
            35,
            40,  # Valid
            np.nan,  # np.nan
            51,  # Sensor range.
            np.ma.masked,  # np.ma.masked
        ]
        result = np.ma.array(
            [
                9,
                3,
                3,
                1,
                1,
                1,
                1,
                1,
                9,
                4,
                9,
            ],
        )

        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            inputs = [
                vals,
                np.array(vals, dtype=np.float64),
                dask_arr(np.array(vals, dtype=np.float64)),
            ]

        for _i in inputs:
            npt.assert_array_equal(
                qartod.gross_range_test(
                    vals,
                    fail_span,
                    suspect_span,
                ),
                result,
            )


#   For use in percentile_range_test
#   Min value is 4.0 (ix=1), max is 6.2 (5)
PERCENTILE_ARR = np.array(
    [
        4.1,
        4.0,
        4.3,
        4.5,
        6.1,
        6.2,
        4.3,
        4.6,
        4.5,
        4.4,
    ],
)


@pytest.mark.parametrize(
    ("data", "lo", "hi", "pad", "expected"),
    [
        (PERCENTILE_ARR, None, None, None, [1, 3, 1, 1, 1, 3, 1, 1, 1, 1]),  # Test the default padding
        (PERCENTILE_ARR, None, None, 0.1, [1, 1, 1, 1, 1, 1, 1, 1, 1, 1]),
        (PERCENTILE_ARR, 20, None, 0.1, [3, 3, 1, 1, 1, 1, 1, 1, 1, 1]),
        (PERCENTILE_ARR, 20, None, 0.5, [1, 1, 1, 1, 1, 1, 1, 1, 1, 1]),
        (PERCENTILE_ARR, None, 80, None, [1, 3, 1, 1, 3, 3, 1, 1, 1, 1]),
        (PERCENTILE_ARR, None, 80, 0.1, [1, 1, 1, 1, 3, 3, 1, 1, 1, 1]),
    ],
)
def test_percentile_range_good(data, hi, lo, pad, expected):

    #   Add support for None in the parametrized values such that it's easier to see what values
    #   each combo tests
    kwargs = {}
    if lo is not None:
        kwargs["low_percentile"] = lo
    if hi is not None:
        kwargs["hi_percentile"] = hi
    if pad is not None:
        kwargs["pad"] = pad

    flags = qartod.percentile_range_test(data, **kwargs)

    npt.assert_array_equal(
        flags.data,
        expected,
    )


def test_percentile_range_err():
    """Break the function in as many expected ways as possible."""
    with pytest.raises(TypeError, match=r"'NoneType' and 'int'"):
        qartod.percentile_range_test(PERCENTILE_ARR, low_percentile=None)

    with pytest.raises(TypeError, match=r"'float' and 'NoneType'"):
        qartod.percentile_range_test(PERCENTILE_ARR, pad=None)


def test_percentile_range_names():
    assert qartod.percentile_range_test.long_name == "Percentile Range Test Quality Flag"
    assert qartod.percentile_range_test.standard_name == "percentile_range_test_quality_flag"


#   Note: Climatology test unit tests could be reworked for consistency with other unit tests in the future.
class QartodClimatologyPeriodTest(unittest.TestCase):
    def _run_test(self, tspan, period):
        cc = []
        cc.append(
            {
                "vspan": (10, 20),  # range of valid values
                "tspan": tspan,  # jan, feb and march
                "period": period,
            },
        )
        test_inputs = [
            # in feb, but outside range of valid values
            (
                np.datetime64("2011-02-02"),
                9,
                None,
            ),
            # in feb, and within range of valid values
            (
                np.datetime64("2013-02-03"),
                11,
                None,
            ),
            # Not run, outside of time range
            (
                np.datetime64("2011-04-01"),
                21,
                None,
            ),
            # Not run, outside of time range
            (
                np.datetime64("2011-12-31"),
                21,
                None,
            ),
            # leap day, with valid values
            (
                np.datetime64("2020-02-29"),
                15,
                None,
            ),
        ]
        times, values, depths = zip(*test_inputs, strict=True)
        inputs = [
            values,
            np.asarray(values, dtype=np.float64),
            dask_arr(np.asarray(values, dtype=np.float64)),
        ]

        for i in inputs:
            results = qartod.climatology_test(
                config=cc,
                tinp=times,
                inp=i,
                zinp=depths,
            )
            npt.assert_array_equal(
                results,
                np.ma.array([3, 1, 2, 2, 1]),
            )

    def test_climatology_test_periods_monthly(self):
        self._run_test((0, 3), "month")

    def test_climatology_test_periods_week_of_year(self):
        self._run_test((0, 12), "weekofyear")

    def test_climatology_test_periods_day_of_year(self):
        self._run_test((0, 90), "day_of_year")

    def test_climatology_test_periods_quarter(self):
        self._run_test((0, 1), "quarter")


class QartodClimatologyPeriodFullCoverageTest(unittest.TestCase):
    # Test that we can define climatology periods across the whole year,
    # and test data ranges across several years

    def setUp(self):
        self.tinp = list(
            pd.date_range(start="2018-01-01", end="2020-12-31", freq="D"),
        )
        self.values = np.ones(len(self.tinp))
        self.zinp = np.zeros(len(self.tinp))

    def _run_test(self, cc):
        # just run test and make sure we don't get any errors
        qartod.climatology_test(
            config=cc,
            tinp=self.tinp,
            inp=self.values,
            zinp=self.zinp,
        )

    def test_quarterly_periods(self):
        vspan = (10, 20)
        cc = []
        cc.append(
            {
                "tspan": (0, 1),  # Q1
                "period": "quarter",
                "vspan": vspan,
            },
        )
        cc.append(
            {
                "tspan": (1, 3),  # Q2-Q3
                "period": "quarter",
                "vspan": vspan,
            },
        )
        cc.append(
            {
                "tspan": (3, 4),  # Q4
                "period": "quarter",
                "vspan": vspan,
            },
        )
        self._run_test(cc)

    def test_monthly_periods(self):
        vspan = (10, 20)
        cc = []
        cc.append(
            {
                "tspan": (0, 1),
                "period": "month",
                "vspan": vspan,
            },
        )
        cc.append(
            {
                "tspan": (1, 2),
                "period": "month",
                "vspan": vspan,
            },
        )
        cc.append(
            {
                "tspan": (2, 3),
                "period": "month",
                "vspan": vspan,
            },
        )
        cc.append(
            {
                "tspan": (3, 10),  #    Apr-Nov
                "period": "month",
                "vspan": vspan,
            },
        )
        cc.append(
            {
                "tspan": (10, 11),
                "period": "month",
                "vspan": vspan,
            },
        )
        self._run_test(cc)

    def test_day_of_year_periods(self):
        vspan = (10, 20)
        cc = []
        cc.append(
            {
                "tspan": (0, 1),
                "period": "day_of_year",
                "vspan": vspan,
            },
        )
        cc.append(
            {
                "tspan": (1, 363),
                "period": "day_of_year",
                "vspan": vspan,
            },
        )
        cc.append(
            {
                "tspan": (363, 364),
                "period": "day_of_year",
                "vspan": vspan,
            },
        )
        self._run_test(cc)

    def test_weekofyear_periods(self):
        vspan = (10, 20)
        cc = []
        cc.append(
            {
                "tspan": (0, 1),
                "period": "weekofyear",
                "vspan": vspan,
            },
        )
        cc.append(
            {
                "tspan": (1, 50),
                "period": "weekofyear",
                "vspan": vspan,
            },
        )
        cc.append(
            {
                "tspan": (50, 51),
                "period": "weekofyear",
                "vspan": vspan,
            },
        )
        self._run_test(cc)


class QartodClimatologyInclusiveRangesTest(unittest.TestCase):
    # Test that the various configuration spans (tspan, vspan, fspan, zspan) are
    # inclusive of both endpoints.
    def setUp(self):
        self.cc = []
        self.cc.append(
            {
                "tspan": (np.datetime64("2019-11-01"), np.datetime64("2020-02-04")),
                "fspan": (40, 70),
                "vspan": (50, 60),
                "zspan": (0, 10),
            },
        )

    def _run_test(self, test_inputs, expected_result):
        times, values, depths = zip(*test_inputs, strict=True)
        inputs = [
            values,
            np.asarray(values, dtype=np.float64),
            dask_arr(np.asarray(values, dtype=np.float64)),
        ]

        for i in inputs:
            results = qartod.climatology_test(
                config=self.cc,
                tinp=times,
                inp=i,
                zinp=depths,
            )
            npt.assert_array_equal(
                results,
                np.ma.array(expected_result),
            )

    def test_tspan_out_of_range_low(self):
        test_inputs = [
            (
                np.datetime64("2019-10-31"),
                55,
                5,
            ),
        ]
        expected_result = [2]
        self._run_test(test_inputs, expected_result)

    def test_tspan_minimum(self):
        test_inputs = [
            (
                np.datetime64("2019-11-01"),
                55,
                5,
            ),
        ]
        expected_result = [1]
        self._run_test(test_inputs, expected_result)

    def test_tspan_maximum(self):
        test_inputs = [
            (
                np.datetime64("2020-02-04"),
                55,
                5,
            ),
        ]
        expected_result = [1]
        self._run_test(test_inputs, expected_result)

    def test_tspan_out_of_range_high(self):
        test_inputs = [
            (
                np.datetime64("2020-02-05"),
                55,
                5,
            ),
        ]
        expected_result = [2]
        self._run_test(test_inputs, expected_result)

    def test_vspan_out_of_range_low(self):
        test_inputs = [
            (
                np.datetime64("2020-01-01"),
                49,
                5,
            ),
        ]
        expected_result = [3]
        self._run_test(test_inputs, expected_result)

    def test_vspan_minimum(self):
        test_inputs = [
            (
                np.datetime64("2020-01-01"),
                50,
                5,
            ),
        ]
        expected_result = [1]
        self._run_test(test_inputs, expected_result)

    def test_vspan_maximum(self):
        test_inputs = [
            (
                np.datetime64("2020-01-01"),
                60,
                5,
            ),
        ]
        expected_result = [1]
        self._run_test(test_inputs, expected_result)

    def test_vspan_out_of_range_high(self):
        test_inputs = [
            (
                np.datetime64("2020-01-01"),
                61,
                5,
            ),
        ]
        expected_result = [3]
        self._run_test(test_inputs, expected_result)

    def test_fspan_out_of_range_low(self):
        test_inputs = [
            (
                np.datetime64("2020-01-01"),
                30,
                5,
            ),
        ]
        expected_result = [4]
        self._run_test(test_inputs, expected_result)

    def test_fspan_minimum(self):
        test_inputs = [
            (
                np.datetime64("2020-01-01"),
                40,
                5,
            ),
        ]
        expected_result = [3]
        self._run_test(test_inputs, expected_result)

    def test_fspan_maximum(self):
        test_inputs = [
            (
                np.datetime64("2020-01-01"),
                70,
                5,
            ),
        ]
        expected_result = [3]
        self._run_test(test_inputs, expected_result)

    def test_fspan_out_of_range_high(self):
        test_inputs = [
            (
                np.datetime64("2020-01-01"),
                71,
                5,
            ),
        ]
        expected_result = [4]
        self._run_test(test_inputs, expected_result)

    def test_zspan_out_of_range_low(self):
        test_inputs = [
            (
                np.datetime64("2020-01-01"),
                55,
                -1,
            ),
        ]
        expected_result = [2]
        self._run_test(test_inputs, expected_result)

    def test_zspan_minimum(self):
        test_inputs = [
            (
                np.datetime64("2020-01-01"),
                55,
                0,
            ),
        ]
        expected_result = [1]
        self._run_test(test_inputs, expected_result)

    def test_zspan_maximum(self):
        test_inputs = [
            (
                np.datetime64("2020-01-01"),
                55,
                10,
            ),
        ]
        expected_result = [1]
        self._run_test(test_inputs, expected_result)

    def test_zspan_out_of_range_high(self):
        test_inputs = [
            (
                np.datetime64("2020-01-01"),
                55,
                11,
            ),
        ]
        expected_result = [2]
        self._run_test(test_inputs, expected_result)


class QartodClimatologyDepthTest(unittest.TestCase):
    def setUp(self):
        self.cc = []
        self.cc.append(
            {
                "tspan": (np.datetime64("2012-01"), np.datetime64("2013-01")),
                "vspan": (50, 60),
                "zspan": (0, 10),
            },
        )
        self.cc.append(
            {
                "tspan": (np.datetime64("2012-01"), np.datetime64("2013-01")),
                "vspan": (70, 80),
                "zspan": (10, 100),
            },
        )

    def _run_test(self, test_inputs, expected_result):
        times, values, depths = zip(*test_inputs, strict=True)
        inputs = [
            values,
            np.asarray(values, dtype=np.float64),
            dask_arr(np.asarray(values, dtype=np.float64)),
        ]

        for i in inputs:
            results = qartod.climatology_test(
                config=self.cc,
                tinp=times,
                inp=i,
                zinp=depths,
            )
            npt.assert_array_equal(
                results,
                np.ma.array(expected_result),
            )

    def test_climatology_test_all_unknown(self):
        # Our configs only define depths, so this is never run if no
        # depths are passed in for any of the values
        test_inputs = [
            (
                np.datetime64("2011-01-02"),
                9,
                None,
            ),
            (
                np.datetime64("2011-01-02"),
                11,
                None,
            ),
            (
                np.datetime64("2011-01-02"),
                21,
                None,
            ),
            # not run, outside given time ranges
            (
                np.datetime64("2015-01-02"),
                21,
                None,
            ),
        ]
        expected_result = [2, 2, 2, 2]
        self._run_test(test_inputs, expected_result)


class QartodClimatologyMissingTest(unittest.TestCase):
    def setUp(self):
        self.cc = []
        self.cc.append(
            {
                "tspan": (np.datetime64("2021-07"), np.datetime64("2021-09")),
                "vspan": (3.4, 5),
            },
        )

    def _run_test(self, test_inputs, expected_result):
        times, values, depths = zip(*test_inputs, strict=True)
        inputs = [
            values,
            np.asarray(values, dtype=np.float64),
            dask_arr(np.asarray(values, dtype=np.float64)),
        ]

        for i in inputs:
            results = qartod.climatology_test(
                config=self.cc,
                tinp=times,
                inp=i,
                zinp=depths,
            )
            npt.assert_array_equal(
                results,
                np.ma.array(expected_result),
            )

    def test_climatology_missing_values(self):
        test_inputs = [
            # Not missing value or depth, value out of bounds
            (
                np.datetime64("2021-07-16"),
                0,
                0,
            ),
            # Missing value and depth
            (
                np.datetime64("2021-07-16"),
                np.nan,
                np.nan,
            ),
            # Not missing value and depth, value within bounds
            (
                np.datetime64("2021-07-16"),
                4.16743,
                0.08931513,
            ),
        ]
        expected_result = [3, 9, 1]
        self._run_test(test_inputs, expected_result)


class QartodClimatologyTest(unittest.TestCase):
    def setUp(self):
        self.cc = []
        self.cc.append(
            {
                "tspan": (np.datetime64("2011-01"), np.datetime64("2011-07")),
                "vspan": (10, 20),
            },
        )
        self.cc.append(
            {
                "tspan": (np.datetime64("2011-07"), np.datetime64("2012-01")),
                "vspan": (30, 40),
            },
        )
        self.cc.append(
            {
                "tspan": (np.datetime64("2012-01"), np.datetime64("2013-01")),
                "vspan": (40, 50),
            },
        )
        #   Runs with depths
        self.cc.append(
            {
                "tspan": (np.datetime64("2012-01"), np.datetime64("2013-01")),
                "vspan": (50, 60),
                "zspan": (0, 10),
            },
        )
        self.cc.append(
            {
                "tspan": (np.datetime64("2012-01"), np.datetime64("2013-01")),
                "vspan": (70, 80),
                "zspan": (10, 100),
            },
        )

    def _run_test(self, test_inputs, expected_result):
        times, values, depths = zip(*test_inputs, strict=True)
        inputs = [
            values,
            np.asarray(values, dtype=np.float64),
            dask_arr(np.asarray(values, dtype=np.float64)),
        ]

        for i in inputs:
            results = qartod.climatology_test(
                config=self.cc,
                tinp=times,
                inp=i,
                zinp=depths,
            )
            npt.assert_array_equal(
                results,
                np.ma.array(expected_result),
            )

    def test_climatology_test(self):
        test_inputs = [
            (
                np.datetime64("2011-01-02"),
                11,
                None,
            ),
        ]
        expected_result = [1]
        self._run_test(test_inputs, expected_result)

    def test_climatology_test_seconds_since_epoch(self):
        test_inputs = [
            (
                1293926400,  # Sunday, January 2, 2011 12:00:00 AM UTC
                11,
                None,
            ),
        ]
        expected_result = [1]
        self._run_test(test_inputs, expected_result)

    def test_climatology_test_fail(self):
        test_inputs = [
            (
                np.datetime64("2011-01-02"),
                9,
                None,
            ),
            (
                np.datetime64("2011-01-02"),
                11,
                None,
            ),
            (
                np.datetime64("2011-01-02"),
                21,
                None,
            ),
            # not run, outside given time ranges
            (
                np.datetime64("2015-01-02"),
                21,
                None,
            ),
        ]
        expected_result = [3, 1, 3, 2]
        self._run_test(test_inputs, expected_result)

    def test_climatology_test_depths(self):
        test_inputs = [
            # (0, 10) depth range, valid value
            (
                np.datetime64("2012-01-02"),
                51,
                2,
            ),
            # (10, 100) depth range, valid value
            (
                np.datetime64("2012-01-02"),
                71,
                90,
            ),
            # no depth range, valid value
            (
                np.datetime64("2012-01-02"),
                42,
                None,
            ),
            # no depth range, invalid value
            (
                np.datetime64("2012-01-02"),
                39,
                None,
            ),
            # (10, 100) depth range, invalid value
            (
                np.datetime64("2012-01-02"),
                59,
                11,
            ),
            # Not run, has depth that's outside of given depth ranges
            (
                np.datetime64("2012-01-02"),
                79,
                101,
            ),
        ]
        expected_result = [1, 1, 1, 3, 3, 3]
        self._run_test(test_inputs, expected_result)

    def test_climatology_test_no_zinp(self):
        results = qartod.climatology_test(
            config=self.cc,
            tinp=[np.datetime64("2011-01-02"), np.datetime64("2011-01-02")],
            inp=[11, 21],
        )
        npt.assert_array_equal(results, np.ma.array([1, 3]))

    def test_climatology_config_legacy_members(self):
        #   Anything with a .members attribute is treated as a legacy ClimatologyConfig
        assert qartod.climatology_config(SimpleNamespace(members=[])) == []

    def test_climatology_config_invalid(self):
        bad_configs = [
            #   Typo in key name
            ("Potential typo", {"tspan": (0, 2), "vspan": (10, 20), "period": "month", "fpsan": (0, 30)}),
            #   Unrecognized period
            ("not recognized", {"tspan": (0, 2), "vspan": (10, 20), "period": "fortnight"}),
            #   vspan outside of fspan
            ("must fall within", {"tspan": (0, 2), "vspan": (10, 20), "fspan": (15, 30), "period": "month"}),
        ]
        for match, window in bad_configs:
            with pytest.raises(ValueError, match=match):
                qartod.climatology_config([window])


class QartodSpikeTest(unittest.TestCase):
    def setUp(self):
        self.suspect_threshold = 25
        self.fail_threshold = 50

    def test_spike(self):
        """Test to make ensure single value spike detection works properly."""
        arr = [10, 12, 999.99, 13, 15, 40, 9, 9]

        # First and last elements should always be good data, unless someone
        # has set a threshold to zero.
        expected = [2, 4, 4, 4, 1, 3, 1, 2]

        inputs = [
            arr,
            np.asarray(arr, dtype=np.float64),
            dask_arr(np.asarray(arr, dtype=np.float64)),
        ]
        for i in inputs:
            npt.assert_array_equal(
                qartod.spike_test(
                    inp=i,
                    suspect_threshold=self.suspect_threshold,
                    fail_threshold=self.fail_threshold,
                ),
                expected,
            )

    def test_spike_negative_vals(self):
        """Test to make spike detection works properly for negative values."""
        arr = [-10, -12, -999.99, -13, -15, -40, -9, -9]

        # First and last elements should always be good data, unless someone
        # has set a threshold to zero.
        expected = [2, 4, 4, 4, 1, 3, 1, 2]

        inputs = [
            arr,
            np.asarray(arr, dtype=np.float64),
            dask_arr(np.asarray(arr, dtype=np.float64)),
        ]
        for i in inputs:
            npt.assert_array_equal(
                qartod.spike_test(
                    inp=i,
                    suspect_threshold=self.suspect_threshold,
                    fail_threshold=self.fail_threshold,
                ),
                expected,
            )

    def test_spike_initial_final_values(self):
        """The test is not defined for the initial and final values in the array."""
        arr = [-100, -99, -99, -98]
        expected = [2, 1, 1, 2]

        npt.assert_array_equal(
            qartod.spike_test(
                inp=arr,
                suspect_threshold=self.suspect_threshold,
                fail_threshold=self.fail_threshold,
            ),
            expected,
        )

    def test_spike_masked(self):
        """Test with missing data."""
        arr = [
            10,
            12,
            999.99,
            13,
            15,
            40,
            9,
            9,
            None,
            10,
            10,
            999.99,
            10,
            None,
        ]

        # First and last elements should always be good data, unless someone
        # has set a threshold to zero.
        expected = [2, 4, 4, 4, 1, 3, 1, 2, 9, 2, 4, 4, 2, 9]

        inputs = [
            arr,
            np.asarray(arr, dtype=np.float64),
            dask_arr(np.asarray(arr, dtype=np.float64)),
        ]
        for i in inputs:
            npt.assert_array_equal(
                qartod.spike_test(
                    inp=i,
                    suspect_threshold=self.suspect_threshold,
                    fail_threshold=self.fail_threshold,
                ),
                expected,
            )

    def test_spike_realdata(self):
        """Test with real-world data."""
        suspect_threshold = 0.5
        fail_threshold = 1

        arr = [
            -0.189,
            -0.0792,
            -0.0122,
            0.0457,
            0.0671,
            0.0213,
            -0.0488,
            -0.1463,
            -0.2438,
            -0.3261,
            -0.3871,
            -0.4054,
            -0.3932,
            -0.3383,
            -0.2804,
            -0.2347,
            -0.2134,
            -0.2347,
            -0.2926,
            -0.3597,
            -0.442,
            -0.509,
            0,
            -0.5944,
            -0.57,
            -0.4267,
            -0.2926,
            -0.1585,
            -0.0945,
            -0.0762,
        ]

        expected = [
            2,
            1,
            1,
            1,
            1,
            1,
            1,
            1,
            1,
            1,
            1,
            1,
            1,
            1,
            1,
            1,
            1,
            1,
            1,
            1,
            1,
            1,
            3,
            1,
            1,
            1,
            1,
            1,
            1,
            2,
        ]

        inputs = [
            arr,
            np.asarray(arr, dtype=np.float64),
            dask_arr(np.asarray(arr, dtype=np.float64)),
        ]
        for i in inputs:
            npt.assert_array_equal(
                qartod.spike_test(
                    inp=i,
                    suspect_threshold=suspect_threshold,
                    fail_threshold=fail_threshold,
                ),
                expected,
            )

    def test_spike_methods(self):
        """Test the different input methods and review the different flags expected."""
        inp = [3, 4.99, 5, 6, 8, 6, 6, 6.75, 6, 6, 5.3, 6, 6, 9, 5, None, 4, 4]
        inp_all_present = [3, 4.99, 5, 6, 8, 6, 6, 6.75, 6, 6, 5.3, 6, 6, 9, 5, 5, 4, 4]
        suspect_threshold = 0.5
        fail_threshold = 1
        average_method_expected = [2, 3, 1, 1, 4, 3, 1, 3, 1, 1, 3, 1, 4, 4, 2, 9, 2, 2]
        diff_method_expected = [2, 1, 1, 1, 4, 1, 1, 3, 1, 1, 3, 1, 1, 4, 2, 9, 2, 2]
        diff_method_expected_all_present = [2, 1, 1, 1, 4, 1, 1, 3, 1, 1, 3, 1, 1, 4, 1, 1, 1, 2]

        # Test average method
        npt.assert_array_equal(
            qartod.spike_test(
                inp=inp,
                suspect_threshold=suspect_threshold,
                fail_threshold=fail_threshold,
                method="average",
            ),
            average_method_expected,
        )

        # Test diff method
        npt.assert_array_equal(
            qartod.spike_test(
                inp=inp,
                suspect_threshold=suspect_threshold,
                fail_threshold=fail_threshold,
                method="differential",
            ),
            diff_method_expected,
        )

        # Test default method (average)
        npt.assert_array_equal(
            qartod.spike_test(
                inp=inp,
                suspect_threshold=suspect_threshold,
                fail_threshold=fail_threshold,
            ),
            average_method_expected,
        )

        # Test diff method with all values present in the array
        npt.assert_array_equal(
            qartod.spike_test(
                inp=inp_all_present,
                suspect_threshold=suspect_threshold,
                fail_threshold=fail_threshold,
                method="differential",
            ),
            diff_method_expected_all_present,
        )

    def test_spike_test_bad_method(self):
        inp = [3, 4.99, 5, 6, 8, 6, 6, 6.75, 6, 6, 5.3, 6, 6, 9, 5, None, 4, 4]
        suspect_threshold = 0.5
        fail_threshold = 1

        match = "Unknown method:"
        with pytest.raises(ValueError, match=match):
            qartod.spike_test(
                inp=inp,
                suspect_threshold=suspect_threshold,
                fail_threshold=fail_threshold,
                method="bad",
            )
        with pytest.raises(ValueError, match=match):
            qartod.spike_test(
                inp=inp,
                suspect_threshold=suspect_threshold,
                fail_threshold=fail_threshold,
                method=123,
            )

    def test_spike_test_inputs(self):
        inp = [3, 4.99, 5, 6, 8, 6, 6, 6.75, 6, 6, 5.3, 6, 6, 9, 5, None, 4, 4]
        expected_suspect_only = [2, 3, 1, 1, 3, 3, 1, 3, 1, 1, 3, 1, 3, 3, 2, 9, 2, 2]
        expected_fail_only = [2, 1, 1, 1, 4, 1, 1, 1, 1, 1, 1, 1, 4, 4, 2, 9, 2, 2]
        suspect_threshold = 0.5
        fail_threshold = 1

        npt.assert_array_equal(
            qartod.spike_test(
                inp=inp,
                suspect_threshold=suspect_threshold,
            ),
            expected_suspect_only,
        )
        npt.assert_array_equal(
            qartod.spike_test(
                inp=inp,
                fail_threshold=fail_threshold,
            ),
            expected_fail_only,
        )


class QartodRateOfChangeTest(unittest.TestCase):
    def setUp(self):
        self.times = np.arange(
            "2015-01-01 00:00:00",
            "2015-01-01 06:00:00",
            step=np.timedelta64(15, "m"),
            dtype=np.datetime64,
        )
        self.times_epoch_secs = [t.astype(int) for t in self.times]
        self.threshold = 5 / 15 / 60  # 5 units per 15 minutes --> 5/15/60 units per second
        self.fail_threshold = 10 / 15 / 60  # 10 units per 15 minutes --> 10/15/60 units per second

    def test_rate_of_change(self):
        times = self.times
        arr = [
            2,
            10,
            2.1,
            3,
            4,
            5,
            7,
            10,
            0,
            2,
            2.2,
            2,
            1,
            2,
            3,
            90,
            91,
            92,
            93,
            1,
            2,
            3,
            4,
            5,
        ]
        expected = [
            1,
            3,
            3,
            1,
            1,
            1,
            1,
            1,
            3,
            1,
            1,
            1,
            1,
            1,
            1,
            3,
            1,
            1,
            1,
            3,
            1,
            1,
            1,
            1,
        ]
        inputs = [
            arr,
            np.asarray(arr, dtype=np.float64),
            dask_arr(np.asarray(arr, dtype=np.float64)),
        ]
        for i in inputs:
            result = qartod.rate_of_change_test(
                inp=i,
                tinp=times,
                threshold=self.threshold,
            )
            npt.assert_array_equal(expected, result)

        # test epoch secs - should return same result
        npt.assert_array_equal(
            qartod.rate_of_change_test(
                inp=i,
                tinp=self.times_epoch_secs,
                threshold=self.threshold,
            ),
            expected,
        )

    def test_rate_of_change_missing_values(self):
        times = self.times[0:8]
        arr = [2, 10, 2, 3, None, None, 7, 10]
        expected = [1, 3, 3, 1, 9, 9, 1, 1]
        result = qartod.rate_of_change_test(
            inp=arr,
            tinp=times,
            threshold=self.threshold,
        )
        npt.assert_array_equal(expected, result)

    def test_rate_of_change_negative_values(self):
        times = self.times[0:4]
        arr = [-2, -10, -2, -3]
        expected = [1, 3, 3, 1]
        result = qartod.rate_of_change_test(
            inp=arr,
            tinp=times,
            threshold=self.threshold,
        )
        npt.assert_array_equal(expected, result)

    def test_rate_of_change_fail_flag(self):
        """Test of optional fail flag."""
        times = self.times
        arr = [
            2,
            10,
            2.1,
            3,
            4,
            5,
            7,
            10,
            0,
            2,
            2.2,
            2,
            1,
            2,
            3,
            90,
            91,
            92,
            93,
            1,
            2,
            3,
            4,
            5,
        ]
        expected = [
            1,
            3,
            3,
            1,
            1,
            1,
            1,
            1,
            4,
            1,
            1,
            1,
            1,
            1,
            1,
            4,
            1,
            1,
            1,
            4,
            1,
            1,
            1,
            1,
        ]
        inputs = [
            arr,
            np.asarray(arr, dtype=np.float64),
            dask_arr(np.asarray(arr, dtype=np.float64)),
        ]
        for i in inputs:
            result = qartod.rate_of_change_test(
                inp=i,
                tinp=times,
                threshold=self.threshold,
                fail_threshold=self.fail_threshold,
            )
            npt.assert_array_equal(expected, result)

        # test epoch secs - should return same result
        npt.assert_array_equal(
            qartod.rate_of_change_test(
                inp=i,
                tinp=self.times_epoch_secs,
                threshold=self.threshold,
                fail_threshold=self.fail_threshold,
            ),
            expected,
        )


class QartodFlatLineTest(unittest.TestCase):
    def setUp(self):
        self.times = np.arange(
            "2015-01-01 00:00:00",
            "2015-01-01 03:30:00",
            step=np.timedelta64(15, "m"),
            dtype=np.datetime64,
        )
        self.times_epoch_secs = [t.astype(int) for t in self.times]
        self.suspect_threshold = 3000  # 50 mins, or count of 3
        self.fail_threshold = 4800  # 80 mins, or count of 5
        self.tolerance = 0.01

    def test_flat_line(self):
        arr = [
            1,
            2,
            2.0001,
            2,
            2.0001,
            2,
            2.0001,
            2,
            4,
            5,
            3,
            3.0001,
            3.0005,
            3.00001,
        ]
        expected = [1, 1, 1, 1, 3, 3, 4, 4, 1, 1, 1, 1, 1, 3]
        inputs = [
            arr,
            np.asarray(arr, dtype=np.float64),
            dask_arr(np.asarray(arr, dtype=np.float64)),
        ]
        for i in inputs:
            result = qartod.flat_line_test(
                inp=i,
                tinp=self.times,
                suspect_threshold=self.suspect_threshold,
                fail_threshold=self.fail_threshold,
                tolerance=self.tolerance,
            )
            npt.assert_array_equal(result, expected)

        # test epoch secs - should return same result
        npt.assert_array_equal(
            qartod.flat_line_test(
                inp=arr,
                tinp=self.times_epoch_secs,
                suspect_threshold=self.suspect_threshold,
                fail_threshold=self.fail_threshold,
                tolerance=self.tolerance,
            ),
            expected,
        )

        # test negative array - should return same result
        arr = [-1 * x for x in arr]
        npt.assert_array_equal(
            qartod.flat_line_test(
                inp=arr,
                tinp=self.times,
                suspect_threshold=self.suspect_threshold,
                fail_threshold=self.fail_threshold,
                tolerance=self.tolerance,
            ),
            expected,
        )

        # test empty array - should return empty result
        arr = np.array([])
        expected = np.array([])
        npt.assert_array_equal(
            qartod.flat_line_test(
                inp=arr,
                tinp=self.times,
                suspect_threshold=self.suspect_threshold,
                fail_threshold=self.fail_threshold,
                tolerance=self.tolerance,
            ),
            expected,
        )

        # test nothing fails
        rng = np.random.default_rng()
        arr = rng.normal(size=len(self.times))
        expected = np.ones_like(arr)
        npt.assert_array_equal(
            qartod.flat_line_test(
                inp=arr,
                tinp=self.times,
                suspect_threshold=self.suspect_threshold,
                fail_threshold=self.fail_threshold,
                tolerance=0.00000000001,
            ),
            expected,
        )

    def test_flat_line_starting_from_beginning(self):
        arr = [
            2,
            2.0001,
            2,
            2.0001,
            2,
            2.0001,
            2,
            4,
            5,
            3,
            3.0001,
            3.0005,
            3.00001,
        ]
        expected = [1, 1, 1, 3, 3, 4, 4, 1, 1, 1, 1, 1, 3]
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            inputs = [
                arr,
                np.asarray(arr, dtype=np.float64),
                dask_arr(np.asarray(arr, dtype=np.float64)),
            ]
        for i in inputs:
            result = qartod.flat_line_test(
                inp=i,
                tinp=self.times,
                suspect_threshold=self.suspect_threshold,
                fail_threshold=self.fail_threshold,
                tolerance=self.tolerance,
            )
            npt.assert_array_equal(result, expected)

    def test_flat_line_short_timeseries(self):
        def check(time, arr, expected):
            result = qartod.flat_line_test(
                inp=arr,
                tinp=time,
                suspect_threshold=3,
                fail_threshold=5,
                tolerance=0.1,
            )
            npt.assert_array_equal(result, expected)

        check(time=[], arr=[], expected=[])
        check(time=[0], arr=[5], expected=[1])
        check(time=[0, 1], arr=[5, 5], expected=[1, 1])
        check(time=[0, 1, 2], arr=[5, 5, 5], expected=[1, 1, 1])
        check(time=[0, 1, 2, 3], arr=[5, 5, 5, 5], expected=[1, 1, 1, 3])
        check(
            time=[0, 1, 2, 3, 4],
            arr=[5, 5, 5, 5, 5],
            expected=[1, 1, 1, 3, 3],
        )
        check(
            time=[0, 1, 2, 3, 4, 5],
            arr=[5, 5, 5, 5, 5, 5],
            expected=[1, 1, 1, 3, 3, 4],
        )

    def test_flat_line_with_spike(self):
        tolerance = 4
        suspect_threshold = 3
        fail_threshold = 6
        time = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
        arr = [1, 1, 1, 1, 1, 6, 5, 4, 3, 2]
        expected = [1, 1, 1, 3, 3, 1, 1, 1, 3, 3]
        result = qartod.flat_line_test(
            inp=arr,
            tinp=time,
            suspect_threshold=suspect_threshold,
            fail_threshold=fail_threshold,
            tolerance=tolerance,
        )
        npt.assert_array_equal(result, expected)

    def test_flat_line_missing_values(self):
        arr = [
            1,
            None,
            np.ma.masked,
            2,
            2.0001,
            2,
            2.0001,
            2,
            4,
            None,
            3,
            None,
            None,
            3.00001,
        ]
        expected = [1, 9, 9, 1, 3, 3, 4, 4, 1, 9, 1, 9, 9, 3]
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            inputs = [
                arr,
                np.asarray(arr, dtype=np.float64),
                dask_arr(np.asarray(arr, dtype=np.float64)),
            ]
        for i in inputs:
            result = qartod.flat_line_test(
                inp=i,
                tinp=self.times,
                suspect_threshold=self.suspect_threshold,
                fail_threshold=self.fail_threshold,
                tolerance=self.tolerance,
            )
            npt.assert_array_equal(result, expected)


class QartodAttenuatedSignalTest(unittest.TestCase):
    def _run_test(  # noqa: PLR0917
        self,
        times,
        signal,
        suspect_threshold,
        fail_threshold,
        check_type,
        expected,
        test_period=None,
        min_obs=None,
        min_period=None,
    ):
        npt.assert_array_equal(
            qartod.attenuated_signal_test(
                inp=signal,
                tinp=times,
                suspect_threshold=suspect_threshold,
                fail_threshold=fail_threshold,
                test_period=test_period,
                min_obs=min_obs,
                min_period=min_period,
                check_type=check_type,
            ),
            expected,
        )

        # test epoch secs - should return same result
        times_epoch_secs = [np.datetime64(t, "s").astype(int) for t in times]
        npt.assert_array_equal(
            qartod.attenuated_signal_test(
                inp=signal,
                tinp=times_epoch_secs,
                suspect_threshold=suspect_threshold,
                fail_threshold=fail_threshold,
                test_period=test_period,
                min_obs=min_obs,
                min_period=min_period,
                check_type=check_type,
            ),
            expected,
        )

    def test_attenuated_signal(self):
        # good signal, all pass
        signal = np.array([1, 2, 3, 4])
        times = np.array(
            [np.datetime64("2019-01-01") + np.timedelta64(i, "D") for i in range(signal.size)],
        )
        expected = np.array([1, 1, 1, 1])
        self._run_test(
            times=times,
            signal=signal,
            suspect_threshold=0.75,
            fail_threshold=0.5,
            check_type="std",
            expected=expected,
        )

        # Only suspect
        signal = np.array([1, 2, 3, 4])
        times = np.array(
            [np.datetime64("2019-01-01") + np.timedelta64(i, "D") for i in range(signal.size)],
        )
        expected = np.array([3, 3, 3, 3])
        self._run_test(
            times=times,
            signal=signal,
            suspect_threshold=5,
            fail_threshold=0,
            check_type="std",
            expected=expected,
        )

        # Not changing should fail
        signal = np.array([1, 1, 1, 1])
        times = np.array(
            [np.datetime64("2019-01-01") + np.timedelta64(i, "D") for i in range(signal.size)],
        )
        expected = np.array([4, 4, 4, 4])
        self._run_test(
            times=times,
            signal=signal,
            suspect_threshold=10,
            fail_threshold=8,
            check_type="std",
            expected=expected,
        )

        # std deviation less than fail threshold
        signal = np.array([10, 20, 30, 40])
        times = np.array(
            [np.datetime64("2019-01-01") + np.timedelta64(i, "D") for i in range(signal.size)],
        )
        expected = np.array([4, 4, 4, 4])
        self._run_test(
            times=times,
            signal=signal,
            suspect_threshold=100000,
            fail_threshold=1000,
            check_type="std",
            expected=expected,
        )

    def test_attenuated_signal_range(self):
        # range less than fail threshold
        signal = np.array([10, 20, 30, 40])
        times = np.array(
            [np.datetime64("2019-01-01") + np.timedelta64(i, "D") for i in range(signal.size)],
        )
        expected = np.array([4, 4, 4, 4])
        self._run_test(
            times=times,
            signal=signal,
            suspect_threshold=50,
            fail_threshold=31,
            check_type="range",
            expected=expected,
        )

        # range less than suspect threshold
        signal = np.array([10, 20, 30, 40])
        times = np.array(
            [np.datetime64("2019-01-01") + np.timedelta64(i, "D") for i in range(signal.size)],
        )
        expected = np.array([3, 3, 3, 3])
        self._run_test(
            times=times,
            signal=signal,
            suspect_threshold=31,
            fail_threshold=10,
            check_type="range",
            expected=expected,
        )

        signal = np.array([3, 4, 5, 8.1, 9, 8.5, 8.7, 8.4, 8.2, 8.35, 2, 1])
        times = np.array(
            [np.datetime64("2019-01-01") + np.timedelta64(i, "D") for i in range(signal.size)],
        )
        expected = np.array([1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1])
        self._run_test(
            times=times,
            signal=signal,
            suspect_threshold=0.15,
            fail_threshold=0.1,
            check_type="range",
            expected=expected,
        )

    def test_attenuated_signal_time_window(self):
        # test time windowed range
        signal = [1, 2, 3, 100, 1000]
        times = np.array(
            [np.datetime64("2019-01-01") + np.timedelta64(i, "D") for i in range(len(signal))],
        )
        time_window = 2 * 86400  # 2 days

        def _run_test_time_window(min_obs, min_period, expected):
            self._run_test(
                times=times,
                signal=signal,
                suspect_threshold=100,
                fail_threshold=10,
                check_type="range",
                expected=expected,
                test_period=time_window,
                min_obs=min_obs,
                min_period=min_period,
            )

        # zero min_obs -- initial values should fail
        min_obs = 0
        min_period = None
        expected = [4, 4, 4, 3, 1]
        _run_test_time_window(min_obs, min_period, expected)

        # zero min_period -- initial values should fail
        min_obs = None
        min_period = 0
        expected = [4, 4, 4, 3, 1]
        _run_test_time_window(min_obs, min_period, expected)

        # min_obs the same size as time_window -- first window should be UNKNOWN
        min_obs = 2  # 2 days (since 1 obs per day)
        min_period = None
        expected = [2, 4, 4, 3, 1]
        _run_test_time_window(min_obs, min_period, expected)

        # min_period the same size as time_window -- first window should be UNKNOWN
        min_obs = None
        min_period = time_window
        expected = [2, 4, 4, 3, 1]
        _run_test_time_window(min_obs, min_period, expected)

    def test_attenuated_signal_missing(self):
        signal = np.array([None, 2, 3, 4])
        times = np.array(
            [np.datetime64("2019-01-01") + np.timedelta64(i, "D") for i in range(signal.size)],
        )
        expected = np.array([9, 1, 1, 1])
        self._run_test(
            times=times,
            signal=signal,
            suspect_threshold=0.75,
            fail_threshold=0.5,
            check_type="std",
            expected=expected,
        )

        signal = np.array([None, None, None, None])
        times = np.array(
            [np.datetime64("2019-01-01") + np.timedelta64(i, "D") for i in range(signal.size)],
        )
        expected = np.array([9, 9, 9, 9])
        self._run_test(
            times=times,
            signal=signal,
            suspect_threshold=0.75,
            fail_threshold=0.5,
            check_type="std",
            expected=expected,
        )

        # range less than 30
        signal = [10, None, None, 40]
        times = np.array(
            [np.datetime64("2019-01-01") + np.timedelta64(i, "D") for i in range(len(signal))],
        )
        expected = np.array([4, 9, 9, 4])
        self._run_test(
            times=times,
            signal=signal,
            suspect_threshold=50,
            fail_threshold=31,
            check_type="range",
            expected=expected,
        )

    def test_attenuated_signal_missing_time_window(self):
        # test time windowed range with missing values
        signal = [1, None, 10, 100, 1000]
        times = np.array(
            [np.datetime64("2019-01-01") + np.timedelta64(i, "D") for i in range(len(signal))],
        )
        time_window = 2 * 86400  # 2 days
        min_obs = 2  # 2 days (since 1 obs per day)

        # test time windowed range
        expected = [2, 9, 2, 3, 1]
        self._run_test(
            times=times,
            signal=signal,
            suspect_threshold=100,
            fail_threshold=50,
            check_type="range",
            expected=expected,
            test_period=time_window,
            min_obs=min_obs,
        )

        # test time windowed std
        expected = [2, 9, 2, 3, 1]
        time_window = 2 * 86400
        self._run_test(
            times=times,
            signal=signal,
            suspect_threshold=150,
            fail_threshold=40,
            check_type="std",
            expected=expected,
            test_period=time_window,
            min_obs=min_obs,
        )


PRES_ARR = np.array([1, 1.009, 1.02, 2, np.nan, 2.001, 7, 0, 2])


@pytest.mark.parametrize(
    ("data", "direction", "kwargs", "expected"),
    [
        (PRES_ARR, "down", {}, [3, 3, 1, 1, 9, 1, 1, 3, 1]),
        (PRES_ARR, "up", {}, [3, 3, 3, 3, 9, 1, 3, 1, 3]),
        (PRES_ARR, "down", {"pad": 0.0}, [1, 1, 1, 1, 9, 1, 1, 3, 1]),
        (PRES_ARR, "down", {"pad": 1}, [3, 3, 3, 3, 9, 1, 1, 3, 1]),
        (PRES_ARR, "down", {"assess_floating": True}, [3, 3, 3, 1, 9, 1, 1, 3, 1]),
        (PRES_ARR, "down", {"assess_floating": True, "breakout": 1}, [3, 3, 3, 3, 9, 3, 1, 3, 1]),
    ],
)
def test_pressure_good(data, direction, kwargs, expected):
    flags = qartod.pressure_test(data, direction, **kwargs)

    npt.assert_array_equal(flags.data, expected)


def test_pressure_errors():
    with pytest.raises(ValueError, match=r"Missing or unclear definition for*"):
        qartod.pressure_test(np.array([1]), direction="dow n")
    with pytest.raises(ValueError, match=r"Missing or unclear definition for*"):
        qartod.pressure_test(np.array([1]), direction=3)


def test_pressure_names():
    assert qartod.pressure_test.long_name == "Pressure Test Quality Flag"
    assert qartod.pressure_test.standard_name == "pressure_test_quality_flag"


class QartodDensityInversionTest(unittest.TestCase):
    def _run_density_inversion_tests(
        self,
        density,
        depth,
        result,
        suspect_threshold=-0.01,
        fail_threshold=-0.03,
    ):
        # Try every possible input format combinations
        dens_inputs = [
            density,
            np.asarray(density, dtype=np.float64),
            dask_arr(np.asarray(density, dtype=np.float64)),
        ]

        depth_inputs = [
            depth,
            np.asarray(depth, dtype=np.float64),
            dask_arr(np.asarray(depth, dtype=np.float64)),
        ]

        for rho in dens_inputs:
            for z in depth_inputs:
                npt.assert_array_equal(
                    qartod.density_inversion_test(
                        inp=rho,
                        zinp=z,
                        suspect_threshold=suspect_threshold,
                        fail_threshold=fail_threshold,
                    ),
                    result,
                )

    def test_density_inversion_downcast_flags(self):
        depth = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]
        density = [
            1024,
            1024,
            1023.98,
            1024,
            1025,
            1026,
            1025.9,
            1026,
            1026,
            None,
            1026,
            1027,
        ]
        result = [1, 3, 3, 1, 1, 4, 4, 1, 1, 9, 9, 1]
        self._run_density_inversion_tests(density, depth, result)

    def test_density_inversion_upcast_flags(self):
        depth = [11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1]
        density = [
            1026,
            None,
            1026,
            1026,
            1025.9,
            1026,
            1025,
            1024,
            1023.98,
            1024,
            1024,
        ]
        result = [1, 9, 9, 1, 4, 4, 1, 1, 3, 3, 1]
        self._run_density_inversion_tests(density, depth, result)

    def test_density_inversion_down_up_cast_flags(self):
        depth = [1, 2, 3, 4, 5, 6, 7, 8, 9, 9, 8, 7, 6, 5, 4, 3, 2, 1]
        density = [
            1024,
            1024,
            1023.98,
            1024,
            1025,
            1026,
            1025.9,
            1026,
            1026,
            1026,
            1026,
            1025.9,
            1026,
            1025,
            1024,
            1023.98,
            1024,
            1024,
        ]
        result = [1, 3, 3, 1, 1, 4, 4, 1, 1, 1, 1, 4, 4, 1, 1, 3, 3, 1]
        self._run_density_inversion_tests(density, depth, result)

    def test_density_inversion_stable_depth_flags(self):
        depth = [1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1]
        density = [
            1026,
            None,
            1026,
            1026,
            1025.9,
            1026,
            1025,
            1024,
            1023.98,
            1024,
            1024,
        ]
        result = [1, 9, 9, 1, 1, 1, 1, 1, 1, 1, 1]
        self._run_density_inversion_tests(density, depth, result)

    def test_density_inversion_one_record_input(self):
        # One Value test
        depth = [1]
        density = [1026]
        result = [2]
        self._run_density_inversion_tests(density, depth, result)

    def test_density_inversion_bad_depth_value(self):
        # Missing depth value
        depth = [1, None, 3, 4, 5]
        density = [1025, 1025, 1025, 1026, 1026]
        result = [1, 9, 9, 1, 1]
        self._run_density_inversion_tests(density, depth, result)

    def test_density_inversion_len_zero(self):
        flags = qartod.density_inversion_test(inp=np.arange(0), zinp=np.arange(0))
        assert isinstance(flags, np.ma.MaskedArray)
        assert flags.size == 0

        match = "must be the same shape"
        with pytest.raises(ValueError, match=match):
            flags = qartod.density_inversion_test(inp=np.arange(0), zinp=np.arange(1))

    def test_density_inversion_input(self):
        density = [1024, 1024, 1025]
        depth = [1, 2, 3]

        match = "'less'|<"
        # Wrong type suspect_threshold
        with pytest.raises(TypeError, match=match):
            qartod.density_inversion_test(
                inp=density,
                zinp=depth,
                suspect_threshold="bad",
            )

        # Wrong type fail_threshold
        with pytest.raises(TypeError, match=match):
            qartod.density_inversion_test(
                inp=density,
                zinp=depth,
                fail_threshold="bad",
            )

        # Wrong type for both fail_threshold and suspect_threshold
        with pytest.raises(TypeError, match=match):
            qartod.density_inversion_test(
                inp=density,
                zinp=depth,
                suspect_threshold="bad",
                fail_threshold="bad",
            )

        match = "could not convert string to float"
        # Wrong type density
        with pytest.raises(ValueError, match=match):
            qartod.density_inversion_test(
                inp="density",
                zinp=depth,
                suspect_threshold=-0.3,
            )

        # Wrong type depth
        with pytest.raises(ValueError, match=match):
            qartod.density_inversion_test(
                inp=density,
                zinp="depth",
                suspect_threshold=-0.3,
            )


class QartodUtilsTests(unittest.TestCase):
    def test_qartod_compare(self):
        """Tests that the compare function works as intended."""
        range_flags = np.array([1, 1, 1, 9, 1, 1, 9, 9])
        spike_flags = np.array([2, 1, 1, 1, 1, 1, 9, 9])
        grdtn_flags = np.array([1, 3, 3, 4, 3, 1, 2, 9])

        primary_flags = qartod.qartod_compare(
            [
                range_flags,
                spike_flags,
                grdtn_flags,
            ],
        )
        np.testing.assert_array_equal(
            primary_flags,
            np.array([1, 3, 3, 4, 3, 1, 2, 9]),
        )


@pytest.mark.parametrize(
    "testname",
    [
        qartod.impossible_date_test,
        qartod.data_reception_test,
        qartod.time_gap_test,
    ],
)
def test_all_nat(testname):
    dt = np.full(4, np.datetime64("NaT", "ns"))
    flags = testname(tinp=dt)
    assert np.all(flags == 9)


class QartodImpossibleDateTest:
    def setUp(self):
        """Define the data that we're going to pass into the following tests.

        Within the class, these data will live as attributes of 'self'.
        """
        #   As we defined them before.
        times = [
            "2026-01-12T23:05:14.000000000",
            "2026-01-12T23:05:15.000000000",
            "2026-01-12T23:05:16.000000000",
            "2026-01-12T23:05:17.000000000",
        ]
        self.data_good = np.array(times, dtype="datetime64")
        self.data_bad = self.data_good.copy()
        self.data_bad[1] = np.datetime64("2088-01-12T23:05:16.000000000")

    def test_error_bad_datetime(self):
        #   Convert it errors out when broken timestamps are passed in.
        dt = np.array("2026-13-91T00:00:00.000")
        with pytest.raises(ValueError, match="Could not convert object to NumPy datetime"):
            qartod.impossible_date_test(tinp=dt)
        dt = np.array("2026-12-00T38:00:00.000")
        with pytest.raises(ValueError, match="Could not convert object to NumPy datetime"):
            qartod.impossible_date_test(tinp=dt)

    def test_future_year(self):
        """Uses data_bad, which has an entry set well in the future."""
        flags = qartod.impossible_date_test(tinp=self.data_bad)
        assert 4 in flags  #   This is a more typical assertion. Here, we expect there to be a bad entry in the flags.
        assert flags[1] == 4
        assert type(flags) is np.ma.core.MaskedArray

    def test_span_good(self):
        flags = qartod.impossible_date_test(tinp=self.data_good, fail_span=("2012-01-01T00:00:00.000", "2027-01-01T00:00:00.000"))
        assert all(flags == 1)


class QartodDataReceptionTest:
    def setUp(self):
        times = [
            "2026-01-12T23:05:14.000000000",
            "2026-01-12T23:05:15.000000000",
            "2026-01-12T23:05:16.000000000",
            "2026-01-12T23:05:17.000000000",
        ]
        self.data_good = np.array(times, dtype="datetime64")  #   Shouldn't return any flags
        self.data_bad = self.data_good.copy()
        self.data_bad = np.append(self.data_bad, np.datetime64("2026-02-12T23:05:17.000000000"))  #   Add a point that is a day later

    def test_none_bad(self):
        #   Should all be good if the `from_time` param is set within the default 6 hours away
        flags = qartod.data_reception_test(self.data_good, from_time="2026-01-12T23:10:00.000000000")
        assert all(flags == 1)

        #   `from_time = None` default test
        now = np.datetime64("now")  #   UTC
        new_times = np.array(
            [
                now - np.timedelta64(4, "h"),
                now - np.timedelta64(3, "h"),
                now - np.timedelta64(2, "h"),
                now - np.timedelta64(1, "h"),
            ],
        )
        flags = qartod.data_reception_test(new_times)
        assert all(flags == 1)
        assert type(flags) is np.ma.core.MaskedArray

    def test_some_bad(self):
        flags = qartod.data_reception_test(self.data_bad, from_time="2026-02-12T23:10:00.000000000")
        assert flags[-1] == 1
        assert all(flags[0:3] == 4)  #   Should be bad, as they are more than 6 hours from the last point
        assert type(flags) is np.ma.core.MaskedArray


class QartodTimeGapTest:
    def setUp(self):
        times = [
            "2026-01-12T23:05:14.000000000",
            "2026-01-12T23:05:15.000000000",
            "2026-01-12T23:05:16.000000000",
            "2026-01-12T23:05:17.000000000",
        ]
        self.data_good = np.array(times, dtype="datetime64")
        self.data_bad = self.data_good.copy()
        self.data_bad = np.append(self.data_bad, np.datetime64("2026-02-12T23:05:17.000000000"))

    def test_good(self):
        #   default 2 hours
        flags = qartod.time_gap_test(self.data_good)
        assert all(flags == 1)
        assert type(flags) is np.ma.core.MaskedArray

        #   non-default tolerance
        flags = qartod.time_gap_test(self.data_good, fail_span=0.5)
        assert all(flags == 1)

    def test_bad(self):
        #   Data gap on last point
        flags = qartod.time_gap_test(self.data_bad)
        assert flags[-1] == 4
        assert type(flags) is np.ma.core.MaskedArray

        #   Another run where bad_data[1] is flagged as a gap (shift all points), assert that flag[0] == flag[1]
        self.data_bad[1:-1] += np.timedelta64(3, "h")
        flags = qartod.time_gap_test(self.data_bad, fail_span=2.5)
        assert all(flags[2:4] == 1)
        assert flags[-1] == 4  #   last point should still be a gap
        assert flags[1] == 4  #   second point should be a gap, following the shift
        assert flags[0] == flags[1]

        #   And test if the second point is NaT - the first and third points should be flagged as UNKNOWN
        assert self.data_bad.dtype == np.dtype("datetime64[ns]")
        self.data_bad[1] = np.datetime64("NaT", "ns")
        flags = qartod.time_gap_test(self.data_bad, fail_span=2.5)
        assert all(flags.data == [2, 9, 2, 1, 4])


HEX_BASE = "0AEE61154B95811CEF0B8FB3140016FE8107A45F44FFFB6DFF595A386319612EE2C05B7371"
DELIMITER_TEST = "1,2,3,4,5,6,7,8,9,10,11,12"


@pytest.mark.parametrize(
    ("data", "nchar", "lentype", "delimiter", "expected"),
    [
        (HEX_BASE, 74, "char", None, 1),  #   Good char len
        (HEX_BASE, 73, "char", None, 4),  #   Bad char len
        (HEX_BASE, 37, "byte", None, 1),
        (HEX_BASE, 36, "byte", None, 4),
        (HEX_BASE[:-1], 37, "byte", None, 4),  #   Confirm that the line only runs if even
        (DELIMITER_TEST, 12, "char", ",", 1),
        (DELIMITER_TEST, 11, "char", ",", 4),
    ],
)
def test_syntax_lengths(data, nchar, lentype, delimiter, expected):
    """Iterate through the parametrized scenarios."""
    flags = qartod.syntax_test(
        np.array([data]),
        nchar=nchar,
        lentype=lentype,
        delimiter=delimiter,
    )
    assert flags[0] == expected


def test_syntax_names():
    assert qartod.syntax_test.long_name == "Syntax Test Quality Flag"  #   Tests the parametrized function names
    assert qartod.syntax_test.standard_name == "syntax_test_quality_flag"


def test_syntax_error():
    with pytest.raises(ValueError, match=r"lentype must be .*"):
        qartod.syntax_test(np.array(HEX_BASE), nchar=74, lentype="character")


@pytest.mark.parametrize(
    "run",
    [
        lambda x, *_: qartod.gross_range_test(x, fail_span=(0, 10)),
        lambda x, *_: qartod.spike_test(x, suspect_threshold=2, fail_threshold=5),
        lambda x, t, _: qartod.rate_of_change_test(x, t, threshold=0.01),
        lambda x, t, _: qartod.flat_line_test(x, t, suspect_threshold=3600, fail_threshold=7200, tolerance=0.1),
        lambda x, t, _: qartod.attenuated_signal_test(x, t, suspect_threshold=0.5, fail_threshold=0.1, check_type="range"),
        lambda x, t, z: qartod.climatology_test([{"tspan": (1, 12), "period": "month", "vspan": (0, 10)}], x, t, z),
        lambda x, _, z: qartod.density_inversion_test(x, z, suspect_threshold=-0.01),
    ],
    ids=["gross_range", "spike", "rate_of_change", "flat_line", "attenuated", "climatology", "density_inversion"],
)
def test_masked_input_is_missing(run):
    inp = np.ma.masked_values([1.0, 2.0, -9999.0, 4.0, 5.0], -9999.0)
    tinp = np.arange("2020-01-01T00", "2020-01-01T05", dtype="datetime64[h]")
    zinp = np.arange(5.0)

    flags = run(inp, tinp, zinp)

    assert flags[2] == qartod.QartodFlags.MISSING
    npt.assert_array_equal(flags, run(inp.filled(np.nan), tinp, zinp))
