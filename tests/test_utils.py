import math

import numpy as np

from flight_safety.utils import convert_lat, convert_lon


def test_convert_lat_valid() -> None:
    assert math.isclose(convert_lat("372530N"), 37 + 25 / 60 + 30 / 3600)
    assert math.isclose(convert_lat("372530S"), -(37 + 25 / 60 + 30 / 3600))


def test_convert_lon_valid() -> None:
    assert math.isclose(convert_lon("1223045W"), -(122 + 30 / 60 + 45 / 3600))
    assert math.isclose(convert_lon("1223045E"), 122 + 30 / 60 + 45 / 3600)


def test_convert_lat_invalid() -> None:
    assert math.isnan(convert_lat(None))
    assert math.isnan(convert_lat(""))
    assert math.isnan(convert_lat("123"))
    assert math.isnan(convert_lat("372530X"))
    assert math.isnan(convert_lat(123))  # type: ignore[arg-type]


def test_convert_lon_invalid() -> None:
    assert math.isnan(convert_lon(None))
    assert math.isnan(convert_lon(""))
    assert math.isnan(convert_lon("123"))
    assert math.isnan(convert_lon("1223045X"))
    assert math.isnan(convert_lon(np.nan))  # type: ignore[arg-type]
