"""
Util functions
"""

from __future__ import annotations

import logging
from typing import Optional

import numpy as np

LOGGER = logging.getLogger(__name__)


def _parse_coordinate(
    value: Optional[str],
    deg_len: int,
    hemisphere_positive: str,
    hemisphere_negative: str,
) -> float:
    if value is None:
        LOGGER.debug("Coordinate is None")
        return np.nan

    if not isinstance(value, str):
        try:
            value = str(value)
        except (TypeError, ValueError):
            LOGGER.debug("Coordinate has non-string, non-coercible type: %r", value)
            return np.nan

    value = value.strip()
    expected_len = deg_len + 2 + 2 + 1
    if len(value) < expected_len:
        LOGGER.debug("Coordinate has invalid length: %r", value)
        return np.nan

    try:
        degs = float(value[0:deg_len])
        mins = float(value[deg_len:deg_len + 2])
        secs = float(value[deg_len + 2:deg_len + 4])
        hemisphere = value[deg_len + 4].lower()
    except (TypeError, ValueError, IndexError):
        LOGGER.debug("Coordinate has invalid numeric format: %r", value)
        return np.nan

    if hemisphere == hemisphere_negative:
        factor = -1.0
    elif hemisphere == hemisphere_positive:
        factor = 1.0
    else:
        LOGGER.debug("Coordinate has invalid hemisphere: %r", value)
        return np.nan

    return factor * (degs + mins / 60 + secs / 3600)


def convert_lat(value: Optional[str]) -> float:
    """
    Convert a latitude string in DMS format to decimal degrees.

    Parameters
    ----------
    value : Optional[str]
        Latitude string encoded as DDMMSSN or DDMMSSS.

    Returns
    -------
    float
        Decimal degrees; returns numpy.nan for invalid inputs.
    """
    return _parse_coordinate(value, deg_len=2, hemisphere_positive="n", hemisphere_negative="s")


def convert_lon(value: Optional[str]) -> float:
    """
    Convert a longitude string in DMS format to decimal degrees.

    Parameters
    ----------
    value : Optional[str]
        Longitude string encoded as DDDMMSSE or DDDMMSSW.

    Returns
    -------
    float
        Decimal degrees; returns numpy.nan for invalid inputs.
    """
    return _parse_coordinate(value, deg_len=3, hemisphere_positive="e", hemisphere_negative="w")


def rename_categories(old_categories, codes_meaning):
    new_categories = []
    for cat in old_categories:
        if str(int(cat)) in codes_meaning.index:
            new_categories.append(codes_meaning.loc[str(int(cat)), 'meaning'])
        else:
            new_categories.append(cat)
    return new_categories
