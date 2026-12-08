# This file is part of prompt_processing.
#
# Developed for the LSST Data Management System.
# This product includes software developed by the LSST Project
# (https://www.lsst.org).
# See the COPYRIGHT file at the top-level directory of this distribution
# for details of code ownership.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <https://www.gnu.org/licenses/>.

__all__ = ["import_iers_cache"]


import logging
import os
import tempfile

import astropy.utils.data
from astropy.utils import iers
import erfa

import lsst.resources
import lsst.utils.timer


_log = logging.getLogger("lsst." + __name__)
_log.setLevel(logging.DEBUG)


LOCAL_CACHE = os.path.join(tempfile.gettempdir(), "iers-cache.zip")


def import_iers_cache():
    """Download the IERS cache from a shared resource at USDF.
    """
    remote_cache = os.environ.get("CENTRAL_IERS_CACHE")
    if not os.path.exists(LOCAL_CACHE):
        if not remote_cache:
            _log.warning("No IERS download has been configured. Time conversions may be inaccurate.")
            return
        with lsst.utils.timer.time_this(_log, msg="Download IERS", level=logging.DEBUG):
            src = lsst.resources.ResourcePath(remote_cache)
            dest = lsst.resources.ResourcePath(LOCAL_CACHE)
            dest.transfer_from(src, "copy")
    else:
        _log.info("IERS cache already exists in this pod, skipping fresh download. "
                  "This normally means that more than one worker has run in this pod.")

    with lsst.utils.timer.time_this(_log, msg="Update IERS", level=logging.DEBUG):
        astropy.utils.data.import_download_cache(LOCAL_CACHE, update_cache=True)
        _log.info("IERS cache is up to date.")

    # Directly manage the table using documented API's from:
    # https://docs.astropy.org/en/stable/utils/iers.html
    try:
        table = iers.IERS_Auto.read(file=astropy.utils.data.download_file(iers.IERS_A_URL, cache=True))
    except Exception as e:
        _log.warning("Could not load IERS from injected cache, using astropy's builtin table: %s", e)
    else:
        iers.earth_orientation_table.set(table)
        _log.info("Using IERS table from the injected IERS cache.")

    # Seen in astropy's tests (test_leap_seconds.py)
    # Direct import here in case the leap second load path changes in the
    # future, like IERS has.
    try:
        ls = iers.LeapSeconds.from_iers_leap_seconds(
            astropy.utils.data.download_file(iers.IERS_LEAP_SECOND_URL, cache=True))
        erfa.leap_seconds.update(ls)
    except Exception as e:
        _log.warning("Could not load leap seconds from injected cache, using astropy's builtin table: %s", e)
    else:
        _log.info("Using leap seconds from injected IERS cache. Expires: %s.", erfa.leap_seconds.expires)
