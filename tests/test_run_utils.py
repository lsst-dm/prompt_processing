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

import unittest
import unittest.mock

import eups

from lsst.obs.base import Instrument

from shared.run_utils import (
    get_lsst_distrib_tag,
    get_lsst_distrib_version,
    get_output_chain,
    get_preload_run,
    get_output_run,
)

# The short name of the instrument used in the test repo.
instname = "LSSTCam"
# The full class name of the same instrument.
instclass = "lsst.obs.lsst.LsstCam"


class RunUtilsFunctionTest(unittest.TestCase):
    """Test the standalone functions in run_utils.
    """

    def test_get_output_run(self):
        instrument = Instrument.from_string(instclass)
        deploy_id = "test-9660137"
        filename = "ApPipe.yaml"
        date = 20230122
        out_chain = get_output_chain(instrument, date)
        self.assertEqual(out_chain, f"{instname}/runs/prompt-20230122")
        preload_run = get_preload_run(instrument, deploy_id, date)
        self.assertEqual(preload_run, f"{instname}/runs/prompt/20230122/NoPipeline/{deploy_id}")
        out_run = get_output_run(instrument, deploy_id, filename, date)
        self.assertEqual(out_run, f"{instname}/runs/prompt/20230122/ApPipe/{deploy_id}")

    def test_get_lsst_distrib_version_found(self):
        packages = {"lsst_distrib": "g00e868bf88+054f4cc332 (w_2026_39 w_latest)"}
        with unittest.mock.patch(
            "lsst.utils.packages.getEnvironmentPackages", return_value=packages
        ):
            self.assertEqual(get_lsst_distrib_version(), "g00e868bf88+054f4cc332")

    def test_get_lsst_distrib_version_not_setup(self):
        with unittest.mock.patch("lsst.utils.packages.getEnvironmentPackages", return_value={}):
            self.assertEqual(get_lsst_distrib_version(), "")

    def _patch_setup_product(self, tags):
        """Patch eups to report a set-up lsst_distrib carrying ``tags``.

        Passing ``None`` simulates a product that is not set up.
        """
        product = None if tags is None else unittest.mock.Mock(spec=eups.Product, tags=tags)
        eups_instance = unittest.mock.Mock(spec=eups.Eups)
        eups_instance.findSetupProduct.return_value = product
        return unittest.mock.patch("eups.Eups", return_value=eups_instance)

    def test_get_lsst_distrib_tag_weekly(self):
        with self._patch_setup_product(["w_2026_47", "w_latest", "current"]):
            self.assertEqual(get_lsst_distrib_tag(), "w_2026_47")

    def test_get_lsst_distrib_tag_priority(self):
        # Weekly wins over daily and release regardless of listed order.
        with self._patch_setup_product(["v29_0_0", "d_2026_11_20", "w_2026_47"]):
            self.assertEqual(get_lsst_distrib_tag(), "w_2026_47")

    def test_get_lsst_distrib_tag_daily_over_release(self):
        with self._patch_setup_product(["v29_0_0", "d_2026_11_20"]):
            self.assertEqual(get_lsst_distrib_tag(), "d_2026_11_20")

    def test_get_lsst_distrib_tag_build_only(self):
        # Build tags are deliberately not returned.
        with self._patch_setup_product(["b8411", "current"]):
            self.assertEqual(get_lsst_distrib_tag(), "")

    def test_get_lsst_distrib_tag_not_setup(self):
        with self._patch_setup_product(None):
            self.assertEqual(get_lsst_distrib_tag(), "")
