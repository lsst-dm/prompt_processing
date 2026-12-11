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


import os
import unittest
import unittest.mock

import redis

import activator.startstop

# Mandatory envvars are loaded at import time
os.environ["RUBIN_INSTRUMENT"] = "LSSTCam"
os.environ["SKYMAP"] = "lsst_cells_v1"
os.environ["WORKER_TIMEOUT"] = "60"
os.environ["CENTRAL_REPO"] = os.path.join(os.path.abspath(os.path.dirname(__file__)), "data", "central_repo")
os.environ["S3_ENDPOINT_URL"] = "https://this.is.a.test"
os.environ["IMAGE_BUCKET"] = "test-bucket-test"
os.environ["KAFKA_CLUSTER"] = ""
os.environ["PREPROCESSING_PIPELINES_CONFIG"] = "- pipelines: []"
os.environ["MAIN_PIPELINES_CONFIG"] = "- pipelines: []"
os.environ["REDIS_STREAM_HOST"] = "redis.test"
os.environ["REDIS_STREAM_NAME"] = "test-stream"
os.environ["REDIS_STREAM_CONSUMER_GROUP"] = "test-group"

from activator.driver_keda import _process_visit_with_scoreboard  # noqa: E402
from activator.exception import VisitReleasedError  # noqa: E402


# Use of @ServiceManager.check_on_init in activator interferes with unit tests of ServiceManager itself
activator.startstop.ServiceManager.reset()


class ScoreboardTest(unittest.TestCase):
    """Test _process_visit_with_scoreboard, with fakes for process_visit and
    Redis.
    """

    def setUp(self):
        super().setUp()

        self.visit = unittest.mock.Mock(groupId="42")
        # Fake RedisStreamSession: every method exists and records its calls.
        self.session = unittest.mock.Mock()
        self.session.release_reason.return_value = None  # not released

        # Each test sets self.states; the fake process_visit yields them.
        self.states = []
        self.closed = False

        def fake_process_visit(visit):
            try:
                yield from self.states
            except GeneratorExit:
                self.closed = True
                raise

        patcher = unittest.mock.patch("activator.driver_keda.process_visit", fake_process_visit)
        patcher.start()
        self.addCleanup(patcher.stop)

    def _reported_states(self):
        return [c.args[1] for c in self.session.report_state.call_args_list]

    def test_normal(self):
        self.states = ["waiting", "waiting", "processing"]

        _process_visit_with_scoreboard(self.visit, self.session)

        self.assertEqual(self._reported_states(), ["waiting", "waiting", "waiting", "processing"])
        self.session.close.assert_called_once()

    def test_released(self):
        self.states = ["waiting", "waiting", "processing"]
        self.session.release_reason.return_value = "out of workers"

        try:
            _process_visit_with_scoreboard(self.visit, self.session)
        except VisitReleasedError as e:
            self.assertEqual(e.reason, "out of workers")
            # Check here, not after the except: once it ends Python frees
            # process_visit, which closes it anyway and hides a missing close.
            self.assertTrue(self.closed)
        else:
            self.fail("VisitReleasedError not raised.")
        # Stopped at the second "waiting", without reporting it.
        self.assertEqual(self._reported_states(), ["waiting", "waiting"])

    def test_released_but_image_arrived(self):
        self.states = ["waiting", "processing"]
        self.session.release_reason.return_value = "out of workers"

        _process_visit_with_scoreboard(self.visit, self.session)

        self.assertEqual(self._reported_states(), ["waiting", "waiting", "processing"])

    def test_redis_down(self):
        self.states = ["waiting", "waiting", "processing"]
        self.session.report_state.side_effect = redis.exceptions.ConnectionError("no redis")

        # Logged warning, processing still finishes.
        with self.assertLogs("lsst.activator.driver_keda", "WARNING"):
            _process_visit_with_scoreboard(self.visit, self.session)
        self.session.close.assert_called_once()
