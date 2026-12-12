"""Local checks for distributed build and test commands."""

import os
from pathlib import Path
import shlex
import tempfile
import unittest
from unittest import mock

if __package__:
    from . import build_gantt, distributed_ctest
else:
    import build_gantt
    import distributed_ctest


class DistributedToolsTest(unittest.TestCase):
    def test_worker_rebuilds_after_job_cache_change(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            worker = root / "distcomp_worker.cpp"
            binary = root / "distcomp_worker"
            cache = root / "job_cache.hpp"
            for file, timestamp in ((worker, 10), (binary, 20), (cache, 30)):
                file.touch()
                os.utime(file, (timestamp, timestamp))

            with mock.patch.multiple(build_gantt, REPO=root, WORKER_SRC=worker,
                                     COORD_PROTO=root / "protocol.hpp"), \
                    mock.patch.object(build_gantt.shutil, "which", return_value="clang++"), \
                    mock.patch.object(build_gantt.subprocess, "check_call") as compile_worker:
                build_gantt._ensure_distcomp_binary(worker, binary)

            compile_worker.assert_called_once()
            self.assertIn(str(worker), compile_worker.call_args.args[0])

    def test_rsync_bounds_connection_and_idle_time(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "query/testdata").mkdir(parents=True)
            (root / "build/_deps/googlesql").mkdir(parents=True)

            with mock.patch.object(distributed_ctest.subprocess, "run") as run:
                distributed_ctest.run_rsync(root, "build", "worker", "~/repo")

            self.assertEqual(run.call_count, 4)
            mkdir, *transfers = run.call_args_list
            self.assertGreater(mkdir.kwargs["timeout"], 0)
            for call in transfers:
                cmd = call.args[0]
                self.assertEqual(cmd[0], "rsync")
                self.assertIn("--timeout=120", cmd)
                ssh = shlex.split(cmd[cmd.index("-e") + 1])
                self.assertIn("ConnectTimeout=10", ssh)
                self.assertIn("BatchMode=yes", ssh)


if __name__ == "__main__":
    unittest.main()
