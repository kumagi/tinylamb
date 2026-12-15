import os
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import distributed_ctest as dc


class DistributedCtestSignalTest(unittest.TestCase):
    def test_stop_event_terminates_session_detached_child_promptly(self):
        with tempfile.TemporaryDirectory() as tmp:
            pid_file = Path(tmp) / "child.pid"
            cmd = [
                sys.executable,
                "-c",
                (
                    "import os, time; "
                    f"open({str(pid_file)!r}, 'w').write(str(os.getpid())); "
                    "time.sleep(30)"
                ),
            ]
            stop_event = threading.Event()
            rc_holder: list[int] = []

            def run() -> None:
                rc_holder.append(
                    dc.stream_process("test", cmd, timeout=60, stop_event=stop_event)
                )

            t = threading.Thread(target=run, daemon=True)
            t.start()

            deadline = time.monotonic() + 5.0
            while not pid_file.exists() and time.monotonic() < deadline:
                time.sleep(0.05)
            self.assertTrue(pid_file.exists(), "child did not start")
            child_pid = int(pid_file.read_text().strip())

            t0 = time.monotonic()
            stop_event.set()
            t.join(timeout=5.0)
            elapsed = time.monotonic() - t0

            self.assertFalse(t.is_alive(), "stream_process hung after stop_event")
            self.assertLess(elapsed, 3.0)
            self.assertEqual(rc_holder, [130])
            with self.assertRaises(ProcessLookupError):
                os.kill(child_pid, 0)


if __name__ == "__main__":
    unittest.main()
