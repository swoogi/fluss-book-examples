"""A matching result must arrive strictly before the same deadline used by the read."""
import importlib.util
from pathlib import Path
import unittest
from unittest.mock import patch

SOURCE = Path(__file__).resolve().parents[3] / 'examples/common/observation_deadline.py'
spec = importlib.util.spec_from_file_location('observation_deadline', SOURCE)
deadline = importlib.util.module_from_spec(spec)
spec.loader.exec_module(deadline)


class ObservationDeadlineTests(unittest.TestCase):
    def test_boundary_and_late_results_are_rejected(self):
        for end in (179.0, 180.0, 181.0):
            with self.subTest(end=end):
                now = [0.0]

                def query(limit):
                    self.assertEqual(deadline.seconds_left(limit), 180)
                    now[0] = end
                    return ['expected']

                with patch.object(deadline.time, 'monotonic', side_effect=lambda: now[0]):
                    def wait():
                        return deadline.wait_until('rows', query, bool, 180)
                    if end < 180:
                        self.assertEqual(wait(), ['expected'])
                    else:
                        with self.assertRaisesRegex(RuntimeError, 'Timed out'):
                            wait()
