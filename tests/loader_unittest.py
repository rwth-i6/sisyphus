import gc
import unittest
from unittest import mock

from sisyphus.loader import ConfigManager


class Finalized:
    """In a reference cycle with itself, so only the cyclic garbage collector frees it."""

    count = 0

    def __init__(self):
        self.me = self

    def __del__(self):
        Finalized.count += 1


@unittest.skipUnless(hasattr(gc, "freeze"), "CPython only")
class LoadConfigsGarbageCollectorTest(unittest.TestCase):
    """load_configs builds the graph with the cyclic garbage collector off and freezes the graph afterwards."""

    def setUp(self):
        self.addCleanup(gc.enable if gc.isenabled() else gc.disable)
        self.addCleanup(gc.unfreeze)
        gc.unfreeze()
        gc.enable()
        gc.collect()
        Finalized.count = 0
        self.config_manager = ConfigManager()
        self.enabled_while_loading = []

    def load(self, error=None):
        def load_config_file(filename):
            self.enabled_while_loading.append(gc.isenabled())
            Finalized()
            if error:
                raise error

        with mock.patch.object(self.config_manager, "load_config_file", side_effect=load_config_file):
            self.config_manager.load_configs(["config/a.py", "config/b.py"])

    def test_paused_then_frozen(self):
        self.load()
        self.assertEqual(self.enabled_while_loading, [False, False])
        self.assertTrue(gc.isenabled())
        self.assertGreater(gc.get_freeze_count(), 0)

    def test_garbage_collected_before_freeze(self):
        self.load()
        self.assertEqual(Finalized.count, 2)

    def test_frozen_on_interrupt(self):
        with self.assertRaises(KeyboardInterrupt):
            self.load(error=KeyboardInterrupt())
        self.assertEqual(self.enabled_while_loading, [False])
        self.assertEqual(Finalized.count, 0)  # no collection of the partial graph, the process is about to exit
        self.assertTrue(gc.isenabled())
        self.assertGreater(gc.get_freeze_count(), 0)

    def test_stays_off_when_off(self):
        gc.disable()
        self.load()
        self.assertFalse(gc.isenabled())


if __name__ == "__main__":
    unittest.main()
