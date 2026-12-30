import gc
import unittest
from unittest import mock

import sisyphus.global_settings as gs
from sisyphus import helper
from sisyphus.loader import ConfigManager, gc_paused_then_frozen


class Finalized:
    """In a reference cycle with itself, so only the cyclic garbage collector frees it."""

    count = 0

    def __init__(self):
        self.me = self

    def __del__(self):
        Finalized.count += 1


@unittest.skipUnless(hasattr(gc, "freeze"), "CPython only")
class GcPausedThenFrozenTest(unittest.TestCase):
    def setUp(self):
        self.addCleanup(gc.enable if gc.isenabled() else gc.disable)
        self.addCleanup(gc.unfreeze)
        gc.unfreeze()
        gc.enable()
        gc.collect()
        # Some CPython versions retain frozen objects even after unfreeze().
        self.initial_freeze_count = gc.get_freeze_count()
        Finalized.count = 0

    def test_paused_then_frozen(self):
        with gc_paused_then_frozen():
            self.assertFalse(gc.isenabled())
            self.assertEqual(gc.get_freeze_count(), self.initial_freeze_count)
        self.assertTrue(gc.isenabled())
        self.assertGreater(gc.get_freeze_count(), self.initial_freeze_count)

    def test_garbage_collected_before_freeze(self):
        with gc_paused_then_frozen():
            Finalized()
            Finalized()
        self.assertEqual(Finalized.count, 2)

    def test_frozen_on_interrupt(self):
        with self.assertRaises(KeyboardInterrupt):
            with gc_paused_then_frozen():
                Finalized()
                raise KeyboardInterrupt()
        self.assertEqual(Finalized.count, 0)  # no collection of the partial graph, the process is about to exit
        self.assertTrue(gc.isenabled())
        self.assertGreater(gc.get_freeze_count(), self.initial_freeze_count)

    def test_stays_off_when_off(self):
        gc.disable()
        with gc_paused_then_frozen():
            pass
        self.assertFalse(gc.isenabled())

    def test_nothing_when_switched_off(self):
        with mock.patch.object(gs, "GC_FREEZE_AFTER_CONFIG_LOAD", False):
            with gc_paused_then_frozen():
                self.assertTrue(gc.isenabled())
        self.assertTrue(gc.isenabled())
        self.assertEqual(gc.get_freeze_count(), self.initial_freeze_count)

    def test_interrupt_when_switched_off(self):
        with mock.patch.object(gs, "GC_FREEZE_AFTER_CONFIG_LOAD", False):
            with self.assertRaises(KeyboardInterrupt):
                with gc_paused_then_frozen():
                    raise KeyboardInterrupt()
        self.assertTrue(gc.isenabled())
        self.assertEqual(gc.get_freeze_count(), self.initial_freeze_count)

    def test_load_configs_alone_does_not_freeze(self):
        """The freeze is process-wide, so only the entry points do it, not load_configs as a library call."""
        config_manager = ConfigManager()
        with mock.patch.object(config_manager, "load_config_file"):
            config_manager.load_configs(["config/a.py"])
        self.assertEqual(gc.get_freeze_count(), self.initial_freeze_count)

    def test_console_loads_paused_then_frozen(self):
        enabled_while_loading = []
        args = mock.Mock(load=None, not_load_config=False, script=True, commands=[], config_files=["config/a.py"])
        with mock.patch.object(
            helper.config_manager, "load_configs", side_effect=lambda _: enabled_while_loading.append(gc.isenabled())
        ):
            helper.console(args)
        self.assertEqual(enabled_while_loading, [False])
        self.assertGreater(gc.get_freeze_count(), self.initial_freeze_count)


if __name__ == "__main__":
    unittest.main()
