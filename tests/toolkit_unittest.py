import unittest
import os
import glob
import sys
import tempfile
from unittest import mock

import sisyphus.global_settings as gs
from sisyphus.toolkit import mktemp, reload_recipes


class MkTemp(unittest.TestCase):
    def test_file(self):
        # create and automatically delete temp file
        with mktemp() as temp:
            assert len(glob.glob(temp)) == 0
            with open(temp, "w"):
                pass
            assert len(glob.glob(temp)) == 1
        assert len(glob.glob(temp)) == 0

    def test_dir(self):
        # create and automatically delete temp dir
        with mktemp() as temp:
            assert len(glob.glob(temp)) == 0
            os.mkdir(temp)
            assert len(glob.glob(temp)) == 1
        assert len(glob.glob(temp)) == 0


class ReloadRecipes(unittest.TestCase):
    def test_reload_recipes(self):
        with tempfile.TemporaryDirectory() as tmp_dir, mock.patch.object(
            sys, "path", [tmp_dir] + sys.path
        ), mock.patch.object(gs, "RECIPE_PREFIX", "reload_test_recipe"):
            os.mkdir(os.path.join(tmp_dir, "reload_test_recipe"))
            for name, value in [("__init__", 0), ("one", 1), ("two", 2)]:
                with open(os.path.join(tmp_dir, "reload_test_recipe", name + ".py"), "w") as f:
                    f.write("value = %i\n" % value)
            import reload_test_recipe.one
            import reload_test_recipe.two

            self.addCleanup(
                lambda: [sys.modules.pop(name) for name in list(sys.modules) if name.startswith("reload_test_recipe")]
            )
            for name in ("one", "two"):
                with open(os.path.join(tmp_dir, "reload_test_recipe", name + ".py"), "w") as f:
                    f.write("value = 'reloaded %s'\n" % name)
            reload_recipes()
            self.assertEqual(reload_test_recipe.one.value, "reloaded one")
            self.assertEqual(reload_test_recipe.two.value, "reloaded two")


if __name__ == "__main__":
    unittest.main()
