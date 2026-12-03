import hashlib
import inspect
import os
import pickle
import shutil
import sys
import tempfile
import unittest
from unittest import mock

from sisyphus import Job, Task
import sisyphus.job as job_module
import sisyphus.task as task_module
from sisyphus.job_path import Path
from sisyphus.tools import execute_in_dir
from sisyphus.hash import sis_hash_helper

# Use old hash function to avoid updating precomputed hashes
import sisyphus.global_settings as gs

gs.SIS_HASH = lambda x: hashlib.md5(sis_hash_helper(x)).hexdigest()

# TODO replace fixed job hashes and compare if things changed
sys.path.append(gs.TEST_DIR)


class JobTest(unittest.TestCase):
    def test_connect_path(self):
        from recipe.task.test import Test

        job = Test(text="input_text.gz")

        self.assertEqual(job.text, "input_text.gz")
        self.assertEqual(
            str(job.out), os.path.abspath("work/task/test/Test.f744898e46ca9452ff1889edc988d045/output/out_text.gz")
        )

        job = Test(text=job.out)
        self.assertEqual(
            str(job.text), os.path.abspath("work/task/test/Test.f744898e46ca9452ff1889edc988d045/output/out_text.gz")
        )

        job = Test(text=job.out)
        job = Test(text=job.out)
        self.assertEqual(
            str(job.text), os.path.abspath("work/task/test/Test.a4ce523976aa98f9fca9d9956bbfdffa/output/out_text.gz")
        )
        self.assertEqual(
            str(job.out), os.path.abspath("work/task/test/Test.a14422432288985538db5a4be40a44aa/output/out_text.gz")
        )

    def test_get_args(self):
        from sisyphus.job import get_args

        def wrapper(self, *args, **kwargs):
            pass

        wrapper.__wrapped__ = lambda self, a: None

        class NoInit:
            pass

        for f, args, kwargs in [
            (lambda self, a, b=2: None, (1,), {}),
            (lambda self, a, b=2: None, (), {"b": 3, "a": 1}),
            (lambda self, a, *rest, c, d=4, **more: None, (1, 2, 3), {"c": 5, "e": 6}),
            (lambda self, *, c=None: None, (), {}),
            (wrapper, (1,), {"b": 2}),
            (NoInit.__init__, (), {}),
        ]:
            expected = inspect.getcallargs(f, None, *args, **kwargs)
            del expected["self"]
            for _ in range(2):  # the second call uses the cached signature
                self.assertEqual(get_args(f, args, kwargs), expected)
        for args, kwargs in [((), {}), ((1,), {"b": 2}), ((1, 2), {})]:
            with self.assertRaises(TypeError):
                get_args(lambda self, a: None, args, kwargs)
        with self.assertRaises(TypeError):
            get_args(lambda: None, (), {})
        with mock.patch.object(job_module.logging, "warning") as warning:
            self.assertEqual(get_args(lambda this, a: None, (1,), {}), {"a": 1})
        warning.assert_called_once()

    def test_get_args_not_like_getcallargs(self):
        from sisyphus.job import get_args

        with self.assertRaises(TypeError):  # was an IndexError
            get_args(lambda *args: None, (), {})
        if sys.version_info >= (3, 8):
            scope = {}
            exec("def positional_only(self, a, /, **more): pass", scope)
            # inspect.getcallargs refused this call.
            self.assertEqual(get_args(scope["positional_only"], (1,), {"a": 2}), {"a": 1, "more": {"a": 2}})

    def test_sis_hash_call_styles(self):
        class SignatureTestJob(Job):
            def __init__(self, a, b=2, *rest, c, d=4, **more):
                pass

        job = SignatureTestJob(1, c=3)
        self.assertEqual(job._sis_id().rsplit(".", 1)[1], "5753f6f1a750c9c6b83ca259d8e1b61c")
        self.assertIs(SignatureTestJob(c=3, a=1), job)
        self.assertIs(SignatureTestJob(1, 2, d=4, c=3), job)
        job = SignatureTestJob(1, 2, 5, 6, d=7, c=3, e=8)
        self.assertEqual(job._sis_id().rsplit(".", 1)[1], "df975b3913da3d20cf2cdf463630af2e")

    def test_sis_hash(self):
        from recipe.task.test import Test

        # regular hash
        job = Test(text="input_text.gz")
        self.assertEqual(job._sis_id(), "task/test/Test.f744898e46ca9452ff1889edc988d045")

        # test versioning
        Test.__sis_version__ = 1
        job = Test(text="input_text.gz")
        self.assertEqual(job._sis_id(), "task/test/Test.4efda2530a66c6d8973f0991996ad9a7")

        # test versioning
        Test.__sis_version__ = 2
        job = Test(text="input_text.gz")
        self.assertEqual(job._sis_id(), "task/test/Test.c7638c71725cf3e7188db454d4443614")
        Test.__sis_version__ = None

        Test.sis_hash_exclude = {"text": "input_text.gz"}
        job = Test(text="input_text.gz")
        self.assertEqual(job._sis_id(), "task/test/Test.f744898e46ca9452ff1889edc988d045")

        Test.sis_hash_exclude = {"text": "input_text2.gz"}
        job = Test(text="input_text2.gz")
        self.assertEqual(job._sis_id(), "task/test/Test.36cb8075860f276698a63cbec193f025")
        job = Test(text="input_text.gz")
        self.assertEqual(job._sis_id(), "task/test/Test.f744898e46ca9452ff1889edc988d045")
        Test.sis_hash_exclude = {}

    def test_tags(self):
        from recipe.task.test import Test

        job = Test(text=Path("tagged_input.gz", tags={"a"}))
        self.assertEqual(job.tags, {"a"})
        # An existing job keeps the tags it was created with.
        self.assertIs(Test(text=Path("tagged_input.gz", tags={"b"})), job)
        self.assertEqual(job.tags, {"a"})
        self.assertEqual(Test(text="other_input.gz", sis_tags={"c"}).tags, {"c"})

    def test_run(self):
        with execute_in_dir(gs.TEST_DIR):
            from recipe.task.test import Test

            job = Test(text=Path("input_text.gz"))
            job._sis_setup_directory()
            shutil.rmtree(gs.WORK_DIR)


class ResumableTestJob(Job):
    def __init__(self, resumable):
        self.resumable = resumable

    def run(self):
        pass

    def tasks(self):
        yield Task("run", resumable=self.resumable)


class TaskResumableTest(unittest.TestCase):
    def test_default_not_resumable(self):
        self.assertFalse(Task("run").resumeable())

    def test_resumable(self):
        self.assertTrue(Task("run", resumable=True).resumeable())

    def test_resume_same_as_start(self):
        with mock.patch.object(task_module.logging, "warning") as warning:
            task = Task("run", resume="run")
        self.assertTrue(task.resumeable())
        warning.assert_not_called()

    def test_resume_other_than_start_warns(self):
        with mock.patch.object(task_module.logging, "warning") as warning:
            task = Task("run", resume="other")
        self.assertTrue(task.resumeable())
        warning.assert_called_once()

    def test_resume_and_resumable(self):
        with self.assertRaises(AssertionError):
            Task("run", resume="run", resumable=True)

    def test_unpickle_task_with_resume(self):
        for resume, resumable in [("run", True), (None, False)]:
            task = Task("run")
            del task._resumable
            task._resume = resume
            self.assertEqual(pickle.loads(pickle.dumps(task)).resumeable(), resumable)

    def test_interrupted_state(self):
        with tempfile.TemporaryDirectory() as tmp_dir, execute_in_dir(tmp_dir), mock.patch.object(
            gs, "BASE_DIR", tmp_dir
        ), mock.patch.object(gs, "WAIT_PERIOD_JOB_FS_SYNC", 0), mock.patch.object(
            gs, "PLOGGING_UPDATE_FILE_PERIOD", 0
        ), mock.patch.object(gs, "WAIT_PERIOD_JOB_CLEANUP", 0):
            for resumable, state in [
                (True, gs.STATE_INTERRUPTED_RESUMABLE),
                (False, gs.STATE_INTERRUPTED_NOT_RESUMABLE),
            ]:
                job = ResumableTestJob(resumable=resumable)
                job._sis_setup_directory()
                (task,) = job._sis_tasks()
                # started before, not finished, not running anymore
                with open(task.path(gs.JOB_LOG, 1), "w"):
                    pass
                os.utime(task.path(gs.JOB_LOG, 1), (0, 0))
                self.assertEqual(task._get_state_helper(None, 1), state)


if __name__ == "__main__":
    unittest.main()
