import hashlib
import importlib
import inspect
import os
import pickle
import shutil
import sys
import tempfile
import traceback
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

    def test_hash_override_does_not_mutate_parsed_args(self):
        class MutatingHashJob(Job):
            def __init__(self, value, resource=1):
                pass

            @classmethod
            def hash(cls, parsed_args):
                del parsed_args["resource"]
                return super().hash(parsed_args)

        parsed_args = {"value": "some-input", "resource": 4}
        expected_hash = MutatingHashJob.hash(parsed_args.copy())
        self.assertEqual(MutatingHashJob._sis_hash_static(parsed_args), expected_hash)
        self.assertEqual(parsed_args, {"value": "some-input", "resource": 4})

        job = MutatingHashJob(value="some-input", resource=4)
        self.assertEqual(job._sis_kwargs, parsed_args)
        self.assertEqual(job._sis_id().rsplit(".", 1)[1], expected_hash)
        self.assertEqual(MutatingHashJob._sis_hash_static(job._sis_kwargs), expected_hash)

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

    @mock.patch.object(gs, "JOB_ADD_STACKTRACE_MAX_COUNT", None)
    def test_stacktrace(self):
        from recipe.task.test import Test

        def frames(stack):
            # Code without a source file (python -c) has no line here.
            return [(f.filename, f.lineno, f.name, f.line) for f in stack if not f.filename.startswith("<")]

        with mock.patch.object(gs, "JOB_ADD_STACKTRACE_WITH_DEPTH", 3):
            job, expected = Test(text="stacktrace_input.gz"), traceback.extract_stack(limit=2)
        stack = job._sis_stacktrace[-1]
        # The two innermost frames outside of Sisyphus, then the job constructor.
        self.assertEqual(frames(stack)[:-1], frames(expected))
        self.assertIn('Test(text="stacktrace_input.gz")', stack[1].line)
        self.assertEqual([f.name for f in stack], [expected[0].name, "test_stacktrace", "__call__"])
        self.assertEqual(frames(pickle.loads(pickle.dumps(stack))), frames(stack))
        with mock.patch.object(gs, "JOB_ADD_STACKTRACE_WITH_DEPTH", float("inf")):
            job, expected = Test(text="stacktrace_input.gz"), traceback.extract_stack()
        self.assertEqual(frames(job._sis_stacktrace[-1])[:-1], frames(expected))
        self.assertEqual(Test(text="no_stacktrace_input.gz")._sis_stacktrace, [])

    @unittest.skipIf(sys.version_info < (3, 10), "every frame has a line number")
    @mock.patch.object(gs, "JOB_ADD_STACKTRACE_MAX_COUNT", None)
    def test_stacktrace_without_line_number(self):
        from recipe.task.test import Test

        def make():
            return Test(text="stacktrace_input.gz")

        make.__code__ = make.__code__.replace(co_linetable=b"")
        with mock.patch.object(gs, "JOB_ADD_STACKTRACE_WITH_DEPTH", 2):
            frame = make()._sis_stacktrace[-1][0]
        self.assertEqual((frame.name, frame.lineno, frame.line), ("make", None, None))

    @mock.patch.object(gs, "JOB_ADD_STACKTRACE_MAX_COUNT", None)
    def test_stacktrace_after_reload(self):
        from sisyphus import toolkit

        source = (
            "def make():\n"
            "    from recipe.task.test import Test\n"
            "\n"
            '    return Test(text="reload_input.gz")\n'
            "\n"
            "\n"
            "JOB = make()\n"
        )

        def frames(job):
            # The module level and make(), without the job constructor.
            return [(f.lineno, f.line) for f in job._sis_stacktrace[-1][:2]]

        def expected(num_new_lines):
            return [(7 + num_new_lines, "JOB = make()"), (4 + num_new_lines, 'return Test(text="reload_input.gz")')]

        with tempfile.TemporaryDirectory() as tmp_dir, mock.patch.object(sys, "path", [tmp_dir] + sys.path):
            with open(os.path.join(tmp_dir, "stacktrace_reload_recipe.py"), "w") as f:
                f.write(source)
            with mock.patch.object(gs, "JOB_ADD_STACKTRACE_WITH_DEPTH", 3):
                import stacktrace_reload_recipe

                self.addCleanup(sys.modules.pop, "stacktrace_reload_recipe", None)
                self.assertEqual(frames(stacktrace_reload_recipe.JOB), expected(0))
                # Any reload gives the new lines, also for a job created while the module is reloaded.
                for num_new_lines, reload in enumerate([toolkit.reload_module, importlib.reload], 1):
                    with open(stacktrace_reload_recipe.__file__, "w") as f:
                        f.write("# a new line\n" * num_new_lines + source)
                    reload(stacktrace_reload_recipe)
                    self.assertEqual(frames(stacktrace_reload_recipe.JOB), expected(num_new_lines))
                    self.assertEqual(frames(stacktrace_reload_recipe.make())[1:], expected(num_new_lines)[1:])
                # Without a reload and without new code of that file, the lines stay those of the running code.
                with open(stacktrace_reload_recipe.__file__, "w") as f:
                    f.write("# a new line\n" * 3 + source)
                self.assertEqual(frames(stacktrace_reload_recipe.make())[1:], expected(2)[1:])
                # A function patched in place, like IPython autoreload does.
                new_globals = {}
                exec(compile("# a new line\n" * 3 + source, stacktrace_reload_recipe.__file__, "exec"), new_globals)
                stacktrace_reload_recipe.make.__code__ = new_globals["make"].__code__
                self.assertEqual(frames(stacktrace_reload_recipe.make())[1:], expected(3)[1:])
                # A file that was incomplete at the first look is read again.
                with open(stacktrace_reload_recipe.__file__, "w") as f:
                    pass
                new_globals = {}
                exec(compile(source, stacktrace_reload_recipe.__file__, "exec"), new_globals)
                self.assertEqual(frames(new_globals["JOB"]), [(7, ""), (4, "")])
                with open(stacktrace_reload_recipe.__file__, "w") as f:
                    f.write(source)
                self.assertEqual(frames(new_globals["make"]())[1:], expected(0)[1:])

    def test_input_links(self):
        from recipe.task.test import Test

        for links in (True, False):
            with tempfile.TemporaryDirectory() as tmp_dir, execute_in_dir(tmp_dir), mock.patch.object(
                gs, "BASE_DIR", tmp_dir
            ), mock.patch.object(gs, "JOB_INPUT_LINKS", links):
                parent = Test(text=f"input_links_parent_{links}")
                job = Test(text=parent.out)
                job._sis_setup_directory()
                self.assertEqual(os.path.isdir(job._sis_path(gs.JOB_INPUT)), links)
                if links:
                    self.assertEqual(len(os.listdir(job._sis_path(gs.JOB_INPUT))), 1)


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
