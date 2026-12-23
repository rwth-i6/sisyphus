import asyncio
import hashlib
import importlib
import inspect
import os
import pickle
import shutil
import sys
import tempfile
import threading
import traceback
import unittest
from unittest import mock

from sisyphus import Job, Task
import sisyphus.async_workflow as async_workflow_module
import sisyphus.cleaner as cleaner_module
import sisyphus.graph as graph_module
import sisyphus.job as job_module
import sisyphus.manager as manager_module
import sisyphus.task as task_module
import sisyphus.toolkit as toolkit
from sisyphus.engine import EngineBase
from sisyphus.graph import OutputCall, OutputPath, SISGraph
from sisyphus.job_path import Path
from sisyphus.tools import execute_in_dir, finished_results_cache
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


class ExternalLinkProducerJob(Job):
    def __init__(self, tag, backing_file, upstream=None):
        self.tag = tag
        self.backing_file = backing_file
        self.upstream = upstream
        self.calls = 0
        self.out = self.output_path("data_link")
        self.out_dir = self.output_path("dir_link", directory=True)
        self.var = self.output_var("meta.txt")

    def run(self):
        os.symlink(self.backing_file, self.out.get_path())
        self.var.set({"backing": self.backing_file})

    def outputs_valid(self) -> bool:
        self.calls += 1
        return os.path.exists(self.out.get_path())


class SelfQueryOutputsValidJob(Job):
    def __init__(self, tag, backing_file):
        self.tag = tag
        self.backing_file = backing_file
        self.out = self.output_path("data_link")

    def run(self):
        os.symlink(self.backing_file, self.out.get_path())

    def outputs_valid(self) -> bool:
        return self.out.available() and os.path.exists(self.out.get_path())


class DynamicUpdateConsumerJob(Job):
    def __init__(self, candidate):
        self.candidate = candidate
        self.out = self.output_path("dyn.txt")

    def update(self):
        if self.candidate.available():
            self.add_input(self.candidate)


class ConsumerTestJob(Job):
    def __init__(self, src):
        self.src = src
        self.out = self.output_path("result.txt")

    def run(self):
        with open(self.out.get_path(), "w") as f:
            f.write("ok\n")


class BadOutputsValidReturnJob(Job):
    def __init__(self):
        self.out = self.output_path("out")

    def outputs_valid(self):
        return "yes"  # type: ignore[return-value]


class StubEngine(EngineBase):
    def task_state(self, task, task_id=None):
        return gs.STATE_UNKNOWN


class JobOutputsValidTest(unittest.TestCase):
    def _mark_finished(self, job, create_link=True):
        job._sis_setup_directory()
        if create_link and isinstance(job, (ExternalLinkProducerJob, SelfQueryOutputsValidJob)):
            if not os.path.lexists(job.out.get_path()):
                os.symlink(job.backing_file, job.out.get_path())
            if isinstance(job, ExternalLinkProducerJob):
                job.var.set({"backing": job.backing_file})
        elif isinstance(job, ConsumerTestJob):
            with open(job.out.get_path(), "w") as f:
                f.write("done\n")
        with open(job._sis_path(gs.JOB_FINISHED_MARKER), "w"):
            pass

    def test_default_job_caches_and_does_not_reset(self):
        with tempfile.TemporaryDirectory() as tmp_dir, execute_in_dir(tmp_dir), mock.patch.object(
            gs, "BASE_DIR", tmp_dir
        ), mock.patch.object(gs, "CACHE_FINISHED_RESULTS", True):
            finished_results_cache.reset()
            job = ConsumerTestJob(src="plain")
            self._mark_finished(job)
            os.remove(job.out.get_path())
            self.assertTrue(job.out.available())
            self.assertIn(("available", job.out.rel_path()), finished_results_cache.cache)
            self.assertTrue(os.path.isdir(job._sis_path()))

    def test_not_checked_when_all_consumers_finished_including_chains(self):
        with tempfile.TemporaryDirectory() as tmp_dir, execute_in_dir(tmp_dir), mock.patch.object(
            gs, "BASE_DIR", tmp_dir
        ), mock.patch.object(gs, "CACHE_FINISHED_RESULTS", True):
            finished_results_cache.reset()
            backing_a = os.path.join(tmp_dir, "backing_a.bin")
            backing_b = os.path.join(tmp_dir, "backing_b.bin")
            for p in (backing_a, backing_b):
                with open(p, "w") as f:
                    f.write("payload")
            prod_a = ExternalLinkProducerJob("chain_a", backing_a)
            mid_b = ExternalLinkProducerJob("chain_b", backing_b, upstream=prod_a.out)
            leaf_c = ConsumerTestJob(mid_b.out)
            self._mark_finished(prod_a)
            self._mark_finished(mid_b)
            self._mark_finished(leaf_c)

            os.remove(backing_a)
            os.remove(backing_b)

            sis_graph = SISGraph()
            sis_graph.add_target(OutputPath("done_exp", leaf_c.out))
            self.assertEqual(sis_graph.get_jobs_by_status(skip_finished=True), {})
            self.assertEqual((prod_a.calls, mid_b.calls), (0, 0))

            all_states = sis_graph.get_jobs_by_status(skip_finished=False)
            self.assertEqual(all_states[gs.STATE_FINISHED], {prod_a, mid_b, leaf_c})
            self.assertEqual(len(sis_graph.jobs()), 3)
            self.assertEqual((prod_a.calls, mid_b.calls), (0, 0))
            self.assertTrue(os.path.isdir(prod_a._sis_path()))
            self.assertTrue(os.path.isdir(mid_b._sis_path()))

            leaf_d = ConsumerTestJob([mid_b.out, "unfinished"])
            sis_graph.add_target(OutputPath("new_exp", leaf_d.out))
            states = sis_graph.get_jobs_by_status(skip_finished=True)
            self.assertEqual(states[gs.STATE_RUNNABLE], {prod_a})
            self.assertEqual(states[gs.STATE_WAITING], {mid_b, leaf_d})

    def test_unfinished_consumer_resets_invalid_producer_and_ignores_stale_cache(self):
        clock = [1000.0]
        with tempfile.TemporaryDirectory() as tmp_dir, execute_in_dir(tmp_dir), mock.patch.object(
            gs, "BASE_DIR", tmp_dir
        ), mock.patch.object(gs, "CACHE_FINISHED_RESULTS", True), mock.patch.object(
            job_module.time, "monotonic", side_effect=lambda: clock[0]
        ):
            finished_results_cache.reset()
            backing = os.path.join(tmp_dir, "backing_evict.bin")
            with open(backing, "w") as f:
                f.write("payload")
            producer = ExternalLinkProducerJob("evict_branch", backing)
            done_consumer = ConsumerTestJob(producer.out)
            self._mark_finished(producer)
            self._mark_finished(done_consumer)

            sub_path = producer.out_dir.join_right("part.bin")
            finished_results_cache[("job", producer._sis_path())] = True
            finished_results_cache[("available", producer.out.rel_path())] = True
            finished_results_cache[("available", sub_path.rel_path())] = True
            finished_results_cache[("value", producer.var.rel_path())] = {"stale": 999}

            with mock.patch.object(toolkit, "_sis_running_in_worker", True):
                self.assertEqual(producer.var.get(), {"backing": backing})

            os.remove(backing)
            new_consumer = ConsumerTestJob([producer.out, "v2"])
            sis_graph = SISGraph()
            sis_graph.add_target(OutputPath("done_exp", done_consumer.out))
            sis_graph.add_target(OutputPath("new_exp", new_consumer.out))

            clock[0] += 60.0
            states = sis_graph.get_jobs_by_status(skip_finished=True)
            self.assertEqual(states[gs.STATE_RUNNABLE], {producer})
            self.assertEqual(states[gs.STATE_WAITING], {new_consumer})
            self.assertFalse(sub_path.available(debug_info=new_consumer))
            self.assertTrue(os.path.isdir(producer._sis_path() + ".cleared.0001"))
            self.assertFalse(os.path.exists(producer._sis_path()))
            self.assertNotIn(("job", producer._sis_path()), finished_results_cache.cache)

            with open(backing, "w") as f:
                f.write("restored")
            producer._sis_setup_directory()
            producer.run()
            (task,) = producer._sis_tasks()
            task.finished(1, True)

            clock[0] += 60.0
            self.assertTrue(producer._sis_finished())
            states = sis_graph.get_jobs_by_status(skip_finished=True)
            self.assertEqual(states.get(gs.STATE_RUNNABLE), {new_consumer})
            self.assertTrue(producer._sis_finished())

    def test_direct_target_ttl_cache_and_mid_session_eviction(self):
        clock = [100.0]
        with tempfile.TemporaryDirectory() as tmp_dir, execute_in_dir(tmp_dir), mock.patch.object(
            gs, "BASE_DIR", tmp_dir
        ), mock.patch.object(gs, "WAIT_PERIOD_BETWEEN_CHECKS", 30), mock.patch.object(
            gs, "WAIT_PERIOD_CACHE", 0
        ), mock.patch.object(job_module.time, "monotonic", side_effect=lambda: clock[0]):
            backing = os.path.join(tmp_dir, "direct_backing.bin")
            with open(backing, "w") as f:
                f.write("ok")
            producer = ExternalLinkProducerJob("direct_target", backing)
            other = ConsumerTestJob("other_branch")
            self._mark_finished(producer)

            sis_graph = SISGraph()
            t_direct = OutputPath("direct", producer.out)
            t_other = OutputPath("other", other.out)
            called = []
            t_call = OutputCall(called.append, ("done",), {}, required=[producer.out])
            sis_graph.add_target(t_direct)
            sis_graph.add_target(t_other)
            sis_graph.add_target(t_call)

            engine = StubEngine()
            mgr = manager_module.Manager(sis_graph=sis_graph, job_engine=engine, link_outputs=False)
            self.addCleanup(mgr.thread_pool.close)
            mgr.check_output(write_output=False)
            self.assertEqual(called, ["done"])
            self.assertNotIn(t_call, sis_graph.active_targets)
            self.assertFalse(os.path.islink(os.path.join(gs.OUTPUT_DIR, "direct")))
            mgr.link_outputs = True
            mgr.check_output(write_output=True)
            self.assertTrue(os.path.islink(os.path.join(gs.OUTPUT_DIR, "direct")))
            self.assertEqual(producer.calls, 1)

            os.remove(backing)
            clock[0] = 120.0
            mgr.update_jobs()
            self.assertNotIn(producer, mgr.jobs.get(gs.STATE_RUNNABLE, set()))
            self.assertEqual(producer.calls, 1)

            # TTL crosses between update_requirements and run_when_done: re-queues cleanly without asserting.
            ticks = iter([120.0, 131.0])
            with mock.patch.object(job_module.time, "monotonic", side_effect=lambda: next(ticks, 131.0)):
                mgr.check_output(write_output=True)
            self.assertFalse(t_direct.is_done())

            clock[0] = 131.0
            self._mark_finished(other)
            mgr.update_jobs()
            self.assertIn(producer, mgr.jobs[gs.STATE_RUNNABLE])
            mgr.check_output(write_output=True)
            self.assertTrue(mgr.continue_manager_loop())
            mgr.check_output(write_output=True, update_all_outputs=True, force_update=True)

            new_backing = os.path.join(tmp_dir, "direct_backing_v2.bin")
            with open(new_backing, "w") as f:
                f.write("v2")
            producer.backing_file = new_backing
            self._mark_finished(producer)
            clock[0] = 170.0
            mgr.update_jobs()
            mgr.check_output(write_output=True)
            self.assertEqual(os.path.realpath(os.path.join(gs.OUTPUT_DIR, "direct")), os.path.realpath(new_backing))
            self.assertFalse(mgr.continue_manager_loop())

    def test_worker_does_not_move_directory(self):
        with tempfile.TemporaryDirectory() as tmp_dir, execute_in_dir(tmp_dir), mock.patch.object(
            gs, "BASE_DIR", tmp_dir
        ):
            backing = os.path.join(tmp_dir, "worker_backing.bin")
            producer = ExternalLinkProducerJob("worker_check", backing)
            consumer = ConsumerTestJob(producer.out)
            self._mark_finished(producer)

            with mock.patch.object(toolkit, "_sis_running_in_worker", True):
                self.assertFalse(producer.out.available(debug_info=consumer))
            self.assertTrue(os.path.isdir(producer._sis_path()))
            self.assertFalse(os.path.exists(producer._sis_path() + ".cleared.0001"))

    def test_newly_finished_task_with_invalid_outputs_marks_error_even_within_throttle(self):
        clock = [100.0]
        with tempfile.TemporaryDirectory() as tmp_dir, execute_in_dir(tmp_dir), mock.patch.object(
            gs, "BASE_DIR", tmp_dir
        ), mock.patch.object(gs, "WAIT_PERIOD_BETWEEN_CHECKS", 30), mock.patch.object(
            job_module.time, "monotonic", side_effect=lambda: clock[0]
        ):
            backing = os.path.join(tmp_dir, "missing_backing.bin")
            producer = ExternalLinkProducerJob("task_error_check", backing)
            producer._sis_setup_directory()
            sis_graph = SISGraph()
            sis_graph.add_target(OutputPath("err_target", producer.out))

            # Initial poll sets _sis_finished_recent_check_time = 100.0.
            stub_engine = StubEngine()
            sis_graph.get_jobs_by_status(engine=stub_engine, skip_finished=True)

            # Task completes 5s later (inside the 30s throttle) without creating valid outputs.
            clock[0] = 105.0
            (task,) = producer._sis_tasks()
            task.finished(1, True)

            states = sis_graph.get_jobs_by_status(engine=stub_engine, skip_finished=True)
            self.assertEqual(states.get(gs.STATE_ERROR), {producer})
            self.assertEqual(producer._sis_state(stub_engine), gs.STATE_ERROR)
            self.assertTrue(task.error(1))
            self.assertFalse(task.finished(1))
            self.assertFalse(os.path.isfile(producer._sis_path(gs.JOB_FINISHED_MARKER)))

            # EngineBase.job_state as the first caller inside the throttle also catches invalid outputs.
            producer2 = ExternalLinkProducerJob("task_error_engine_check", backing)
            producer2._sis_setup_directory()
            producer2._sis_finished()
            clock[0] = 110.0
            (task2,) = producer2._sis_tasks()
            task2.finished(1, True)
            self.assertEqual(stub_engine.job_state(producer2), gs.STATE_ERROR)

    def test_cleanup_race_and_reentrant_locks(self):
        with tempfile.TemporaryDirectory() as tmp_dir, execute_in_dir(tmp_dir), mock.patch.object(
            gs, "BASE_DIR", tmp_dir
        ), mock.patch.object(gs, "JOB_MAX_NUMBER_OF_LOCKS", 1):
            job_module.Job._lock_storage = []
            job_module.Job._lock_index = -1

            backing = os.path.join(tmp_dir, "lock_backing.bin")
            producer = ExternalLinkProducerJob("lock_race", backing)
            self._mark_finished(producer, create_link=True)
            self.assertTrue(producer._sis_cleanable())

            # Dynamic consumer sharing the same RLock slot does not deadlock during _sis_update_inputs.
            dyn = DynamicUpdateConsumerJob(producer.out)
            self.assertFalse(dyn._sis_runnable())
            self.assertTrue(os.path.isdir(producer._sis_path() + ".cleared.0001"))

            # An already-finished dynamic consumer calling candidate.available() without debug_info does not reset.
            prod_done_dyn = ExternalLinkProducerJob("done_dyn_prod", backing)
            self._mark_finished(prod_done_dyn, create_link=True)
            dyn_done = DynamicUpdateConsumerJob(prod_done_dyn.out)
            dyn_done._sis_setup_directory()
            with open(dyn_done._sis_path(gs.JOB_FINISHED_MARKER), "w"):
                pass
            dyn_graph = SISGraph()
            dyn_graph.add_target(OutputPath("done_dyn", dyn_done.out))
            self.assertEqual(dyn_graph.get_jobs_by_status(skip_finished=True), {})
            self.assertEqual(prod_done_dyn.calls, 0)

            # JobCleaner running _sis_cleanup after reset (and after fresh rerun setup) is a safe no-op.
            producer._sis_cleanup()
            producer._sis_setup_directory()
            producer._sis_cleanup()
            self.assertFalse(os.path.isfile(producer._sis_path(gs.JOB_FINISHED_ARCHIVE)))

            # outputs_valid calling self.out.available() works on already-finished, newly valid, and newly invalid jobs.
            self_job = SelfQueryOutputsValidJob("already_done", backing)
            self._mark_finished(self_job, create_link=True)
            self.assertFalse(self_job.out.available(debug_info=ConsumerTestJob(self_job.out)))

            valid_backing = os.path.join(tmp_dir, "self_valid.bin")
            with open(valid_backing, "w") as f:
                f.write("ok")
            self_ok = SelfQueryOutputsValidJob("task_ok", valid_backing)
            self_ok._sis_setup_directory()
            self_ok.run()
            (t_ok,) = self_ok._sis_tasks()
            t_ok.finished(1, True)
            self.assertTrue(self_ok._sis_finished())
            self.assertFalse(t_ok.error(1))

            with mock.patch.object(gs, "WAIT_PERIOD_BETWEEN_CHECKS", 0):
                self_bad = SelfQueryOutputsValidJob("task_bad", backing)
                self_bad._sis_setup_directory()
                (t_bad,) = self_bad._sis_tasks()
                t_bad.finished(1, True)
                self.assertFalse(self_bad._sis_finished())
                self.assertFalse(os.path.isfile(self_bad._sis_path(gs.JOB_FINISHED_MARKER)))
                self.assertTrue(t_bad.error(1))

    def test_symlinked_job_dir_and_type_validation(self):
        with tempfile.TemporaryDirectory() as tmp_dir, execute_in_dir(tmp_dir), mock.patch.object(
            gs, "BASE_DIR", tmp_dir
        ):
            ext_job_dir = os.path.join(tmp_dir, "shared_job")
            os.makedirs(os.path.join(ext_job_dir, gs.JOB_OUTPUT))
            with open(os.path.join(ext_job_dir, gs.JOB_FINISHED_MARKER), "w"):
                pass

            backing = os.path.join(tmp_dir, "sym_backing.bin")
            producer = ExternalLinkProducerJob("sym_job", backing)
            os.makedirs(os.path.dirname(producer._sis_path()), exist_ok=True)
            os.symlink(ext_job_dir, producer._sis_path())
            os.symlink(backing, producer.out.get_path())
            consumer = ConsumerTestJob(producer.out)

            with self.assertRaises(TypeError):
                producer.out.available(debug_info=123)

            self.assertFalse(producer.out.available(debug_info=consumer))
            self.assertTrue(os.path.islink(producer._sis_path() + ".cleared.0001"))
            self.assertTrue(os.path.isfile(os.path.join(ext_job_dir, gs.JOB_FINISHED_MARKER)))

            bad = BadOutputsValidReturnJob()
            bad._sis_setup_directory()
            with open(bad._sis_path(gs.JOB_FINISHED_MARKER), "w"):
                pass
            with self.assertRaises(TypeError):
                bad.out.available(debug_info=ConsumerTestJob(bad.out))

    def test_multithread_concurrency_and_cleaner_needed_jobs(self):
        with tempfile.TemporaryDirectory() as tmp_dir, execute_in_dir(tmp_dir), mock.patch.object(
            gs, "BASE_DIR", tmp_dir
        ):
            # Two threads concurrently checking an evicted producer must both see False.
            entered = threading.Event()
            release = threading.Event()
            backing = os.path.join(tmp_dir, "mt_backing.bin")
            prod = ExternalLinkProducerJob("mt_evict", backing)
            self._mark_finished(prod, create_link=True)
            c1 = ConsumerTestJob([prod.out, "c1"])
            c2 = ConsumerTestJob([prod.out, "c2"])

            orig_valid = ExternalLinkProducerJob.outputs_valid

            def slow_valid(job_self):
                if job_self is prod:
                    entered.set()
                    release.wait(timeout=5.0)
                return orig_valid(job_self)

            results = []
            with mock.patch.object(ExternalLinkProducerJob, "outputs_valid", slow_valid):
                t1 = threading.Thread(target=lambda: results.append(c1._sis_runnable()))
                t1.start()
                self.assertTrue(entered.wait(timeout=5.0))
                t2 = threading.Thread(target=lambda: results.append(c2._sis_runnable()))
                t2.start()
                release.set()
                t1.join(timeout=5.0)
                t2.join(timeout=5.0)
            self.assertEqual(results, [False, False])

            # Two threads concurrently finishing an invalid task must both see False and never write finished.
            entered2 = threading.Event()
            release2 = threading.Event()
            prod2 = ExternalLinkProducerJob("mt_finish", backing)
            prod2._sis_setup_directory()
            (task2,) = prod2._sis_tasks()
            task2.finished(1, True)
            c_down = ConsumerTestJob([prod2.out, "down"])

            def slow_valid2(job_self):
                if job_self is prod2:
                    entered2.set()
                    release2.wait(timeout=5.0)
                return orig_valid(job_self)

            states = []
            with mock.patch.object(ExternalLinkProducerJob, "outputs_valid", slow_valid2):
                th1 = threading.Thread(target=lambda: states.append(c_down._sis_runnable()))
                th1.start()
                self.assertTrue(entered2.wait(timeout=5.0))
                th2 = threading.Thread(target=lambda: states.append(prod2._sis_state(StubEngine())))
                th2.start()
                release2.set()
                th1.join(timeout=5.0)
                th2.join(timeout=5.0)
            self.assertEqual(states, [False, gs.STATE_ERROR])
            self.assertFalse(os.path.isfile(prod2._sis_path(gs.JOB_FINISHED_MARKER)))

            # Cleaner keep-value scan protects low-keep upstream producers of an evicted job.
            upstream = ConsumerTestJob("low_keep_src")
            upstream.set_keep_value(10)
            self._mark_finished(upstream)
            mid = ExternalLinkProducerJob("cleaner_mid", backing, upstream=upstream.out)
            self._mark_finished(mid, create_link=True)
            leaf = ConsumerTestJob([mid.out, "cleaner_leaf"])
            sis_graph = SISGraph()
            sis_graph.add_target(OutputPath("cleaner_target", leaf.out))
            with mock.patch.object(graph_module, "graph", sis_graph):
                job_dirs = cleaner_module.extract_keep_values_from_graph()
            self.assertEqual(job_dirs[upstream._sis_path()], cleaner_module.JOB_STILL_NEEDED)
            self.assertNotIn(upstream._sis_path(), cleaner_module.find_too_low_keep_value(job_dirs, 50))

    def test_parallel_paths_diamond_callback_custom_available_and_async_run(self):
        with tempfile.TemporaryDirectory() as tmp_dir, execute_in_dir(tmp_dir), mock.patch.object(
            gs, "BASE_DIR", tmp_dir
        ), mock.patch.object(gs, "WAIT_PERIOD_BETWEEN_CHECKS", 0):
            backing = os.path.join(tmp_dir, "parallel_backing.bin")
            with open(backing, "w") as f:
                f.write("ok")

            # Already-fired OutputCall does not reset its sole producer on check_output(update_all_outputs=True).
            prod_cb = ExternalLinkProducerJob("sole_cb_prod", backing)
            self._mark_finished(prod_cb)
            cb_graph = SISGraph()
            cb_log = []
            cb_graph.add_target(OutputCall(cb_log.append, ("ran",), {}, required=[prod_cb.out]))
            mgr = manager_module.Manager(sis_graph=cb_graph, job_engine=StubEngine(), link_outputs=True)
            self.addCleanup(mgr.thread_pool.close)
            mgr.check_output(write_output=True)
            self.assertEqual(cb_log, ["ran"])
            os.remove(backing)
            mgr.check_output(write_output=True, update_all_outputs=True, force_update=True)
            self.assertTrue(os.path.isdir(prod_cb._sis_path()))

            # Diamond with skip_finished=False reconciles an upstream job reset by a sibling branch.
            pa = ExternalLinkProducerJob("diam_pa", backing)
            done_c = ConsumerTestJob(pa.out)
            mid_b = ExternalLinkProducerJob("diam_mb", backing, upstream=pa.out)
            leaf_d = ConsumerTestJob([mid_b.out, "diam_leaf"])
            self._mark_finished(pa, create_link=True)
            self._mark_finished(done_c)
            self._mark_finished(mid_b, create_link=True)
            diam_graph = SISGraph()
            diam_graph.add_target(OutputPath("diam_done", done_c.out))
            diam_graph.add_target(OutputPath("diam_leaf", leaf_d.out))
            diam_states = diam_graph.get_jobs_by_status(nodes=[leaf_d, done_c], skip_finished=False)
            self.assertIn(pa, diam_states[gs.STATE_RUNNABLE])
            self.assertIn(done_c, diam_states[gs.STATE_FINISHED])
            self.assertNotIn(pa, diam_states.get(gs.STATE_FINISHED, set()))

            # Direct evicted OutputPath is also reset when get_jobs_by_status runs with skip_finished=False.
            direct_only_prod = ExternalLinkProducerJob("direct_verbose", backing)
            self._mark_finished(direct_only_prod, create_link=True)
            direct_graph = SISGraph()
            direct_graph.add_target(OutputPath("direct_verbose_out", direct_only_prod.out))
            verbose_states = direct_graph.get_jobs_by_status(skip_finished=False)
            self.assertEqual(verbose_states.get(gs.STATE_RUNNABLE), {direct_only_prod})

            # Cleaner protects upstream low-keep dependencies of an evicted direct OutputPath after check_output.
            cl_backing = os.path.join(tmp_dir, "cl_direct.bin")
            with open(cl_backing, "w") as f:
                f.write("v1")
            cl_up = ConsumerTestJob("cl_up")
            cl_up.set_keep_value(10)
            self._mark_finished(cl_up)
            cl_prod = ExternalLinkProducerJob("cl_prod", cl_backing, upstream=cl_up.out)
            cl_prod.set_keep_value(10)
            self._mark_finished(cl_prod)
            cl_graph = SISGraph()
            cl_graph.add_target(OutputPath("cl_direct", cl_prod.out))
            cl_mgr = manager_module.Manager(sis_graph=cl_graph, job_engine=StubEngine(), link_outputs=True)
            self.addCleanup(cl_mgr.thread_pool.close)
            cl_mgr.check_output(write_output=True)
            os.remove(cl_backing)
            with mock.patch.object(graph_module, "graph", cl_graph):
                cl_dirs = cleaner_module.extract_keep_values_from_graph()
            self.assertEqual(cl_dirs[cl_up._sis_path()], cleaner_module.JOB_STILL_NEEDED)

            # Custom Path(available=...) callback still honours creator outputs_valid.
            custom_prod = ExternalLinkProducerJob("custom_avail", backing)
            self._mark_finished(custom_prod, create_link=True)
            custom_path = Path("custom_out", creator=custom_prod, available=lambda _p: True)
            self.assertFalse(custom_path.available(debug_info=ConsumerTestJob(custom_path)))

            # async_run re-checks evictable paths evicted mid-wait and deactivates its temporary target on exit.
            async_backing = os.path.join(tmp_dir, "async_backing.bin")
            with open(async_backing, "w") as f:
                f.write("v1")
            p_ev = ExternalLinkProducerJob("async_ev", async_backing)
            p_slow = ConsumerTestJob("async_slow")
            self._mark_finished(p_ev)
            async_graph = SISGraph()

            step = [0]

            async def fake_sleep(_delay):
                step[0] += 1
                if step[0] == 1:
                    os.remove(async_backing)
                    self._mark_finished(p_slow)
                elif step[0] == 2:
                    self.assertFalse(os.path.exists(p_ev._sis_path()))
                    with open(async_backing, "w") as f:
                        f.write("v2")
                    self._mark_finished(p_ev)

            with mock.patch.object(
                async_workflow_module, "graph", mock.Mock(graph=async_graph, OutputTarget=graph_module.OutputTarget)
            ), mock.patch.object(async_workflow_module.asyncio, "sleep", side_effect=fake_sleep):
                asyncio.run(async_workflow_module.async_run([p_ev.out, p_slow.out]))
            self.assertEqual(step[0], 2)
            self.assertEqual(len(async_graph.targets), 0)
            self.assertEqual(len(async_graph.active_targets), 0)

            # A second async_run on the same path after another eviction still registers an active target.
            os.remove(async_backing)

            async def restore_on_second_run(_delay):
                self.assertEqual(async_graph.get_jobs_by_status(skip_finished=True)[gs.STATE_RUNNABLE], {p_ev})
                with open(async_backing, "w") as f:
                    f.write("v3")
                self._mark_finished(p_ev)

            with mock.patch.object(
                async_workflow_module, "graph", mock.Mock(graph=async_graph, OutputTarget=graph_module.OutputTarget)
            ), mock.patch.object(async_workflow_module.asyncio, "sleep", side_effect=restore_on_second_run):
                asyncio.run(async_workflow_module.async_run(p_ev.out))
            self.assertEqual(len(async_graph.targets), 0)


if __name__ == "__main__":
    unittest.main()
