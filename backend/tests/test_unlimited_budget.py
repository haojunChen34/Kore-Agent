"""Run real execution-loop budget paths with synthetic replies and isolated data."""
import asyncio
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from kore_next.agent import ModelReply
from kore_next.application import Application, RpcFault
from kore_next.config import Settings
from kore_next.runtime_policy import RunBudget, RunBudgetConfig, RunBudgetController
from kore_next.util import loads

USAGE = {"input_tokens": 10_000, "output_tokens": 1_000, "total_tokens": 11_000}


def reply(index=None):
    calls = [] if index is None else [{"id": f"call-{index}", "name": "list_files",
                                      "arguments": {"path": f"part-{index}"}}]
    return ModelReply("Completed" if index is None else None, None, calls, dict(USAGE))


class UnlimitedBudgetTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        self.app = Application(Settings(data_dir=root/"data", workspace_dir=root/"workspace",
                                        user_skills_dir=root/"skills", max_steps=1))
        await self.app.db.initialize()
        self.app.broadcast = AsyncMock()
        self.app._active_model_config = AsyncMock(return_value={
            "provider": "openai", "model": "synthetic", "context_window": 128_000})
        self.app._post_run = AsyncMock()
        await self.app.profile_service.update_privacy({
            "memory_in_context_enabled": False, "auto_memory_enabled": False})

    async def asyncTearDown(self):
        tasks = list(self.app.running.values()) + list(self.app.background_tasks)
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self.app.db.release_lock()
        self.tmp.cleanup()

    async def new_run(self):
        conv = (await self.app.conversation_create({}))["conversation"]
        await self.app._add_message(conv["id"], {"role": "user", "content": "Inspect local files"})
        return await self.app._new_run(conv["id"], "Inspect local files", "normal")

    async def set_budget(self, mode, calls=24):
        await self.app.db.set_json("model_settings", {"run_budget": {
            "mode": mode, "multiplier": 100, "model_call_budget": calls}})

    async def test_unlimited_exceeds_twenty_rounds_and_legacy_call_budget(self):
        await self.set_budget("unlimited", 3)
        run = await self.new_run()
        with patch("kore_next.application.ModelClient.complete", AsyncMock(
                side_effect=[reply(i) for i in range(30)] + [reply(), reply()])) as model, \
                patch("kore_next.application.ToolExecutor.execute", AsyncMock(return_value="[]")):
            result = await asyncio.wait_for(self.app._execute_run(run), 120)
        self.assertEqual(run["status"], "completed")
        self.assertEqual(model.await_count, 32)  # 30 tool rounds, answer, one delivery review.
        self.assertEqual(result["steps"], 32)
        self.assertEqual(result["usage"]["total_tokens"], 32 * USAGE["total_tokens"])
        checkpoint = (await self.app.checkpoints.get(run["id"]))["state"]
        self.assertFalse(checkpoint["budget_state"]["config"]["enabled"])

    async def test_unlimited_still_stops_identical_tool_loop(self):
        await self.set_budget("unlimited")
        run = await self.new_run()
        with patch("kore_next.application.ModelClient.complete", AsyncMock(return_value=reply(0))) as model, \
                patch("kore_next.application.ToolExecutor.execute", AsyncMock(return_value="[]")) as tools:
            with self.assertRaises(RpcFault):
                await asyncio.wait_for(self.app._execute_run(run), 30)
        self.assertEqual(run["stop_reason"], "repeated_tool_call")
        self.assertEqual(model.await_count, 3)
        self.assertEqual(tools.await_count, 2)

    async def test_unlimited_model_error_remains_error(self):
        await self.set_budget("unlimited")
        run = await self.new_run()
        with patch("kore_next.application.ModelClient.complete", AsyncMock(
                side_effect=RuntimeError("synthetic model failure"))):
            with self.assertRaises(RpcFault):
                await self.app._execute_run(run)
        self.assertEqual(run["status"], "failed")
        self.assertEqual(run["stop_reason"], "error")

    async def test_interrupt_and_recover_after_twenty_rounds(self):
        await self.set_budget("unlimited")
        run = await self.new_run()
        reached = asyncio.Event()
        counter = 0

        async def keep_working(*args, **kwargs):
            nonlocal counter
            counter += 1
            if counter == 26:
                reached.set()
                await asyncio.Event().wait()
            return reply(counter)

        with patch("kore_next.application.ModelClient.complete", AsyncMock(side_effect=keep_working)) as model, \
                patch("kore_next.application.ToolExecutor.execute", AsyncMock(return_value="[]")):
            task = asyncio.create_task(self.app._execute_run(run))
            self.app.running[run["id"]] = task
            await asyncio.wait_for(reached.wait(), 30)
            observed = await self.app.run_interrupt({"run_id": run["id"]})
            self.assertEqual(observed["run"]["status"], "interrupted")
            state = (await self.app.checkpoints.get(run["id"]))["state"]
            self.assertEqual(state["next_step"], 26)
            self.assertEqual(state["model_calls"], 25)
            # A checkpoint keeps its original unlimited mode when preferences change.
            await self.set_budget("custom", 3)
            model.side_effect = [reply(), reply()]
            recovered = await asyncio.wait_for(self.app.run_recover({"run_id": run["id"]}), 30)
        self.assertEqual(recovered["run"]["status"], "completed")
        self.assertGreater(recovered["result"]["steps"], 25)
        child_id = recovered["run"]["id"]
        configured = await self.app.db.fetchone(
            "SELECT data_json FROM events WHERE run_id=? AND type='run_budget_configured'", (child_id,))
        self.assertFalse(loads(configured["data_json"], {})["run_budget_enabled"])

    async def custom_limit(self, calls):
        await self.set_budget("custom", calls)
        run = await self.new_run()
        count = 0

        async def work_or_finalize(messages, base_tools, extra_tools, **kwargs):
            nonlocal count
            count += 1
            self.assertLessEqual(count, calls)
            return reply(count) if base_tools or extra_tools else reply()

        with patch("kore_next.application.ModelClient.complete", AsyncMock(side_effect=work_or_finalize)) as model, \
                patch("kore_next.application.ToolExecutor.execute", AsyncMock(return_value="[]")):
            result = await asyncio.wait_for(self.app._execute_run(run), 30)
        self.assertEqual(run["status"], "completed")
        self.assertLessEqual(model.await_count, calls)
        self.assertEqual(result["usage"]["total_tokens"], model.await_count * USAGE["total_tokens"])
        return model.await_count

    async def test_small_custom_limit_still_finalizes(self):
        self.assertEqual(await self.custom_limit(3), 3)

    async def test_custom_budget_above_twenty_is_not_cut_by_legacy_steps(self):
        self.assertGreater(await self.custom_limit(24), 20)

    def test_custom_one_time_progress_extension_stays_bounded(self):
        budget = RunBudget(RunBudgetConfig.custom_for_context_window(128_000, model_call_budget=24))
        controller = RunBudgetController(budget)
        action, _ = controller.before_request({}, 19)
        self.assertEqual(action, "last_tools")
        controller.progress.begin_round()
        controller.progress.observe("read_file", {"path": "source.txt"}, "New file contents verified locally.", True)
        controller.finish_round()
        _, events = controller.before_request({}, 20)
        self.assertIn("run_budget_extended", [event["type"] for event in events])
        self.assertEqual(controller.budget.config.hard_model_calls, 36)
        action, _ = controller.before_request({}, 36)
        self.assertEqual(action, "stop")


if __name__ == "__main__":
    unittest.main()
