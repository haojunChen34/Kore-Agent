"""Permission acceptance: real filesystem and Run/recovery, no paid model calls."""
import asyncio
import copy
import json
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from kore_next.agent import ModelReply, ToolExecutor
from kore_next.application import Application
from kore_next.config import Settings
from kore_next.execution_permissions import (
    ExecutionPermissions, permissions_for_request,
)
from kore_next.mcp import McpManager


class ExecutorPermissionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='kore-permission-executor-')
        self.root = Path(self.tmp.name).resolve()
        self.workspace = self.root/'workspace'
        self.workspace.mkdir()
        (self.workspace/'input.csv').write_text('original')
        self.policy = permissions_for_request('Read input.csv as read-only, then create output.csv.', self.workspace)
        self.approve = AsyncMock(return_value=True)
        self.publish = AsyncMock(return_value={'id': 'artifact'})
        self.services = SimpleNamespace(tool_call=AsyncMock(), publish_url_artifact=AsyncMock())
        self.mcp = McpManager(self.root)
        self.tools = ToolExecutor(Settings(workspace_dir=self.workspace), self.approve, self.publish,
                                  AsyncMock(), self.mcp, self.services, execution_permissions=self.policy)

    async def asyncTearDown(self):
        self.assertTrue(self.root.is_relative_to(Path(tempfile.gettempdir()).resolve()))
        self.tmp.cleanup()

    async def test_authorized_output_keeps_approval_and_input_protection(self):
        await self.tools.execute('run', 'write_file', {'path': 'output.csv', 'content': 'result'}, 'c1')
        self.approve.assert_awaited_once()
        for path in ['input.csv', 'other.csv']:
            with self.assertRaises(PermissionError):
                await self.tools.execute('run', 'write_file', {'path': path, 'content': 'bad'}, 'c2')
        self.assertEqual(self.approve.await_count, 1)
        self.assertEqual((self.workspace/'input.csv').read_text(), 'original')
        self.assertEqual((self.workspace/'output.csv').read_text(), 'result')

    async def test_denied_approval_prevents_output(self):
        self.approve.return_value = False
        with self.assertRaisesRegex(PermissionError, 'Denied'):
            await self.tools.execute('run', 'write_file', {'path': 'output.csv', 'content': 'result'}, 'c')
        self.assertFalse((self.workspace/'output.csv').exists())

    async def test_path_is_rechecked_after_approval(self):
        async def swapped(*args):
            os.link(self.workspace/'input.csv', self.workspace/'output.csv')
            return True
        self.approve.side_effect = swapped
        with self.assertRaises(PermissionError):
            await self.tools.execute('run', 'write_file', {'path': 'output.csv', 'content': 'bad'}, 'c')
        self.assertEqual((self.workspace/'input.csv').read_text(), 'original')

    async def test_approval_argument_mutation_does_not_redirect_output(self):
        async def mutated(run, call, arguments, reason):
            arguments['path'] = 'input.csv'
            return True
        self.approve.side_effect = mutated
        await self.tools.execute('run', 'write_file', {'path': 'output.csv', 'content': 'ok'}, 'c')
        self.assertEqual((self.workspace/'input.csv').read_text(), 'original')
        self.assertEqual((self.workspace/'output.csv').read_text(), 'ok')

    @patch('kore_next.process_scope.build_process_available', return_value=False)
    async def test_tool_discovery_and_direct_calls_cannot_expand_scope(self, _available):
        server = SimpleNamespace(config={'enabled': True, 'permission': 'allowed'}, error=None,
                                 tools=[{'name': 'write'}, {'name': 'read', 'annotations': {'readOnlyHint': True}}], request=AsyncMock())
        self.mcp.servers['test'] = server
        self.tools.activated_tools.update({'mcp__test__read', 'mcp__test__write', 'shell', 'http_request'})
        self.tools.activate_tools('', 'normal')
        names = {item['function']['name'] for group in self.tools.tool_definitions('normal') for item in group}
        self.assertIn('write_file', names)
        self.assertIn('read_file', names)
        for name in ['shell', 'mcp__test__read', 'mcp__test__write', 'email_send', 'feishu_document_append', 'action_create', 'remember']:
            with self.subTest(name=name):
                self.assertNotIn(name, names)
                with self.assertRaises(PermissionError):
                    await self.tools.execute('run', name, {}, 'c')
        with self.assertRaises(PermissionError):
            await self.tools.execute('run', 'http_request', {'method': 'POST'}, 'c')
        self.approve.assert_not_awaited()
        self.services.tool_call.assert_not_awaited()
        server.request.assert_not_awaited()

    async def test_scoped_http_read_is_still_available(self):
        self.tools.activated_tools.add('http_request')
        with patch.object(self.tools, '_http_request', AsyncMock(return_value='read result')) as http:
            self.assertEqual(await self.tools.execute('run', 'http_request', {'method': 'GET', 'url': 'https://example.invalid'}, 'c'), 'read result')
            http.assert_awaited_once()

    async def test_scoped_shell_uses_enforced_runner_and_keeps_approval(self):
        from kore_next.sandbox import ProcessResult
        with patch('kore_next.process_scope.build_process_available', return_value=True), \
                patch('kore_next.scoped_process.run_scoped_process', AsyncMock(return_value=ProcessResult(0, 'checked', ''))) as scoped, \
                patch.object(self.tools.sandbox, 'run', AsyncMock()) as unrestricted:
            self.assertTrue(self.tools.permits('shell'))
            output = await self.tools.execute('r', 'shell', {'command': 'echo checked'}, 's')
            self.assertIn('checked', output)
            scoped.assert_awaited_once()
            unrestricted.assert_not_awaited()
            self.approve.assert_awaited_once()
            self.approve.return_value = False
            with self.assertRaisesRegex(PermissionError, 'Denied'):
                await self.tools.execute('r', 'shell', {'command': 'echo denied'}, 'denied')
            self.assertEqual(scoped.await_count, 1)

    async def test_publication_is_limited_to_authorized_local_output(self):
        await self.tools.execute('run', 'write_file', {'path': 'output.csv', 'content': 'ok'}, 'c')
        await self.tools.execute('run', 'artifact_publish', {'path': 'output.csv'}, 'p')
        self.tools.activated_tools.add('publish_file')
        await self.tools.execute('run', 'publish_file', {'path': 'output.csv', 'title': 'Output'}, 'p2')
        for tool, arguments in [('artifact_publish', {'path': 'input.csv'}), ('publish_file', {'path': 'input.csv'}),
                                ('artifact_publish', {'url': 'https://example.invalid'})]:
            with self.subTest(tool=tool, arguments=arguments), self.assertRaises(PermissionError):
                await self.tools.execute('run', tool, arguments, 'bad')
        self.assertEqual(self.publish.await_count, 2)
        self.services.publish_url_artifact.assert_not_awaited()

    async def test_plan_mode_still_disallows_writes(self):
        with self.assertRaises(PermissionError):
            await self.tools.execute('run', 'write_file', {'path': 'output.csv', 'content': 'bad'}, 'c', mode='plan')
        self.approve.assert_not_awaited()

    async def test_ordinary_write_shell_and_remote_operations_keep_existing_approval(self):
        self.tools.execution_permissions = ExecutionPermissions()
        await self.tools.execute('run', 'write_file', {'path': 'input.csv', 'content': 'ordinary authorized overwrite'}, 'c')
        self.assertEqual((self.workspace/'input.csv').read_text(), 'ordinary authorized overwrite')
        self.assertTrue(self.tools.permits('shell'))
        self.approve.return_value = False
        with patch.object(self.tools.sandbox, 'run', AsyncMock()) as process:
            with self.assertRaisesRegex(PermissionError, 'Denied'):
                await self.tools.execute('run', 'shell', {'command': 'echo should not run'}, 's')
            process.assert_not_awaited()
        self.services.prepare_external_operation = AsyncMock(return_value={'id': 'op', 'status': 'awaiting_approval'})
        self.services.resolve_external_operation = AsyncMock()
        self.services.tool_call.return_value = {'sent': True}
        self.approve.return_value = True
        output = await self.tools.execute('run', 'email_send', {'to': 'fixture@example.invalid', 'body': 'fixture'}, 'remote-allowed')
        self.assertTrue(json.loads(output)['sent'])
        self.services.resolve_external_operation.assert_awaited_once_with('op', approved=True)
        self.services.tool_call.assert_awaited_once()
        self.approve.return_value = False
        with self.assertRaisesRegex(PermissionError, 'Denied'):
            await self.tools.execute('run', 'email_send', {'to': 'fixture@example.invalid', 'body': 'fixture'}, 'remote-denied')
        self.services.resolve_external_operation.assert_awaited_with('op', approved=False)
        self.assertEqual(self.services.tool_call.await_count, 1)

    async def test_legacy_readonly_override_filters_and_blocks_writes(self):
        self.tools.read_only = True
        self.assertEqual(self.tools.permission_state()['execution_permissions']['mode'], 'readonly')
        for name in ['write_file', 'artifact_publish', 'shell']:
            with self.assertRaises(PermissionError):
                await self.tools.execute('run', name, {'path': 'output.csv', 'content': 'bad'}, 'c')
        self.approve.assert_not_awaited()


class RunPermissionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='kore-permission-run-')
        self.root = Path(self.tmp.name).resolve()
        self.app = Application(Settings(data_dir=self.root/'data', workspace_dir=self.root/'workspace',
                                        user_skills_dir=self.root/'skills', max_steps=12))
        await self.app.db.initialize()
        await self.app.privacy_update({'memory_in_context_enabled': False, 'auto_memory_enabled': False})
        self.app._active_model_config = AsyncMock(return_value={'provider': 'openai', 'model': 'test', 'context_window': 128000})
        self.app._post_run = AsyncMock()
        self.app._request_approval = AsyncMock(return_value=True)
        self.workspace = self.app.settings.workspace_dir
        self.workspace.mkdir(parents=True, exist_ok=True)
        (self.workspace/'input.csv').write_text('original')

    async def asyncTearDown(self):
        if self.app.background_tasks:
            await asyncio.gather(*self.app.background_tasks, return_exceptions=True)
        self.app.db.release_lock()
        self.assertTrue(self.root.is_relative_to(Path(tempfile.gettempdir()).resolve()))
        self.tmp.cleanup()

    async def new_run(self, text):
        cv = (await self.app.conversation_create({}))['conversation']['id']
        return await self.app._new_run(cv, text, 'normal')

    @staticmethod
    def reply(*calls):
        return ModelReply(None if calls else 'Finished', None, list(calls), {'input_tokens': 1, 'output_tokens': 1, 'total_tokens': 2})

    async def test_actual_run_writes_output_denies_source_and_saves_policy_at_boundaries(self):
        run = await self.new_run('Read input.csv as read-only, then create output.csv.')
        replies = [self.reply({'id': 'read', 'name': 'read_file', 'arguments': {'path': 'input.csv'}}),
                   self.reply({'id': 'bad', 'name': 'write_file', 'arguments': {'path': 'input.csv', 'content': 'bad'}},
                              {'id': 'good', 'name': 'write_file', 'arguments': {'path': 'output.csv', 'content': 'result'}}),
                   self.reply(), self.reply()]
        states = []
        save = self.app.checkpoints.save
        async def observed_save(**kwargs):
            states.append(copy.deepcopy(kwargs['state']))
            return await save(**kwargs)
        with patch('kore_next.application.ModelClient.complete', AsyncMock(side_effect=replies)), \
                patch.object(self.app.checkpoints, 'save', side_effect=observed_save):
            result = await self.app._execute_run(run)
        self.assertIsNone(result['error'])
        self.assertEqual((self.workspace/'input.csv').read_text(), 'original')
        self.assertEqual((self.workspace/'output.csv').read_text(), 'result')
        self.app._request_approval.assert_awaited_once()
        self.assertGreaterEqual(len(states), 5)
        self.assertTrue(any(state['delivery_review_done'] for state in states))
        for state in states:
            self.assertFalse(state['read_only'])
            self.assertEqual(state['execution_permissions']['mode'], 'scoped')
            self.assertEqual(state['execution_permissions']['writable_paths'], [str(self.workspace/'output.csv')])
        events = [json.loads(row['data_json']) for row in await self.app.db.fetchall(
            'SELECT data_json FROM events WHERE run_id=? ORDER BY sequence', (run['id'],))]
        outcomes = {event['tool_result']['tool_call_id']: event['tool_result']['success'] for event in events if event['type'] == 'tool_result'}
        self.assertEqual(outcomes, {'read': True, 'bad': False, 'good': True})

    async def test_cancel_before_first_response_then_real_recovery_preserves_scope(self):
        run = await self.new_run('Read input.csv as read-only, then create output.csv.')
        with patch('kore_next.application.ModelClient.complete', AsyncMock(side_effect=asyncio.CancelledError())):
            with self.assertRaises(asyncio.CancelledError):
                await self.app._execute_run(run)
        state = (await self.app.checkpoints.get(run['id']))['state']
        self.assertEqual(state['execution_permissions']['mode'], 'scoped')
        replies = [self.reply({'id': 'bad', 'name': 'write_file', 'arguments': {'path': 'input.csv', 'content': 'bad'}},
                              {'id': 'good', 'name': 'write_file', 'arguments': {'path': 'output.csv', 'content': 'resumed'}}),
                   self.reply(), self.reply()]
        with patch('kore_next.application.ModelClient.complete', AsyncMock(side_effect=replies)):
            recovered = await self.app.run_recover({'run_id': run['id']})
        self.assertIsNone(recovered['result']['error'])
        self.assertEqual((self.workspace/'input.csv').read_text(), 'original')
        self.assertEqual((self.workspace/'output.csv').read_text(), 'resumed')
        checkpoint = await self.app.checkpoints.get(recovered['run']['id'])
        self.assertEqual(checkpoint['state']['execution_permissions'], state['execution_permissions'])
        self.assertEqual(checkpoint['state']['model_messages'][0]['content'].count('Backend execution permissions:'), 1)

    async def test_global_readonly_actual_run_has_no_write_or_shell(self):
        run = await self.new_run('Entire task is read-only. Inspect input.csv.')
        replies = [self.reply({'id': 'bad', 'name': 'write_file', 'arguments': {'path': 'output.csv', 'content': 'bad'}}), self.reply(), self.reply()]
        with patch('kore_next.application.ModelClient.complete', AsyncMock(side_effect=replies)) as model:
            await self.app._execute_run(run)
        for call in model.await_args_list:
            names = {item['function']['name'] for group in call.args[1:3] for item in group}
            self.assertNotIn('write_file', names)
            self.assertNotIn('shell', names)
        self.app._request_approval.assert_not_awaited()
        self.assertFalse((self.workspace/'output.csv').exists())

    @unittest.skipUnless(sys.platform == 'linux' and shutil.which('bwrap'), 'Requires Linux scoped processes')
    async def test_actual_recovered_run_can_execute_without_expanding_file_scope(self):
        run = await self.new_run('Keep input.csv unchanged. Create output.csv.')
        replies = [self.reply({'id':'first','name':'shell','arguments':{'command':"sh -c 'printf partial > output.csv'"}}), asyncio.CancelledError()]
        with patch('kore_next.application.ModelClient.complete', AsyncMock(side_effect=replies)):
            with self.assertRaises(asyncio.CancelledError):
                await self.app._execute_run(run)
        state = (await self.app.checkpoints.get(run['id']))['state']
        self.assertTrue(state['execution_permissions']['guarded_shell_allowed'])
        self.assertEqual((self.workspace/'output.csv').read_text(), 'partial')
        replies = [self.reply({'id':'denied','name':'shell','arguments':{'command':"sh -c 'printf bad > input.csv'"}},
                              {'id':'finish','name':'shell','arguments':{'command':"sh -c 'printf complete > output.csv'"}}), self.reply(), self.reply()]
        with patch('kore_next.application.ModelClient.complete', AsyncMock(side_effect=replies)):
            recovered = await self.app.run_recover({'run_id':run['id']})
        self.assertIsNone(recovered['result']['error'])
        self.assertEqual((self.workspace/'input.csv').read_text(), 'original')
        self.assertEqual((self.workspace/'output.csv').read_text(), 'complete')
        restored = (await self.app.checkpoints.get(recovered['run']['id']))['state']
        self.assertEqual(restored['execution_permissions'], state['execution_permissions'])

    @patch('kore_next.process_scope.build_process_available', return_value=False)
    async def test_recover_after_output_exists_can_finish_it_without_opening_other_paths(self, _available):
        run = await self.new_run('Read input.csv as read-only, then create output.csv.')
        replies = [self.reply({'id': 'first', 'name': 'write_file', 'arguments': {'path': 'output.csv', 'content': 'partial'}}),
                   asyncio.CancelledError()]
        with patch('kore_next.application.ModelClient.complete', AsyncMock(side_effect=replies)):
            with self.assertRaises(asyncio.CancelledError):
                await self.app._execute_run(run)
        self.assertEqual((self.workspace/'output.csv').read_text(), 'partial')
        checkpoint = await self.app.checkpoints.get(run['id'])
        state = checkpoint['state']
        # Even activated tools in a recovered checkpoint cannot widen authority.
        state['activated_tools'].append('shell')
        await self.app.checkpoints.save(run_id=run['id'], conversation_id=run['conversation_id'], sequence=checkpoint['sequence'], state=state)
        replies = [self.reply({'id': 'shell', 'name': 'shell', 'arguments': {'command': 'echo denied'}},
                              {'id': 'other', 'name': 'write_file', 'arguments': {'path': 'other.csv', 'content': 'bad'}},
                              {'id': 'finish', 'name': 'write_file', 'arguments': {'path': 'output.csv', 'content': 'complete'}}),
                   self.reply(), self.reply()]
        with patch('kore_next.application.ModelClient.complete', AsyncMock(side_effect=replies)):
            recovered = await self.app.run_recover({'run_id': run['id']})
        self.assertIsNone(recovered['result']['error'])
        self.assertEqual((self.workspace/'output.csv').read_text(), 'complete')
        self.assertEqual((self.workspace/'input.csv').read_text(), 'original')
        self.assertFalse((self.workspace/'other.csv').exists())
        self.assertEqual(self.app._request_approval.await_count, 2)


if __name__ == '__main__':
    unittest.main()
