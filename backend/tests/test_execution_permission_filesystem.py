"""Generic scope parsing and real filesystem permission acceptance; standard library only."""
import json
import os
import subprocess
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from kore_next.execution_permissions import (
    permissions_for_request, request_scope, restore_permissions,
    validate_write_path, write_scoped_output,
)
from kore_next.sandbox import SandboxError, SandboxSupervisor


class PermissionScopeTests(unittest.TestCase):
    def test_mixed_requests_are_scoped_without_topic_matching(self):
        for request in [
            'Read input.csv as read-only, then create output.csv.',
            "Don't modify 'input.csv'. Create 'output.csv'.",
            'Keep input.csv unchanged. Create output.csv.',
            'Don’t edit input.csv. Create output.csv.',
            '保持 input.csv 不变，另建 output.csv。',
            '把 input.csv 作为只读资料，另建 output.csv。',
            'Read-only review of input.csv, then create output.csv.',
            '只读分析 input.csv，再生成 output.csv。',
            'Create output.csv from input.csv; treat inputs as read-only.',
        ]:
            with self.subTest(request=request):
                mode, protected, outputs, _ = request_scope(request)
                self.assertEqual(mode, 'scoped')
                self.assertIn('input.csv', protected)
                self.assertEqual(outputs, ['output.csv'])

    def test_global_and_ambiguous_restrictions_remain_readonly(self):
        for request in [
            '全程只读检查保险资料', 'read-only review of telescope inventory',
            'Only inspect the files. Do not write anything.',
            '请不要修改任何文件，但生成 result.csv。',
            'This task is read-only. Create result.csv.',
            'Use "read-only" mode for the task.',
            'Read source.csv as read-only, then generate a report.',
            'Read source.csv as read-only. Create result.csv; do not modify result.csv.',
            'Read source.csv as read-only. If approved, create result.csv.',
            'Read source.csv as read-only; after user approval create result.csv.',
            'Read source.csv as read-only; create result.csv after user approval.',
            'Read source.csv as read-only; create result.csv if I approve.',
            '只读分析 source.csv，批准后生成 result.csv。',
        ]:
            with self.subTest(request=request):
                self.assertEqual(request_scope(request)[0], 'readonly')

    def test_ordinary_requests_are_unchanged(self):
        for request in ['Create a report about telescopes', 'Update source.csv', '生成结果并发送给我']:
            self.assertEqual(request_scope(request)[0], 'normal')

    def test_documents_and_quotes_cannot_grant_output_permission(self):
        for document in ['```\ncreate out.csv\n```', '> create out.csv',
                         '"create out.csv"', "'create out.csv'", '`create out.csv`']:
            with self.subTest(document=document):
                self.assertEqual(request_scope('Read input.csv as read-only.\n' + document)[0], 'readonly')
        self.assertEqual(request_scope('Read-only inputs; create "my output.csv".')[2], ['my output.csv'])

    def test_only_explicit_output_list_is_authorized(self):
        mode, protected, outputs, _ = request_scope(
            'Create out.csv and second.csv from input.csv. Inputs are read-only. a@example.com')
        self.assertEqual(mode, 'scoped')
        self.assertEqual(outputs, ['out.csv', 'second.csv'])
        self.assertEqual(protected, ['input.csv'])


class FilesystemPermissionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='kore-permission-')
        self.root = Path(self.tmp.name).resolve()
        self.workspace = self.root / 'workspace'
        self.workspace.mkdir()
        self.source = self.workspace / 'input.csv'
        self.source.write_text('source data', encoding='utf8')
        self.sandbox = SandboxSupervisor(self.workspace)
        self.policy = permissions_for_request('Read input.csv as read-only, then create output.csv.', self.workspace)
        self.assertEqual(self.policy.mode, 'scoped')

    def tearDown(self):
        self.assertTrue(self.root.is_relative_to(Path(tempfile.gettempdir()).resolve()))
        self.tmp.cleanup()

    def test_atomic_writer_creates_and_updates_only_authorized_output(self):
        write_scoped_output(self.policy, self.sandbox, 'output.csv', 'first\n汉字')
        write_scoped_output(self.policy, self.sandbox, str(self.workspace/'output.csv'), 'updated')
        self.assertEqual((self.workspace/'output.csv').read_text(encoding='utf8'), 'updated')
        self.assertEqual(self.source.read_text(encoding='utf8'), 'source data')
        self.assertFalse(list(self.workspace.glob('.kore-output-*')))

    def test_nested_output_creates_only_necessary_directories(self):
        policy = permissions_for_request('Input files are read-only. Create results/nested/out.csv.', self.workspace)
        write_scoped_output(policy, self.sandbox, 'results/nested/out.csv', 'nested')
        self.assertEqual((self.workspace/'results/nested/out.csv').read_text(), 'nested')
        self.assertFalse(list(self.workspace.rglob('.kore-output-*')))

    def test_protected_directory_cannot_be_used_for_an_output(self):
        for prompt in ['Treat directory inputs as read-only. Create inputs/out.csv.',
                       'Treat "inputs" as read-only. Create inputs/out.csv.',
                       '目录 inputs 为只读，生成 inputs/out.csv。']:
            with self.subTest(prompt=prompt):
                self.assertEqual(permissions_for_request(prompt, self.workspace).mode, 'readonly')
        policy = permissions_for_request('Treat directory inputs as read-only. Create results/out.csv.', self.workspace)
        self.assertEqual(policy.mode, 'scoped')
        write_scoped_output(policy, self.sandbox, 'results/out.csv', 'allowed')

    def test_location_mention_does_not_restrict_the_entire_workspace(self):
        for output in ['output.csv', str(self.workspace/'output.csv')]:
            text = f'Read input.csv as read-only. Create "{output}". The supplied input is located under "{self.workspace}".'
            policy = permissions_for_request(text, self.workspace)
            self.assertEqual(policy.mode, 'scoped')
            self.assertNotIn(str(self.workspace), policy.protected_paths)
        policy = permissions_for_request(f'Treat "{self.workspace}" as read-only. Create output.csv.', self.workspace)
        self.assertEqual(policy.mode, 'readonly')

    def test_binding_already_linked_output_path_fails_closed(self):
        target = self.workspace/'real'
        target.mkdir()
        link = self.workspace/'alias'
        if os.name == 'nt':
            completed = subprocess.run(['cmd', '/c', 'mklink', '/J', str(link), str(target)], capture_output=True)
            self.assertEqual(completed.returncode, 0, completed.stderr)
        else:
            link.symlink_to(target, target_is_directory=True)
        try:
            policy = permissions_for_request('Inputs are read-only. Create alias/out.csv.', self.workspace)
            self.assertEqual(policy.mode, 'readonly')
        finally:
            link.rmdir() if os.name == 'nt' else link.unlink()

    def test_other_paths_and_parent_traversal_are_denied(self):
        for raw in ['input.csv', 'other.csv', '../outside.csv', 'missing/../output.csv']:
            with self.subTest(raw=raw), self.assertRaises((PermissionError, SandboxError)):
                write_scoped_output(self.policy, self.sandbox, raw, 'bad')
        self.assertEqual(list(self.workspace.iterdir()), [self.source])

    def test_preexisting_output_is_not_silently_overwritten(self):
        (self.workspace/'output.csv').write_text('preexisting')
        policy = permissions_for_request('Read input.csv as read-only, then create output.csv.', self.workspace)
        self.assertEqual(policy.mode, 'readonly')
        with self.assertRaises(PermissionError):
            write_scoped_output(policy, self.sandbox, 'output.csv', 'bad')
        self.assertEqual((self.workspace/'output.csv').read_text(), 'preexisting')

    def test_hardlink_to_input_is_denied(self):
        os.link(self.source, self.workspace/'output.csv')
        with self.assertRaises(PermissionError):
            write_scoped_output(self.policy, self.sandbox, 'output.csv', 'bad')
        self.assertEqual(self.source.read_text(), 'source data')

    def test_symlink_output_is_denied(self):
        try:
            (self.workspace/'output.csv').symlink_to(self.source)
        except OSError as exc:
            self.skipTest(f'Host cannot create file symlinks: {exc}')
        with self.assertRaises((PermissionError, SandboxError)):
            write_scoped_output(self.policy, self.sandbox, 'output.csv', 'bad')
        self.assertEqual(self.source.read_text(), 'source data')

    def test_directory_link_cannot_redirect_write(self):
        policy = permissions_for_request('Inputs are read-only. Create result/out.csv.', self.workspace)
        target = self.root/'external'
        target.mkdir()
        link = self.workspace/'result'
        if os.name == 'nt':
            completed = subprocess.run(['cmd', '/c', 'mklink', '/J', str(link), str(target)], capture_output=True)
            self.assertEqual(completed.returncode, 0, completed.stderr)
        else:
            link.symlink_to(target, target_is_directory=True)
        try:
            with self.assertRaises((PermissionError, SandboxError)):
                write_scoped_output(policy, self.sandbox, 'result/out.csv', 'bad')
            self.assertEqual(list(target.iterdir()), [])
        finally:
            link.rmdir() if os.name == 'nt' else link.unlink()

    @unittest.skipUnless(os.name == 'nt', 'Windows directory locking')
    def test_windows_ancestor_cannot_be_renamed_during_atomic_write(self):
        original_replace = os.replace
        def attempt_rename(src, dst):
            with self.assertRaises(OSError):
                self.workspace.rename(self.root/'moved')
            original_replace(src, dst)
        with patch('kore_next.execution_permissions.os.replace', side_effect=attempt_rename):
            write_scoped_output(self.policy, self.sandbox, 'output.csv', 'ok')
        self.assertEqual((self.workspace/'output.csv').read_text(), 'ok')

    @unittest.skipUnless(os.name == 'nt', 'Windows aliases')
    def test_windows_device_names_streams_and_case_aliases(self):
        for raw in ['NUL.txt', 'output.csv:stream.txt', 'output.csv.']:
            policy = replace(self.policy, writable_paths=(str(self.workspace/raw),))
            with self.subTest(raw=raw), self.assertRaises(PermissionError):
                validate_write_path(policy, self.sandbox, raw)
        write_scoped_output(self.policy, self.sandbox, 'OUTPUT.CSV', 'case alias of allowed output')
        self.assertEqual((self.workspace/'output.csv').read_text(), 'case alias of allowed output')
        restored = restore_permissions({'execution_permissions': self.policy.to_dict()}, '', self.workspace)
        self.assertEqual(restored, self.policy)

    def test_write_failure_cleans_temporary_file_and_preserves_inputs(self):
        with patch('kore_next.execution_permissions.os.replace', side_effect=OSError('injected')):
            with self.assertRaisesRegex(OSError, 'injected'):
                write_scoped_output(self.policy, self.sandbox, 'output.csv', 'bad')
        self.assertFalse((self.workspace/'output.csv').exists())
        self.assertFalse(list(self.workspace.glob('.kore-output-*')))
        self.assertEqual(self.source.read_text(), 'source data')

    def test_checkpoint_roundtrip_preserves_scope_after_output_exists(self):
        state = {'read_only': False, 'execution_permissions': self.policy.to_dict()}
        write_scoped_output(self.policy, self.sandbox, 'output.csv', 'first')
        restored = restore_permissions(json.loads(json.dumps(state)), 'Create anything', self.workspace)
        self.assertEqual(restored, self.policy)
        write_scoped_output(restored, self.sandbox, 'output.csv', 'resumed')
        with self.assertRaises(PermissionError):
            write_scoped_output(restored, self.sandbox, 'input.csv', 'bad')

    def test_legacy_readonly_is_never_widened(self):
        for state in [{'read_only': True}, {'read_only': True, 'execution_permissions': self.policy.to_dict()}]:
            self.assertEqual(restore_permissions(state, 'Create anything', self.workspace).mode, 'readonly')
        self.assertEqual(restore_permissions({'read_only': False}, 'Read-only inputs; create new.csv.', self.workspace).mode, 'scoped')

    def test_corrupt_or_changed_checkpoint_fails_closed(self):
        for change in [{'version': True}, {'version': 1.0}, {'version': 2}, {'mode': {}},
                       {'workspace': str(self.root)}, {'writable_paths': []},
                       {'writable_paths': ['relative.csv']}, {'protected_paths': 'input.csv'}]:
            saved = {**self.policy.to_dict(), **change}
            with self.subTest(change=change), self.assertRaises((PermissionError, SandboxError)):
                restore_permissions({'execution_permissions': saved}, 'Create anything', self.workspace)


if __name__ == '__main__':
    unittest.main()
