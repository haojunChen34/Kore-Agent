"""Generic permission language and actual isolated exact-file execution."""
import asyncio
import json
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

from kore_next.execution_permissions import permissions_for_request, request_scope, restore_permissions
from kore_next.scoped_process import run_scoped_process


class StructuredScopeTests(unittest.TestCase):
    def test_output_lists_and_markup_have_equivalent_authority(self):
        cases = [
            'Keep source.dat unchanged.\n## Files to Create\n\n1. `report.txt` - a report\n2. `stats.json` - statistics',
            'Read source.dat as read-only and produce results in\n``report.txt``\n``stats.json``\nthat summarize the data.',
            'Keep source.dat unchanged.\nGenerate the following output files:\n  1) report.txt\n  2) stats.json',
            '保持 source.dat 不变。\n待创建文件：\n- report.txt\n- stats.json',
        ]
        for text in cases:
            with self.subTest(text=text):
                mode, protected, outputs, _ = request_scope(text)
                self.assertEqual(mode, 'scoped')
                self.assertEqual(outputs, ['report.txt', 'stats.json'])
                self.assertIn('source.dat', protected)

    def test_urls_versions_and_email_are_not_files(self):
        mode, protected, outputs, _ = request_scope(
            'Use version 4.18 from https://example.org/team/tool. Contact person@example.org. '
            'Do not modify vendor source code. Write a program named adapter.py.')
        self.assertEqual(mode, 'scoped')
        self.assertEqual(outputs, ['adapter.py'])
        self.assertFalse(any('example.org' in path or path == '4.18' for path in protected))

    def test_explicit_existing_file_edit_is_bound_and_recovered(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            (root/'draft.txt').write_text('old')
            policy = permissions_for_request('Do not edit rules.txt. Replace words in draft.txt using rules.txt.', root)
            self.assertEqual(policy.mode, 'scoped')
            self.assertEqual(policy.editable_paths, (str(root/'draft.txt'),))
            self.assertEqual(restore_permissions({'execution_permissions': json.loads(json.dumps(policy.to_dict()))}, 'new authority', root), policy)

    def test_quoted_or_conditional_instructions_cannot_grant_writes(self):
        for addition in ['> Create report.txt', '```\nCreate report.txt\n```',
                         '"Create report.txt"', 'If I approve, create report.txt.',
                         '## Files to Create\n\nIf approved:\n- report.txt']:
            with self.subTest(addition=addition):
                self.assertEqual(request_scope('Treat source.dat as read-only.\n' + addition)[0], 'readonly')

    def test_restrictions_win_and_input_headings_never_grant_writes(self):
        for text in ['Entire task is read-only.\n## Files to Create\n- report.txt',
                     'Do not edit source.dat. Modify source.dat.',
                     'Read-only files.\n输入：\nsource.dat']:
            self.assertEqual(request_scope(text)[0], 'readonly')

    def test_old_checkpoint_does_not_gain_process_capability(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            policy = permissions_for_request('Keep source.dat unchanged. Create report.txt.', root)
            saved = policy.to_dict()
            saved.pop('guarded_shell_allowed')
            restored = restore_permissions({'execution_permissions': saved}, 'Run any command', root)
            self.assertFalse(restored.process_allowed)
            self.assertEqual(restored.writable_paths, policy.writable_paths)

    def test_only_edit_is_scoped_and_unknown_scope_is_explained(self):
        self.assertEqual(request_scope('Only modify draft.txt.')[0], 'scoped')
        with tempfile.TemporaryDirectory() as tmp:
            policy = permissions_for_request('Read sources as read-only. Generate a report.', Path(tmp))
            self.assertEqual(policy.mode, 'readonly')
            self.assertIn('could not be safely bound', policy.guidance())

    def test_relative_output_references_do_not_become_protected_aliases(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            text = f'Keep source.dat unchanged. Create "{root / "adapter.py"}".\n## Requirements for adapter.py\nUse standard Python.'
            policy = permissions_for_request(text, root)
            self.assertEqual(policy.mode, 'scoped')
            self.assertNotIn(str(root/'adapter.py'), policy.protected_paths)
            (root/'source.dat').write_text('protected')
            explicit_conflict = permissions_for_request('Do not modify ./source.dat. Update source.dat.', root)
            self.assertEqual(explicit_conflict.mode, 'readonly')


@unittest.skipUnless(sys.platform == 'linux' and shutil.which('bwrap'), 'Requires Linux bubblewrap')
class ScopedProcessTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='kore-exact-tests-')
        self.root = Path(self.tmp.name).resolve()
        (self.root/'source.dat').write_text('original')
        (self.root/'other.dat').write_text('untouched')
        self.policy = permissions_for_request('Keep source.dat unchanged. Create results/report.txt.', self.root)
        self.assertEqual(self.policy.mode, 'scoped')

    async def asyncTearDown(self):
        self.assertEqual((self.root/'source.dat').read_text(), 'original')
        self.assertEqual((self.root/'other.dat').read_text(), 'untouched')
        self.tmp.cleanup()

    async def run_shell(self, script, policy=None, timeout=10):
        return await run_scoped_process(policy or self.policy, ['sh', '-c', script], self.root, timeout)

    async def test_compute_commit_and_continue_after_checkpoint(self):
        result = await self.run_shell('cat source.dat > "$TMPDIR/helper"; cat "$TMPDIR/helper" > results/report.txt')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual((self.root/'results/report.txt').read_text(), 'original')
        restored = restore_permissions({'execution_permissions': self.policy.to_dict()}, 'Create anything', self.root)
        result = await self.run_shell('printf resumed >> results/report.txt', restored)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual((self.root/'results/report.txt').read_text(), 'originalresumed')
        self.assertFalse((self.root/'helper').exists())

    async def test_other_files_and_symlink_bypasses_are_readonly(self):
        scripts = ['echo bad > source.dat', 'echo bad > other.dat', 'echo bad > unapproved.txt',
                   'rm source.dat', 'mv source.dat results/report.txt',
                   'ln -s "$PWD/source.dat" "$TMPDIR/link"; echo bad > "$TMPDIR/link"',
                   'ln source.dat "$TMPDIR/link"', 'unshare -Ur true']
        for script in scripts:
            with self.subTest(script=script):
                result = await self.run_shell(script)
                self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertFalse((self.root/'results/report.txt').exists())

    async def test_nonzero_timeout_and_cancel_do_not_commit(self):
        result = await self.run_shell('echo partial > results/report.txt; exit 7')
        self.assertEqual(result.returncode, 7)
        self.assertFalse((self.root/'results/report.txt').exists())
        with self.assertRaises(asyncio.TimeoutError):
            await self.run_shell('echo partial > results/report.txt; sleep 10', timeout=0.2)
        self.assertFalse((self.root/'results/report.txt').exists())
        task = asyncio.create_task(self.run_shell('echo partial > results/report.txt; sleep 10'))
        await asyncio.sleep(0.2)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertFalse((self.root/'results/report.txt').exists())

    async def test_explicit_edit_and_binary_output_preserve_scope(self):
        (self.root/'editable.dat').write_text('before')
        policy = permissions_for_request('Keep source.dat unchanged. Update editable.dat.', self.root)
        result = await self.run_shell('printf after > editable.dat', policy)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual((self.root/'editable.dat').read_text(), 'after')
        result = await self.run_shell('printf "\\000\\001\\377" > results/report.txt; chmod +x results/report.txt')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual((self.root/'results/report.txt').read_bytes(), b'\x00\x01\xff')
        self.assertTrue(os.access(self.root/'results/report.txt', os.X_OK))

    async def test_does_not_expose_host_home_or_docker_socket(self):
        result = await self.run_shell('test ! -d /root && test ! -S /var/run/docker.sock && test ! -d /opt/kore-bench-product')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse((self.root/'results/report.txt').exists())

    async def test_concurrent_output_change_is_not_overwritten(self):
        (self.root/'editable.dat').write_text('before')
        policy = permissions_for_request('Keep source.dat unchanged. Update editable.dat.', self.root)
        task = asyncio.create_task(self.run_shell('printf computed > editable.dat; sleep 0.5', policy))
        await asyncio.sleep(0.2)
        (self.root/'editable.dat').write_text('changed by another writer')
        with self.assertRaisesRegex(PermissionError, 'changed while'):
            await task
        self.assertEqual((self.root/'editable.dat').read_text(), 'changed by another writer')
