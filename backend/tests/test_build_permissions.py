import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from kore_next.agent import ToolExecutor
from kore_next.config import Settings
from kore_next.execution_permissions import permissions_for_request,restore_permissions,validate_write_path,write_scoped_output
from kore_next.mcp import McpManager
from kore_next.sandbox import SandboxSupervisor
from kore_next.process_scope import run_build_process


class BuildPermissionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp=tempfile.TemporaryDirectory(prefix='kore-build-scope-')
        self.root=Path(self.tmp.name).resolve()
        (self.root/'reference.dat').write_text('protected')
        self.text='Do not modify reference.dat. Extract the source into "build-area". Compile and install to "bin/tool".'
        self.policy=permissions_for_request(self.text,self.root)

    async def asyncTearDown(self):
        self.assertTrue(self.root.is_relative_to(Path(tempfile.gettempdir()).resolve()))
        self.tmp.cleanup()

    async def test_build_is_not_global_readonly_and_paths_are_explicit(self):
        self.assertEqual(self.policy.mode,'build')
        self.assertEqual(set(self.policy.writable_roots),{str(self.root/'build-area'),str(self.root/'bin')})
        self.assertEqual(self.policy.protected_paths,(str(self.root/'reference.dat'),))
        sandbox=SandboxSupervisor(self.root)
        write_scoped_output(self.policy,sandbox,'build-area/generated.c','generated')
        self.assertEqual((self.root/'build-area/generated.c').read_text(),'generated')
        for raw in ['reference.dat','unrelated.txt','../outside.txt']:
            with self.assertRaises(Exception):validate_write_path(self.policy,sandbox,raw)
        self.assertEqual((self.root/'reference.dat').read_text(),'protected')

    async def test_missing_or_overlapping_destinations_remain_restricted(self):
        for text in ['Do not modify reference.dat. Build it.',
                     'Entire task is read-only. Extract into "build-area".',
                     'Do not modify reference.dat. If approved, install to "bin/tool".',
                     'Treat "build-area" as read-only. Extract into "build-area".',
                     'Treat "inputs" as read-only. Extract into "inputs/build".',
                     'Do not modify reference.dat. Install to "tool".']:
            self.assertEqual(permissions_for_request(text,self.root).mode,'readonly',text)

    async def test_build_scope_survives_checkpoint_and_legacy_readonly_wins(self):
        state={'read_only':False,'execution_permissions':self.policy.to_dict()}
        self.assertEqual(restore_permissions(state,'new request',self.root),self.policy)
        state['read_only']=True
        self.assertEqual(restore_permissions(state,'new request',self.root).mode,'readonly')

    async def test_checkpoint_cannot_write_under_protected_directory(self):
        saved=self.policy.to_dict()
        saved['protected_paths']=[str(self.root/'inputs')]
        saved['writable_roots']=[str(self.root/'inputs'/'build')]
        with self.assertRaises(PermissionError):
            restore_permissions({'execution_permissions':saved},'',self.root)

    async def test_absent_enforced_sandbox_hides_and_denies_shell(self):
        tools=ToolExecutor(Settings(workspace_dir=self.root),AsyncMock(return_value=True),AsyncMock(),AsyncMock(),McpManager(self.root),execution_permissions=self.policy)
        with patch('kore_next.process_scope.build_process_available',return_value=False):
            self.assertFalse(tools.permits('shell'))
            with self.assertRaises(PermissionError):await tools.execute('r','shell',{'command':'echo nope'},'c')
        with self.assertRaises(PermissionError):await tools.execute('r','email_send',{},'remote')

    @unittest.skipUnless(sys.platform == 'linux' and shutil.which('bwrap'), 'Requires Linux bubblewrap')
    async def test_local_build_uses_runtime_without_exposing_host_home(self):
        result=await run_build_process(self.policy,['sh','-c',
            'printf data > "$TMPDIR/state"; printf "#!/bin/sh\\nexit 0\\n" > bin/tool; '
            'chmod +x bin/tool && bin/tool && '
            'test ! -d /root && test ! -S /var/run/docker.sock && '
            'test ! -d /opt/kore-bench-product && '
            '! (printf bad > reference.dat) && ! (printf bad > unrelated.txt)'],self.root,30)
        self.assertEqual(result.returncode,0,result.stderr)
        result=await run_build_process(self.policy,['sh','-c','cat "$TMPDIR/state"'],self.root,10)
        self.assertEqual(result.stdout,'data')
        self.assertEqual((self.root/'reference.dat').read_text(),'protected')


if __name__=='__main__':unittest.main()
