"""Run exact-file scoped work without making the original workspace writable.

The workspace view is read-only. Only private copies of authorized files and a
private scratch directory are writable. Successful commands commit changed
authorized files through the product's checked atomic writer.
"""
from __future__ import annotations

import asyncio
import hashlib
import os
import shutil
import signal
import stat
import tempfile
from contextlib import ExitStack, contextmanager
from pathlib import Path

from .execution_permissions import ExecutionPermissions, validate_write_path, write_scoped_output
from .process_scope import _private_container_seccomp, build_process_available
from .sandbox import ProcessResult, SandboxError, SandboxSupervisor


def _fingerprint(path: Path):
    if not path.exists():
        return None
    value = path.stat()
    return (value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns,
            hashlib.sha256(path.read_bytes()).hexdigest())


def _copy_readonly_view(source, target):
    # Hard links are used only in the read-only view, never in writable output
    # copies. Different filesystems fall back to a normal copy.
    try:
        return os.link(source, target, follow_symlinks=False)
    except OSError:
        return shutil.copy2(source, target, follow_symlinks=False)


@contextmanager
def scoped_process_command(policy: ExecutionPermissions, argv: list[str], cwd: Path,
                           *, private_root: Path | None = None):
    if not build_process_available() or policy.mode != "scoped" or not policy.process_allowed or not argv:
        raise SandboxError("Enforced exact-file process sandbox is unavailable")
    namespace = Path(policy.workspace)
    if not namespace.is_absolute() or namespace == Path('/') or not Path(cwd).is_relative_to(namespace):
        raise PermissionError("Invalid scoped process namespace")
    source = private_root / namespace.relative_to('/') if private_root else namespace
    with tempfile.TemporaryDirectory(prefix="kore-exact-process-") as temporary, ExitStack() as stack:
        temporary = Path(temporary)
        mirror, output_area, scratch = (temporary / name for name in ("workspace", "outputs", "scratch"))
        output_area.mkdir()
        scratch.mkdir()
        (scratch / "home").mkdir()
        writable_sources = {str(source / Path(path).relative_to(namespace)) for path in policy.writable_paths}
        def copy_view(src, dst):
            return shutil.copy2(src, dst, follow_symlinks=False) if str(src) in writable_sources else _copy_readonly_view(src, dst)
        shutil.copytree(source, mirror, symlinks=True, copy_function=copy_view)
        scratch_target = '/tmp'
        if namespace == Path('/tmp'):
            # /tmp may itself be the user's protected workspace. Do not hide
            # that workspace behind scratch or make its whole root writable.
            scratch_name = '.kore-process-scratch-' + temporary.name
            (mirror / scratch_name).mkdir()
            scratch_target = str(namespace / scratch_name)
        bindings = []
        for index, raw in enumerate(policy.writable_paths):
            target = Path(raw)
            if not target.is_relative_to(namespace) or '..' in target.parts:
                raise PermissionError("Scoped target escapes the workspace")
            relative = target.relative_to(namespace)
            original = source / relative
            # Validate using the same product writer against the owned view.
            view_policy = ExecutionPermissions("scoped", str(source),
                tuple(str(source / Path(p).relative_to(namespace)) for p in policy.protected_paths),
                tuple(str(source / Path(p).relative_to(namespace)) for p in policy.writable_paths))
            validate_write_path(view_policy, SandboxSupervisor(source), str(original))
            before = _fingerprint(original)
            staged = output_area / str(index)
            if original.exists():
                shutil.copy2(original, staged)
            else:
                staged.touch()
            staged_before = _fingerprint(staged)
            visible = mirror / relative
            visible.parent.mkdir(parents=True, exist_ok=True)
            if not visible.exists():
                visible.touch()
            bindings.append((target, original, staged, before, staged_before, view_policy))

        command = [shutil.which("bwrap"), '--unshare-pid', '--unshare-ipc', '--unshare-uts',
                   '--die-with-parent', '--new-session', '--cap-drop', 'ALL']
        descriptors = []
        if private_root:
            # Preserve only capabilities already granted to this private task
            # environment. The common syscall filter prevents namespace escape.
            for capability in ['CAP_CHOWN', 'CAP_DAC_OVERRIDE', 'CAP_FOWNER', 'CAP_SETUID', 'CAP_SETGID']:
                command += ['--cap-add', capability]
            policy_file = stack.enter_context(_private_container_seccomp())
            descriptors.append(policy_file.fileno())
            command += ['--seccomp', str(policy_file.fileno()), '--ro-bind', str(private_root), '/']
        else:
            command += ['--unshare-user', '--disable-userns']
            for runtime in ['/usr', '/bin', '/sbin', '/lib', '/lib64']:
                if Path(runtime).exists():
                    command += ['--ro-bind', runtime, runtime]
            for runtime in ['/etc/ld.so.cache', '/etc/resolv.conf', '/etc/hosts', '/etc/nsswitch.conf', '/etc/ssl/certs', '/etc/localtime']:
                if Path(runtime).exists():
                    command += ['--ro-bind', str(Path(runtime).resolve()), runtime]
        # Mount scratch before workspace: a workspace itself may live in /tmp.
        if scratch_target == '/tmp':
            command += ['--bind', str(scratch), scratch_target]
        command += ['--ro-bind', str(mirror), str(namespace)]
        if scratch_target != '/tmp':
            command += ['--bind', str(scratch), scratch_target]
        for target, _, staged, *_ in bindings:
            command += ['--bind', str(staged), str(target)]
        command += ['--setenv', 'TMPDIR', scratch_target, '--setenv', 'HOME', scratch_target + '/home',
                    '--proc', '/proc', '--dev', '/dev', '--chdir', str(cwd), '--', *argv]

        def commit():
            changed = []
            for _target, original, staged, before, staged_before, view_policy in bindings:
                if not staged.is_file() or staged.is_symlink() or staged.stat().st_nlink != 1:
                    raise PermissionError("Scoped result is not a private regular file")
                validate_write_path(view_policy, SandboxSupervisor(source), str(original))
                if _fingerprint(original) != before:
                    raise PermissionError("Original output changed while the scoped process was running")
                if _fingerprint(staged) != staged_before:
                    changed.append((original, staged, view_policy))
            for original, staged, view_policy in changed:
                write_scoped_output(view_policy, SandboxSupervisor(source), str(original), staged.read_bytes(),
                                    file_mode=stat.S_IMODE(staged.stat().st_mode) & 0o777)
        yield command, tuple(descriptors), commit


async def run_scoped_process(policy: ExecutionPermissions, argv: list[str], cwd: Path,
                             timeout: float, env: dict[str, str] | None = None) -> ProcessResult:
    with scoped_process_command(policy, argv, cwd) as (command, fds, commit):
        process = await asyncio.create_subprocess_exec(*command, pass_fds=fds,
            env=SandboxSupervisor(cwd).clean_environment(env), start_new_session=True,
            stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        try:
            stdout, stderr = await asyncio.wait_for(process.communicate(), timeout)
        except BaseException:
            if process.returncode is None:
                os.killpg(process.pid, signal.SIGKILL)
                await process.wait()
            raise
        if process.returncode == 0:
            commit()
    return ProcessResult(process.returncode, stdout.decode('utf8', errors='replace'), stderr.decode('utf8', errors='replace'))
