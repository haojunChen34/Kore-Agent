"""Enforced build-directory process scope, shared with isolated container adapters.

No command/topic matching decides safety. Linux mount namespaces expose a
read-only filesystem and pinned writable directory mounts. Local runs drop all
capabilities; private containers retain only limited package-setup capabilities.
Nested user namespaces are denied. Unsupported hosts fail closed.
"""
from __future__ import annotations

import asyncio
import ctypes
import os
import shutil
import signal
import sys
import tempfile
from contextlib import ExitStack, contextmanager
from pathlib import Path

from .execution_permissions import ExecutionPermissions
from .sandbox import ProcessResult, SandboxError, SandboxSupervisor


def build_process_available() -> bool:
    return sys.platform == 'linux' and shutil.which('bwrap') is not None


def _private_container_seccomp():
    """Match ordinary container setup capabilities while forbidding namespace escape."""
    lib = ctypes.CDLL('libseccomp.so.2')
    lib.seccomp_init.argtypes = [ctypes.c_uint32]
    lib.seccomp_init.restype = ctypes.c_void_p
    lib.seccomp_syscall_resolve_name.argtypes = [ctypes.c_char_p]
    lib.seccomp_syscall_resolve_name.restype = ctypes.c_int
    lib.seccomp_rule_add.argtypes = [ctypes.c_void_p, ctypes.c_uint32, ctypes.c_int, ctypes.c_uint]
    lib.seccomp_export_bpf.argtypes = [ctypes.c_void_p, ctypes.c_int]
    lib.seccomp_release.argtypes = [ctypes.c_void_p]
    context = lib.seccomp_init(0x7fff0000)
    if not context:
        raise SandboxError('Cannot create process syscall policy')
    result = tempfile.TemporaryFile()
    try:
        denied = ['unshare', 'setns', 'mount', 'umount2', 'pivot_root', 'open_tree', 'move_mount',
                  'fsopen', 'fsconfig', 'fsmount', 'fspick', 'mount_setattr', 'ptrace',
                  'process_vm_readv', 'process_vm_writev', 'bpf', 'userfaultfd', 'perf_event_open']
        for name in denied:
            number = lib.seccomp_syscall_resolve_name(name.encode())
            if number >= 0 and lib.seccomp_rule_add(context, 0x00050001, number, 0):
                raise SandboxError('Cannot enforce syscall restriction')
        # clone3 has pointer-based flags; ENOSYS permits libc's safe clone fallback.
        number = lib.seccomp_syscall_resolve_name(b'clone3')
        if number >= 0 and lib.seccomp_rule_add(context, 0x00050026, number, 0):
            raise SandboxError('Cannot restrict clone3')
        class Compare(ctypes.Structure):
            _fields_ = [('arg', ctypes.c_uint), ('op', ctypes.c_uint), ('mask', ctypes.c_uint64), ('value', ctypes.c_uint64)]
        # A normal fork/thread clone is allowed, a CLONE_NEWUSER clone is not.
        compare = Compare(0, 7, 0x10000000, 0x10000000)
        number = lib.seccomp_syscall_resolve_name(b'clone')
        if number >= 0 and lib.seccomp_rule_add(context, 0x00050001, number, 1, compare):
            raise SandboxError('Cannot restrict user namespace creation')
        if lib.seccomp_export_bpf(context, result.fileno()):
            raise SandboxError('Cannot export process syscall policy')
        result.seek(0)
        return result
    except BaseException:
        result.close()
        raise
    finally:
        lib.seccomp_release(context)


def _directory_fd(root_fd: int, parts: tuple[str, ...], *, create: bool) -> int:
    current = os.dup(root_fd)
    try:
        for part in parts:
            if part in {'', '.', '..'}:
                raise PermissionError('Invalid directory component')
            if create:
                try:
                    os.mkdir(part, 0o755, dir_fd=current)
                except FileExistsError:
                    pass
            child = os.open(part, os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=current)
            os.close(current)
            current = child
        return current
    except BaseException:
        os.close(current)
        raise


@contextmanager
def build_process_command(policy: ExecutionPermissions, argv: list[str], cwd: Path,
                          *, private_root: Path | None = None):
    """Return bwrap argv and directory fds; private_root is trusted adapter input.

    private_root must stay lexical: /proc/PID/root is a namespace magic link and
    resolving it as an ordinary host symlink would select the wrong filesystem.
    """
    if not build_process_available() or policy.mode != 'build' or not argv:
        raise SandboxError('Enforced build sandbox is unavailable')
    namespace = Path(policy.workspace)
    if not namespace.is_absolute() or not Path(cwd).is_relative_to(namespace) or not policy.writable_roots:
        raise PermissionError('Invalid build namespace or cwd')
    for raw in policy.writable_roots:
        root = Path(raw)
        if not root.is_absolute() or '..' in root.parts or root == namespace or not root.is_relative_to(namespace):
            raise PermissionError('Build writable directory is too broad')
        if any(Path(source).is_relative_to(root) or root.is_relative_to(Path(source)) for source in policy.protected_paths):
            raise PermissionError('Writable build mount would expose a protected input')
    with ExitStack() as stack:
        source_root = private_root if private_root is not None else Path('/')
        root_fd = os.open(source_root, os.O_PATH | os.O_DIRECTORY)
        stack.callback(os.close, root_fd)
        descriptors = []
        command = [shutil.which('bwrap'), '--unshare-pid', '--unshare-ipc', '--unshare-uts',
                   '--die-with-parent', '--new-session', '--cap-drop', 'ALL']
        if private_root is None:
            command.extend(['--unshare-user', '--disable-userns'])
        else:
            # This is already an authorized private container environment. Keep
            # only filesystem/package-setup capabilities, never SYS_ADMIN etc.
            for capability in ['CAP_CHOWN', 'CAP_DAC_OVERRIDE', 'CAP_FOWNER', 'CAP_SETUID', 'CAP_SETGID']:
                command.extend(['--cap-add', capability])
            policy_file = stack.enter_context(_private_container_seccomp())
            descriptors.append(policy_file.fileno())
            command.extend(['--seccomp', str(policy_file.fileno())])
        if private_root is not None:
            command.extend(['--ro-bind-fd', str(root_fd), '/'])
            descriptors.append(root_fd)
            # The container's original /proc cannot see this host-launched
            # setup process. Mount our PID namespace proc before later fd binds.
            command.extend(['--proc', '/proc'])
        else:
            # Local tasks can read their workspace and runtime files, not home
            # directories, application databases, Docker sockets or host secrets.
            for runtime in ['/usr', '/bin', '/sbin', '/lib', '/lib64']:
                if Path(runtime).exists():
                    command.extend(['--ro-bind', runtime, runtime])
            for runtime in ['/etc/ld.so.cache', '/etc/resolv.conf', '/etc/hosts', '/etc/nsswitch.conf', '/etc/ssl/certs', '/etc/localtime']:
                if Path(runtime).exists():
                    command.extend(['--ro-bind', str(Path(runtime).resolve()), runtime])
            workspace_fd = _directory_fd(root_fd, namespace.parts[1:], create=False)
            stack.callback(os.close, workspace_fd)
            descriptors.append(workspace_fd)
            command.extend(['--ro-bind-fd', str(workspace_fd), str(namespace)])
        for raw in policy.writable_roots:
            target = Path(raw)
            fd = _directory_fd(root_fd, target.parts[1:], create=True)
            stack.callback(os.close, fd)
            descriptors.append(fd)
            command.extend(['--bind-fd', str(fd), str(target)])
        # Scratch persists between tool calls inside an already-authorized build
        # directory. It is never a writable host /tmp or an extra writable root.
        scratch = Path(policy.writable_roots[0]) / '.kore-build-scratch'
        fd = _directory_fd(root_fd, scratch.parts[1:], create=True)
        stack.callback(os.close, fd)
        command.extend(['--setenv', 'TMPDIR', str(scratch), '--setenv', 'HOME', str(scratch),
                        '--proc', '/proc', '--dev', '/dev', '--chdir', str(cwd), '--', *argv])
        yield command, tuple(descriptors)


async def run_build_process(policy: ExecutionPermissions, argv: list[str], cwd: Path,
                            timeout: float, env: dict[str, str] | None = None) -> ProcessResult:
    with build_process_command(policy, argv, cwd) as (command, fds):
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
    return ProcessResult(process.returncode, stdout.decode('utf8', errors='replace'), stderr.decode('utf8', errors='replace'))
