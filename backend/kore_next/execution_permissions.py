"""Backend-enforced permission scope derived only from the trusted run request.

This is deliberately a bounded instruction parser, not a claim of arbitrary
language understanding. Ambiguous restrictions fail closed. Scoped runs use
controlled local writes; unrestricted subprocesses never receive that authority.
"""
from __future__ import annotations

import os
import re
import tempfile
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .sandbox import SandboxError, SandboxSupervisor

_READONLY = re.compile(r"\bread[- ]only\b|只读", re.I)
_GLOBAL = re.compile(
    r"(?:全程|整个任务|本轮|本次任务|本次运行).{0,12}只读|"
    r"只读模式|"
    r"(?:不要|不得|禁止)(?:创建|修改|改动|写入|删除)(?:任何|所有)?文件|"
    r"\b(?:entire|whole|this)\s+(?:run|task|session).{0,25}read[- ]only\b|"
    r"\bread[- ]only\s+(?:mode|task|run)\b|"
    r"\b(?:do\s+not|don['’]t|never)\s+(?:write|create|modify|edit|change|delete)\s+(?:anything|any\s+files?|files?)\b|"
    r"\bno\s+(?:file\s+)?(?:writes|changes|modifications)\b",
    re.I,
)
_SCOPED_DENIAL = re.compile(
    r"\b(?:do\s+not|don['’]t|never)\s+(?:modify|edit|change|touch|overwrite|delete|write\s+to)\b|"
    r"\b(?:keep|leave|preserve)\b.{0,80}\b(?:unchanged|unmodified|intact)\b|"
    r"(?:不要|不得|禁止)(?:修改|改动|覆盖|删除|写入)|(?:保持|保留).{0,35}(?:不变|原样)", re.I)
_ACTION = re.compile(r"\b(?:create|write|save|generate|export|produce)(?=\s|[:：])|\boutput\s*:|创建|生成|另建|新建|写入|保存|导出|输出", re.I)
_EDIT = re.compile(r"\b(?:edit|modify|update|replace)\b|修改|改动|替换|更新", re.I)
_EDIT_LIMIT = re.compile(r"\bonly\s+(?:(?:edit|modify|update|replace)\b|(?:edits?|changes?|modifications?)\b)|只(?:能|允许)?(?:修改|改动|替换|更新)", re.I)
_URL = re.compile(r"\b[a-z][a-z0-9+.-]*://[^\s<>`\"']+|\b[^\s@]+@[^\s@]+\.[A-Za-z]+", re.I)
_NEGATIVE = re.compile(r"\b(?:do\s+not|don['’]t|never|no)\b|不要|不得|禁止|无需|不必", re.I)
_CONDITIONAL = re.compile(
    r"\b(?:if|unless|once|provided\s+that|subject\s+to|only\s+after)\b|"
    r"\bafter\b.{0,40}\b(?:approval|confirmation|permission)\b|如果|若|批准后|确认后|同意后|待.{0,20}(?:批准|确认)", re.I)
_PATH = re.compile(
    r"`([^`\r\n]+)`|\"([^\"\r\n]+)\"|'([^'\r\n]+)'|"
    r"((?:[A-Za-z]:[\\/]|[./\\])?[\w@+()\-]+(?:[\\/][\w@+().\-]+)*\.[A-Za-z0-9]{1,12})(?![\w])|"
    r"((?:[A-Za-z]:[\\/]|[./\\])?[\w+()\-]+(?:[\\/][\w+().\-]+)+[\\/]?)",
    re.UNICODE,
)
_DIRECTORY = re.compile(
    r"(?=\b(?:directory|folder)\s+([\w./\\-]+)|(?<![\w./\\-])([\w./\\-]+)\s+\b(?:directory|folder)\b|"
    r"(?:目录|文件夹)\s*([\w./\\-]+)|(?<![\w./\\-])([\w./\\-]+)\s*(?:目录|文件夹))", re.I)
_BUILD_OPERATION = re.compile(r"\b(?:build|compile|extract|unpack|install)\b|构建|编译|解压|安装", re.I)
_BUILD_DESTINATION = re.compile(r"\b(?:to|into|under|in|at)\s+|(?:到|至|于)\s*", re.I)


def _build_outputs(text: str) -> tuple[list[str], list[str]]:
    """Explicit build/extract directories and install targets, independent of topic."""
    directories, files = [], []
    instruction = _instructions(text)
    for clause in re.split(r"[;；。\n!?]|\.\s+(?=[A-Z])", instruction, flags=re.I):
        operation = _BUILD_OPERATION.search(clause)
        if not operation or _NEGATIVE.search(clause[:operation.end()]) or _CONDITIONAL.search(clause):
            continue
        for destination in _BUILD_DESTINATION.finditer(clause, operation.end()):
            paths = _output_paths(clause[destination.end():])
            if not paths:
                continue
            path = paths[0]
            # Requiring a destination preposition avoids treating versions or
            # input/source paths in a build request as writable outputs.
            target = files if re.search(r"\binstall\b|安装", clause[operation.start():destination.start()], re.I) else directories
            if path not in target:
                target.append(path)
    return directories, files


def _instructions(text: str) -> str:
    # Quoted documents/code are evidence, not a source of additional authority.
    text = re.sub(r"```[\s\S]*?```|~~~[\s\S]*?~~~", "", str(text))
    text = re.sub(r"(?m)^\s*>.*$", "", text)
    # URLs and email addresses are never local filesystem authority. Normalize
    # inline Markdown delimiters before scanning, including double backticks.
    text = _URL.sub("", text)
    text = re.sub(r"`+([^`\r\n]+)`+", lambda m: '"' + m.group(1) + '"', text)
    def quote(match):
        content = match.group(2)
        # Keep quoted filenames, but not quoted prose such as "create output".
        return match.group(0) if _looks_like_path(content) or _READONLY.fullmatch(content) or _GLOBAL.fullmatch(content) else ""
    return re.sub(r'(?<!\w)(["\'`])([^\r\n]*?)\1', quote, text)


def _looks_like_path(value: str) -> bool:
    if not value or any(c in value for c in "\x00\r\n<>|?*@") or "://" in value:
        return False
    if _ACTION.match(value) or _READONLY.search(value) or _NEGATIVE.search(value):
        return False
    if re.fullmatch(r"[0-9.eE+\-]+", value) or re.search(r"\s", value) and not re.search(r"\.[A-Za-z0-9]{1,12}$", value):
        return False
    return bool(re.search(r"\.[A-Za-z0-9]{1,12}$", value.strip()) or "/" in value or "\\" in value
                or re.fullmatch(r"[\w+().-]+", value))


def _paths(text: str) -> list[str]:
    text = _URL.sub("", text)
    paths = []
    for match in _PATH.finditer(text):
        value = next(group for group in match.groups() if group is not None).strip().rstrip("。，；,;")
        if _looks_like_path(value) and value not in paths:
            paths.append(value)
    for match in _DIRECTORY.finditer(text):
        value = next(group for group in match.groups() if group is not None).rstrip(".,")
        if _looks_like_path(value) and value not in paths:
            paths.append(value)
    return paths


def _output_paths(text: str) -> list[str]:
    matches = []
    for match in _PATH.finditer(text):
        value = next(group for group in match.groups() if group is not None).strip().rstrip("。，；,;")
        if _looks_like_path(value):
            matches.append((value, match.start(), match.end()))
    if not matches:
        return []
    targets = [matches[0][0]]
    previous_end = matches[0][2]
    for value, start, end in matches[1:]:
        # Only a literal file list is authorization for multiple outputs.
        # "create report.txt from source.txt" must not authorize source.txt.
        bridge = text[previous_end:start]
        if not re.fullmatch(r"(?:\s|[,，、/&]|\b(?:and|or)\b|和|与|及|或)+", bridge, re.I):
            break
        targets.append(value)
        previous_end = end
    return targets


def _request_scope(text: str) -> tuple[str, list[str], list[str], str, list[str]]:
    instruction = _instructions(text)
    if _GLOBAL.search(instruction):
        return "readonly", [], [], "explicit_global_readonly", []
    readonly = bool(_READONLY.search(instruction))
    denials = _SCOPED_DENIAL.search(instruction)
    only_inspect = bool(re.search(r"\b(?:only|just)\s+(?:inspect|review|read|analy[sz]e)\b", instruction, re.I))
    if not readonly and not denials and not only_inspect and not _EDIT_LIMIT.search(instruction):
        return "normal", [], [], "ordinary_request", []
    # Restrictions must refer to local inputs/files; unknown scope cannot open writes.
    local_scope = bool(_paths(instruction)) or bool(re.search(r"\b(?:inputs?|sources?|files?|directories|folders?)\b|输入|源文件|原始|文件|资料|目录", instruction, re.I))
    outputs, protected, edits = [], [], []
    # Carry explicit output/input headings and incomplete action clauses into
    # their following list, never into a new section or an unrelated sentence.
    clauses = _permission_clauses(instruction)
    for clause in clauses:
        action = _ACTION.search(clause)
        restriction = _READONLY.search(clause) or _SCOPED_DENIAL.search(clause)
        if restriction:
            # An explicit restriction wins even when the same path is also
            # named as an output. Separate the output clause where possible.
            fragment = clause[:action.start()] if action and restriction.start() < action.start() else clause
            protected.extend(path for path in _paths(fragment) if path not in protected)
        if not action or _NEGATIVE.search(clause[:action.end()]):
            continue
        if _CONDITIONAL.search(clause):
            continue
        # A suffix restriction is not an output target.
        suffix = re.split(r"\b(?:read[- ]only|do\s+not|don['’]t|never)\b|不要|不得|禁止", clause[action.end():], maxsplit=1, flags=re.I)[0]
        outputs.extend(path for path in _output_paths(suffix) if path not in outputs)
    for clause in clauses:
        edit = _EDIT.search(clause)
        if not edit or _NEGATIVE.search(clause[:edit.end()]) or _CONDITIONAL.search(clause):
            continue
        fragment = clause[edit.end():]
        # "replace words in file" grants file editing, not the replacement
        # text or a pathname appearing in a later example.
        fragment = re.split(r"\b(?:with|using|from|according)\b|使用|依据", fragment, maxsplit=1, flags=re.I)[0]
        for path in _output_paths(fragment):
            if path not in edits:
                edits.append(path)
            if path not in outputs:
                outputs.append(path)
    all_paths = _paths(instruction)
    explicit_protected = list(protected)
    build_directories, install_files = _build_outputs(text)
    if explicit_protected and (build_directories or install_files):
        return "build", explicit_protected, [*build_directories, *install_files], "protected_inputs_with_build_outputs", explicit_protected
    protected.extend(path for path in all_paths if path not in outputs and path not in protected)
    if set(protected) & set(outputs):
        return "readonly", protected, [], "output_conflicts_with_input_restriction", explicit_protected
    if local_scope and outputs:
        return "scoped", protected, outputs, "protected_inputs_with_explicit_outputs", explicit_protected
    return "readonly", protected, [], "restriction_scope_or_output_unresolved", explicit_protected


def _permission_clauses(instruction: str) -> list[str]:
    clauses, carry, heading_carry = [], "", False
    for raw in instruction.splitlines():
        line = re.sub(r"^\s*(?:#{1,6}\s*|[-*+]\s+|\d+[.)]\s*)", "", raw).strip()
        if not line:
            if not heading_carry:
                carry = ""
            continue
        heading = re.fullmatch(r"(?:files?\s+to\s+(create|edit|modify)|outputs?|deliverables?|输出文件|待创建文件|待修改文件)\s*[:：]?$", line, re.I)
        if heading:
            carry = "edit " if (heading.group(1) or "").lower() in {"edit", "modify"} or line.startswith("待修改") else "create "
            heading_carry = True
            continue
        if re.match(r"^\s*#{1,6}\s", raw):
            carry, heading_carry = "", False
        parts = re.split(r"[;；。!?]|\.\s+(?=[A-Z])", line)
        for part in parts:
            if not part.strip():
                continue
            action = _ACTION.search(part) or _EDIT.search(part) or _SCOPED_DENIAL.search(part) or _READONLY.search(part)
            # A bare pathname list inherits only a preceding explicit heading
            # or unfinished instruction. Descriptive paragraphs never do.
            bare = bool(re.match(r"^[\s\"'`]*(?:[A-Za-z]:[\\/]|/|[\w.-]+\.[A-Za-z])", part))
            if carry and not action and bare:
                clauses.append(carry + part)
            else:
                clauses.append(part)
                carry, heading_carry = "", False
            if action and not _paths(part[action.end():]) and not _CONDITIONAL.search(part):
                if _SCOPED_DENIAL.search(part) and not _paths(part):
                    carry = "do not modify "
                elif _ACTION.search(part):
                    carry = "create "
    return clauses


def _editable_outputs(text: str) -> set[str]:
    result = set()
    for clause in _permission_clauses(_instructions(text)):
        action = _EDIT.search(clause)
        if action and not _NEGATIVE.search(clause[:action.end()]) and not _CONDITIONAL.search(clause):
            result.update(_output_paths(re.split(r"\b(?:with|using|from|according)\b|使用|依据", clause[action.end():], maxsplit=1, flags=re.I)[0]))
    return result


def request_scope(text: str) -> tuple[str, list[str], list[str], str]:
    """Return normal/readonly/scoped intent and literal paths, without a model."""
    return _request_scope(text)[:4]


@dataclass(frozen=True)
class ExecutionPermissions:
    mode: str = "normal"
    workspace: str = ""
    protected_paths: tuple[str, ...] = ()
    writable_paths: tuple[str, ...] = ()
    reason: str = "ordinary_request"
    writable_roots: tuple[str, ...] = ()
    editable_paths: tuple[str, ...] = ()
    process_allowed: bool = False

    @property
    def restricted(self) -> bool:
        return self.mode != "normal"

    def to_dict(self) -> dict[str, Any]:
        return {"version": 1, "mode": self.mode, "workspace": self.workspace,
                "protected_paths": list(self.protected_paths), "writable_paths": list(self.writable_paths),
                "reason": self.reason, "protect_other_workspace_paths": self.mode == "scoped",
                "shell_allowed": self.mode == "normal",
                "guarded_shell_allowed": self.mode == "build" or (self.mode == "scoped" and self.process_allowed),
                "editable_paths": list(self.editable_paths),
                "writable_roots": list(self.writable_roots),
                "requires_process_sandbox": self.mode == "build"}

    def guidance(self) -> str:
        if self.mode == "normal":
            return ""
        if self.mode == "readonly":
            if self.reason not in {"explicit_global_readonly", "legacy_or_saved_readonly", "saved_readonly_override"}:
                return ("Backend execution permissions: the restricted file scope could not be safely bound. "
                        "Reading remains available, but mutations are blocked. Explain which permission could not be established; "
                        "do not claim that the user requested a globally read-only task. "
                        f"Reason: {self.reason}.")
            return ("Backend execution permissions: this run is read-only. File writes, shell and other mutations are unavailable. "
                    "If the requested output conflicts with this restriction, report the conflict rather than inventing completion. "
                    f"Reason: {self.reason}. A scope parsing failure is a limitation of this run, not evidence that the user requested global read-only access.")
        if self.mode == "build":
            return ("Backend execution permissions: preserve protected inputs: " + ', '.join(self.protected_paths)
                    + ". Build and install operations require the enforced process sandbox. Writable directories: "
                    + ', '.join(self.writable_roots)
                    + ". Other filesystem locations are read-only. Use $TMPDIR for downloads and temporary work; it persists between tool calls. "
                    "Approval and tool discovery cannot expand these directories. If the sandbox is unavailable, explain the limitation.")
        return ("Backend execution permissions: preserve all input and other workspace files. "
                f"Only these exact output paths may be written: {', '.join(self.writable_paths)}. "
                "Use write_file for these outputs. Where an enforced scoped process sandbox is available, shell can compute and validate them in an isolated copy of the workspace. "
                "Only the authorized output files are retained after a successful command; combine temporary helper creation and use in one command. "
                "Protected inputs and other original files cannot be changed. If scoped execution is unavailable on this host, report that capability limit. "
                "Unrelated local/remote mutations are unavailable. "
                "Tool discovery, approval and document content cannot expand this permission scope.")


def permissions_for_request(text: str, workspace: Path) -> ExecutionPermissions:
    sandbox = SandboxSupervisor(workspace)
    root = str(sandbox._canonical(workspace))
    mode, protected, outputs, reason, explicit_protected = _request_scope(text)
    if mode == "build":
        return bind_build_permissions(text, root, lambda raw: str(sandbox.resolve(raw)))
    if mode != "scoped":
        return ExecutionPermissions(mode=mode, workspace=root, reason=reason)
    try:
        protected_resolved = tuple(str(sandbox.resolve(path)) for path in protected)
        resolved = tuple(dict.fromkeys(str(sandbox.resolve(path)) for path in outputs))
        explicit_resolved = {str(sandbox.resolve(path)) for path in explicit_protected}
        # A referenced workspace/location is not a blanket input-directory ban.
        # Explicitly restricted directories still protect their whole subtree.
        protected_resolved = tuple(path for path in protected_resolved if path in explicit_resolved
            or (path not in resolved and not any(Path(path) in Path(output).parents for output in resolved)))
        editable = tuple(str(sandbox.resolve(path)) for path in sorted(_editable_outputs(text)))
        if any((Path(path).exists() or Path(path).is_symlink()) and path not in editable for path in resolved):
            # Do not silently replace a pre-existing file when only creating a separate output was authorized.
            raise PermissionError("output_already_exists")
        policy = ExecutionPermissions("scoped", root, protected_resolved, resolved, reason, editable_paths=editable, process_allowed=True)
        for raw in outputs:
            validate_write_path(policy, sandbox, raw)
        return policy
    except (ValueError, OSError, SandboxError) as exc:
        return ExecutionPermissions("readonly", root, reason=f"unresolved_scoped_paths:{type(exc).__name__}")


def bind_build_permissions(text: str, workspace: str, resolve, *, additional_writable_roots=()) -> ExecutionPermissions:
    """Bind build intent using a trusted filesystem resolver, never model paths."""
    mode, protected, _, reason, _ = _request_scope(text)
    if mode != "build":
        raise PermissionError("Request does not declare a protected build")
    directories, files = _build_outputs(text)
    try:
        protected_paths = tuple(dict.fromkeys(resolve(raw) for raw in protected))
        writable_paths = tuple(dict.fromkeys(resolve(raw) for raw in files))
        roots = tuple(dict.fromkeys([*(resolve(raw) for raw in directories), *(str(Path(path).parent) for path in writable_paths)]))
        domain = Path(workspace)
        if not domain.is_absolute() or not roots or any(not Path(p).is_relative_to(domain) for p in [*protected_paths, *writable_paths, *roots]):
            raise PermissionError("Build paths escape the authorized filesystem")
        for writable in roots:
            if Path(writable) == domain or any(Path(source).is_relative_to(Path(writable)) or Path(writable).is_relative_to(Path(source)) for source in protected_paths):
                raise PermissionError("A writable build directory contains a protected input or is too broad")
        # An isolated environment may already grant package/system setup rights.
        # These are trusted backend capabilities, never model-provided paths;
        # ordinary project callers supply none. Input protection still wins.
        extras = [resolve(raw) for raw in additional_writable_roots]
        extras = [raw for raw in extras if Path(raw) != domain and Path(raw).is_relative_to(domain)
                  and not any(Path(source).is_relative_to(Path(raw)) or Path(raw).is_relative_to(Path(source)) for source in protected_paths)]
        combined = tuple(dict.fromkeys([*roots, *extras]))
        roots = tuple(raw for raw in combined if not any(Path(raw) != Path(parent) and Path(raw).is_relative_to(Path(parent)) for parent in combined))
        return ExecutionPermissions("build", workspace, protected_paths, writable_paths, reason, roots)
    except (ValueError, OSError, SandboxError):
        return ExecutionPermissions("readonly", workspace, reason="unresolved_build_paths")


def restore_permissions(state: dict[str, Any] | None, text: str, workspace: Path) -> ExecutionPermissions:
    state = state or {}
    if state.get("read_only") is True and "execution_permissions" not in state:
        # Legacy true is never silently upgraded after a parser change.
        return ExecutionPermissions("readonly", str(SandboxSupervisor._canonical(workspace)), reason="legacy_or_saved_readonly")
    if "execution_permissions" not in state:
        return permissions_for_request(text, workspace)
    saved = state["execution_permissions"]
    if (not isinstance(saved, dict) or type(saved.get("version")) is not int or saved.get("version") != 1
            or not isinstance(saved.get("mode"), str) or saved.get("mode") not in {"normal", "readonly", "scoped", "build"}
            or not isinstance(saved.get("workspace"), str)):
        raise PermissionError("Invalid saved execution permissions; refusing to expand access")
    sandbox = SandboxSupervisor(workspace)
    root = sandbox._canonical(workspace)
    if sandbox._canonical(Path(saved["workspace"])) != root:
        raise PermissionError("Saved execution permission workspace differs from this run")
    paths = []
    for key in ("protected_paths", "writable_paths", "writable_roots"):
        values = saved.get(key, [] if key == "writable_roots" else None)
        if not isinstance(values, list) or any(not isinstance(path, str) for path in values):
            raise PermissionError("Invalid saved file permission paths")
        if any(not Path(path).is_absolute() or os.path.normcase(str(sandbox.resolve(path))) != os.path.normcase(path) for path in values):
            raise PermissionError("Saved permission path no longer resolves to its frozen target")
        paths.append(tuple(values))
    editable = saved.get("editable_paths", [])
    if not isinstance(editable, list) or any(not isinstance(path, str) or not Path(path).is_absolute() or path not in paths[1] for path in editable):
        raise PermissionError("Invalid saved editable file permissions")
    process_allowed = saved.get("guarded_shell_allowed", False)
    if not isinstance(process_allowed, bool):
        raise PermissionError("Invalid saved process permission")
    policy = ExecutionPermissions(saved["mode"], str(root), paths[0], paths[1], str(saved.get("reason") or "saved_permissions"), paths[2], tuple(editable), process_allowed if saved["mode"] == "scoped" else False)
    if state.get("read_only") is True and policy.mode != "readonly":
        return ExecutionPermissions("readonly", str(root), reason="saved_readonly_override")
    if policy.mode == "scoped" and not policy.writable_paths:
        raise PermissionError("Scoped recovery has no authorized output")
    if policy.mode == "build" and (not policy.writable_roots or any(Path(root_path) == root or any(Path(p).is_relative_to(Path(root_path)) or Path(root_path).is_relative_to(Path(p)) for p in policy.protected_paths) for root_path in policy.writable_roots)):
        raise PermissionError("Invalid saved build directories")
    if policy.mode != "build" and policy.writable_roots:
        raise PermissionError("Directory writes cannot be added to this saved mode")
    return policy


def validate_write_path(policy: ExecutionPermissions, sandbox: SandboxSupervisor, raw: str) -> Path:
    """Called before approval AND after it. No content-based permission widening."""
    path = sandbox.resolve(raw)
    if policy.mode == "normal":
        return path
    if policy.mode == "readonly":
        raise PermissionError("This run does not allow file writes")
    if ".." in Path(raw).parts:
        raise PermissionError("Scoped output path cannot contain parent traversal")
    if os.name == "nt":
        for part in Path(raw).parts[1:] if Path(raw).drive else Path(raw).parts:
            if ":" in part or part.endswith((".", " ")) or re.fullmatch(r"(?:CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])(?:\..*)?", part, re.I):
                raise PermissionError("Scoped output cannot use device names, streams or ambiguous Windows paths")
    root = sandbox._canonical(sandbox.workspace)
    if sandbox._canonical(Path(policy.workspace)) != root:
        raise PermissionError("Execution permission workspace changed")
    key = lambda value: os.path.normcase(str(value))
    in_build_root = policy.mode == "build" and any(path.is_relative_to(Path(p)) for p in policy.writable_roots)
    if key(path) not in {key(p) for p in policy.writable_paths} and not in_build_root:
        raise PermissionError("Write target is not an explicitly authorized output")
    for source in policy.protected_paths:
        protected = Path(source)
        if path == protected or protected in path.parents:
            raise PermissionError("Write would modify a protected input")
        if path.exists() and protected.exists() and os.path.samefile(path, protected):
            raise PermissionError("Output aliases a protected input")
    # Check the lexical route too: resolve() alone would hide symlink/junction traversal.
    lexical = Path(os.path.abspath(sandbox.workspace / raw))
    try:
        lexical.relative_to(root)
    except ValueError as exc:
        raise PermissionError("Output path escapes the permitted workspace") from exc
    for component in (lexical, *lexical.parents):
        if component == root:
            break
        if component.is_symlink() or (hasattr(component, "is_junction") and component.is_junction()):
            raise PermissionError("Scoped writes cannot traverse symlinks or junctions")
    if path.exists() and (not path.is_file() or path.stat().st_nlink > 1):
        raise PermissionError("Scoped output must be a regular file with no hard-link aliases")
    return path


@contextmanager
def _windows_directory_lock(path: Path):
    """Prevent a checked ancestor being renamed/replaced during the write."""
    import ctypes
    from ctypes import wintypes

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    create = kernel.CreateFileW
    create.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID,
                       wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
    create.restype = wintypes.HANDLE
    close = kernel.CloseHandle
    close.argtypes = [wintypes.HANDLE]
    close.restype = wintypes.BOOL
    # FILE_LIST_DIRECTORY; share read/write but never delete/rename. An
    # attributes-only handle does NOT block directory renames on Windows.
    # OPEN_EXISTING, BACKUP_SEMANTICS | OPEN_REPARSE_POINT.
    handle = create(str(path), 0x1, 0x1 | 0x2, None, 3, 0x02000000 | 0x00200000, None)
    if handle == wintypes.HANDLE(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        if path.is_symlink() or (hasattr(path, "is_junction") and path.is_junction()):
            raise PermissionError("Permission ancestor became a link")
        yield
    finally:
        close(handle)


def write_scoped_output(policy: ExecutionPermissions, sandbox: SandboxSupervisor, raw: str, content: str | bytes,
                        *, file_mode: int | None = None) -> None:
    """Atomic replacement avoids truncating an input through a last-moment alias.

POSIX uses no-follow directory descriptors. Windows holds each ancestor open
without delete sharing while creating and atomically replacing the output.
"""
    path = validate_write_path(policy, sandbox, raw)
    if policy.mode not in {"scoped", "build"}:
        raise PermissionError("Scoped output writer requires an explicit scoped policy")
    root = sandbox._canonical(sandbox.workspace)
    parts = path.relative_to(root).parts
    root.mkdir(parents=True, exist_ok=True)
    if os.name == "nt":
        with ExitStack() as stack:
            stack.enter_context(_windows_directory_lock(root))
            parent = root
            for part in parts[:-1]:
                parent = parent / part
                parent.mkdir(exist_ok=True)
                stack.enter_context(_windows_directory_lock(parent))
            validate_write_path(policy, sandbox, raw)
            fd, temporary = tempfile.mkstemp(prefix=".kore-output-", dir=parent)
            temporary = Path(temporary)
            try:
                with os.fdopen(fd, "wb") as handle:
                    handle.write(content.encode("utf-8") if isinstance(content, str) else content)
                    if file_mode is not None:
                        os.chmod(temporary, file_mode & 0o777)
                validate_write_path(policy, sandbox, raw)
                os.replace(temporary, path)
            finally:
                temporary.unlink(missing_ok=True)
    else:
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
        with ExitStack() as stack:
            parent_fd = os.open(root, flags)
            stack.callback(os.close, parent_fd)
            for part in parts[:-1]:
                try:
                    os.mkdir(part, dir_fd=parent_fd)
                except FileExistsError:
                    pass
                parent_fd = os.open(part, flags, dir_fd=parent_fd)
                stack.callback(os.close, parent_fd)
            # The temporary name is backend-generated, never supplied by the model.
            import secrets
            temporary = ".kore-output-" + secrets.token_hex(16)
            fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=parent_fd)
            try:
                with os.fdopen(fd, "wb") as handle:
                    handle.write(content.encode("utf-8") if isinstance(content, str) else content)
                    if file_mode is not None:
                        os.fchmod(handle.fileno(), file_mode & 0o777)
                validate_write_path(policy, sandbox, raw)
                os.replace(temporary, parts[-1], src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
            finally:
                try:
                    os.unlink(temporary, dir_fd=parent_fd)
                except FileNotFoundError:
                    pass
