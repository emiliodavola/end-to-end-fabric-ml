"""Check the repository against AGENTS.md rules 8-9 and 15.

Rule 8 requires a docstring for every module, class and function (public or
private), including ``Args`` and ``Returns`` sections when applicable. Rule 9
requires type annotations for every assigned name and every function return.
Rule 15 requires Fabric notebooks to be minimal entrypoints: parameters,
imports, configuration and top-level calls, with no function or class
definitions.

The checker parses Python source with :mod:`ast` and reports violations as
``path:line: message``. It covers ``scripts/``, ``src/``, ``tests/``, ``app/``
and Fabric notebook definitions (``fabric/**/notebook-content.py``).

Fabric notebook definitions are checked for annotated top-level assignments
and rejected if they declare any function, async function or class. Function
signature/docstring checks apply to regular Python modules. Lambda parameters
cannot carry annotations in Python syntax and are out of scope.
"""

from __future__ import annotations

import argparse
import ast
import re
import sys
from pathlib import Path

ROOT: Path = Path(__file__).resolve().parents[1]
SOURCE_DIRS: tuple[str, ...] = ("scripts", "src", "tests", "app")
NOTEBOOK_DIR: str = "fabric"
ARGS_PATTERN: re.Pattern[str] = re.compile(r"(?m)^Args:\s*$")
RETURNS_PATTERN: re.Pattern[str] = re.compile(r"(?m)^Returns:\s*$")
SCOPE_NODES: tuple[type[ast.AST], ...] = (
    ast.Module,
    ast.ClassDef,
    ast.FunctionDef,
    ast.AsyncFunctionDef,
)
IGNORED_PARAMS: frozenset[str] = frozenset({"self", "cls"})


def _iter_python_files(root: Path) -> list[Path]:
    """Return the Python files and notebook definitions covered by the check.

    Args:
        root: Repository root.

    Returns:
        Sorted absolute paths.
    """
    files: list[Path] = []
    for directory in SOURCE_DIRS:
        base: Path = root / directory
        if base.is_dir():
            files.extend(sorted(base.rglob("*.py")))
    notebook_base: Path = root / NOTEBOOK_DIR
    if notebook_base.is_dir():
        files.extend(sorted(notebook_base.rglob("notebook-content.py")))
    return files


def _is_notebook(path: Path) -> bool:
    """Return whether a path is a Fabric notebook definition.

    Args:
        path: Candidate path.

    Returns:
        ``True`` for ``fabric/**/notebook-content.py``.
    """
    return path.name == "notebook-content.py" and NOTEBOOK_DIR in path.parts


def _target_names(target: ast.expr) -> list[ast.Name]:
    """Collect every ``Name`` bound by an assignment target.

    Args:
        target: Assignment target node.

    Returns:
        Name targets, including names nested inside tuple/list unpacking.
    """
    names: list[ast.Name] = []
    if isinstance(target, ast.Name):
        return [target]
    if isinstance(target, (ast.Tuple, ast.List)):
        for element in target.elts:
            names.extend(_target_names(element))
    return names


def _direct_nodes(scope: ast.AST) -> list[ast.AST]:
    """Return nodes in a scope without descending into nested scopes.

    Args:
        scope: Module, class or function scope.

    Returns:
        Nodes belonging directly to the scope.
    """
    nodes: list[ast.AST] = []
    stack: list[ast.AST] = list(ast.iter_child_nodes(scope))
    while stack:
        node: ast.AST = stack.pop()
        if isinstance(node, SCOPE_NODES):
            continue
        nodes.append(node)
        if isinstance(node, ast.Lambda):
            continue
        stack.extend(ast.iter_child_nodes(node))
    return nodes


def _is_none_annotation(node: ast.expr | None) -> bool:
    """Return whether a return annotation is ``None``.

    Args:
        node: Return annotation expression.

    Returns:
        ``True`` for an explicit ``None`` annotation.
    """
    if node is None:
        return False
    if isinstance(node, ast.Constant) and node.value is None:
        return True
    return isinstance(node, ast.Name) and node.id == "None"


def _function_params(node: ast.FunctionDef | ast.AsyncFunctionDef) -> list[ast.arg]:
    """Return the parameters that need documentation and annotations.

    Args:
        node: Function definition.

    Returns:
        Parameters excluding ``self`` and ``cls``.
    """
    params: list[ast.arg] = [
        *node.args.posonlyargs,
        *node.args.args,
        *node.args.kwonlyargs,
    ]
    if node.args.vararg is not None:
        params.append(node.args.vararg)
    if node.args.kwarg is not None:
        params.append(node.args.kwarg)
    return [param for param in params if param.arg not in IGNORED_PARAMS]


def _check_function(
    node: ast.FunctionDef | ast.AsyncFunctionDef,
    relative: str,
    errors: list[str],
) -> None:
    """Record docstring and signature violations for one function.

    Args:
        node: Function definition to inspect.
        relative: Repository-relative path for messages.
        errors: Output list of violations.
    """
    line: int = node.lineno
    doc: str = ast.get_docstring(node) or ""
    params: list[ast.arg] = _function_params(node)
    if not doc:
        errors.append(f"{relative}:{line}: function {node.name} has no docstring")
    if params and not ARGS_PATTERN.search(doc):
        errors.append(f"{relative}:{line}: function {node.name} docstring lacks Args section")
    returns_value: bool = node.returns is not None and not _is_none_annotation(node.returns)
    if (
        returns_value
        and node.name not in {"__init__", "__set_name__"}
        and not RETURNS_PATTERN.search(doc)
    ):
        errors.append(f"{relative}:{line}: function {node.name} docstring lacks Returns section")
    if node.returns is None:
        errors.append(f"{relative}:{line}: function {node.name} has no return annotation")
    for param in params:
        if param.annotation is None:
            errors.append(
                f"{relative}:{param.lineno}: parameter {param.arg} of {node.name} "
                "has no type annotation"
            )


def _check_assignments(
    scope: ast.AST,
    relative: str,
    errors: list[str],
    *,
    check_locals: bool,
) -> None:
    """Record unannotated assignment targets in one scope.

    Args:
        scope: Module, class or function scope.
        relative: Repository-relative path for messages.
        errors: Output list of violations.
        check_locals: Whether to check function-local assignments.
    """
    nodes: list[ast.AST] = _direct_nodes(scope)
    if isinstance(scope, ast.ClassDef) and any(
        isinstance(base, ast.Name) and base.id.endswith("Enum") for base in scope.bases
    ):
        return
    annotated: set[str] = {
        node.target.id
        for node in nodes
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name)
    }
    for node in nodes:
        if not isinstance(node, ast.Assign):
            continue
        if not check_locals and isinstance(scope, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        for target in node.targets:
            for name in _target_names(target):
                if name.id not in annotated:
                    errors.append(
                        f"{relative}:{node.lineno}: assigned name {name.id} has no type annotation"
                    )


def check_file(path: Path, root: Path = ROOT) -> list[str]:
    """Check one Python file and return its violation messages.

    Args:
        path: Python file to inspect.
        root: Repository root used to build relative paths.

    Returns:
        Violations as ``path:line: message`` strings.
    """
    errors: list[str] = []
    relative: str = str(path.resolve().relative_to(root.resolve())).replace("\\", "/")
    try:
        tree: ast.Module = ast.parse(path.read_text(encoding="utf-8"), filename=relative)
    except SyntaxError as exc:
        return [f"{relative}:{exc.lineno or 1}: syntax error: {exc.msg}"]
    notebook: bool = _is_notebook(path)
    if notebook:
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                errors.append(
                    f"{relative}:{node.lineno}: notebook must not define function {node.name}"
                )
            elif isinstance(node, ast.ClassDef):
                errors.append(
                    f"{relative}:{node.lineno}: notebook must not define class {node.name}"
                )
            if isinstance(node, SCOPE_NODES):
                _check_assignments(node, relative, errors, check_locals=False)
        return sorted(errors)
    if not ast.get_docstring(tree):
        errors.append(f"{relative}:1: module has no docstring")
    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef):
            if not ast.get_docstring(node):
                errors.append(f"{relative}:{node.lineno}: class {node.name} has no docstring")
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            _check_function(node, relative, errors)
        if isinstance(node, SCOPE_NODES):
            _check_assignments(node, relative, errors, check_locals=True)
    return errors


def check_repository(root: Path = ROOT) -> list[str]:
    """Check every covered file in a repository.

    Args:
        root: Repository root.

    Returns:
        Sorted violation messages.
    """
    errors: list[str] = []
    for path in _iter_python_files(root):
        errors.extend(check_file(path, root))
    return sorted(errors)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse checker arguments.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        Parsed arguments.
    """
    parser: argparse.ArgumentParser = argparse.ArgumentParser(
        description="Check AGENTS.md rules 8-9 docstrings/annotations and rule 15 notebooks."
    )
    parser.add_argument(
        "paths",
        nargs="*",
        help="Optional repository-relative paths to check instead of the full repository.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Run the conventions check.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        ``0`` when clean, ``1`` when violations are found.
    """
    args: argparse.Namespace = parse_args(argv)
    requested: list[str] = list(args.paths)
    errors: list[str] = []
    if requested:
        for raw in requested:
            target: Path = (ROOT / raw).resolve()
            if target.is_dir():
                for path in sorted(target.rglob("*.py")):
                    errors.extend(check_file(path, ROOT))
            else:
                errors.extend(check_file(target, ROOT))
        errors.sort()
    else:
        errors = check_repository()
    for error in errors:
        print(error)
    if errors:
        print(f"{len(errors)} convention violation(s) found", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
