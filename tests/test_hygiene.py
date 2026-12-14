import ast
import os
import re

import pytest

SRC = os.path.join(os.path.dirname(__file__), "..", "transforms-python", "src", "myproject")


def py_files():
    out = []
    for root, _, names in os.walk(SRC):
        for n in names:
            if n.endswith(".py") and n != "__init__.py":
                out.append(os.path.join(root, n))
    return sorted(out)


def read(path):
    with open(path, encoding="utf-8") as fh:
        return fh.read()


@pytest.mark.parametrize("path", py_files(), ids=lambda p: os.path.relpath(p, SRC))
def test_file_is_tidy(path):
    text = read(path)
    for no, line in enumerate(text.split("\n"), 1):
        assert len(line) <= 100, f"{path}:{no} longer than 100 characters"
        assert line == line.rstrip(), f"{path}:{no} trailing whitespace"
        assert "\t" not in line, f"{path}:{no} tab character"
    assert text.endswith("\n") and not text.endswith("\n\n"), f"{path}: bad file ending"
    assert not re.search(r"\b(TODO|FIXME|XXX)\b", text), f"{path}: unfinished marker"
    assert "print(" not in text, f"{path}: print instead of proper error handling"


@pytest.mark.parametrize("path", py_files(), ids=lambda p: os.path.relpath(p, SRC))
def test_module_explains_itself_and_has_no_dead_imports(path):
    tree = ast.parse(read(path))
    doc = ast.get_docstring(tree)
    assert doc and len(doc) >= 60, f"{path}: module docstring missing or too short"
    imported = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for a in node.names:
                imported[(a.asname or a.name).split(".")[0]] = node.lineno
        elif isinstance(node, ast.ImportFrom):
            for a in node.names:
                imported[a.asname or a.name] = node.lineno
    used = {n.id for n in ast.walk(tree) if isinstance(n, ast.Name)}
    unused = sorted(k for k in imported if k not in used)
    assert not unused, f"{path}: unused imports {unused}"


@pytest.mark.parametrize("path", py_files(), ids=lambda p: os.path.relpath(p, SRC))
def test_every_long_function_is_explained(path):
    text = read(path)
    lines = text.split("\n")
    tree = ast.parse(text)
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.end_lineno - node.lineno >= 8:
            body = lines[node.lineno - 1:node.end_lineno]
            has_doc = ast.get_docstring(node) is not None
            comments = sum(1 for ln in body if ln.strip().startswith("#") or "  # " in ln)
            assert has_doc or comments >= 2, f"{path}: {node.name} has neither docstring nor comments"
