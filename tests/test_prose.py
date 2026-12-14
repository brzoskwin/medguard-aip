import ast
import io
import os
import re
import tokenize

import pytest

ROOT = os.path.join(os.path.dirname(__file__), "..")
SRC = os.path.join(ROOT, "transforms-python", "src", "myproject")

BANNED = [
    r"\bwhy:", r"\bwhat:", "\u2014", "\u2013", "!",
    r"safety net", r"loudly", r"nobody", r"worst", r"hammer", r"noisy", r"robust", r"seamless",
    r"leverage", r"comprehensive", r"crucial", r"\bensure", r"powerful", r"\bsimply\b",
    r"essentially", r"ultimately", r"importantly", r"in short", r"worth noting",
    r"behind the scenes", r"under the hood", r"ready-made", r"delve", r"honest", r"carefully",
    r"plenty", r"\bjust\b", r"\bplain python\b", r"business meaning", r"audit trail",
    r", not (a|an|the)\b", r"\brather than\b", r"\binstead of\b",
]


def files():
    out = []
    for root, _, names in os.walk(os.path.join(ROOT, "transforms-python")):
        out += [os.path.join(root, n) for n in names if n.endswith(".py")]
    out.append(os.path.join(ROOT, "functions", "src", "index.ts"))
    out.append(os.path.join(ROOT, "README.md"))
    return sorted(out)


def prose(path):
    """Comments and docstrings only, so identifiers and string literals are not flagged."""
    with open(path, encoding="utf-8") as fh:
        text = fh.read()
    if path.endswith(".md"):
        return text
    if path.endswith(".ts"):
        return "\n".join(l.split("//", 1)[1] for l in text.split("\n") if "//" in l)
    parts = [t.string for t in tokenize.generate_tokens(io.StringIO(text).readline) if t.type == tokenize.COMMENT]
    for node in ast.walk(ast.parse(text)):
        if isinstance(node, (ast.Module, ast.FunctionDef, ast.ClassDef)):
            doc = ast.get_docstring(node)
            if doc:
                parts.append(doc)
    return "\n".join(parts)


@pytest.mark.parametrize("path", files(), ids=lambda p: os.path.relpath(p, ROOT))
def test_comments_read_like_a_person_wrote_them(path):
    text = prose(path)
    for pattern in BANNED:
        m = re.search(pattern, text, re.IGNORECASE)
        assert not m, f"{path}: phrase {m.group(0)!r} sounds generated, reword the comment"
