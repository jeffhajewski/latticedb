#!/usr/bin/env python3
"""Sync and validate LatticeDB's agent skills, package LLM references, and docs bundles.

Checks enforced in CI (default mode):
  1. ``skills/latticedb/SKILL.md`` and all 6 ``skills/latticedb/references/*.md``
     files exist and are non-empty.
  2. Package-bundled ``bindings/python/src/latticedb/LLM_REFERENCE.md`` and
     ``bindings/typescript/LLM_REFERENCE.md`` are registered in packaging
     manifests and match ``skills/latticedb/`` byte-for-byte.
  3. ``context7.json`` is valid JSON containing required schema keys and rules.
  4. Standalone Python fenced code blocks in ``skills/latticedb/`` parse cleanly
     with ``ast.parse`` and only import symbols that actually exist in
     ``latticedb.__init__.__all__``.
  5. Fenced ``cypher`` code blocks in ``skills/latticedb/`` and ``book/src/``
     (outside ``book/src/comparisons/``) contain zero hallucinated Neo4j-only
     constructs (``CALL db.index.vector.``, ``CALL db.index.fulltext.``,
     ``elementId(``, ``CREATE INDEX ``, ``CREATE CONSTRAINT ``).
  6. ``scripts/mdbook_seo.py`` cleanly generates raw ``.md`` twins,
     ``<link rel="alternate" type="text/markdown">``, ``_headers``, ``llms.txt``,
     ``llms-full.txt``, and all 6 scoped ``llms-*.txt`` bundles idempotently.

Pass ``--sync`` to regenerate ``LLM_REFERENCE.md`` in the Python and TypeScript
packages from ``skills/latticedb/``.
"""

from __future__ import annotations

import argparse
import ast
import json
import re
import subprocess
import sys
import tempfile
import textwrap
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
SKILL_DIR = REPO_ROOT / "skills" / "latticedb"
PY_LLM_REF = REPO_ROOT / "bindings" / "python" / "src" / "latticedb" / "LLM_REFERENCE.md"
TS_LLM_REF = REPO_ROOT / "bindings" / "typescript" / "LLM_REFERENCE.md"

REF_SLUGS = ("cypher", "zig", "python", "typescript", "java", "go", "swift", "dotnet")

FRONTMATTER_RE = re.compile(r"\A---\n.*?\n---\n+", re.S)
FENCE_RE = re.compile(r"```([a-zA-Z0-9_+-]*)\n(.*?)```", re.S)

BANNED_CYPHER_PATTERNS: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"\bCALL\s+db\.index\.vector\.", re.I), "CALL db.index.vector.* (use <=>)"),
    (re.compile(r"\bCALL\s+db\.index\.fulltext\.", re.I), "CALL db.index.fulltext.* (use @@)"),
    (re.compile(r"\belementId\s*\(", re.I), "elementId() (use id())"),
    (re.compile(r"^\s*CREATE\s+(?:VECTOR\s+|TEXT\s+)?INDEX\b", re.I | re.M), "Cypher CREATE INDEX DDL"),
    (re.compile(r"^\s*CREATE\s+CONSTRAINT\b", re.I | re.M), "Cypher CREATE CONSTRAINT DDL"),
]


def extract_overview() -> str:
    skill_text = (SKILL_DIR / "SKILL.md").read_text(encoding="utf-8")
    body = FRONTMATTER_RE.sub("", skill_text, count=1).strip()
    marker = "\n## Reference Files in This Skill"
    idx = body.find(marker)
    if idx != -1:
        body = body[:idx].strip()
    return body


def build_package_llm_reference(lang_slug: str) -> str:
    overview = extract_overview()
    lang_md = (SKILL_DIR / "references" / f"{lang_slug}.md").read_text(encoding="utf-8").strip()
    cypher_md = (SKILL_DIR / "references" / "cypher.md").read_text(encoding="utf-8").strip()
    return f"{overview}\n\n---\n\n{lang_md}\n\n---\n\n{cypher_md}\n"


def load_python_top_level_exports() -> set[str]:
    init_py = REPO_ROOT / "bindings" / "python" / "src" / "latticedb" / "__init__.py"
    tree = ast.parse(init_py.read_text(encoding="utf-8"), filename=str(init_py))
    for node in tree.body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == "__all__":
                    if isinstance(node.value, (ast.List, ast.Tuple)):
                        return {
                            elt.value
                            for elt in node.value.elts
                            if isinstance(elt, ast.Constant) and isinstance(elt.value, str)
                        }
    raise RuntimeError("Could not locate __all__ in bindings/python/src/latticedb/__init__.py")


def check_python_code_blocks(md_paths: list[Path], exports: set[str], errors: list[str]) -> None:
    for path in md_paths:
        text = path.read_text(encoding="utf-8")
        rel = path.relative_to(REPO_ROOT)
        for idx, match in enumerate(FENCE_RE.finditer(text), start=1):
            lang = match.group(1).strip().lower()
            code = textwrap.dedent(match.group(2))
            if lang != "python":
                continue
            # Skip non-executable signature pseudocode blocks (e.g. `Database(\n path: str | Path, ...)`
            # with no body or `...` placeholders outside real statements).
            try:
                tree = ast.parse(code, filename=f"{rel}#block{idx}")
            except SyntaxError as exc:
                if path.is_relative_to(SKILL_DIR):
                    errors.append(f"{rel} (python block #{idx}): SyntaxError: {exc}")
                continue

            for node in ast.walk(tree):
                if isinstance(node, ast.ImportFrom) and node.module == "latticedb":
                    for alias in node.names:
                        if alias.name != "*" and alias.name not in exports:
                            errors.append(
                                f"{rel} (python block #{idx}): `from latticedb import {alias.name}` "
                                f"is not exported in latticedb.__all__"
                            )


def check_cypher_code_blocks(md_paths: list[Path], errors: list[str]) -> None:
    comparisons_dir = REPO_ROOT / "book" / "src" / "comparisons"
    for path in md_paths:
        if path.is_relative_to(comparisons_dir):
            continue
        text = path.read_text(encoding="utf-8")
        rel = path.relative_to(REPO_ROOT)
        for idx, match in enumerate(FENCE_RE.finditer(text), start=1):
            lang = match.group(1).strip().lower()
            if lang != "cypher":
                continue
            code = match.group(2)
            for pattern, label in BANNED_CYPHER_PATTERNS:
                if pattern.search(code):
                    errors.append(
                        f"{rel} (cypher block #{idx}): contains banned Neo4j hallucination: {label}"
                    )


def smoke_test_mdbook_seo(errors: list[str]) -> None:
    script = REPO_ROOT / "scripts" / "mdbook_seo.py"
    src_dir = REPO_ROOT / "book" / "src"
    with tempfile.TemporaryDirectory(prefix="lattice_mdbook_seo_test_") as tmp:
        build_dir = Path(tmp)
        (build_dir / "api").mkdir(parents=True, exist_ok=True)
        (build_dir / "cypher").mkdir(parents=True, exist_ok=True)

        sample_pages = [
            Path("index.html"),
            Path("api/python.html"),
            Path("cypher/overview.html"),
            Path("print.html"),
        ]
        for rel_html in sample_pages:
            (build_dir / rel_html).write_text(
                "<!DOCTYPE HTML><html><head>"
                f"<title>{rel_html.stem} - LatticeDB</title>"
                '<meta name="description" content="Default">'
                "</head><body>"
                '<h1 class="menu-title">LatticeDB</h1>'
                '<a href="api/python.html">Python</a>'
                "</body></html>\n",
                encoding="utf-8",
            )

        cmd = [
            sys.executable,
            str(script),
            "--build-dir",
            str(build_dir),
            "--src-dir",
            str(src_dir),
            "--base-url",
            "https://docs.latticedb.org",
        ]
        first = subprocess.run(cmd, capture_output=True, text=True, check=False)
        if first.returncode != 0:
            errors.append(f"mdbook_seo.py failed on first run:\n{first.stderr}")
            return

        expected_artifacts = [
            "index.md",
            "api/python.md",
            "cypher/overview.md",
            "_headers",
            "robots.txt",
            "sitemap.xml",
            "llms.txt",
            "llms-full.txt",
            "llms-cypher.txt",
            "llms-zig.txt",
            "llms-python.txt",
            "llms-typescript.txt",
            "llms-java.txt",
            "llms-go.txt",
            "llms-swift.txt",
            "llms-dotnet.txt",
        ]
        for rel_name in expected_artifacts:
            target = build_dir / rel_name
            if not target.is_file() or target.stat().st_size == 0:
                errors.append(f"mdbook_seo.py did not emit non-empty {rel_name}")

        py_html = (build_dir / "api" / "python.html").read_text(encoding="utf-8")
        if '<link rel="alternate" type="text/markdown" href="https://docs.latticedb.org/api/python.md">' not in py_html:
            errors.append("api/python.html missing <link rel=\"alternate\" type=\"text/markdown\">")

        print_html = (build_dir / "print.html").read_text(encoding="utf-8")
        if 'type="text/markdown"' in print_html:
            errors.append("noindex print.html should not advertise a markdown alternate link")

        cypher_twin = (build_dir / "cypher" / "overview.md").read_text(encoding="utf-8")
        if "](https://docs.latticedb.org/cypher/match.md)" not in cypher_twin:
            errors.append("cypher/overview.md relative .md link was not rewritten to absolute URL")

        snapshot_1 = {
            rel_name: (build_dir / rel_name).read_text(encoding="utf-8")
            for rel_name in ("api/python.html", "api/python.md", "llms.txt", "llms-python.txt")
            if (build_dir / rel_name).is_file()
        }

        second = subprocess.run(cmd, capture_output=True, text=True, check=False)
        if second.returncode != 0:
            errors.append(f"mdbook_seo.py failed on idempotent second run:\n{second.stderr}")
            return

        for rel_name, before in snapshot_1.items():
            after = (build_dir / rel_name).read_text(encoding="utf-8")
            if before != after:
                errors.append(f"mdbook_seo.py was not idempotent for {rel_name}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--sync",
        action="store_true",
        help="Write package-bundled LLM_REFERENCE.md files from skills/latticedb/.",
    )
    args = parser.parse_args()

    errors: list[str] = []

    # 1. Verify skills/latticedb structure.
    skill_md = SKILL_DIR / "SKILL.md"
    if not skill_md.is_file() or skill_md.stat().st_size == 0:
        errors.append("Missing or empty skills/latticedb/SKILL.md (run `lattice docs install-skill skills/latticedb`)")
    for slug in REF_SLUGS:
        ref_file = SKILL_DIR / "references" / f"{slug}.md"
        if not ref_file.is_file() or ref_file.stat().st_size == 0:
            errors.append(f"Missing or empty skills/latticedb/references/{slug}.md")

    if errors:
        for err in errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1

    expected_py = build_package_llm_reference("python")
    expected_ts = build_package_llm_reference("typescript")

    if args.sync:
        PY_LLM_REF.write_text(expected_py, encoding="utf-8")
        TS_LLM_REF.write_text(expected_ts, encoding="utf-8")
        print(f"Synced {PY_LLM_REF.relative_to(REPO_ROOT)} ({len(expected_py)} bytes)")
        print(f"Synced {TS_LLM_REF.relative_to(REPO_ROOT)} ({len(expected_ts)} bytes)")

    # 2. Verify package LLM_REFERENCE.md contents and manifest registration.
    if not PY_LLM_REF.is_file() or PY_LLM_REF.read_text(encoding="utf-8") != expected_py:
        errors.append(
            f"{PY_LLM_REF.relative_to(REPO_ROOT)} is missing or out of sync "
            "(run: python3 scripts/verify_agent_docs.py --sync)"
        )
    if not TS_LLM_REF.is_file() or TS_LLM_REF.read_text(encoding="utf-8") != expected_ts:
        errors.append(
            f"{TS_LLM_REF.relative_to(REPO_ROOT)} is missing or out of sync "
            "(run: python3 scripts/verify_agent_docs.py --sync)"
        )

    pyproject_text = (REPO_ROOT / "bindings" / "python" / "pyproject.toml").read_text(encoding="utf-8")
    if '"LLM_REFERENCE.md"' not in pyproject_text:
        errors.append('bindings/python/pyproject.toml must include "LLM_REFERENCE.md" in package-data')

    ts_pkg = json.loads(
        (REPO_ROOT / "bindings" / "typescript" / "package.json").read_text(encoding="utf-8")
    )
    if "LLM_REFERENCE.md" not in ts_pkg.get("files", []):
        errors.append('bindings/typescript/package.json must include "LLM_REFERENCE.md" in "files"')

    # 3. Verify context7.json and website/llms.txt.
    c7_path = REPO_ROOT / "context7.json"
    if not c7_path.is_file():
        errors.append("Missing context7.json at repository root")
    else:
        c7 = json.loads(c7_path.read_text(encoding="utf-8"))
        for key in ("projectTitle", "description", "folders", "rules"):
            if not c7.get(key):
                errors.append(f"context7.json missing non-empty '{key}'")

    website_llms = (REPO_ROOT / "website" / "llms.txt").read_text(encoding="utf-8")
    for bundle in ("llms-python.txt", "llms-typescript.txt", "llms-java.txt", "llms-dotnet.txt", "llms-full.txt"):
        if bundle not in website_llms:
            errors.append(f"website/llms.txt missing link to {bundle}")

    # 4. Validate Python imports & syntax and Cypher blocks across skill + book docs.
    exports = load_python_top_level_exports()
    skill_md_files = sorted(SKILL_DIR.rglob("*.md"))
    book_md_files = sorted((REPO_ROOT / "book" / "src").rglob("*.md"))

    check_python_code_blocks(skill_md_files + book_md_files, exports, errors)
    check_cypher_code_blocks(skill_md_files + book_md_files, errors)

    # 5. Smoke-test mdbook_seo.py raw .md twins and llms*.txt generation.
    smoke_test_mdbook_seo(errors)

    if errors:
        for err in errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1

    print(
        f"verify_agent_docs: OK ({len(skill_md_files)} skill files, "
        f"2 package LLM_REFERENCE.md files, {len(book_md_files)} book pages, "
        "context7.json, and mdbook_seo.py bundles verified)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
