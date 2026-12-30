#!/usr/bin/env python3
"""Post-process the mdBook build output for search engines and AI coding agents.

mdBook produces good HTML but leaves several things on the table for search
engines, Cloudflare Pages, and LLM/coding-agent consumers:

  1. Every internal link ends in ``.html``. Cloudflare Pages serves clean URLs
     and 308-redirects every ``.html`` request, so each link costs a redirect
     hop before it resolves.
  2. There is no per-page description -- every page inherits the single
     ``description`` from book.toml.
  3. There are no canonical tags or raw Markdown alternate links.
  4. The navbar renders the site title as a second ``<h1>``, competing with the
     page's own heading.
  5. ``print.html`` is a concatenation of every page in the book, which is a
     duplicate of the entire site unless it is marked noindex.
  6. AI coding agents and LLM documentation retrievers prefer clean raw ``.md``
     twins (e.g. ``/api/python.md``) and single-file scoped bundles
     (``/llms.txt``, ``/llms-full.txt``, ``/llms-python.txt``, etc.) over HTML
     wrapped in navigation chrome.

This script fixes all of that in the build directory, writes raw Markdown twins,
generates ``llms.txt`` + ``llms-full.txt`` + per-language ``llms-*.txt`` bundles,
and writes ``_headers``, ``sitemap.xml``, and ``robots.txt``. It is idempotent:
running it twice on the same build produces identical output.

Usage:
    scripts/mdbook_seo.py --build-dir book/build --src-dir book/src \\
        --base-url https://docs.latticedb.org
"""

from __future__ import annotations

import argparse
import html
import json
import posixpath
import re
import shutil
import subprocess
import sys
from datetime import date, datetime, timezone
from pathlib import Path

# Pages that exist for humans or browsers but must never rank.
NOINDEX_PAGES = {"404.html", "print.html"}

# The share image lives on the marketing site; the docs reuse it.
OG_IMAGE = "https://latticedb.org/assets/og-card.png"

MAX_DESCRIPTION = 160

ABSOLUTE_HREF = re.compile(r"^(?:[a-z][a-z0-9+.-]*:|//|#)", re.I)
HREF_ATTR = re.compile(r'(\shref=")([^"]+)(")')
HTML_SUFFIX = re.compile(r"^([^#?]*?)\.html([#?].*)?$")

DESCRIPTION_META = re.compile(
    r'\s*<meta\s+name="description"\s+content="[^"]*">\s*\n?', re.I
)
TITLE_TAG = re.compile(r"<title>(.*?)</title>", re.S | re.I)
ROBOTS_META = re.compile(r'<meta\s+name="robots"', re.I)
MENU_TITLE_H1 = re.compile(r'<h1(\s+class="menu-title")>(.*?)</h1>', re.S)
SUMMARY_SECTION_RE = re.compile(r"^#\s+(.+?)\s*$")
SUMMARY_ENTRY_RE = re.compile(r"^\s*(?:-\s+)?\[([^\]]+)\]\(([^)]+)\)")
MD_INLINE_LINK_RE = re.compile(r"(!?\[[^\]]*\])\(([^)\s]+)\)")
YAML_FRONTMATTER_RE = re.compile(r"\A---\n.*?\n---\n+", re.S)

MARKER = "<!-- seo: mdbook_seo.py -->"


# --------------------------------------------------------------------------- #
# URL helpers
# --------------------------------------------------------------------------- #


def clean_href(href: str) -> str:
    """Strip the ``.html`` extension from a relative link.

    ``foo/bar.html``      -> ``foo/bar``
    ``../index.html#anc`` -> ``../#anc``
    ``index.html``        -> ``./``

    Absolute URLs, protocol-relative URLs, and bare fragments pass through
    untouched. Stripping the extension preserves directory depth, so relative
    links inside the page keep resolving to the same targets.
    """
    if ABSOLUTE_HREF.match(href):
        return href
    match = HTML_SUFFIX.match(href)
    if not match:
        return href
    base, tail = match.group(1), match.group(2) or ""
    if base.endswith("index"):
        base = base[: -len("index")] or "./"
    return base + tail


def canonical_path(relative: Path) -> str:
    """Map a built file to the path Cloudflare Pages will actually serve."""
    parts = relative.as_posix()
    if parts == "index.html":
        return "/"
    if parts.endswith("/index.html"):
        return "/" + parts[: -len("index.html")]
    return "/" + parts[: -len(".html")]


def markdown_twin_path(relative_html: Path) -> str:
    """Map a built HTML page relative path to its raw ``.md`` twin URL path."""
    return "/" + relative_html.with_suffix(".md").as_posix()


# --------------------------------------------------------------------------- #
# Description extraction
# --------------------------------------------------------------------------- #

MD_IMAGE = re.compile(r"!\[[^\]]*\]\([^)]*\)")
MD_LINK = re.compile(r"\[([^\]]*)\]\([^)]*\)")
MD_EMPHASIS = re.compile(r"(\*\*|__|\*|_|`)")
MD_HTML_TAG = re.compile(r"</?[a-zA-Z][^>]*>")


def first_paragraph(markdown: str) -> str:
    """Return the first real prose paragraph of a Markdown document."""
    lines = markdown.splitlines()
    buffer: list[str] = []
    in_fence = False

    for raw in lines:
        line = raw.rstrip()
        stripped = line.strip()

        if stripped.startswith("```") or stripped.startswith("~~~"):
            in_fence = not in_fence
            if buffer:
                break
            continue
        if in_fence:
            continue

        if not stripped:
            if buffer:
                break
            continue

        # Skip headings, blockquotes, tables, lists, and directives before the
        # first paragraph -- none of them read well as a search snippet.
        if re.match(r"^(#{1,6}\s|>|\||[-*+]\s|\d+\.\s|<|\{\{)", stripped):
            if buffer:
                break
            continue

        buffer.append(stripped)

    return " ".join(buffer)


def to_description(text: str, fallback: str) -> str:
    """Turn a Markdown paragraph into a clean meta description."""
    text = MD_IMAGE.sub("", text)
    text = MD_LINK.sub(r"\1", text)
    text = MD_HTML_TAG.sub("", text)
    text = MD_EMPHASIS.sub("", text)
    text = html.unescape(text)
    text = re.sub(r"\s+", " ", text).strip()

    if not text:
        return fallback
    if len(text) <= MAX_DESCRIPTION:
        return text

    window = text[:MAX_DESCRIPTION]
    # Prefer cutting at a sentence boundary, then at a word boundary.
    sentence_end = max(window.rfind(". "), window.rfind("! "), window.rfind("? "))
    if sentence_end > MAX_DESCRIPTION // 2:
        return window[: sentence_end + 1]
    word_end = window.rfind(" ")
    if word_end > 0:
        return window[:word_end].rstrip(",;:") + "..."
    return window


# --------------------------------------------------------------------------- #
# Git metadata
# --------------------------------------------------------------------------- #


def git_last_modified(path: Path, repo_root: Path) -> str | None:
    """Return the ISO date of the last commit touching *path*, if available."""
    try:
        result = subprocess.run(
            ["git", "log", "-1", "--format=%cs", "--", str(path)],
            cwd=repo_root,
            capture_output=True,
            text=True,
            timeout=15,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if result.returncode != 0:
        return None
    stamp = result.stdout.strip()
    return stamp or None


# --------------------------------------------------------------------------- #
# HTML rewriting
# --------------------------------------------------------------------------- #


def build_head_block(
    *,
    url: str,
    md_url: str | None,
    title: str,
    description: str,
    is_index: bool,
    noindex: bool,
    has_robots_meta: bool,
) -> str:
    """Assemble the tags injected into <head>."""
    esc = lambda value: html.escape(value, quote=True)  # noqa: E731
    lines = [f"        {MARKER}"]

    if noindex and not has_robots_meta:
        lines.append('        <meta name="robots" content="noindex, follow">')

    lines.append(f'        <link rel="canonical" href="{esc(url)}">')
    if not noindex and md_url:
        lines.append(
            f'        <link rel="alternate" type="text/markdown" href="{esc(md_url)}">'
        )

    lines += [
        f'        <meta name="description" content="{esc(description)}">',
        '        <meta property="og:type" content="{}">'.format(
            "website" if is_index else "article"
        ),
        f'        <meta property="og:url" content="{esc(url)}">',
        '        <meta property="og:site_name" content="LatticeDB Documentation">',
        f'        <meta property="og:title" content="{esc(title)}">',
        f'        <meta property="og:description" content="{esc(description)}">',
        f'        <meta property="og:image" content="{OG_IMAGE}">',
        '        <meta name="twitter:card" content="summary_large_image">',
        f'        <meta name="twitter:title" content="{esc(title)}">',
        f'        <meta name="twitter:description" content="{esc(description)}">',
        f'        <meta name="twitter:image" content="{OG_IMAGE}">',
    ]

    if not noindex:
        structured = {
            "@context": "https://schema.org",
            "@type": "TechArticle",
            "headline": title,
            "description": description,
            "url": url,
            "inLanguage": "en",
            "isPartOf": {
                "@type": "WebSite",
                "name": "LatticeDB Documentation",
                "url": "https://docs.latticedb.org/",
            },
            # Ties every documentation page back to the one software entity
            # declared on latticedb.org, which is what lets search engines tell
            # this LatticeDB apart from the unrelated projects sharing the name.
            "about": {"@id": "https://latticedb.org/#latticedb"},
            "author": {"@type": "Person", "name": "Jeff Hajewski"},
        }
        payload = json.dumps(structured, indent=2)
        payload = payload.replace("<", "\\u003c").replace(">", "\\u003e")
        lines.append('        <script type="application/ld+json">')
        lines.append(payload)
        lines.append("        </script>")

    return "\n".join(lines) + "\n"


def process_page(
    path: Path,
    build_dir: Path,
    src_dir: Path,
    base_url: str,
    book_description: str,
) -> None:
    original = path.read_text(encoding="utf-8")
    if MARKER in original:
        return  # already processed

    text = original
    relative = path.relative_to(build_dir)
    name = relative.as_posix()
    noindex = name in NOINDEX_PAGES

    # 1. Clean up every internal link so it no longer triggers a 308.
    text = HREF_ATTR.sub(lambda m: m.group(1) + clean_href(m.group(2)) + m.group(3), text)

    # 2. Demote the navbar site title so each page has exactly one <h1>.
    text = MENU_TITLE_H1.sub(r"<div\1>\2</div>", text)

    # 3. Work out the page title and description.
    title_match = TITLE_TAG.search(text)
    title = html.unescape(title_match.group(1).strip()) if title_match else "LatticeDB Documentation"

    source = src_dir / relative.with_suffix(".md")
    has_source = source.is_file()
    if has_source:
        description = to_description(
            first_paragraph(source.read_text(encoding="utf-8")), book_description
        )
    else:
        description = book_description

    url = base_url.rstrip("/") + canonical_path(relative)
    md_url = (
        base_url.rstrip("/") + markdown_twin_path(relative)
        if (has_source and not noindex)
        else None
    )

    # 4. Replace the inherited description and inject the rest of the head.
    text = DESCRIPTION_META.sub("\n", text, count=1)
    head_block = build_head_block(
        url=url,
        md_url=md_url,
        title=title,
        description=description,
        is_index=(name == "index.html"),
        noindex=noindex,
        has_robots_meta=ROBOTS_META.search(text) is not None,
    )
    text = text.replace("</head>", head_block + "    </head>", 1)

    if not noindex and "</body>" in text:
        depth = len(relative.parents) - 1
        rel_prefix = "../" * depth if depth > 0 else "./"
        search_tag = f'    <script type="module" src="{rel_prefix}assets/doc-search.js"></script>\n'
        text = text.replace("</body>", search_tag + "</body>", 1)

    if text != original:
        path.write_text(text, encoding="utf-8")


# --------------------------------------------------------------------------- #
# Raw Markdown twins & LLM / agent bundles
# --------------------------------------------------------------------------- #


def rewrite_markdown_links(markdown: str, rel_md: Path, base_url: str) -> str:
    """Rewrite relative ``.md`` links outside fenced code blocks to absolute URLs."""
    parent_posix = rel_md.parent.as_posix()
    if parent_posix == ".":
        parent_posix = ""

    def replace_link(match: re.Match[str]) -> str:
        prefix, target = match.group(1), match.group(2)
        if ABSOLUTE_HREF.match(target):
            return match.group(0)
        path_part, sep, frag = target.partition("#")
        if not path_part.endswith(".md"):
            return match.group(0)
        joined = posixpath.normpath(
            posixpath.join("/", parent_posix, path_part)
        )
        suffix = f"#{frag}" if sep else ""
        return f"{prefix}({base_url}{joined}{suffix})"

    out_lines: list[str] = []
    in_fence = False
    for line in markdown.splitlines():
        stripped = line.lstrip()
        if stripped.startswith("```") or stripped.startswith("~~~"):
            in_fence = not in_fence
            out_lines.append(line)
            continue
        if in_fence:
            out_lines.append(line)
        else:
            out_lines.append(MD_INLINE_LINK_RE.sub(replace_link, line))
    return "\n".join(out_lines) + ("\n" if markdown.endswith("\n") else "")


def write_markdown_twins(src_dir: Path, build_dir: Path, base_url: str) -> int:
    """Emit a clean raw ``.md`` file in *build_dir* for every source page."""
    if not src_dir.is_dir():
        return 0
    written = 0
    for src_path in sorted(src_dir.rglob("*.md")):
        rel = src_path.relative_to(src_dir)
        if rel.name == "SUMMARY.md":
            continue
        raw = src_path.read_text(encoding="utf-8")
        cleaned = rewrite_markdown_links(raw, rel, base_url)
        dest = build_dir / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(cleaned, encoding="utf-8")
        written += 1
    return written


def parse_summary(src_dir: Path) -> list[tuple[str, list[tuple[str, Path]]]]:
    """Parse mdBook ``SUMMARY.md`` into ordered ``(section_title, [(link_title, rel_path)])``."""
    summary_file = src_dir / "SUMMARY.md"
    if not summary_file.is_file():
        pages = [
            (p.stem.replace("-", " ").title(), p.relative_to(src_dir))
            for p in sorted(src_dir.rglob("*.md"))
            if p.name != "SUMMARY.md"
        ]
        return [("Documentation", pages)] if pages else []

    sections: list[tuple[str, list[tuple[str, Path]]]] = []
    current_title = "Overview"
    current_items: list[tuple[str, Path]] = []

    for line in summary_file.read_text(encoding="utf-8").splitlines():
        sec_match = SUMMARY_SECTION_RE.match(line)
        if sec_match:
            heading = sec_match.group(1).strip()
            if heading.lower() == "summary":
                continue
            if current_items:
                sections.append((current_title, current_items))
            current_title = heading
            current_items = []
            continue

        entry_match = SUMMARY_ENTRY_RE.match(line)
        if entry_match:
            title = entry_match.group(1).strip()
            raw_rel = entry_match.group(2).strip()
            if raw_rel.startswith("./"):
                raw_rel = raw_rel[2:]
            rel_path = Path(raw_rel)
            if (src_dir / rel_path).is_file():
                current_items.append((title, rel_path))

    if current_items:
        sections.append((current_title, current_items))
    return sections


def strip_frontmatter(text: str) -> str:
    return YAML_FRONTMATTER_RE.sub("", text, count=1)


def read_skill_overview(repo_root: Path) -> str:
    skill_path = repo_root / "skills" / "latticedb" / "SKILL.md"
    if not skill_path.is_file():
        return ""
    body = strip_frontmatter(skill_path.read_text(encoding="utf-8")).strip()
    marker = "\n## Reference Files in This Skill"
    idx = body.find(marker)
    if idx != -1:
        body = body[:idx].strip()
    return body


def read_skill_ref(repo_root: Path, slug: str) -> str:
    ref_path = repo_root / "skills" / "latticedb" / "references" / f"{slug}.md"
    if not ref_path.is_file():
        return ""
    return ref_path.read_text(encoding="utf-8").strip()


def write_llms_bundles(
    *,
    build_dir: Path,
    src_dir: Path,
    base_url: str,
    repo_root: Path,
    book_description: str,
) -> list[str]:
    """Write ``llms.txt``, ``llms-full.txt``, and scoped ``llms-<topic>.txt`` bundles."""
    sections = parse_summary(src_dir)
    overview_md = read_skill_overview(repo_root)

    # 1. /llms.txt — concise index linking to raw .md twins and scoped bundles.
    llms_lines = [
        "# LatticeDB Documentation",
        "",
        "> Single-file embedded property-graph database in Zig combining Cypher queries,",
        "> two-tier VSQ8 + exact f32 HNSW vector search, BM25 + fuzzy full-text search,",
        "> Forward-Push Personalized PageRank GraphRAG, Copy-on-Write branching, durable",
        "> changefeed streams, and an on-device GGUF BERT embedding/reranking engine.",
        "> In-process SDKs for Zig, Python, TypeScript/Node.js, Java 17+, .NET 8+, Go, Swift 6, Rust, WASM, and C.",
        "",
        "Every HTML page on docs.latticedb.org also has a clean raw Markdown twin at `<path>.md`",
        f"(for example, `{base_url}/api/python.md` and `{base_url}/cypher/overview.md`).",
        "",
        "## Single-File Agent & LLM Context Bundles",
        "",
        f"- [Zig Agent Bundle]({base_url}/llms-zig.txt): Guardrails, Cypher reference, and complete native Zig 0.16+ package guide (`@import(\"lattice\")`, `build.zig.zon`)",
        f"- [Python Agent Bundle]({base_url}/llms-python.txt): Guardrails, Cypher reference, and complete Python SDK guide (`latticedb`)",
        f"- [TypeScript Agent Bundle]({base_url}/llms-typescript.txt): Guardrails, Cypher reference, and complete TypeScript/Node.js SDK guide (`@hajewski/latticedb`)",
        f"- [Java Agent Bundle]({base_url}/llms-java.txt): Guardrails, Cypher reference, and complete Java 17+ SDK guide (`org.latticedb:latticedb`, package `io.latticedb`)",
        f"- [.NET / C# Agent Bundle]({base_url}/llms-dotnet.txt): Guardrails, Cypher reference, and complete .NET 8+ / C# SDK guide (`LatticeDB`)",
        f"- [Go Agent Bundle]({base_url}/llms-go.txt): Guardrails, Cypher reference, and complete Go cgo SDK guide (`bindings/go`)",
        f"- [Swift Agent Bundle]({base_url}/llms-swift.txt): Guardrails, Cypher reference, and complete Swift 6 SDK guide (`latticedb-swift`)",
        f"- [Cypher Query Bundle]({base_url}/llms-cypher.txt): Guardrails and every LatticeDB Cypher clause, `<=>`, `@@`, `embed()`, `AS OF`, and `CALL` chapter",
        f"- [Full Documentation Bundle]({base_url}/llms-full.txt): Complete LatticeDB book concatenated into one Markdown document",
        "",
        "## Local Agent Skills & Offline CLI Docs",
        "",
        "- Install agent skill: `npx skills add jeffhajewski/latticedb` or `lattice docs install-skill`",
        "- Offline CLI reference: `lattice docs [overview|cypher|zig|python|typescript|java|go|swift|dotnet|all]`",
        "- MCP server + resources (`lattice://schema`, `lattice://docs/*`): `lattice mcp memory.ltdb --embed-model=bge-small --studio`",
        "",
    ]

    full_parts: list[str] = [
        "# LatticeDB — Complete Documentation (`llms-full.txt`)",
        "",
    ]
    if overview_md:
        full_parts += [overview_md, "", "---", ""]

    for sec_title, items in sections:
        llms_lines.append(f"## {sec_title}")
        llms_lines.append("")
        for link_title, rel_md in items:
            src_file = src_dir / rel_md
            raw_md = src_file.read_text(encoding="utf-8")
            desc = to_description(first_paragraph(raw_md), book_description)
            md_url = f"{base_url}/{rel_md.as_posix()}"
            llms_lines.append(f"- [{link_title}]({md_url}): {desc}")

            rewritten = rewrite_markdown_links(raw_md, rel_md, base_url).strip()
            full_parts.append(f"<!-- Source: {md_url} -->")
            full_parts.append(rewritten)
            full_parts.append("")
            full_parts.append("---")
            full_parts.append("")
        llms_lines.append("")

    written_files = ["llms.txt", "llms-full.txt"]
    (build_dir / "llms.txt").write_text(
        "\n".join(llms_lines).rstrip() + "\n", encoding="utf-8"
    )
    (build_dir / "llms-full.txt").write_text(
        "\n".join(full_parts).rstrip() + "\n", encoding="utf-8"
    )

    # 2. Scoped single-file bundles (/llms-<topic>.txt) so coding agents only
    #    pay tokens for the target SDK + Cypher dialect.
    cypher_chapters = [
        Path("cypher/overview.md"),
        Path("cypher/match.md"),
        Path("cypher/where.md"),
        Path("cypher/return.md"),
        Path("cypher/mutations.md"),
        Path("cypher/merge.md"),
        Path("cypher/with.md"),
        Path("cypher/unwind.md"),
        Path("cypher/aggregations.md"),
        Path("cypher/variable-length-paths.md"),
        Path("cypher/vector-search.md"),
        Path("cypher/full-text-search.md"),
        Path("cypher/parameters.md"),
        Path("cypher/functions.md"),
    ]
    shared_ai_guides = [
        Path("guides/embeddings.md"),
        Path("guides/branching-and-graphrag.md"),
    ]

    bundle_specs: list[tuple[str, str, list[str], list[Path]]] = [
        (
            "llms-cypher.txt",
            "LatticeDB Cypher Query Language Bundle",
            ["cypher"],
            cypher_chapters,
        ),
        (
            "llms-zig.txt",
            "LatticeDB Native Zig 0.16+ Package & Cypher Agent Bundle (`@import(\"lattice\")`)",
            ["zig", "cypher"],
            [Path("api/zig.md"), Path("cypher/overview.md"), *shared_ai_guides],
        ),
        (
            "llms-python.txt",
            "LatticeDB Python SDK & Cypher Agent Bundle (`latticedb`)",
            ["python", "cypher"],
            [Path("api/python.md"), Path("cypher/overview.md"), *shared_ai_guides],
        ),
        (
            "llms-typescript.txt",
            "LatticeDB TypeScript / Node.js SDK & Cypher Agent Bundle (`@hajewski/latticedb`)",
            ["typescript", "cypher"],
            [Path("api/typescript.md"), Path("cypher/overview.md"), *shared_ai_guides],
        ),
        (
            "llms-java.txt",
            "LatticeDB Java 17+ SDK & Cypher Agent Bundle (`org.latticedb:latticedb`)",
            ["java", "cypher"],
            [Path("api/java.md"), Path("cypher/overview.md"), *shared_ai_guides],
        ),
        (
            "llms-go.txt",
            "LatticeDB Go SDK & Cypher Agent Bundle (`github.com/jeffhajewski/latticedb/bindings/go`)",
            ["go", "cypher"],
            [Path("api/go.md"), Path("cypher/overview.md"), *shared_ai_guides],
        ),
        (
            "llms-swift.txt",
            "LatticeDB Swift 6 SDK & Cypher Agent Bundle (`latticedb-swift`)",
            ["swift", "cypher"],
            [Path("cypher/overview.md"), *shared_ai_guides],
        ),
        (
            "llms-dotnet.txt",
            "LatticeDB .NET 8+ / C# SDK & Cypher Agent Bundle (`LatticeDB`)",
            ["dotnet", "cypher"],
            [Path("api/dotnet.md"), Path("cypher/overview.md"), *shared_ai_guides],
        ),
    ]

    for filename, heading, skill_refs, book_paths in bundle_specs:
        chunks: list[str] = [f"# {heading}", ""]
        if overview_md:
            chunks += [overview_md, "", "---", ""]
        for slug in skill_refs:
            ref_md = read_skill_ref(repo_root, slug)
            if ref_md:
                chunks += [ref_md, "", "---", ""]
        for rel_md in book_paths:
            src_file = src_dir / rel_md
            if not src_file.is_file():
                continue
            md_url = f"{base_url}/{rel_md.as_posix()}"
            rewritten = rewrite_markdown_links(
                src_file.read_text(encoding="utf-8"), rel_md, base_url
            ).strip()
            chunks += [f"<!-- Source: {md_url} -->", rewritten, "", "---", ""]
        (build_dir / filename).write_text(
            "\n".join(chunks).rstrip() + "\n", encoding="utf-8"
        )
        written_files.append(filename)

    return written_files


def write_headers(build_dir: Path) -> None:
    """Write Cloudflare Pages ``_headers`` for clean UTF-8 Markdown, text & WASM MIME types."""
    body = """# Generated by scripts/mdbook_seo.py
/*.md
  Content-Type: text/markdown; charset=utf-8
  X-Robots-Tag: noindex

/llms*.txt
  Content-Type: text/plain; charset=utf-8

/assets/*.wasm
  Content-Type: application/wasm
"""
    (build_dir / "_headers").write_text(body, encoding="utf-8")


def stage_wasm_doc_search(repo_root: Path, build_dir: Path) -> int:
    """Stage LatticeDB WASM Cmd+K doc search assets into the mdBook build output."""
    assets_src = repo_root / "website" / "assets"
    if not (build_dir / "book.js").is_file() or not assets_src.is_dir():
        return 0
    assets_dst = build_dir / "assets"
    assets_dst.mkdir(parents=True, exist_ok=True)
    copied = 0
    for fname in ("lattice.wasm", "lattice-wasm.js", "docs-graph.json", "doc-search.js"):
        src = assets_src / fname
        if src.is_file():
            shutil.copy2(src, assets_dst / fname)
            copied += 1
    return copied


# --------------------------------------------------------------------------- #
# Sitemap and robots
# --------------------------------------------------------------------------- #


def write_sitemap(
    pages: list[tuple[Path, str]],
    build_dir: Path,
    src_dir: Path,
    base_url: str,
    repo_root: Path,
) -> int:
    today = date.today().isoformat()
    entries = []

    for relative, url in sorted(pages, key=lambda item: item[1]):
        source = src_dir / relative.with_suffix(".md")
        lastmod = git_last_modified(source, repo_root) if source.is_file() else None
        lastmod = lastmod or today
        priority = "1.0" if relative.as_posix() == "index.html" else "0.7"
        entries.append(
            "  <url>\n"
            f"    <loc>{html.escape(url, quote=False)}</loc>\n"
            f"    <lastmod>{lastmod}</lastmod>\n"
            f"    <priority>{priority}</priority>\n"
            "  </url>"
        )

    generated = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    document = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        f"<!-- Generated by scripts/mdbook_seo.py on {generated}. Do not edit by hand. -->\n"
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n'
        + "\n".join(entries)
        + "\n</urlset>\n"
    )
    (build_dir / "sitemap.xml").write_text(document, encoding="utf-8")
    return len(entries)


def write_robots(build_dir: Path, base_url: str) -> None:
    body = f"""# {base_url}/robots.txt
# LLM / coding-agent index: {base_url}/llms.txt

User-agent: *
Allow: /

User-agent: GPTBot
Allow: /

User-agent: OAI-SearchBot
Allow: /

User-agent: ChatGPT-User
Allow: /

User-agent: ClaudeBot
Allow: /

User-agent: Claude-SearchBot
Allow: /

User-agent: PerplexityBot
Allow: /

User-agent: Google-Extended
Allow: /

User-agent: Applebot-Extended
Allow: /

# print.html is a concatenation of the whole book. It stays crawlable so that
# its noindex directive is visible; disallowing it here would hide that.

Sitemap: {base_url}/sitemap.xml
"""
    (build_dir / "robots.txt").write_text(body, encoding="utf-8")


# --------------------------------------------------------------------------- #


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", default="book/build", type=Path)
    parser.add_argument("--src-dir", default="book/src", type=Path)
    parser.add_argument("--base-url", default="https://docs.latticedb.org")
    parser.add_argument(
        "--book-description",
        default="The embedded knowledge graph for AI",
        help="Fallback description for pages with no usable opening paragraph.",
    )
    args = parser.parse_args()

    build_dir: Path = args.build_dir.resolve()
    src_dir: Path = args.src_dir.resolve()
    base_url: str = args.base_url.rstrip("/")

    if not build_dir.is_dir():
        print(f"error: build directory not found: {build_dir}", file=sys.stderr)
        return 1

    repo_root = Path(__file__).resolve().parent.parent

    indexable: list[tuple[Path, str]] = []
    for path in sorted(build_dir.rglob("*.html")):
        relative = path.relative_to(build_dir)
        process_page(path, build_dir, src_dir, base_url, args.book_description)
        if relative.as_posix() not in NOINDEX_PAGES:
            indexable.append((relative, base_url + canonical_path(relative)))

    md_twins = write_markdown_twins(src_dir, build_dir, base_url)
    llms_files = write_llms_bundles(
        build_dir=build_dir,
        src_dir=src_dir,
        base_url=base_url,
        repo_root=repo_root,
        book_description=args.book_description,
    )
    write_headers(build_dir)
    wasm_staged = stage_wasm_doc_search(repo_root, build_dir)
    count = write_sitemap(indexable, build_dir, src_dir, base_url, repo_root)
    write_robots(build_dir, base_url)

    print(f"mdbook_seo: processed {len(indexable)} indexable pages")
    print(f"mdbook_seo: wrote {md_twins} raw .md twins and {len(llms_files)} llms*.txt bundles")
    if wasm_staged:
        print(f"mdbook_seo: staged {wasm_staged} LatticeDB WASM Cmd+K search assets")
    print(f"mdbook_seo: wrote sitemap.xml with {count} URLs")
    print("mdbook_seo: wrote _headers and robots.txt")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
