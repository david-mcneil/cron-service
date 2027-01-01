#!/usr/bin/env python3
"""Puts the HTML pages of this repository together as a web site, in target/site.

GitHub shows an HTML file as source text, so .github/workflows/pages.yml publishes
this site, and the README links to it. Run scripts/build-try-it-page.sh first: the
page that runs the service is part of the site.

A web site would offer source files as downloads. Links to them therefore lead to
GitHub here, which shows them. A link that leads nowhere is an error, also in the
Markdown files.
"""
import os
import pathlib
import re
import shutil
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
SITE = "https://david-mcneil.github.io/cron-service/"
CODE = "https://github.com/david-mcneil/cron-service"

target = ROOT / os.environ.get("CARGO_TARGET_DIR", "target")
output = target / "site"
pages = {path.relative_to(ROOT).as_posix(): path.read_text()
         for path in sorted([*ROOT.glob("*.html"), *ROOT.glob("governance/*.html")])}
pages["try-it.html"] = (target / "try-it.html").read_text()
# Tools read this one from the site.
files = ["openapi.json"]
problems = []


def check(source, name, anchor):
    """Notes a problem if a link in `source` leads to nothing in this repository."""
    if name not in pages and not (ROOT / name).exists():
        problems.append(f"{source}: there is no {name}")
    elif anchor and name in pages and f'id="{anchor}"' not in pages[name]:
        problems.append(f"{source}: {name} has no part {anchor}")


def published(source, text):
    """The page `source` with its links to source files leading to GitHub."""

    def link(match):
        place, _, anchor = match[1].partition("#")
        if re.match(r"[a-z]+:", place):
            return match[0]
        name = os.path.normpath(os.path.join(os.path.dirname(source), place)) if place else source
        check(source, name, anchor)
        if name in pages or name in files:
            return match[0]
        kind = "tree" if (ROOT / name).is_dir() else "blob"
        return f'href="{CODE}/{kind}/main/{name}{"#" + anchor if anchor else ""}"'

    # What a script writes is not a link of the page.
    parts = re.split(r"(<script\b.*?</script>)", text, flags=re.S)
    return "".join(part if part.startswith("<script") else re.sub(r'\bhref="([^"]*)"', link, part) for part in parts)


shutil.rmtree(output, ignore_errors=True)
for name, text in pages.items():
    (output / name).parent.mkdir(parents=True, exist_ok=True)
    (output / name).write_text(text if name == "try-it.html" else published(name, text))
for name in files:
    shutil.copy(ROOT / name, output / name)

for path in sorted([*ROOT.glob("*.md"), *ROOT.glob("governance/*.md")]):
    source = path.relative_to(ROOT).as_posix()
    for place, anchor in re.findall(r"\]\(([^)#\s]+)(?:#([^)\s]*))?\)", path.read_text()):
        if place.startswith(SITE):
            check(source, place.removeprefix(SITE) or "index.html", anchor)
        elif not re.match(r"[a-z]+:", place):
            check(source, os.path.normpath(os.path.join(os.path.dirname(source), place)), anchor)

if problems:
    sys.exit("\n".join(problems))
print(f"{output}: {len(pages)} pages, and every link leads somewhere")
