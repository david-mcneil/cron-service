#!/usr/bin/env python3
"""Checks that the files in this folder still describe the code.

Needs only Python. Prints what is wrong, and then fails.
"""

import html
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
SOURCE = ROOT / "crates/cron-service/src"

problems = []
documents = {path.name: path.read_text() for path in sorted(HERE.glob("*.md"))}
code = {path: path.read_text() for path in sorted((ROOT / "crates").rglob("*.rs"))}


def rows(text):
    """The cells of each table row that starts with an ID."""
    for line in text.splitlines():
        cells = [cell.strip() for cell in line.strip().strip("|").split(" | ")]
        if line.startswith("| ") and re.fullmatch(r"[A-Z]+(-[A-Z]+)?-\d+", cells[0]):
            yield cells


def without_tests(text):
    return text.split("#[cfg(test)]\nmod tests", 1)[0]


# Every ID is used once, and every ID that is mentioned exists.
ids = {}
for name, text in documents.items():
    listed = re.findall(r"^\| ([A-Z]+(?:-[A-Z]+)?-\d+) \|", text, re.M)
    listed += re.findall(r"^- \*\*([A-Z]+(?:-[A-Z]+)?-\d+)\.\*\*", text, re.M)
    for identifier in listed:
        if identifier in ids:
            problems.append(f"{name}: {identifier} is also in {ids[identifier]}")
        ids[identifier] = name
for name, text in documents.items():
    for identifier in re.findall(r"\b[A-Z]+-[A-Z]+-\d+\b", text):
        if identifier not in ids:
            problems.append(f"{name}: there is no {identifier}")

# Every test that is named exists. Names of tests are sentences, so three words
# or more tell them from other code. "conforms" is the exception.
tests = set()
for text in code.values():
    tests |= set(re.findall(r"#\[(?:tokio::)?test[^\n]*\n(?:\s*#\[[^\n]*\n)*\s*(?:async )?fn (\w+)", text))
    # Tests inside `proptest!` have the same form, and are found as well.
for name in ("behaviour.md", "principles.md", "proof.md", "limits.md"):
    for word in re.findall(r"`([a-z][a-z0-9]*(?:_[a-z0-9]+){2,}|conforms)`", documents[name]):
        if word not in tests:
            problems.append(f"{name}: there is no test {word}")

# Every limit has the value that the code or the example configuration has. The
# tests check that the example shows the defaults.
example = {
    line.split("#")[0].strip()
    for line in (ROOT / "config.example.toml").read_text().splitlines()
}
limits = 0
for cells in rows(documents["limits.md"]):
    if not cells[0].startswith(("L-API", "L-STO", "L-DEL", "L-FIX")):
        continue
    for source in re.findall(r"`([^`]+)`", cells[2]):
        limits += 1
        constant = f"const {source};"
        if source not in example and not any(constant in text for text in code.values()):
            problems.append(f"limits.md: {cells[0]} says {source}, and the code does not")

# Every number and duration that is a constant of the service is a limit in that
# file, or is named there as something else.
for path, text in code.items():
    if SOURCE not in path.parents or path.stem in ("simulation", "test_support", "troubled_store", "dev"):
        continue
    numbers = r"const (\w+): (?:[ui](?:8|16|32|64)|[ui]size|f64|Duration) ="
    for constant in re.findall(numbers, without_tests(text)):
        if not re.search(rf"`{constant}\b", documents["limits.md"]):
            problems.append(f"limits.md: does not name {constant} in {path.relative_to(SOURCE)}")

# Every file says what it is for.
for path, text in code.items():
    if not text.startswith("//! "):
        problems.append(f"{path.relative_to(ROOT)}: does not start with a comment on the file (P-CODE-10)")

# The modules keep to their borders.
for path, text in code.items():
    if SOURCE not in path.parents:
        continue
    file = path.relative_to(SOURCE)
    module, text = file.parts[0].removesuffix(".rs"), without_tests(text)
    if file.name == "simulation.rs":
        continue
    if module == "domain" and re.search(r"\btokio\b|\brand::|::now\(\)|\bcrate::(?!domain)", text):
        problems.append(f"{file}: domain does I/O, reads a clock or uses another module (P-STR-1)")
    if module not in ("storage", "metered_store") and "KvError" in text:
        problems.append(f"{file}: uses an error of the store (P-STR-3)")
    if module == "api" and "crate::dispatcher" in text or module == "dispatcher" and "crate::api" in text:
        problems.append(f"{file}: the API and the dispatcher use each other (P-STR-4)")
    if file.name != "clock.rs" and "SystemTime::now" in text:
        problems.append(f"{file}: reads the clock of the system (P-CODE-1)")
    if file.name != "random.rs" and re.search(r"\brand::", text):
        problems.append(f"{file}: makes its own random numbers (P-CODE-1)")

# The other documents name files, functions, constants and metrics that exist.
# Pages give a place in the code as `file.rs · function, Type::function`.
everything = "\n".join(code.values())
without_spaces = re.sub(r"\s", "", everything)
others = {path.name: path.read_text() for path in sorted([*ROOT.glob("*.md"), *ROOT.glob("*.html")])}
for name, text in others.items():
    if name.endswith(".html"):
        for block in re.findall(r"<pre>(.*?)</pre>", text, re.S):
            for signature in re.findall(r"\bfn [^\n{;]+", html.unescape(block)):
                if re.sub(r"\s", "", signature) not in without_spaces:
                    problems.append(f"{name}: the code has no `{signature.strip()}`")
        quoted = [html.unescape(part) for part in re.findall(r"<code>([^<]+)</code>", text)]
    else:
        quoted = re.findall(r"`([^`\n]+)`", re.sub(r"```.*?```", "", text, flags=re.S))
    for part in quoted:
        place, _, functions = part.partition(" · ")
        # The pages leave out `src`.
        files = [
            path for path in code
            if place and str(path).replace("/src/", "/").endswith("/" + place.removeprefix(".../").replace("/src/", "/"))
        ]
        if re.fullmatch(r"[\w./-]+\.rs", place) and not files:
            problems.append(f"{name}: there is no file {place}")
        for function in filter(None, functions.split(", ")):
            if not any(f"fn {function.split('::')[-1]}" in code[path] for path in files):
                problems.append(f"{name}: there is no {function} in {place}")
        for word in re.findall(r"^(?:[A-Z]+(?:_[A-Z]+)+|cron_\w+|[A-Z]\w+::\w+)$", part):
            if not re.search(rf"\b{word.split('::')[-1]}\b", everything):
                problems.append(f"{name}: the code has no {word}")

# Links between files lead somewhere.
documents = {HERE / name: text for name, text in documents.items()}
documents |= {ROOT / name: text for name, text in others.items()}
for path, text in documents.items():
    for link, anchor in re.findall(r"(?:\]\(|href=\")([^)\"#:]*)(?:#([\w-]+))?[)\"]", text):
        target = path.parent / link if link else path
        if not target.exists():
            problems.append(f"{path.name}: {link} does not exist")
        elif anchor and target.suffix == ".html" and f'id="{anchor}"' not in target.read_text():
            problems.append(f"{path.name}: {link} has no part {anchor}")

for problem in problems:
    print(problem)
if problems:
    sys.exit(1)
print(f"{len(ids)} statements, {limits} limits and {len(tests)} tests agree")
