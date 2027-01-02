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
records = {f"decisions/{path.name}": path.read_text() for path in sorted((HERE / "decisions").glob("*.md"))}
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
for name, text in (documents | records).items():
    for identifier in re.findall(r"\b[A-Z]+-[A-Z]+-\d+\b", text):
        if identifier not in ids:
            problems.append(f"{name}: there is no {identifier}")

# The words of the service are in alphabetical order, here and in the architecture.
page = (ROOT / "architecture.html").read_text().split('<h2 id="terms">')[1].split("</table>")[0]
for name, words in {
    "terms.md": re.findall(r"^\| ([^|]+?) \|", documents["terms.md"], re.M)[1:],
    "architecture.html": re.findall(r"<tr>\s*<td[^>]*>(?:<[^>]+>)*([^<]+)", page),
}.items():
    if not words:
        problems.append(f"{name}: its terms were not found")
    for before, after in zip(words, words[1:]):
        if before.lower() > after.lower():
            problems.append(f"{name}: {after!r} belongs before {before!r}")

# Every test that is named exists. Names of tests are sentences, so three words
# or more tell them from other code. "conforms" is the exception.
tests = set()
for text in code.values():
    tests |= set(re.findall(r"#\[(?:tokio::)?test[^\n]*\n(?:\s*#\[[^\n]*\n)*\s*(?:async )?fn (\w+)", text))
    # Tests inside `proptest!` have the same form, and are found as well.
for name in ("behavior.md", "principles.md", "proof.md", "limits.md"):
    for word in re.findall(r"`([a-z][a-z0-9]*(?:_[a-z0-9]+){2,}|conforms)`", documents[name]):
        if word not in tests:
            problems.append(f"{name}: there is no test {word}")
# Records name settings and metrics as well, so there it only has to be in the code.
for name, text in records.items():
    for word in re.findall(r"`([a-z][a-z0-9]*(?:_[a-z0-9]+){2,})`", text):
        if not any(word in source for source in code.values()):
            problems.append(f"{name}: there is no {word} in the code")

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

# Files that only tests use are no part of the service.
for_tests = {
    name
    for text in code.values()
    for name in re.findall(r"^#\[cfg\(test\)\]\n(?:pub(?:\([^)]*\))? )?mod (\w+);", text, re.M)
}


def is_for_tests(path):
    """Whether a file is a module for tests, or a part of one."""
    return path.stem in for_tests or path.parent.name in for_tests


# Every number, range and duration that is a constant of the service is a limit in
# that file, or is named there as something else.
for path, text in code.items():
    if SOURCE not in path.parents or is_for_tests(path) or path.stem == "dev":
        continue
    number = r"(?:[ui](?:8|16|32|64)|[ui]size|f64|Duration)"
    numbers = rf"const (\w+): (?:{number}|[\w:]*\bRange\w*<{number}>) ="
    for constant in re.findall(numbers, without_tests(text)):
        if not re.search(rf"`{constant}\b", documents["limits.md"]):
            problems.append(f"limits.md: does not name {constant} in {path.relative_to(SOURCE)}")

# Every file says what it is for.
for path, text in code.items():
    if not text.startswith("//! "):
        problems.append(f"{path.relative_to(ROOT)}: does not start with a comment on the file (P-CODE-10)")

# What only some files may know (P-STR-9). A comment may mention it anywhere. The
# names in the JSON count only in texts, because `domain` has types called the same.
BORDERS = {
    "HTTP": (
        r"\b(?:axum|hyper|hyper_util|reqwest)::|\bStatusCode\b|\bHeader(?:Map|Name|Value)\b"
        r"|\b(?:GET|POST|PUT|DELETE|PATCH) /",
        ("api/", "connections.rs", "delivery/http.rs", "delivery/request.rs", "dev.rs", "parts.rs", "server.rs", "try_it.rs"),
    ),
    "the JSON of the API": (
        r"\b(?:ClientToken|NextToken|MaxResults|ScheduleExpression\w*|FlexibleTimeWindow"
        r"|StartDate|EndDate)\b",
        ("api/",),
    ),
    "the kv crate": (r"\bkv(?:_dynamodb)?::", ("metered_store.rs", "parts.rs", "server.rs", "storage/", "try_it.rs")),
}

# Which module may use which (P-STR-10). The table names no more than is used,
# so that it stays a description of the code.
allowed = {
    module: set(re.findall(r"`([\w:]+)`", cell))
    for module, cell in re.findall(r"^\| `(\w+)` \| ([^|]*) \|$", documents["principles.md"], re.M)
}
used = {module: set() for module in allowed}
for path, text in code.items():
    if SOURCE not in path.parents or is_for_tests(path):
        continue
    file = path.relative_to(SOURCE)
    module = file.parts[0].removesuffix(".rs")
    lines = [
        "" if line.lstrip().startswith("//") else line
        for line in without_tests(text).splitlines()
    ]
    literals = r'("(?:[^"\\]|\\.)*")|[^\n"]'
    texts = re.sub(literals, lambda match: match[1] or " ", "\n".join(lines), flags=re.S)
    for what, (pattern, files) in BORDERS.items():
        if not str(file).startswith(files):
            places = texts.splitlines() if what == "the JSON of the API" else lines
            for number, line in enumerate(places, 1):
                if re.search(pattern, line):
                    problems.append(f"{file}:{number}: knows {what} (P-STR-9)")
    if module in ("config", "dev", "lib", "main", "parts", "server", "try_it"):
        continue
    if module not in allowed:
        problems.append(f"principles.md: the table does not name the module {module} (P-STR-10)")
        continue
    for other, items in re.findall(r"\bcrate::(\w+|(?=\{))(?:::(\{[^}]*\}|\w+))?", "\n".join(lines)):
        if not other:
            problems.append(f"{file}: write `crate::module`, so that this check sees it (P-STR-10)")
        elif other != module:
            names = {f"{other}::{item}" for item in re.findall(r"\w+", items)} or {other}
            used[module] |= {other} if other in allowed[module] else names
            for name in sorted(names - allowed[module]):
                if other not in allowed[module]:
                    problems.append(f"{file}: {module} uses {name}, and the table does not say so (P-STR-10)")
for module, others in allowed.items():
    for other in sorted(others - used[module]):
        problems.append(f"principles.md: {module} does not use {other} (P-STR-10)")

# The drawing in the code guide shows what the table says (P-STR-10). Each arrow
# names its modules, and has to lead from the box of one to the box of the other.
drawing = re.search(r'<h3 id="uses">.*?</figure>', (ROOT / "code-guide.html").read_text(), re.S)[0]
rect = r'<rect class="b[^"]*" x="(\d+)" y="(\d+)" width="(\d+)" height="(\d+)"[^>]*>\s*<text class="t m"[^>]*>(\w+)<'
boxes = {name: [int(number) for number in box] for *box, name in re.findall(rect, drawing)}


def is_at(module, x, y):
    left, top, width, height = boxes.get(module, (0, 0, 0, 0))
    return left - 3 <= x <= left + width + 3 and top - 3 <= y <= top + height + 3


drawn = {module: set() for module in allowed.keys() | boxes.keys()}
for user, text in re.findall(r'data-user="(\w+)">([^<]*)<', drawing):
    drawn.setdefault(user, set()).update(re.findall(r"\w+", text))
# It says that every module above `domain` uses it.
for module, (_, top, _, _) in boxes.items():
    if "domain" in boxes and top < boxes["domain"][1]:
        drawn[module].add("domain")
arrow = r'<path class="([^"]*)" d="M(\d+) (\d+)((?:[HV]\d+)+)"[^>]* data-user="(\w+)" data-uses="(\w+)"/>'
for style, x, y, steps, user, other in re.findall(arrow, drawing):
    start = end = int(x), int(y)
    for way, to in re.findall(r"([HV])(\d+)", steps):
        end = (int(to), end[1]) if way == "H" else (end[0], int(to))
    if not is_at(user, *start) or not is_at(other, *end):
        problems.append(f"code-guide.html: the arrow for {user} and {other} does not lead from one to the other")
    shown = {other}
    if "dash" in style:  # It stands for some items only.
        shown = {name for name in allowed.get(user, ()) if name.startswith(f"{other}::")} or {f"{other}::"}
    drawn.setdefault(user, set()).update(shown)
for module in sorted(drawn):
    if module not in boxes:
        problems.append(f"code-guide.html: the drawing of the modules leaves out {module} (P-STR-10)")
    for other in sorted(allowed.get(module, set()) ^ drawn[module]):
        problems.append(f"code-guide.html: the drawing and the table do not agree on whether {module} uses {other} (P-STR-10)")

# Each kind of shape and line in a drawing is in the legend below it, and the
# legend has nothing else (P-OPS-5). A kind is a class. `grid` marks the guide lines.
for page in ("architecture.html", "code-guide.html"):
    text = (ROOT / page).read_text()
    for figure in re.findall(r"<figure>.*?</figure>", text, re.S):
        picture, _, legend = figure.partition("</svg>")
        title = re.search(r'aria-label(?:ledby)?="([^"]{0,60})', picture)[1]
        shapes = re.findall(r"<(?:rect|path|circle|ellipse|line|polygon|polyline)\b[^>]*>", re.sub(r"<defs>.*?</defs>", "", picture, flags=re.S))
        classes = [re.search(r'class="([^"]+)"', shape) for shape in shapes]
        drawn_kinds = {"-".join(name[1].split()) if name else "a shape without a class" for name in classes} - {"grid"}
        explained = set(re.findall(r'href="#k-([\w-]+)"', legend))
        for kind in sorted(drawn_kinds ^ explained):
            problems.append(f"{page}: the drawing \"{title}\" and its legend do not agree on {kind} (P-OPS-5)")
        for kind in sorted(explained):
            if f'<symbol id="k-{kind}"' not in text:
                problems.append(f"{page}: the legend shows {kind}, and there is no symbol for it (P-OPS-5)")
        if any("dasharray" in shape or "stroke:" in shape for shape in shapes):
            problems.append(f"{page}: the drawing \"{title}\" has a line that differs without a class of its own (P-OPS-5)")

# The modules keep to their other borders.
for path, text in code.items():
    if SOURCE not in path.parents:
        continue
    file = path.relative_to(SOURCE)
    module, text = file.parts[0].removesuffix(".rs"), without_tests(text)
    if is_for_tests(path):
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

# Nothing in `storage` gets past the guard (P-STR-11). The parts of `storage` take
# a store to put the guard around it, and may not keep it as it is.
for path in (SOURCE / "storage").glob("*.rs"):
    if path.name == "guard.rs" or is_for_tests(path):
        continue
    for line in without_tests(code[path]).splitlines():
        if "dyn KvStore" in line and not re.search(r"pub fn new\(store: |pub async fn check_access\(", line):
            problems.append(f"storage/{path.name}: uses the store without the guard (P-STR-11)")

# Nothing here can delete a table, a backup or many items (P-STR-12).
LOSES_DATA = re.compile(
    r"delete[-_]?table|batch[-_]?write|delete[-_]?backup|delete[-_]?resource[-_]?policy|update[-_]?table\b"
    r"|no-deletion-protection|deletion_protection_enabled\(false|point_in_time_recovery_enabled\(false",
    re.I,
)
scripts = {path: path.read_text() for folder in ("scripts", ".github") for path in (ROOT / folder).rglob("*") if path.is_file()}
for path, text in (code | scripts).items():
    for found in LOSES_DATA.findall(text):
        problems.append(f"{path.relative_to(ROOT)}: has {found}, which can lose the data of tenants (P-STR-12)")

# The access rights in the README let a server delete all kinds of item that the
# service has, except schedules (P-STR-14).
kinds = set(re.findall(r"^//! \| [^|]+ \| `([^`~]+)", code[SOURCE / "storage/table.rs"], re.M)) | {"access-check"}
deletable = re.search(r'"dynamodb:LeadingKeys": \[([^\]]*)\]', (ROOT / "README.md").read_text())
deletable = set(re.findall(r'"([^"~]+)(?:~\*)?"', deletable[1])) if deletable else set()
if deletable != kinds - {"schedule"}:
    problems.append(f"README.md: servers can delete {sorted(deletable)}, and the items are {sorted(kinds)} (P-STR-14)")

# Whatever is told where DynamoDB is makes sure that it is on this machine (P-STR-13).
for path, text in (code | scripts).items():
    if path.name != "checks.yml" and "DYNAMODB_ENDPOINT" in text and "must be on this machine" not in text:
        problems.append(f"{path.relative_to(ROOT)}: uses DYNAMODB_ENDPOINT without checking it (P-STR-13)")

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

# The README lists every reason that an error of the API can have (B-API-6).
variants = re.search(r"pub enum Reason \{\n(.*?)\n\}", code[SOURCE / "api/error.rs"], re.S)[1]
reasons = {re.sub(r"(?<=[a-z])(?=[A-Z])", "_", name).upper() for name in re.findall(r"^    (\w+),$", variants, re.M)}
listed = set(re.findall(r"^\| `([A-Z_]+)` \|", others["README.md"].partition("\n### Errors\n")[2].partition("\n### ")[0], re.M))
for reason in sorted(reasons ^ listed):
    problems.append(f"README.md: the errors and api/error.rs do not agree on {reason} (B-API-6)")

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
