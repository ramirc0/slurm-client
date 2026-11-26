#!/usr/bin/env python3
"""Diff the wire layout of one Slurm pack or unpack function between two releases.

Each release keeps one arm per protocol version in the function. This prints a diff of the buffer
calls that each release's own arm makes, in order, so a walk can be checked or extended field by
field.

    scripts/layout_diff.py ../references/SchedMD-slurm src/common/slurm_protocol_pack.c \
        _unpack_node_info_members slurm-23-11-4-1:23_11 slurm-25-11-9-1:25_11
"""

import difflib
import re
import subprocess
import sys

VERSIONS = {
    "MIN": 0,
    "23_02": 39,
    "23_11": 40,
    "24_05": 41,
    "24_11": 42,
    "25_05": 43,
    "25_11": 44,
}
CONDITION = re.compile(
    r"(?:[\w.>-]*?)protocol_version\s*>=\s*SLURM_(\w+?)_PROTOCOL_VERSION"
)
CALL = re.compile(r"\b(\w+)\s*\(([^;]*?\bbuffer\b[^;]*?)\)\s*[;)!=]", re.DOTALL)


def block(source, open_brace):
    """The text between the brace at `open_brace` and the one that closes it."""
    depth = 0
    for i in range(open_brace, len(source)):
        if source[i] == "{":
            depth += 1
        elif source[i] == "}":
            depth -= 1
            if depth == 0:
                return source[open_brace + 1 : i]
    raise ValueError("unbalanced braces")


def body(source, name):
    start = re.search(
        r"^[\w \*]*\b" + re.escape(name) + r"\s*\([^;{]*\)\s*\{", source, re.MULTILINE
    )
    if not start:
        sys.exit(f"no function {name}")
    return block(source, start.end() - 1)


def arm(text, target):
    """`text` with each chain of version tests replaced by the arm that `target` takes."""
    out, i = [], 0
    while True:
        test = re.compile(r"\bif\s*\(").search(text, i)
        if not test:
            out.append(text[i:])
            return "".join(out)
        depth, j = 0, test.end() - 1
        while True:
            if text[j] == "(":
                depth += 1
            elif text[j] == ")":
                depth -= 1
                if depth == 0:
                    break
            j += 1
        version = CONDITION.fullmatch(text[test.end() : j].strip())
        if not version:
            out.append(text[i : j + 1])
            i = j + 1
            continue
        out.append(text[i : test.start()])
        chosen, k = None, j + 1
        while True:
            open_brace = text.index("{", k)
            inner = block(text, open_brace)
            end = open_brace + len(inner) + 2
            if chosen is None and (
                version is None or VERSIONS[version.group(1)] <= target
            ):
                chosen = inner
            rest = re.compile(r"\s*else\s*(if\s*\(([^{]*)\)\s*)?(?=\{)").match(
                text, end
            )
            if not rest:
                k = end
                break
            version = (
                CONDITION.fullmatch(rest.group(2).strip()) if rest.group(2) else None
            )
            if rest.group(2) and not version:
                k = end
                break
            k = rest.end()
        out.append(arm(chosen or "", target))
        i = k


def calls(repo, path, name, release):
    tag, version = release.split(":")
    source = subprocess.run(
        ["git", "-C", repo, "show", f"{tag}:{path}"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    lines = []
    for call in CALL.finditer(arm(body(source, name), VERSIONS[version])):
        first = re.sub(r"\s+", " ", call.group(2)).split(",")[0].strip()
        first = re.sub(r"^[&(*]+|\(\w+ \*+\)\s*&?", "", first)
        first = re.sub(r"^\w+->", "", first)
        function = call.group(1).replace("safe_", "").replace("_xmalloc", "")
        lines.append(f"{function} {first}")
    return lines


def main():
    if len(sys.argv) != 6:
        sys.exit(__doc__)
    repo, path, name, old, new = sys.argv[1:]
    diff = difflib.unified_diff(
        calls(repo, path, name, old),
        calls(repo, path, name, new),
        old,
        new,
        n=1,
        lineterm="",
    )
    print("\n".join(diff))


if __name__ == "__main__":
    main()
