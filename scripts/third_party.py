import json
import os
import re
import subprocess
import sys

PROGRAMS = ["lost-scores-gui", "lost-scores-cli"]
TARGETS = ["x86_64-pc-windows-msvc", "x86_64-unknown-linux-gnu", "aarch64-apple-darwin"]
TEXT_NAMES = ("LICEN", "COPYING", "NOTICE", "UNLICENSE", "COPYRIGHT")
PREFERRED = ["MIT", "Zlib", "BSD-3-Clause", "BSD-2-Clause", "ISC", "BSL-1.0", "Apache-2.0"]
MARKS = {
    "Apache-2.0": ("APACHE", "Apache License"),
    "Zlib": ("ZLIB", "This software is provided 'as-is'"),
    "BSL-1.0": ("BOOST", "Boost Software License"),
}
MIT = """MIT License

Copyright (c) {holders}

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
"""
RULE = "=" * 78


class Unlicensed(Exception):
    pass


def libraries(graphs, roots):
    found = {}
    for graph in graphs:
        packages = {package["id"]: package for package in graph["packages"]}
        links = {
            node["id"]: [
                dep["pkg"]
                for dep in node["deps"]
                if any(kind["kind"] is None for kind in dep["dep_kinds"])
            ]
            for node in graph["resolve"]["nodes"]
        }
        waiting = [key for key, package in packages.items() if package["name"] in roots]
        seen = set()
        while waiting:
            key = waiting.pop()
            if key in seen:
                continue
            seen.add(key)
            waiting += links.get(key, [])
        for key in seen:
            if packages[key]["source"] is not None:
                found[key] = packages[key]
    return sorted(found.values(), key=lambda package: (package["name"], package["version"]))


def tidy(text):
    return "\n".join(line.rstrip() for line in text.replace("\r\n", "\n").split("\n")).strip()


def own_texts(package):
    folder = os.path.dirname(package["manifest_path"])
    several = os.path.join(folder, "LICENSES")
    found = [
        (folder, name) for name in sorted(os.listdir(folder)) if name.upper().startswith(TEXT_NAMES)
    ]
    if os.path.isdir(several):
        open_ones = [name for name in choices(package) if not name.startswith("LicenseRef")]
        found += [
            (several, name)
            for name in sorted(os.listdir(several))
            if os.path.splitext(name)[0] in open_ones
        ]
    texts = []
    for home, name in found:
        path = os.path.join(home, name)
        if os.path.isfile(path):
            with open(path, encoding="utf-8", errors="replace") as file:
                texts.append((name, tidy(file.read())))
    return texts


def choices(package):
    words = re.split(r"[\s()/]+", package["license"] or "")
    return [word for word in words if word and word not in ("OR", "AND", "WITH")]


def holders(package):
    names = [re.sub(r"\s*<[^>]*>", "", author).strip() for author in package["authors"]]
    return ", ".join(name for name in names if name) or f"the {package['name']} authors"


def standard_texts(packages):
    texts = {}
    for licence, (mark, words) in MARKS.items():
        found = {}
        for package in packages:
            for name, text in own_texts(package):
                alone = choices(package) == [licence]
                if words in text and (mark in name.upper() or alone):
                    found[text] = found.get(text, 0) + 1
        if found:
            texts[licence] = max(sorted(found), key=found.get)
    return texts


def text_of(package, standard):
    for licence in PREFERRED:
        if licence not in choices(package):
            continue
        if licence == "MIT":
            return tidy(MIT.format(holders=holders(package)))
        if licence in standard:
            return standard[licence]
    raise Unlicensed(f"{package['name']} {package['version']}: {package['license']}")


def document(packages):
    standard = standard_texts(packages)
    users = {}
    for package in packages:
        texts = [text for _, text in own_texts(package)] or [text_of(package, standard)]
        for text in texts:
            users.setdefault(text, []).append(package)
    parts = ["Libraries built into the programs, and their licences.", ""]
    for package in packages:
        address = f" {package['repository']}" if package["repository"] else ""
        licence = package["license"] or "its own text below"
        parts.append(f"{package['name']} {package['version']}: {licence}{address}")
    for text, using in users.items():
        names = ", ".join(f"{package['name']} {package['version']}" for package in using)
        parts += ["", RULE, names, RULE, "", text]
    return "\n".join(parts) + "\n"


def graph_of(target):
    command = ["cargo", "metadata", "--locked", "--format-version", "1", "--filter-platform", target]
    return json.loads(subprocess.run(command, check=True, stdout=subprocess.PIPE).stdout)


def main():
    if len(sys.argv) != 2:
        sys.exit("usage: python3 scripts/third_party.py <output file>")
    packages = libraries([graph_of(target) for target in TARGETS], PROGRAMS)
    try:
        text = document(packages)
    except Unlicensed as error:
        sys.exit(f"no licence text: {error}")
    with open(sys.argv[1], "w", encoding="utf-8", newline="\n") as file:
        file.write(text)
    print(f"{len(packages)} libraries, {len(text)} characters")


if __name__ == "__main__":
    main()
