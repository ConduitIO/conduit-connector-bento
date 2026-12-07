#!/usr/bin/env python3
"""License audit of the Go packages linked into the connector binary.

For every module that supplies a package to cmd/connector it finds the license
file and classifies it, and it greps the linked packages' source for the
Redpanda Community License header. It exits non-zero when a module has no
recognised permissive license or any linked file carries the RCL header.

Run from the repository root:  python3 scripts/license_audit.py [--json]
"""
import json
import os
import re
import subprocess
import sys

RCL_MARKERS = (
    "Redpanda Community License",
    "Licensed as a Redpanda Enterprise file",
)
# Checked in order; the first match wins. A copyleft or source-available marker
# is checked before the permissive ones because some files quote several.
CLASSES = [
    ("RCL", re.compile(r"Redpanda Community License", re.I)),
    ("BUSL", re.compile(r"Business Source License", re.I)),
    ("SSPL", re.compile(r"Server Side Public License", re.I)),
    ("Elastic", re.compile(r"Elastic License", re.I)),
    ("MPL-2.0", re.compile(r"Mozilla Public License,? (Version |v\.? ?)?2\.0", re.I)),
    ("AGPL", re.compile(r"GNU AFFERO GENERAL PUBLIC LICENSE", re.I)),
    ("LGPL", re.compile(r"GNU LESSER GENERAL PUBLIC LICENSE", re.I)),
    ("GPL", re.compile(r"GNU GENERAL PUBLIC LICENSE", re.I)),
    ("Apache-2.0", re.compile(r"Apache License\s+Version 2\.0|Licensed under the Apache License, Version 2\.0", re.I)),
    ("MIT", re.compile(r"Permission is hereby granted, free of charge", re.I)),
    ("BSD-3-Clause", re.compile(r"Neither the name of .{0,200}? nor the names of its|may be used to endorse or promote", re.I | re.S)),
    ("BSD-2-Clause", re.compile(r"Redistributions of source code must retain.{0,400}Redistributions in binary form", re.I | re.S)),
    ("ISC", re.compile(r"Permission to use, copy, modify, and/or distribute this software for any", re.I)),
    ("Unlicense", re.compile(r"This is free and unencumbered software", re.I)),
]
PERMISSIVE = {"MIT", "Apache-2.0", "BSD-3-Clause", "BSD-2-Clause", "ISC", "Unlicense"}
# MPL-2.0 is file-level copyleft and still an open-source license; it is allowed
# but reported on its own line so a human sees it.
ALLOWED = PERMISSIVE | {"MPL-2.0"}
LICENSE_FILES = re.compile(r"^(LICEN[CS]E|COPYING|UNLICENSE)([._-].*)?$", re.I)


def classify(text):
    found = [name for name, rx in CLASSES if rx.search(text)]
    if "MPL-2.0" in found:
        # The MPL text names the GPL family as "Secondary Licenses"; that is not
        # a second license of the module.
        found = [c for c in found if c not in ("GPL", "LGPL", "AGPL")]
    return found


def main():
    out = subprocess.run(
        ["go", "list", "-deps", "-f",
         "{{if and (not .Standard) .Module}}{{.Module.Path}}\t{{.Module.Version}}\t{{.Dir}}\t{{.ImportPath}}{{end}}",
         "./cmd/connector"],
        check=True, capture_output=True, text=True).stdout
    mods = {}
    for line in out.splitlines():
        path, ver, d, imp = line.split("\t")
        m = mods.setdefault(path, {"version": ver, "dirs": set(), "pkgs": 0, "root": None})
        m["dirs"].add(d)
        m["pkgs"] += 1
    # Module root: the directory above which the module path stops; take the
    # shortest linked dir and climb until a go.mod or a license file is found.
    gomod = subprocess.run(["go", "list", "-m", "-f", "{{.Path}}\t{{.Dir}}", "all"],
                           check=True, capture_output=True, text=True).stdout
    roots = {}
    for line in gomod.splitlines():
        p, _, d = line.partition("\t")
        if d:
            roots[p] = d
    rows, bad, rcl_files = [], [], []
    for path, m in sorted(mods.items()):
        root = roots.get(path)
        if path == "github.com/conduitio/conduit-connector-bento":
            root = os.getcwd()
        classes, lic_name = [], None
        # A nested module (github.com/x/y/sub) without a license file of its own
        # is covered by the license of the enclosing module (github.com/x/y).
        cands, p = [path], path
        while "/" in p:
            p = p.rsplit("/", 1)[0]
            cands.append(p)
        for cand in cands:
            croot = os.getcwd() if cand == "github.com/conduitio/conduit-connector-bento" else roots.get(cand)
            if not (croot and os.path.isdir(croot)):
                continue
            for fn in sorted(os.listdir(croot)):
                if LICENSE_FILES.match(fn) and os.path.isfile(os.path.join(croot, fn)):
                    with open(os.path.join(croot, fn), errors="replace") as f:
                        c = classify(f.read())
                    if c:
                        classes, lic_name = c, (fn if cand == path else f"{cand}:{fn}")
                        break
            if classes:
                break
        # RCL header scan over the linked packages of this module.
        for d in m["dirs"]:
            for fn in os.listdir(d):
                if fn.endswith(".go") and not fn.endswith("_test.go"):
                    with open(os.path.join(d, fn), errors="replace") as f:
                        head = f.read(2048)
                    if any(k in head for k in RCL_MARKERS):
                        rcl_files.append(os.path.join(d, fn))
        primary = classes[0] if classes else "UNKNOWN"
        if primary not in ALLOWED or any(c in ("RCL", "BUSL", "SSPL", "Elastic", "AGPL", "GPL", "LGPL") for c in classes):
            bad.append((path, m["version"], classes or ["UNKNOWN"], lic_name))
        rows.append({"module": path, "version": m["version"], "license": primary, "all_matches": classes,
                     "file": lic_name, "linked_packages": m["pkgs"]})
    summary = {}
    for r in rows:
        summary[r["license"]] = summary.get(r["license"], 0) + 1
    if "--json" in sys.argv:
        json.dump({"modules": rows, "summary": summary, "rcl_header_files": rcl_files}, sys.stdout, indent=1)
        print()
    else:
        print(f"{len(rows)} modules link into cmd/connector")
        for k, v in sorted(summary.items()):
            print(f"  {k}: {v}")
        for r in rows:
            if r["license"] not in ("MIT", "Apache-2.0", "BSD-3-Clause", "BSD-2-Clause", "ISC"):
                print(f"  note: {r['module']} {r['version']} -> {r['license']} ({r['file']}) {r['all_matches']}")
        print(f"files with a Redpanda Community License header: {len(rcl_files)}")
    for f in rcl_files:
        print("RCL HEADER:", f, file=sys.stderr)
    for b in bad:
        print("NOT ALLOWED:", b, file=sys.stderr)
    return 1 if (bad or rcl_files) else 0


if __name__ == "__main__":
    sys.exit(main())
