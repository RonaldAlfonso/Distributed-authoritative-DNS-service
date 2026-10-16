#!/usr/bin/env python3
"""
Create labels, milestones and issues on GitHub from docs/project-plan.md.

Usage (from the repo root, with gh auth login already done):
    python3 create_issues.py --dry-run     # show what would be created
    python3 create_issues.py               # create everything
    python3 create_issues.py --only SA     # only issues whose ID starts with SA

Idempotent: issues whose title already exists are skipped.
"""
import argparse
import json
import re
import subprocess
import sys

PLAN = "docs/project-plan.md"
FENCE = "`" * 3

MILESTONES = {
    "SA": "M0 State of the art",
    "RQ": "M1 Requirements and design",
    "DS": "M1 Requirements and design",
    "AR": "M2 Architecture and testing",
    "TS": "M2 Architecture and testing",
    "ST": "M3 Setup and schedule",
}

LABEL_COLORS = {
    "state-of-the-art": "1d76db",
    "requirements": "0e8a16",
    "design": "5319e7",
    "architecture": "006b75",
    "testing": "fbca04",
    "setup": "c5def5",
    "decision": "d93f0b",
    "blocking": "b60205",
    "priority:high": "e11d21",
    "priority:medium": "ff9f1a",
    "priority:low": "bfdadc",
}

ISSUE_RE = re.compile(r"^## \[([A-Z]{2}-\d\d)\] (.+)$")


def parse_issues(text):
    """Return a list of dicts: id, title, labels, deps, body."""
    issues, cur, in_code = [], None, False
    for line in text.splitlines():
        if line.startswith(FENCE):
            in_code = not in_code
        m = None if in_code else ISSUE_RE.match(line)
        if m:
            cur = {"id": m.group(1), "title": f"[{m.group(1)}] {m.group(2)}",
                   "labels": [], "deps": "", "lines": []}
            issues.append(cur)
            continue
        if cur and not in_code and re.match(r"^#{1,2} ", line):
            cur = None
            continue
        if cur is None:
            continue
        if line.startswith("**Labels:**"):
            head = line.split("·")[0]
            cur["labels"] = re.findall(r"`([^`]+)`", head)
            dep = re.search(r"\*\*Depends on:\*\*\s*(.*)$", line)
            cur["deps"] = dep.group(1).strip() if dep else ""
            continue
        cur["lines"].append(line)

    for i in issues:
        body = "\n".join(i.pop("lines")).strip()
        body = re.sub(r"\n---\s*$", "", body).strip()
        if i["deps"]:
            body = f"**Depends on:** {i['deps']}\n\n{body}"
        i["body"] = body
    return issues


def gh(*args, check=True):
    return subprocess.run(["gh", *args], check=check, text=True, capture_output=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--only", help="ID prefix, e.g. SA or DS")
    ap.add_argument("--plan", default=PLAN)
    args = ap.parse_args()

    with open(args.plan, encoding="utf-8") as f:
        issues = parse_issues(f.read())
    if args.only:
        issues = [i for i in issues if i["id"].startswith(args.only)]
    print(f"{len(issues)} issues found in {args.plan}")

    if args.dry_run:
        for i in issues:
            print(f"- {i['title']}  | {MILESTONES[i['id'][:2]]} | {', '.join(i['labels'])}")
        return

    print("Creating labels...")
    for name, color in LABEL_COLORS.items():
        gh("label", "create", name, "--color", color, "--force")

    print("Creating milestones...")
    existing = json.loads(gh("api", "repos/:owner/:repo/milestones?state=all&per_page=100").stdout)
    have = {m["title"] for m in existing}
    for title in dict.fromkeys(MILESTONES.values()):
        if title not in have:
            gh("api", "repos/:owner/:repo/milestones", "-f", f"title={title}")

    print("Creating issues...")
    out = gh("issue", "list", "--state", "all", "--limit", "500", "--json", "title").stdout
    done = {x["title"] for x in json.loads(out)}
    for i in issues:
        if i["title"] in done:
            print(f"  skipped (already exists): {i['title']}")
            continue
        cmd = ["issue", "create", "--title", i["title"], "--body", i["body"],
               "--milestone", MILESTONES[i["id"][:2]]]
        for l in i["labels"]:
            cmd += ["--label", l]
        r = gh(*cmd, check=False)
        if r.returncode:
            print(f"  ERROR on {i['title']}: {r.stderr.strip()}", file=sys.stderr)
        else:
            print(f"  created: {i['title']}")


if __name__ == "__main__":
    main()
