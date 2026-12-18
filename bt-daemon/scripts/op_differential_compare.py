"""Compares op recordings for scripts/op-differential.sh.

    op_differential_compare.py <work-dir>

The recorder writes lines already normalized (src/translate/op_record.rs),
so recordings compare as text. Recordings that differ between the two base
runs depend on time, randomness or thread scheduling and are skipped.
Recordings only head produces have nothing to compare against and are listed;
recordings head no longer produces count as differences.
"""
import difflib, json, os, sys

work = sys.argv[1]

def read(name, file):
    path = os.path.join(work, name, file)
    if not os.path.exists(path):
        return None
    with open(path, "rb") as f:
        return f.read()

def files(name):
    root = os.path.join(work, name)
    return set(os.listdir(root)) if os.path.isdir(root) else set()

def pretty(data):
    lines = []
    for line in (data or b"").decode().splitlines():
        try:
            lines.extend(json.dumps(json.loads(line), indent=1).splitlines())
        except json.JSONDecodeError:
            lines.append(line)
    return lines

runs = {name: files(name) for name in ("base-1", "base-2", "head-1")}
empty = [name for name, found in runs.items() if not found]
if empty:
    sys.exit(f"no recordings from {', '.join(empty)}; see the .log files in {work}")

names = set().union(*runs.values())
noisy, added, changed = [], [], []
for file in sorted(names):
    b1, b2, h = read("base-1", file), read("base-2", file), read("head-1", file)
    if b1 != b2:
        noisy.append(file)
    elif b1 is None:
        added.append(file)
    elif b1 != h:
        changed.append((file, b1, h))

print(f"{len(names)} recordings; {len(noisy)} vary between base runs and are skipped; "
      f"{len(added)} are new in head; {len(changed)} differ")
for file in noisy:
    print(f"  noisy: {file}")
for file in added:
    print(f"  new: {file}")
for file, a, b in changed:
    print(f"\n=== {file}")
    diff = difflib.unified_diff(pretty(a), pretty(b), "base", "head", lineterm="", n=2)
    for line in list(diff)[:80]:
        print(line)
print(f"\nrecordings kept in {work}")
sys.exit(1 if changed else 0)
