
"""
Generate an auto-report of "dead buttons": statically visible callback_data
used in the bot's runtime modules that have no corresponding handler.
Usage:
  python scripts/dead_button_report.py
Outputs:
  dead_buttons_report.json and dead_buttons_report.csv in the project root.
"""
import ast
import csv
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
files = sorted(path for path in ROOT.glob("*.py") if path.is_file())
code = {
    path.name: path.read_text(encoding="utf-8")
    for path in files
}

# 1) Collect callback_data literals and f-string prefixes from runtime files.
kb = code.get("keyboards.py","")
callbacks = set(re.findall(r'callback_data\s*=\s*["\\\']([^"\\\']+)["\\\']', kb))


def _callback_literal_or_prefix(node):
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr):
        prefix_parts = []
        for part in node.values:
            if not isinstance(part, ast.Constant) or not isinstance(part.value, str):
                break
            prefix_parts.append(part.value)
        prefix = "".join(prefix_parts)
        return prefix or None
    return None


for filename, source in code.items():
    try:
        source_tree = ast.parse(source, filename=filename)
    except SyntaxError:
        continue
    for node in ast.walk(source_tree):
        if not isinstance(node, ast.Call):
            continue
        for keyword in node.keywords:
            if keyword.arg != "callback_data":
                continue
            callback = _callback_literal_or_prefix(keyword.value)
            if callback:
                callbacks.add(callback)

# Permission-filtered menus keep some buttons as ``(label, callback)`` pairs
# before passing them to a small row builder. Include those pairs explicitly;
# the old regex saw only direct ``callback_data=`` keyword arguments and made
# the report silently lose most of the administrator dashboard.
try:
    keyboard_tree = ast.parse(kb)
except SyntaxError:
    keyboard_tree = None
if keyboard_tree is not None:
    admin_function = next(
        (
            node
            for node in keyboard_tree.body
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
            and node.name == "kb_admin"
        ),
        None,
    )
    if admin_function is not None:
        for node in ast.walk(admin_function):
            if not isinstance(node, ast.Tuple) or len(node.elts) != 2:
                continue
            callback_node = node.elts[1]
            if not isinstance(callback_node, ast.Constant) or not isinstance(
                callback_node.value, str
            ):
                continue
            callback = callback_node.value
            if callback.startswith(("adm_", "alog:")) or callback in {
                "admin",
                "admin:refresh",
                "menu",
            }:
                callbacks.add(callback)

# 2) collect handler patterns from every runtime module.  Profile callbacks,
# for example, live in features_ext.py and are registered from app.py.
all_code = "\n".join(code.values())
pat_eq = re.findall(r'F\.data\s*==\s*["\\\']([^"\\\']+)["\\\']', all_code)
pat_sw = re.findall(r'F\.data\.startswith\(\s*["\\\']([^"\\\']+)["\\\']', all_code)

handlers_exact = set(pat_eq)
handlers_prefix = set(pat_sw)

# define function to check coverage
covered = set()
uncovered = set()
for c in callbacks:
    if c in handlers_exact:
        covered.add(c)
        continue
    if any(c.startswith(p) for p in handlers_prefix):
        covered.add(c)
        continue
    if c.endswith(":") and any(handler.startswith(c) for handler in handlers_exact):
        covered.add(c)
        continue
    uncovered.add(c)

report = {
    "total_callbacks": len(callbacks),
    "covered": sorted(covered),
    "uncovered": sorted(uncovered),
    "handlers_exact": sorted(handlers_exact),
    "handlers_prefix": sorted(handlers_prefix),
}

out_json = ROOT / "dead_buttons_report.json"
with out_json.open("w", encoding="utf-8") as f:
    json.dump(report, f, ensure_ascii=False, indent=2)

# CSV
out_csv = ROOT / "dead_buttons_report.csv"
with out_csv.open("w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["callback_data","status"])
    for c in sorted(callbacks):
        w.writerow([c, "COVERED" if c in covered else "DEAD"])

print("Report saved in the project root.")
if uncovered:
    print("\nDead buttons detected:", len(uncovered))
    for u in sorted(uncovered):
        print("  -", u)
else:
    print("\nNo dead buttons found (by static scan).")
