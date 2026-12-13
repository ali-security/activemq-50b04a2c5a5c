"""Print a surefire test summary and one line per skipped test with its reason.

JUnit Assume skips only carry a bare matcher message ("got: <true>, expected:
is <false>"), so for those the report also prints the assume statement from
the test method's source, which names the parameter the test is limited to.
"""
import glob
import os
import re
import sys
import xml.etree.ElementTree as ET


def assume_lines(module, classname, method):
    """Return the Assume.* statements in the test method body, if any."""
    rel = classname.split("$")[0].replace(".", "/") + ".java"
    path = os.path.join(module, "src/test/java", rel)
    if not os.path.exists(path):
        return []
    src = open(path, encoding="utf-8", errors="replace").read()
    m = re.search(r"void\s+" + re.escape(method) + r"\s*\(", src)
    if not m:
        return []
    start = src.index("{", m.end())
    depth, i = 0, start
    while i < len(src):
        if src[i] == "{":
            depth += 1
        elif src[i] == "}":
            depth -= 1
            if depth == 0:
                break
        i += 1
    body = src[start:i]
    return [ln.strip() for ln in body.splitlines() if re.search(r"\bassume\w*\(", ln, re.I)]


totals = {"tests": 0, "failures": 0, "errors": 0, "skipped": 0}
skips = []
for module in sys.argv[1:]:
    mod = {"tests": 0, "failures": 0, "errors": 0, "skipped": 0}
    for path in sorted(glob.glob(module + "/target/surefire-reports/TEST-*.xml")):
        suite = ET.parse(path).getroot()
        for key in mod:
            mod[key] += int(suite.get(key, "0") or 0)
        for case in suite.iter("testcase"):
            sk = case.find("skipped")
            if sk is not None:
                reason = (sk.get("message") or (sk.text or "").strip() or "@Ignore / assumption (no message)")
                reason = reason.splitlines()[0][:200]
                name = case.get("name")
                pm = re.match(r"([^\[]+)(\[.*\])?$", name)
                if pm:
                    assumes = assume_lines(module, case.get("classname"), pm.group(1))
                    if assumes:
                        reason = "JUnit assumption not met for parameters %s: %s (%s)" % (
                            pm.group(2) or "[]", "; ".join(assumes), reason)
                skips.append("%s: %s#%s -- %s" % (module, case.get("classname"), name, reason))
    for key in totals:
        totals[key] += mod[key]
    print("MODULE %s: Tests run: %d, Failures: %d, Errors: %d, Skipped: %d, Passed: %d" % (
        module, mod["tests"], mod["failures"], mod["errors"], mod["skipped"],
        mod["tests"] - mod["failures"] - mod["errors"] - mod["skipped"]))
print("SKIPPED TESTS (%d):" % len(skips))
for line in skips:
    print("  SKIPPED " + line)
print("TOTAL: Tests run: %d, Failures: %d, Errors: %d, Skipped: %d, Passed: %d" % (
    totals["tests"], totals["failures"], totals["errors"], totals["skipped"],
    totals["tests"] - totals["failures"] - totals["errors"] - totals["skipped"]))
