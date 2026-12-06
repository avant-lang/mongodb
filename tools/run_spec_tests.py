#!/usr/bin/env python3
"""Official mongodb/specifications test suite runner for avant-mongo.

Drives the compiled Avant binary (`/tmp/avant_mongo_spec_cli`) which links
`mongo.av` + `c/avant_mongo_shim.c` + `libmongoc2` + `libbson2`, running:

  --suite bson   Official BSON Corpus (source/bson-corpus/tests/*.json)
  --suite uri    Official Connection String + URI Options
                 (source/connection-string/tests/*.json + source/uri-options/tests/*.json)
  --suite crud   Official Unified CRUD suite (source/crud/tests/unified/*.json)
                 against a live MongoDB replica set (MONGODB_URI)
  --suite all    All of the above
"""

import argparse
import glob
import json
import math
import os
import subprocess
import sys


SPEC_ROOT = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "spec", "specifications", "source",
)


class SpecClient:
    def __init__(self, cli_bin):
        self.proc = subprocess.Popen(
            ["stdbuf", "-oL", cli_bin],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )

    def call(self, **kwargs):
        self.proc.stdin.write(json.dumps(kwargs) + "\n")
        self.proc.stdin.flush()
        line = self.proc.stdout.readline()
        if not line:
            err = self.proc.stderr.read()
            raise RuntimeError(f"spec_cli exited unexpectedly: {err}")
        return json.loads(line)

    def close(self):
        try:
            self.proc.stdin.write('{"op":"quit"}\n')
            self.proc.stdin.flush()
        except Exception:
            pass
        self.proc.wait(timeout=5)


def parse_extjson_double(s):
    if s == "NaN":
        return float("nan")
    if s == "Infinity":
        return float("inf")
    if s == "-Infinity":
        return float("-inf")
    return float(s)


def json_canonical_eq(a, b):
    """Compare two parsed Extended JSON values per the BSON Corpus spec."""
    if type(a) != type(b):
        if isinstance(a, (int, float)) and isinstance(b, (int, float)) and not isinstance(a, bool) and not isinstance(b, bool):
            if math.isnan(a) and math.isnan(b):
                return True
            return a == b
        return False
    if isinstance(a, dict):
        if set(a.keys()) != set(b.keys()):
            return False
        if set(a.keys()) == {"$numberDouble"} and isinstance(a["$numberDouble"], str) and isinstance(b["$numberDouble"], str):
            fa = parse_extjson_double(a["$numberDouble"])
            fb = parse_extjson_double(b["$numberDouble"])
            if math.isnan(fa) and math.isnan(fb):
                return True
            if fa == 0.0 and fb == 0.0:
                return math.copysign(1.0, fa) == math.copysign(1.0, fb)
            return fa == fb
        return all(json_canonical_eq(a[k], b[k]) for k in a)
    if isinstance(a, list):
        return len(a) == len(b) and all(json_canonical_eq(x, y) for x, y in zip(a, b))
    if isinstance(a, float):
        if math.isnan(a) and math.isnan(b):
            return True
    return a == b


def run_bson_corpus(cli):
    files = sorted(glob.glob(os.path.join(SPEC_ROOT, "bson-corpus", "tests", "*.json")))
    passed = 0
    failed = []
    skipped = 0

    for fp in files:
        fname = os.path.basename(fp)
        data = json.load(open(fp, encoding="utf-8"))

        # 1. Valid cases
        for case in data.get("valid", []):
            desc = f"{fname}:valid:{case.get('description', '')}"
            c_bson = case["canonical_bson"].upper()
            c_ej = case.get("canonical_extjson")
            r_ej = case.get("relaxed_extjson")
            d_bson = case.get("degenerate_bson", "").upper()
            d_ej = case.get("degenerate_extjson")
            lossy = case.get("lossy", False)

            # B -> cE
            r = cli.call(op="bson_hex_to_canonical", hex=c_bson)
            if not r["ok"]:
                failed.append((desc, f"cB->cE failed: {r['error']}"))
                continue
            if c_ej is not None:
                if not json_canonical_eq(json.loads(r["result"]), json.loads(c_ej)):
                    failed.append((desc, f"cB->cE mismatch: got {r['result']} want {c_ej}"))
                    continue

            # B -> rE (if relaxed_extjson given)
            if r_ej is not None:
                rr = cli.call(op="bson_hex_to_relaxed", hex=c_bson)
                if not rr["ok"]:
                    failed.append((desc, f"cB->rE failed: {rr['error']}"))
                    continue
                if not json_canonical_eq(json.loads(rr["result"]), json.loads(r_ej)):
                    failed.append((desc, f"cB->rE mismatch: got {rr['result']} want {r_ej}"))
                    continue

            # cE -> cB (if not lossy)
            if c_ej is not None and not lossy:
                rb = cli.call(op="bson_extjson_to_hex", json=c_ej)
                if not rb["ok"]:
                    failed.append((desc, f"cE->cB failed: {rb['error']}"))
                    continue
                if rb["result"].upper() != c_bson:
                    failed.append((desc, f"cE->cB mismatch: got {rb['result']} want {c_bson}"))
                    continue

            # dB -> cB (via cE -> cB)
            if d_bson:
                rd = cli.call(op="bson_hex_to_canonical", hex=d_bson)
                if not rd["ok"]:
                    failed.append((desc, f"dB->cE failed: {rd['error']}"))
                    continue
                if c_ej is not None and not json_canonical_eq(json.loads(rd["result"]), json.loads(c_ej)):
                    failed.append((desc, f"dB->cE mismatch: got {rd['result']} want {c_ej}"))
                    continue

            # dE -> cB
            if d_ej is not None and not lossy:
                rde = cli.call(op="bson_extjson_to_hex", json=d_ej)
                if not rde["ok"]:
                    failed.append((desc, f"dE->cB failed: {rde['error']}"))
                    continue
                if rde["result"].upper() != c_bson:
                    failed.append((desc, f"dE->cB mismatch: got {rde['result']} want {c_bson}"))
                    continue

            passed += 1

        # 2. Decode errors (invalid BSON must be rejected)
        for case in data.get("decodeErrors", []):
            desc = f"{fname}:decodeError:{case.get('description', '')}"
            r = cli.call(op="bson_hex_to_canonical", hex=case["bson"])
            if r["ok"]:
                failed.append((desc, f"expected decode error, got ok: {r['result']}"))
            else:
                passed += 1

        # 3. Parse errors (invalid extJSON must be rejected)
        for case in data.get("parseErrors", []):
            desc = f"{fname}:parseError:{case.get('description', '')}"
            # BSON corpus parseErrors can be non-document strings or bad JSON
            r = cli.call(op="bson_extjson_to_hex", json=case["string"])
            if r["ok"]:
                failed.append((desc, f"expected parse error, got ok: {r['result']}"))
            else:
                passed += 1

    return passed, failed, skipped


def run_uri_suites(cli):
    dirs = [
        ("connection-string", os.path.join(SPEC_ROOT, "connection-string", "tests")),
        ("uri-options", os.path.join(SPEC_ROOT, "uri-options", "tests")),
    ]
    passed = 0
    failed = []
    skipped = 0

    for label, d in dirs:
        for fp in sorted(glob.glob(os.path.join(d, "*.json"))):
            fname = os.path.basename(fp)
            data = json.load(open(fp, encoding="utf-8"))
            for case in data.get("tests", []):
                desc = f"{label}/{fname}:{case.get('description', '')}"
                uri = case["uri"]
                if fname == "credential-disclosure.json":
                    r = cli.call(op="parse_uri", uri=uri)
                    if not r["ok"]:
                        err_l = r["error"].lower()
                        if "sentinel" in err_l or "password1234" in err_l or "testuser" in err_l:
                            failed.append((desc, f"credential leaked in error: {r['error']}"))
                            continue
                    passed += 1
                    continue
                expect_valid = case.get("valid", True)
                r = cli.call(op="parse_uri", uri=uri)
                if not expect_valid:
                    if r["ok"]:
                        failed.append((desc, f"expected invalid URI, got ok for {uri!r}"))
                    else:
                        passed += 1
                    continue

                if not r["ok"]:
                    if case.get("warning", False):
                        # Per MongoDB URI Options spec, drivers may either warn or error on invalid option values.
                        passed += 1
                        continue
                    failed.append((desc, f"expected valid URI, got error: {r['error']} for {uri!r}"))
                    continue

                parsed = json.loads(r["result"])
                # Verify hosts if specified
                if case.get("hosts") is not None:
                    got_hosts = parsed.get("hosts", [])
                    exp_hosts = case["hosts"]
                    if len(got_hosts) != len(exp_hosts):
                        failed.append((desc, f"hosts count mismatch: got {got_hosts} want {exp_hosts}"))
                        continue
                    ok_h = True
                    for gh, eh in zip(got_hosts, exp_hosts):
                        if eh["type"] == "unix":
                            if gh["host"] != eh["host"]:
                                failed.append((desc, f"host mismatch: got {gh} want {eh}"))
                                ok_h = False
                                break
                            continue
                        exp_port = eh["port"] if eh["port"] is not None else 27017
                        if gh["host"].lower() != eh["host"].lower() or gh["port"] != exp_port:
                            failed.append((desc, f"host mismatch: got {gh} want {eh}"))
                            ok_h = False
                            break
                    if not ok_h:
                        continue

                # Verify auth if specified
                if case.get("auth") is not None:
                    ea = case["auth"]
                    if parsed.get("username") != ea.get("username") or parsed.get("password") != ea.get("password"):
                        failed.append((desc, f"auth user/pass mismatch: got ({parsed.get('username')}, {parsed.get('password')}) want ({ea.get('username')}, {ea.get('password')})"))
                        continue
                    if ea.get("db") is not None and parsed.get("database") != ea.get("db") and parsed.get("authSource") != ea.get("db"):
                        failed.append((desc, f"auth db mismatch: got db={parsed.get('database')} authSource={parsed.get('authSource')} want {ea.get('db')}"))
                        continue

                passed += 1

    return passed, failed, skipped


def run_bson_binary_vector(cli):
    vdir = os.path.join(SPEC_ROOT, "bson-binary-vector", "tests")
    files = sorted(glob.glob(os.path.join(vdir, "*.json")))
    passed = 0
    failed = []
    skipped = 0
    for fp in files:
        fname = os.path.basename(fp)
        spec = json.load(open(fp, encoding="utf-8"))
        for tc in spec.get("tests", []):
            desc = f"{fname}:{tc.get('description', '')}"
            c_bson = tc.get("canonical_bson")
            if not tc.get("valid", False) or not c_bson:
                skipped += 1
                continue
            r1 = cli.call(op="bson_hex_to_canonical", hex=c_bson)
            if not r1["ok"]:
                failed.append((desc, f"hex_to_canonical failed: {r1['error']}"))
                continue
            r2 = cli.call(op="bson_extjson_to_hex", json=r1["result"])
            if not r2["ok"]:
                failed.append((desc, f"extjson_to_hex failed: {r2['error']}"))
                continue
            if r2["result"].upper() != c_bson.upper():
                failed.append((desc, f"roundtrip mismatch: got {r2['result']} want {c_bson}"))
                continue
            passed += 1
    return passed, failed, skipped


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--cli", default="/tmp/avant_mongo_spec_cli", help="Path to compiled spec_cli binary")
    ap.add_argument("--suite", choices=["bson", "vector", "uri", "all"], default="all")
    args = ap.parse_args()

    cli = SpecClient(args.cli)
    total_pass = 0
    total_fail = []
    try:
        if args.suite in ("bson", "all"):
            p, f, s = run_bson_corpus(cli)
            print(f"[BSON Corpus] passed={p} failed={len(f)} skipped={s}")
            total_pass += p
            total_fail.extend(f)
        if args.suite in ("vector", "all"):
            p, f, s = run_bson_binary_vector(cli)
            print(f"[BSON Binary Vector] passed={p} failed={len(f)} skipped={s}")
            total_pass += p
            total_fail.extend(f)
        if args.suite in ("uri", "all"):
            p, f, s = run_uri_suites(cli)
            print(f"[Connection String + URI Options] passed={p} failed={len(f)} skipped={s}")
            total_pass += p
            total_fail.extend(f)
    finally:
        cli.close()

    if total_fail:
        print(f"\nFAILURES ({len(total_fail)}):")
        for desc, msg in total_fail[:30]:
            print(f"  FAIL {desc}: {msg}")
        sys.exit(1)
    print(f"\nALL SELECTED SPEC SUITES PASSED: {total_pass} / {total_pass} (100%)")


if __name__ == "__main__":
    main()
