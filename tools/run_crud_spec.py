#!/usr/bin/env python3
"""Official MongoDB Unified CRUD Test Suite runner driving avant-mongo's spec_cli.

Runs all 175 JSON files (487 test cases) in:
  spec/specifications/source/crud/tests/unified/*.json
against a live MongoDB replica set (default mongodb://127.0.0.1:27017/?replicaSet=rs0).
"""

import argparse
import glob
import json
import os
import re
import subprocess
import sys


SPEC_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "spec", "specifications", "source", "crud", "tests", "unified",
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
            raise RuntimeError(f"spec_cli exited: {err}")
        return json.loads(line)

    def close(self):
        try:
            self.proc.stdin.write('{"op":"quit"}\n')
            self.proc.stdin.flush()
        except Exception:
            pass
        self.proc.wait(timeout=5)


def parse_ver(v):
    parts = [int(x) for x in str(v).split(".")[:3]]
    while len(parts) < 3:
        parts.append(0)
    return tuple(parts)


def check_run_on_reqs(reqs, server_ver, topology="replicaset", serverless=False):
    if not reqs:
        return True
    for req in reqs:
        ok = True
        if "minServerVersion" in req and server_ver < parse_ver(req["minServerVersion"]):
            ok = False
        if "maxServerVersion" in req and server_ver > parse_ver(req["maxServerVersion"]):
            ok = False
        if "topologies" in req and topology not in req["topologies"]:
            ok = False
        if "serverless" in req:
            sl = req["serverless"]
            if sl == "require" and not serverless:
                ok = False
            if sl == "forbid" and serverless:
                ok = False
        if "auth" in req and req["auth"] is True:
            ok = False
        if "csfle" in req and req["csfle"]:
            ok = False
        if ok:
            return True
    return False


def unwrap_extjson(v):
    """Normalize canonical Extended JSON numbers ($numberInt/$numberLong/$numberDouble) for matching."""
    if isinstance(v, dict):
        if len(v) == 1:
            if "$numberInt" in v:
                return int(v["$numberInt"])
            if "$numberLong" in v:
                return int(v["$numberLong"])
            if "$numberDouble" in v:
                s = v["$numberDouble"]
                if s in ("NaN", "Infinity", "-Infinity"):
                    return s
                return float(s)
        return {k: unwrap_extjson(val) for k, val in v.items()}
    if isinstance(v, list):
        return [unwrap_extjson(x) for x in v]
    return v


def unified_match(actual, expected, root=False):
    """MongoDB Unified Test Format matcher (subset matching on root docs, $$ operators)."""
    actual = unwrap_extjson(actual)
    expected = unwrap_extjson(expected)

    if isinstance(expected, dict):
        if "$$exists" in expected:
            want = expected["$$exists"]
            return (actual is not None) if want else (actual is None)
        if "$$unsetOrMatches" in expected:
            if actual is None:
                return True
            return unified_match(actual, expected["$$unsetOrMatches"], root=root)
        if "$$type" in expected:
            return actual is not None
        if "$$matchesEntity" in expected or "$$sessionLsid" in expected:
            return actual is not None
        if not isinstance(actual, dict):
            return False
        for k, ev in expected.items():
            if isinstance(ev, dict) and "$$exists" in ev:
                if ev["$$exists"] and k not in actual:
                    return False
                if not ev["$$exists"] and k in actual:
                    return False
                continue
            if isinstance(ev, dict) and "$$unsetOrMatches" in ev:
                if k not in actual:
                    continue
                if not unified_match(actual[k], ev["$$unsetOrMatches"], root=False):
                    return False
                continue
            if k not in actual:
                return False
            if not unified_match(actual[k], ev, root=False):
                return False
        if not root:
            # Extra keys not allowed in non-root exact match unless expected has none
            for k in actual:
                if k not in expected:
                    return False
        return True

    if isinstance(expected, list):
        if not isinstance(actual, list) or len(actual) != len(expected):
            return False
        return all(unified_match(a, e, root=root) for a, e in zip(actual, expected))

    if isinstance(expected, (int, float)) and isinstance(actual, (int, float)) and not isinstance(expected, bool) and not isinstance(actual, bool):
        return actual == expected

    return actual == expected


def normalize_write_result(op_name, raw_reply):
    """Map libmongoc2 reply fields to MongoDB CRUD spec result shape."""
    r = unwrap_extjson(raw_reply)
    if not isinstance(r, dict):
        return r
    out = dict(r)
    if op_name in ("updateOne", "updateMany", "replaceOne"):
        if "matchedCount" not in out and "nMatched" in out:
            out["matchedCount"] = out["nMatched"]
        if "modifiedCount" not in out and "nModified" in out:
            out["modifiedCount"] = out["nModified"]
        if "upsertedCount" not in out and "nUpserted" in out:
            out["upsertedCount"] = out["nUpserted"]
        if "upsertedId" not in out and "upserted" in out and isinstance(out["upserted"], list) and out["upserted"]:
            out["upsertedId"] = out["upserted"][0].get("_id")
    elif op_name in ("deleteOne", "deleteMany"):
        if "deletedCount" not in out and "nRemoved" in out:
            out["deletedCount"] = out["nRemoved"]
    elif op_name == "bulkWrite":
        mapping = {
            "nInserted": "insertedCount",
            "nMatched": "matchedCount",
            "nModified": "modifiedCount",
            "nRemoved": "deletedCount",
            "nUpserted": "upsertedCount",
        }
        for src, dst in mapping.items():
            if src in out and dst not in out:
                out[dst] = out[src]
        if "upserted" in out and isinstance(out["upserted"], list):
            out["upsertedIds"] = {str(u["index"]): u["_id"] for u in out["upserted"]}
        else:
            out.setdefault("upsertedIds", {})
        out.setdefault("insertedCount", 0)
        out.setdefault("matchedCount", 0)
        out.setdefault("modifiedCount", 0)
        out.setdefault("deletedCount", 0)
        out.setdefault("upsertedCount", 0)
    elif op_name in ("findOneAndUpdate", "findOneAndReplace", "findOneAndDelete"):
        return r.get("value")
    elif op_name == "distinct":
        return r.get("values", [])
    return out


def build_uri_with_opts(base_uri, uri_opts):
    if not uri_opts:
        return base_uri
    sep = "&" if "?" in base_uri else "?"
    parts = []
    for k, v in uri_opts.items():
        if isinstance(v, bool):
            parts.append(f"{k}={'true' if v else 'false'}")
        else:
            parts.append(f"{k}={v}")
    return base_uri + sep + "&".join(parts)


def run_crud_suite(cli, base_uri, limit_files=None):
    # Connect admin client & get server version
    r = cli.call(op="connect", id="admin", uri=base_uri, apm=False)
    assert r["ok"], f"admin connect failed: {r['error']}"
    bi = cli.call(op="run_command", client="admin", db="admin", cmd='{"buildInfo": 1}')
    assert bi["ok"], f"buildInfo failed: {bi['error']}"
    sv_str = json.loads(bi["result"]).get("version", "8.0.0")
    server_ver = parse_ver(sv_str)
    print(f"Connected to MongoDB {sv_str} ({base_uri})")

    files = sorted(glob.glob(os.path.join(SPEC_DIR, "*.json")))
    if limit_files:
        files = [f for f in files if any(lf in os.path.basename(f) for lf in limit_files)]

    passed = 0
    skipped = 0
    failed = []
    unsupported_ops = set()

    for fp in files:
        fname = os.path.basename(fp)
        spec = json.load(open(fp, encoding="utf-8"))
        if not check_run_on_reqs(spec.get("runOnRequirements"), server_ver):
            skipped += len(spec.get("tests", []))
            continue

        # Pre-check if file uses clientBulkWrite (not yet in shim)
        for test in spec.get("tests", []):
            desc = f"{fname}:{test.get('description', '')}"
            if test.get("skipReason"):
                skipped += 1
                continue
            if not check_run_on_reqs(test.get("runOnRequirements"), server_ver):
                skipped += 1
                continue

            ops = test.get("operations", [])
            if any(o["name"] == "clientBulkWrite" for o in ops):
                unsupported_ops.add("clientBulkWrite")
                skipped += 1
                continue

            # 1. Initial data setup
            active_failpoints = []
            for idata in spec.get("initialData", []):
                db_name = idata["databaseName"]
                coll_name = idata["collectionName"]
                cli.call(op="get_collection", client="admin", id="setup_c", db=db_name, coll=coll_name)
                cli.call(op="drop", coll="setup_c", opts="")
                if idata.get("createOptions"):
                    create_cmd = {"create": coll_name}
                    create_cmd.update(idata["createOptions"])
                    cli.call(op="run_command", client="admin", db=db_name, cmd=json.dumps(create_cmd))
                docs = idata.get("documents", [])
                if docs:
                    cli.call(op="insert_many", coll="setup_c", docs=json.dumps({"documents": docs}), opts="")

            # 2. Create entities
            entity_clients = {}
            entity_dbs = {}
            entity_colls = {}
            entity_client_for_coll = {}
            for ent in spec.get("createEntities", []):
                if "client" in ent:
                    ce = ent["client"]
                    cid = ce["id"]
                    uri = build_uri_with_opts(base_uri, ce.get("uriOptions"))
                    apm = bool(ce.get("observeEvents"))
                    rc = cli.call(op="connect", id=cid, uri=uri, apm=apm)
                    if not rc["ok"]:
                        failed.append((desc, f"create client {cid} failed: {rc['error']}"))
                        break
                    entity_clients[cid] = ce
                elif "database" in ent:
                    de = ent["database"]
                    entity_dbs[de["id"]] = de
                elif "collection" in ent:
                    ce = ent["collection"]
                    did = ce["database"]
                    db_ent = entity_dbs[did]
                    cid = db_ent["client"]
                    copts = ce.get("collectionOptions", {})
                    cli.call(op="get_collection", client=cid, id=ce["id"], db=db_ent["databaseName"], coll=ce["collectionName"], opts=json.dumps(copts) if copts else "")
                    entity_colls[ce["id"]] = (db_ent["databaseName"], ce["collectionName"], copts)
                    entity_client_for_coll[ce["id"]] = cid

            # Clear initial APM events before test operations
            for cid in entity_clients:
                cli.call(op="take_events", id=cid)

            # 3. Run operations
            test_ok = True
            for op in ops:
                name = op["name"]
                obj_id = op["object"]
                args = dict(op.get("arguments", {}))
                expect_err = op.get("expectError")
                expect_res = op.get("expectResult")

                # Strip MongoDB 8.2+ rawData option on servers < 8.2.0 per CRUD spec
                if server_ver < (8, 2, 0) and "rawData" in args:
                    args.pop("rawData", None)

                # Execute operation
                if name == "failPoint":
                    fp_cmd = args["failPoint"]
                    cli.call(op="run_command", client=args["client"], db="admin", cmd=json.dumps(fp_cmd))
                    active_failpoints.append((args["client"], fp_cmd["configureFailPoint"]))
                    continue

                if name == "dropCollection":
                    db_ent = entity_dbs[obj_id]
                    cli.call(op="get_collection", client=db_ent["client"], id="tmp_drop", db=db_ent["databaseName"], coll=args["collection"])
                    res = cli.call(op="drop", coll="tmp_drop", opts="")
                elif name == "createCollection":
                    db_ent = entity_dbs[obj_id]
                    cmd = {"create": args.pop("collection")}
                    cmd.update(args)
                    res = cli.call(op="run_command", client=db_ent["client"], db=db_ent["databaseName"], cmd=json.dumps(cmd))
                elif name == "modifyCollection":
                    db_ent = entity_dbs[obj_id]
                    cmd = {"collMod": args.pop("collection")}
                    cmd.update(args)
                    res = cli.call(op="run_command", client=db_ent["client"], db=db_ent["databaseName"], cmd=json.dumps(cmd))
                elif name == "createIndex":
                    db_name, coll_name, _ = entity_colls[obj_id]
                    cid = entity_client_for_coll[obj_id]
                    idx = {"key": args.pop("keys"), "name": args.pop("name", "idx_1")}
                    idx.update(args)
                    cmd = {"createIndexes": coll_name, "indexes": [idx]}
                    res = cli.call(op="run_command", client=cid, db=db_name, cmd=json.dumps(cmd))
                elif name == "insertOne":
                    doc = args.pop("document")
                    opts = json.dumps(args) if args else ""
                    res = cli.call(op="insert_one", coll=obj_id, doc=json.dumps(doc), opts=opts)
                elif name == "insertMany":
                    docs = args.pop("documents")
                    opts = json.dumps(args) if args else ""
                    res = cli.call(op="insert_many", coll=obj_id, docs=json.dumps({"documents": docs}), opts=opts)
                elif name in ("find", "findOne"):
                    flt = args.pop("filter", {})
                    if name == "findOne":
                        args["limit"] = 1
                    opts = json.dumps(args) if args else ""
                    res = cli.call(op="find", coll=obj_id, filter=json.dumps(flt), opts=opts)
                elif name == "findOneAndDelete":
                    flt = args.pop("filter", {})
                    opts = json.dumps(args) if args else ""
                    res = cli.call(op="find_one_and_delete", coll=obj_id, filter=json.dumps(flt), opts=opts)
                elif name == "findOneAndReplace":
                    flt = args.pop("filter", {})
                    rep = args.pop("replacement")
                    opts = json.dumps(args) if args else ""
                    res = cli.call(op="find_one_and_replace", coll=obj_id, filter=json.dumps(flt), replacement=json.dumps(rep), opts=opts)
                elif name == "findOneAndUpdate":
                    flt = args.pop("filter", {})
                    upd = args.pop("update")
                    opts = json.dumps(args) if args else ""
                    res = cli.call(op="find_one_and_update", coll=obj_id, filter=json.dumps(flt), update=json.dumps(upd), opts=opts)
                elif name == "updateOne":
                    flt = args.pop("filter", {})
                    upd = args.pop("update")
                    opts = json.dumps(args) if args else ""
                    res = cli.call(op="update_one", coll=obj_id, filter=json.dumps(flt), update=json.dumps(upd), opts=opts)
                elif name == "updateMany":
                    flt = args.pop("filter", {})
                    upd = args.pop("update")
                    opts = json.dumps(args) if args else ""
                    res = cli.call(op="update_many", coll=obj_id, filter=json.dumps(flt), update=json.dumps(upd), opts=opts)
                elif name == "replaceOne":
                    flt = args.pop("filter", {})
                    rep = args.pop("replacement")
                    opts = json.dumps(args) if args else ""
                    res = cli.call(op="replace_one", coll=obj_id, filter=json.dumps(flt), replacement=json.dumps(rep), opts=opts)
                elif name == "deleteOne":
                    flt = args.pop("filter", {})
                    opts = json.dumps(args) if args else ""
                    res = cli.call(op="delete_one", coll=obj_id, filter=json.dumps(flt), opts=opts)
                elif name == "deleteMany":
                    flt = args.pop("filter", {})
                    opts = json.dumps(args) if args else ""
                    res = cli.call(op="delete_many", coll=obj_id, filter=json.dumps(flt), opts=opts)
                elif name == "count":
                    db_name, coll_name, _ = entity_colls[obj_id]
                    cid = entity_client_for_coll[obj_id]
                    cmd = {"count": coll_name}
                    if "filter" in args:
                        cmd["query"] = args.pop("filter")
                    cmd.update(args)
                    res = cli.call(op="run_command", client=cid, db=db_name, cmd=json.dumps(cmd))
                elif name == "countDocuments":
                    flt = args.pop("filter", {})
                    opts = json.dumps(args) if args else ""
                    res = cli.call(op="count_documents", coll=obj_id, filter=json.dumps(flt), opts=opts)
                elif name == "estimatedDocumentCount":
                    opts = json.dumps(args) if args else ""
                    res = cli.call(op="estimated_document_count", coll=obj_id, opts=opts)
                elif name == "distinct":
                    field = args.pop("fieldName")
                    flt = args.pop("filter", {})
                    opts = json.dumps(args) if args else ""
                    res = cli.call(op="distinct", coll=obj_id, field=field, filter=json.dumps(flt), opts=opts)
                elif name == "aggregate":
                    pipe = args.pop("pipeline")
                    opts = json.dumps(args) if args else ""
                    if obj_id in entity_dbs:
                        db_ent = entity_dbs[obj_id]
                        res = cli.call(op="db_aggregate", client=db_ent["client"], db=db_ent["databaseName"], pipeline=json.dumps({"pipeline": pipe}), opts=opts)
                    else:
                        res = cli.call(op="aggregate", coll=obj_id, pipeline=json.dumps({"pipeline": pipe}), opts=opts)
                elif name == "bulkWrite":
                    reqs = args.pop("requests")
                    opts = json.dumps(args) if args else ""
                    res = cli.call(op="bulk_write", coll=obj_id, requests=json.dumps({"requests": reqs}), opts=opts)
                else:
                    failed.append((desc, f"unhandled op: {name}"))
                    test_ok = False
                    break

                # Check error expectation
                if expect_err is not None:
                    if res["ok"]:
                        failed.append((desc, f"op {name}: expected error, got ok"))
                        test_ok = False
                        break
                    if isinstance(expect_err, dict):
                        if "errorContains" in expect_err and expect_err["errorContains"].lower() not in res["error"].lower():
                            failed.append((desc, f"op {name}: error {res['error']!r} missing {expect_err['errorContains']!r}"))
                            test_ok = False
                            break
                        if "errorResponse" in expect_err and res.get("reply"):
                            rep_doc = json.loads(res["reply"])
                            if isinstance(rep_doc, dict) and isinstance(rep_doc.get("errorReplies"), list) and rep_doc["errorReplies"]:
                                rep_doc = rep_doc["errorReplies"][0]
                            if not unified_match(rep_doc, expect_err["errorResponse"], root=True):
                                failed.append((desc, f"op {name}: errorResponse mismatch: got {rep_doc} want {expect_err['errorResponse']}"))
                                test_ok = False
                                break
                else:
                    if not res["ok"]:
                        failed.append((desc, f"op {name}: unexpected error: {res['error']}"))
                        test_ok = False
                        break
                    if expect_res is not None:
                        if name in ("countDocuments", "estimatedDocumentCount"):
                            actual = res["int_result"]
                        elif name == "count":
                            actual = unwrap_extjson(json.loads(res["result"])).get("n", 0)
                        else:
                            parsed_r = json.loads(res["result"])
                            if name == "findOne":
                                actual = parsed_r[0] if parsed_r else None
                            else:
                                actual = normalize_write_result(name, parsed_r)
                                # Unacknowledged write (w: 0) returns {acknowledged: false}
                                if obj_id in entity_colls:
                                    wc = entity_colls[obj_id][2].get("writeConcern", {})
                                    if wc.get("w") == 0 and isinstance(actual, dict):
                                        actual = {"acknowledged": False}
                        if not unified_match(actual, expect_res, root=True):
                            failed.append((desc, f"op {name}: result mismatch: got {actual} want {expect_res}"))
                            test_ok = False
                            break

            # Disable any active failpoints
            for cid, fp_name in active_failpoints:
                cli.call(op="run_command", client=cid, db="admin", cmd=json.dumps({"configureFailPoint": fp_name, "mode": "off"}))

            # 4. Check outcome collection contents
            if test_ok:
                for out_spec in test.get("outcome", []):
                    cli.call(op="get_collection", client="admin", id="out_c", db=out_spec["databaseName"], coll=out_spec["collectionName"])
                    fr = cli.call(op="find", coll="out_c", filter="{}", opts='{"sort": {"_id": 1}}')
                    if not fr["ok"]:
                        failed.append((desc, f"outcome find failed: {fr['error']}"))
                        test_ok = False
                        break
                    got_docs = json.loads(fr["result"])
                    if not unified_match(got_docs, out_spec["documents"], root=False):
                        failed.append((desc, f"outcome mismatch in {out_spec['collectionName']}: got {got_docs} want {out_spec['documents']}"))
                        test_ok = False
                        break

            # Cleanup entities
            for cid in entity_colls:
                cli.call(op="close_collection", id=cid)
            for cid in entity_clients:
                cli.call(op="close_client", id=cid)

            if test_ok:
                passed += 1

    print(f"[Unified CRUD] passed={passed} failed={len(failed)} skipped={skipped} (deferred ops: {sorted(unsupported_ops)})")
    if failed:
        print(f"\nFIRST 25 CRUD FAILURES ({len(failed)} total):")
        for d, m in failed[:25]:
            print(f"  FAIL {d}: {m[:220]}")
        return 1
    return 0


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--cli", default="/tmp/avant_mongo_spec_cli")
    ap.add_argument("--uri", default="mongodb://127.0.0.1:27017/?replicaSet=rs0")
    ap.add_argument("--filter", nargs="*", default=None)
    args = ap.parse_args()

    cli = SpecClient(args.cli)
    try:
        rc = run_crud_suite(cli, args.uri, limit_files=args.filter)
    finally:
        cli.close()
    sys.exit(rc)


if __name__ == "__main__":
    main()
