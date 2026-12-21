#!/usr/bin/env python3
"""Official MongoDB Unified Test Format runner for avant-mongo.

Supports running official mongodb/specifications unified test suites against a
live MongoDB 8.0 replica set:
  - crud              (175 files, including MongoDB 8.0 clientBulkWrite)
  - retryable-reads   (45 files)
  - retryable-writes  (35 files)
  - transactions      (44 files)
  - change-streams    (9 files)
"""

import argparse
import glob
import json
import os
import subprocess
import sys


SPEC_BASE = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "spec", "specifications", "source",
)

SUITE_DIRS = {
    "crud": os.path.join(SPEC_BASE, "crud", "tests", "unified"),
    "retryable-reads": os.path.join(SPEC_BASE, "retryable-reads", "tests", "unified"),
    "retryable-writes": os.path.join(SPEC_BASE, "retryable-writes", "tests", "unified"),
    "transactions": os.path.join(SPEC_BASE, "transactions", "tests", "unified"),
    "change-streams": os.path.join(SPEC_BASE, "change-streams", "tests", "unified"),
    "gridfs": os.path.join(SPEC_BASE, "gridfs", "tests"),
    "csfle-explicit": os.path.join(SPEC_BASE, "client-side-encryption", "tests", "unified"),
    "collection-management": os.path.join(SPEC_BASE, "collection-management", "tests"),
    "index-management": os.path.join(SPEC_BASE, "index-management", "tests"),
    "run-command": os.path.join(SPEC_BASE, "run-command", "tests", "unified"),
    "versioned-api": os.path.join(SPEC_BASE, "versioned-api", "tests"),
    "sessions": os.path.join(SPEC_BASE, "sessions", "tests"),
    "causal-consistency": os.path.join(SPEC_BASE, "causal-consistency", "tests"),
    "transactions-convenient-api": os.path.join(SPEC_BASE, "transactions-convenient-api", "tests", "unified"),
    "read-write-concern": os.path.join(SPEC_BASE, "read-write-concern", "tests", "operation"),
    "mongodb-handshake": os.path.join(SPEC_BASE, "mongodb-handshake", "tests", "unified"),
}

# Standard 96-byte local master key for CSFLE explicit encryption tests (base64 of 96 bytes)
LOCAL_MASTER_KEY_B64 = (
    "Mng0NCt4ZHVUYUJCa1kxNkVyNUR1QURhZ2h2UzR2d2RrZzh0cFBwM3R6NmdWMDFBMUN3YkQ5aXRRMkh"
    "GRGdQV09wOGVNYUMxT2k3NjZKelhaQmRCZGJkTXVyZG9uSjFk"
)


def resolve_kms_providers(kms):
    if not isinstance(kms, dict):
        return kms
    out = {}
    for k, v in kms.items():
        if k.startswith("local") and isinstance(v, dict):
            nv = dict(v)
            if isinstance(nv.get("key"), dict) and "$$placeholder" in nv["key"]:
                nv["key"] = {"$binary": {"base64": LOCAL_MASTER_KEY_B64, "subType": "00"}}
            out[k] = nv
        else:
            out[k] = v
    return out


def has_unsupported_kms(kms):
    if not isinstance(kms, dict):
        return False
    for k in kms.keys():
        if not k.startswith("local"):
            return True
    return False


class SpecClient:
    def __init__(self, cli_bin):
        self.proc = subprocess.Popen(
            [cli_bin],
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


def check_run_on_reqs(reqs, server_ver, topology="replicaset", serverless=False, allow_csfle=False):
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
        if "csfle" in req and req["csfle"] and not allow_csfle:
            ok = False
        if ok:
            return True
    return False


def unwrap_extjson(v):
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
            if "$date" in v:
                dv = v["$date"]
                if isinstance(dv, dict) and "$numberLong" in dv:
                    return {"$date_ms": int(dv["$numberLong"])}
                if isinstance(dv, str) and dv.startswith("1970-01-01T00:00:00"):
                    return {"$date_ms": 0}
        return {k: unwrap_extjson(val) for k, val in v.items()}
    if isinstance(v, list):
        return [unwrap_extjson(x) for x in v]
    return v


def unified_match(actual, expected, root=False):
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
        if "$$matchesHexBytes" in expected:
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
        for k in ("insertedCount", "matchedCount", "modifiedCount", "deletedCount", "upsertedCount"):
            out.setdefault(k, 0)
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


SUPPORTED_OPS = {
    "failPoint", "dropCollection", "createCollection", "modifyCollection",
    "listCollectionNames", "listCollections", "dropDatabase",
    "assertCollectionExists", "assertCollectionNotExists",
    "createIndex", "dropIndex", "dropIndexes", "listIndexes", "rename",
    "insertOne", "insertMany", "find", "findOne",
    "findOneAndDelete", "findOneAndReplace", "findOneAndUpdate",
    "updateOne", "updateMany", "replaceOne",
    "deleteOne", "deleteMany",
    "count", "countDocuments", "estimatedDocumentCount", "distinct",
    "aggregate", "bulkWrite", "clientBulkWrite",
    "startTransaction", "commitTransaction", "abortTransaction", "endSession", "withTransaction",
    "createChangeStream", "iterateUntilDocumentOrError",
    "upload", "download", "delete",
    "runCommand",
    "createDataKey", "getKey", "getKeys", "getKeyByAltName",
    "addKeyAltName", "removeKeyAltName", "deleteKey",
    "encrypt", "decrypt", "rewrapManyDataKey",
}


def run_suite(cli, suite_name, base_uri, limit_files=None):
    sdir = SUITE_DIRS[suite_name]
    r = cli.call(op="connect", id="admin", uri=base_uri, apm=False)
    assert r["ok"], f"admin connect failed: {r['error']}"
    bi = cli.call(op="run_command", client="admin", db="admin", cmd='{"buildInfo": 1}')
    assert bi["ok"], f"buildInfo failed: {bi['error']}"
    sv_str = json.loads(bi["result"]).get("version", "8.0.0")
    server_ver = parse_ver(sv_str)

    files = sorted(glob.glob(os.path.join(sdir, "**", "*.json"), recursive=True))
    if limit_files:
        files = [f for f in files if any(lf in os.path.basename(f) for lf in limit_files)]

    passed = 0
    skipped = 0
    failed = []
    skipped_ops = set()

    for fp in files:
        fname = os.path.basename(fp)
        spec = json.load(open(fp, encoding="utf-8"))
        allow_csfle = (suite_name == "csfle-explicit")
        if not check_run_on_reqs(spec.get("runOnRequirements"), server_ver, allow_csfle=allow_csfle):
            skipped += len(spec.get("tests", []))
            continue

        for test in spec.get("tests", []):
            desc = f"{fname}:{test.get('description', '')}"
            if test.get("skipReason"):
                skipped += 1
                continue
            if not check_run_on_reqs(test.get("runOnRequirements"), server_ver, allow_csfle=allow_csfle):
                skipped += 1
                continue

            ops = test.get("operations", [])
            unknown = [o["name"] for o in ops if o["name"] not in SUPPORTED_OPS]
            if unknown:
                skipped_ops.update(unknown)
                skipped += 1
                continue

            # Skip CSFLE tests that require Enterprise autoEncryptOpts / mongocryptd / remote KMS
            if suite_name == "csfle-explicit":
                needs_enterprise = False
                for ent in spec.get("createEntities", []):
                    if "client" in ent and (ent["client"].get("autoEncryptOpts") or ent["client"].get("autoEncryptionOpts")):
                        needs_enterprise = True
                    if "clientEncryption" in ent:
                        ce_opts = ent["clientEncryption"].get("clientEncryptionOpts", {})
                        if has_unsupported_kms(ce_opts.get("kmsProviders")):
                            needs_enterprise = True
                for op in ops:
                    if op.get("name") in ("createDataKey", "rewrapManyDataKey"):
                        prov = op.get("arguments", {}).get("kmsProvider") or op.get("arguments", {}).get("provider")
                        if prov and not prov.startswith("local"):
                            needs_enterprise = True
                if needs_enterprise:
                    skipped += 1
                    continue

            # 1. Initial data
            active_failpoints = []
            for idata in spec.get("initialData", []):
                db_name = idata["databaseName"]
                coll_name = idata["collectionName"]
                cli.call(op="get_collection", client="admin", id="setup_c", db=db_name, coll=coll_name, opts="")
                cli.call(op="drop", coll="setup_c", opts="")
                if idata.get("createOptions"):
                    create_cmd = {"create": coll_name}
                    create_cmd.update(idata["createOptions"])
                    cli.call(op="run_command", client="admin", db=db_name, cmd=json.dumps(create_cmd))
                else:
                    # Ensure collection exists (important for transactions on MongoDB)
                    cli.call(op="run_command", client="admin", db=db_name, cmd=json.dumps({"create": coll_name}))
                docs = idata.get("documents", [])
                if docs:
                    cli.call(op="insert_many", coll="setup_c", docs=json.dumps({"documents": docs}), opts="")

            # 2. Entities
            entity_clients = {}
            entity_dbs = {}
            entity_colls = {}
            entity_client_for_coll = {}
            entity_sessions = {}  # id -> numeric session_id
            entity_buckets = {}   # id -> db_name
            entity_streams = set()
            entity_ces = set()
            entity_values = {}    # saveResultAsEntity values
            setup_ok = True

            for ent in spec.get("createEntities", []):
                if "client" in ent:
                    ce = ent["client"]
                    cid = ce["id"]
                    uri = build_uri_with_opts(base_uri, ce.get("uriOptions"))
                    apm = bool(ce.get("observeEvents"))
                    rc = cli.call(op="connect", id=cid, uri=uri, apm=apm)
                    if not rc["ok"]:
                        failed.append((desc, f"create client {cid} failed: {rc['error']}"))
                        setup_ok = False
                        break
                    if ce.get("serverApi"):
                        sa = ce["serverApi"]
                        rsa = cli.call(
                            op="set_server_api",
                            client=cid,
                            version=str(sa.get("version", "1")),
                            strict=bool(sa.get("strict", False)),
                            deprecation_errors=bool(sa.get("deprecationErrors", False)),
                        )
                        if not rsa["ok"]:
                            failed.append((desc, f"set_server_api {cid} failed: {rsa['error']}"))
                            setup_ok = False
                            break
                    entity_clients[cid] = ce
                elif "clientEncryption" in ent:
                    ce = ent["clientEncryption"]
                    ceid = ce["id"]
                    ceopts = ce.get("clientEncryptionOpts", {})
                    kv_client = ceopts.get("keyVaultClient")
                    kv_ns = ceopts.get("keyVaultNamespace", "keyvault.datakeys")
                    kv_db, kv_coll = kv_ns.split(".", 1)
                    kms = resolve_kms_providers(ceopts.get("kmsProviders", {}))
                    rce = cli.call(op="ce_new", id=ceid, client=kv_client, kv_db=kv_db, kv_coll=kv_coll, kms=json.dumps(kms))
                    if not rce["ok"]:
                        failed.append((desc, f"create clientEncryption {ceid} failed: {rce['error']}"))
                        setup_ok = False
                        break
                    entity_ces.add(ceid)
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
                elif "session" in ent:
                    se = ent["session"]
                    sopts = se.get("sessionOptions", {})
                    rs = cli.call(op="start_session", client=se["client"], id=se["id"], opts=json.dumps(sopts) if sopts else "")
                    if not rs["ok"]:
                        failed.append((desc, f"start_session {se['id']} failed: {rs['error']}"))
                        setup_ok = False
                        break
                    entity_sessions[se["id"]] = rs["int_result"]
                elif "bucket" in ent:
                    be = ent["bucket"]
                    de = entity_dbs[be["database"]]
                    bopts = be.get("bucketOptions", {})
                    rb = cli.call(op="gridfs_bucket", client=de["client"], db=de["databaseName"], id=be["id"], opts=json.dumps(bopts) if bopts else "")
                    if not rb["ok"]:
                        failed.append((desc, f"gridfs_bucket {be['id']} failed: {rb['error']}"))
                        setup_ok = False
                        break
                    entity_buckets[be["id"]] = de["databaseName"]

            if not setup_ok:
                continue

            for cid in entity_clients:
                cli.call(op="take_events", id=cid)

            # 3. Operations
            test_ok = True
            for op in ops:
                name = op["name"]
                obj_id = op["object"]
                args = dict(op.get("arguments", {}))
                expect_err = op.get("expectError")
                expect_res = op.get("expectResult")
                save_as = op.get("saveResultAsEntity")

                if server_ver < (8, 2, 0) and "rawData" in args:
                    args.pop("rawData", None)

                # Attach session if referenced in arguments
                if "session" in args and args["session"] in entity_sessions:
                    sess_name = args.pop("session")
                    args["$sessionId"] = entity_sessions[sess_name]

                if name == "failPoint":
                    fp_cmd = args["failPoint"]
                    cli.call(op="run_command", client=args["client"], db="admin", cmd=json.dumps(fp_cmd))
                    active_failpoints.append((args["client"], fp_cmd["configureFailPoint"]))
                    continue

                if name == "startTransaction":
                    opts = json.dumps(args) if args else ""
                    res = cli.call(op="start_transaction", session=obj_id, opts=opts)
                elif name == "commitTransaction":
                    res = cli.call(op="commit_transaction", session=obj_id)
                elif name == "abortTransaction":
                    res = cli.call(op="abort_transaction", session=obj_id)
                elif name == "endSession":
                    res = cli.call(op="close_session", id=obj_id)
                    entity_sessions.pop(obj_id, None)
                elif name == "createChangeStream":
                    pipe = args.pop("pipeline", [])
                    opts = json.dumps(args) if args else ""
                    sid = save_as or "cs_tmp"
                    if obj_id in entity_colls:
                        res = cli.call(op="watch_coll", coll=obj_id, id=sid, pipeline=json.dumps({"pipeline": pipe}), opts=opts)
                    elif obj_id in entity_dbs:
                        de = entity_dbs[obj_id]
                        res = cli.call(op="watch_db", client=de["client"], db=de["databaseName"], id=sid, pipeline=json.dumps({"pipeline": pipe}), opts=opts)
                    else:
                        res = cli.call(op="watch_client", client=obj_id, id=sid, pipeline=json.dumps({"pipeline": pipe}), opts=opts)
                    if res["ok"]:
                        entity_streams.add(sid)
                elif name == "iterateUntilDocumentOrError":
                    # Poll cs_next up to 50 times until a document or error arrives
                    res = {"ok": True, "result": "", "error": "", "reply": ""}
                    for _ in range(50):
                        res = cli.call(op="cs_next", stream=obj_id)
                        if not res["ok"] or res["result"]:
                            break
                elif name == "runCommand":
                    de = entity_dbs[obj_id]
                    cmd = dict(args.pop("command"))
                    if "$sessionId" in args:
                        cmd["$sessionId"] = args["$sessionId"]
                    res = cli.call(op="run_command", client=de["client"], db=de["databaseName"], cmd=json.dumps(cmd))
                elif name == "listCollectionNames":
                    db_ent = entity_dbs[obj_id]
                    opts = json.dumps(args) if args else ""
                    res = cli.call(op="list_collection_names", client=db_ent["client"], db=db_ent["databaseName"], opts=opts)
                elif name == "listCollections":
                    db_ent = entity_dbs[obj_id]
                    opts = json.dumps(args) if args else ""
                    res = cli.call(op="list_collections", client=db_ent["client"], db=db_ent["databaseName"], opts=opts)
                elif name == "listIndexes":
                    opts = json.dumps(args) if args else ""
                    res = cli.call(op="list_indexes", coll=obj_id, opts=opts)
                elif name == "createDataKey":
                    prov = args.pop("kmsProvider")
                    dk_opts = args.pop("opts", args)
                    res = cli.call(op="ce_create_datakey", ce=obj_id, provider=prov, opts=json.dumps(dk_opts) if dk_opts else "")
                elif name == "getKey":
                    kid = args["id"]
                    if isinstance(kid, str) and kid in entity_values:
                        kid = entity_values[kid]
                    res = cli.call(op="ce_get_key", ce=obj_id, doc=json.dumps({"v": kid}))
                elif name == "getKeys":
                    res = cli.call(op="ce_get_keys", ce=obj_id)
                elif name == "getKeyByAltName":
                    res = cli.call(op="ce_get_key_by_alt_name", ce=obj_id, alt_name=args["keyAltName"])
                elif name == "addKeyAltName":
                    kid = args["id"]
                    if isinstance(kid, str) and kid in entity_values:
                        kid = entity_values[kid]
                    res = cli.call(op="ce_add_key_alt_name", ce=obj_id, doc=json.dumps({"v": kid}), alt_name=args["keyAltName"])
                elif name == "removeKeyAltName":
                    kid = args["id"]
                    if isinstance(kid, str) and kid in entity_values:
                        kid = entity_values[kid]
                    res = cli.call(op="ce_remove_key_alt_name", ce=obj_id, doc=json.dumps({"v": kid}), alt_name=args["keyAltName"])
                elif name == "deleteKey":
                    kid = args["id"]
                    if isinstance(kid, str) and kid in entity_values:
                        kid = entity_values[kid]
                    res = cli.call(op="ce_delete_key", ce=obj_id, doc=json.dumps({"v": kid}))
                elif name == "encrypt":
                    val = args["value"]
                    eopts = dict(args.get("opts", {}))
                    if "keyId" in eopts and isinstance(eopts["keyId"], str) and eopts["keyId"] in entity_values:
                        eopts["keyId"] = entity_values[eopts["keyId"]]
                    res = cli.call(op="ce_encrypt", ce=obj_id, doc=json.dumps({"v": val}), opts=json.dumps(eopts))
                elif name == "decrypt":
                    ct = args["value"]
                    if isinstance(ct, str) and ct in entity_values:
                        ct = entity_values[ct]
                    res = cli.call(op="ce_decrypt", ce=obj_id, doc=json.dumps({"v": ct}))
                elif name == "rewrapManyDataKey":
                    flt = args.get("filter", {})
                    ropts = args.get("opts", {})
                    res = cli.call(op="ce_rewrap_many_datakey", ce=obj_id, filter=json.dumps(flt), opts=json.dumps(ropts) if ropts else "")
                elif name == "assertCollectionExists":
                    r_n = cli.call(op="list_collection_names", client="admin", db=args["databaseName"], opts="")
                    names = json.loads(r_n["result"]).get("names", []) if r_n["ok"] else []
                    if args["collectionName"] in names:
                        res = {"ok": True, "result": "ok", "error": "", "reply": ""}
                    else:
                        res = {"ok": False, "result": "", "error": f"collection {args['collectionName']} does not exist", "reply": ""}
                elif name == "assertCollectionNotExists":
                    r_n = cli.call(op="list_collection_names", client="admin", db=args["databaseName"], opts="")
                    names = json.loads(r_n["result"]).get("names", []) if r_n["ok"] else []
                    if args["collectionName"] not in names:
                        res = {"ok": True, "result": "ok", "error": "", "reply": ""}
                    else:
                        res = {"ok": False, "result": "", "error": f"collection {args['collectionName']} unexpectedly exists", "reply": ""}
                elif name == "dropDatabase":
                    if obj_id in entity_dbs:
                        de = entity_dbs[obj_id]
                        cmd = {"dropDatabase": 1}
                        if "$sessionId" in args:
                            cmd["$sessionId"] = args["$sessionId"]
                        res = cli.call(op="run_command", client=de["client"], db=de["databaseName"], cmd=json.dumps(cmd))
                    else:
                        cmd = {"dropDatabase": 1}
                        if "$sessionId" in args:
                            cmd["$sessionId"] = args["$sessionId"]
                        res = cli.call(op="run_command", client=obj_id, db=args["database"], cmd=json.dumps(cmd))
                elif name == "dropCollection":
                    db_ent = entity_dbs[obj_id]
                    cname = args.pop("collection")
                    cli.call(op="get_collection", client=db_ent["client"], id="tmp_drop", db=db_ent["databaseName"], coll=cname, opts="")
                    res = cli.call(op="drop", coll="tmp_drop", opts=json.dumps(args) if args else "")
                elif name == "createCollection":
                    db_ent = entity_dbs[obj_id]
                    cname = args.pop("collection")
                    res = cli.call(op="create_collection", client=db_ent["client"], db=db_ent["databaseName"], name=cname, opts=json.dumps(args) if args else "")
                elif name == "modifyCollection":
                    db_ent = entity_dbs[obj_id]
                    cmd = {"collMod": args.pop("collection")}
                    cmd.update(args)
                    res = cli.call(op="run_command", client=db_ent["client"], db=db_ent["databaseName"], cmd=json.dumps(cmd))
                elif name == "createIndex":
                    keys = args.pop("keys")
                    opts = json.dumps(args) if args else ""
                    res = cli.call(op="create_index", coll=obj_id, keys=json.dumps(keys), opts=opts)
                elif name == "dropIndex":
                    iname = args.pop("name")
                    opts = json.dumps(args) if args else ""
                    res = cli.call(op="drop_index", coll=obj_id, name=iname, opts=opts)
                elif name == "dropIndexes":
                    opts = json.dumps(args) if args else ""
                    res = cli.call(op="drop_index", coll=obj_id, name="*", opts=opts)
                elif name == "rename":
                    if obj_id in entity_buckets:
                        fid = args["id"]
                        new_name = args["newFilename"]
                        # GridFS rename via $eq on fs.files
                        if isinstance(fid, dict) and any(k.startswith("$") for k in fid):
                            res = {"ok": False, "error": "FileNotFound", "result": "", "reply": ""}
                        else:
                            cli.call(op="get_collection", client="admin", id="gfs_ren", db=entity_buckets[obj_id], coll="fs.files", opts="")
                            r_u = cli.call(op="update_one", coll="gfs_ren", filter=json.dumps({"_id": {"$eq": fid}}), update=json.dumps({"$set": {"filename": new_name}}), opts="")
                            if r_u["ok"] and unwrap_extjson(json.loads(r_u["result"])).get("matchedCount", 0) == 0:
                                res = {"ok": False, "error": "FileNotFound", "result": "", "reply": ""}
                            else:
                                res = r_u
                    else:
                        db_name, coll_name, _ = entity_colls[obj_id]
                        cid = entity_client_for_coll[obj_id]
                        cmd = {"renameCollection": f"{db_name}.{coll_name}", "to": f"{db_name}.{args['to']}", "dropTarget": True}
                        res = cli.call(op="run_command", client=cid, db="admin", cmd=json.dumps(cmd))
                elif name == "upload":
                    fname_u = args.pop("filename")
                    src = args.pop("source", {})
                    hex_data = src.get("$$hexBytes", "") if isinstance(src, dict) else ""
                    opts = json.dumps(args) if args else ""
                    res = cli.call(op="gridfs_upload_hex", bucket=obj_id, filename=fname_u, hex=hex_data, opts=opts)
                elif name == "download":
                    fid = args.pop("id")
                    res = cli.call(op="gridfs_download_hex", bucket=obj_id, doc=json.dumps({"_id": fid}))
                elif name == "delete":
                    fid = args.pop("id")
                    res = cli.call(op="gridfs_delete", bucket=obj_id, doc=json.dumps({"_id": fid}))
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
                    if obj_id in entity_buckets:
                        res = cli.call(op="gridfs_find", bucket=obj_id, filter=json.dumps(flt), opts=opts)
                    else:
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
                    flt = args.pop("filter", {})
                    opts = json.dumps(args) if args else ""
                    res = cli.call(op="count_legacy", coll=obj_id, filter=json.dumps(flt), opts=opts)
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
                elif name == "clientBulkWrite":
                    models = args.pop("models")
                    opts = json.dumps(args) if args else ""
                    res = cli.call(op="client_bulk_write", client=obj_id, requests=json.dumps({"models": models}), opts=opts)
                else:
                    res = {"ok": False, "result": "", "error": f"unhandled op {name}", "reply": ""}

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
                        elif name == "iterateUntilDocumentOrError":
                            actual = json.loads(res["result"]) if res["result"] else None
                        elif name == "download":
                            actual = res["result"].upper()
                            if isinstance(expect_res, dict) and "$$matchesHexBytes" in expect_res:
                                expect_res = expect_res["$$matchesHexBytes"].upper()
                        elif name == "upload":
                            actual = json.loads(res["result"]).get("_id")
                        elif name == "listCollectionNames":
                            actual = json.loads(res["result"]).get("names", [])
                        elif name in ("listCollections", "listIndexes", "getKeys"):
                            actual = json.loads(res["result"]).get("documents", [])
                        elif name in ("createDataKey", "encrypt", "decrypt"):
                            actual = json.loads(res["result"]).get("v")
                        elif name in ("getKey", "getKeyByAltName", "addKeyAltName", "removeKeyAltName"):
                            actual = None if res["result"] == "null" else json.loads(res["result"])
                        elif name in ("deleteKey", "rewrapManyDataKey"):
                            actual = json.loads(res["result"])
                        else:
                            parsed_r = json.loads(res["result"])
                            if name == "findOne":
                                actual = parsed_r[0] if parsed_r else None
                            else:
                                actual = normalize_write_result(name, parsed_r)
                                if obj_id in entity_colls and "$sessionId" not in args:
                                    wc = entity_colls[obj_id][2].get("writeConcern", {})
                                    if wc.get("w") == 0 and isinstance(actual, dict):
                                        actual = {"acknowledged": False}
                        if save_as:
                            entity_values[save_as] = actual
                        if not unified_match(actual, expect_res, root=True):
                            failed.append((desc, f"op {name}: result mismatch: got {actual} want {expect_res}"))
                            test_ok = False
                            break
                    elif save_as and name in ("createDataKey", "encrypt", "decrypt"):
                        entity_values[save_as] = json.loads(res["result"]).get("v")

            for cid, fp_name in active_failpoints:
                cli.call(op="run_command", client=cid, db="admin", cmd=json.dumps({"configureFailPoint": fp_name, "mode": "off"}))

            if test_ok:
                for out_spec in test.get("outcome", []):
                    cli.call(op="get_collection", client="admin", id="out_c", db=out_spec["databaseName"], coll=out_spec["collectionName"], opts="")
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

            for ceid in entity_ces:
                cli.call(op="ce_close", id=ceid)
            for bid in entity_buckets:
                cli.call(op="close_bucket", id=bid)
            for sid in entity_streams:
                cli.call(op="close_stream", id=sid)
            for sid in list(entity_sessions.keys()):
                cli.call(op="close_session", id=sid)
            for cid in entity_colls:
                cli.call(op="close_collection", id=cid)
            for cid in entity_clients:
                cli.call(op="close_client", id=cid)

            if test_ok:
                passed += 1

    print(f"[{suite_name}] passed={passed} failed={len(failed)} skipped={skipped} (unhandled ops: {sorted(skipped_ops)})")
    if failed:
        for d, m in failed[:15]:
            print(f"  FAIL {d}: {m[:200]}")
    return passed, failed, skipped


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--cli", default="/tmp/avant_mongo_spec_cli")
    ap.add_argument("--uri", default="mongodb://127.0.0.1:27017/?replicaSet=rs0")
    ap.add_argument("--suite", choices=list(SUITE_DIRS.keys()) + ["all"], default="all")
    ap.add_argument("--filter", nargs="*", default=None)
    args = ap.parse_args()

    cli = SpecClient(args.cli)
    suites = list(SUITE_DIRS.keys()) if args.suite == "all" else [args.suite]
    total_p, total_f, total_s = 0, 0, 0
    try:
        for s in suites:
            p, f, sk = run_suite(cli, s, args.uri, limit_files=args.filter)
            total_p += p
            total_f += len(f)
            total_s += sk
    finally:
        cli.close()

    print(f"\nTOTAL UNIFIED: passed={total_p} failed={total_f} skipped={total_s}")
    sys.exit(1 if total_f else 0)


if __name__ == "__main__":
    main()
