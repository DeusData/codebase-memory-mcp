"""Cross-process verification test for the optional make test-verify-replay target."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def invoke(binary, runtime, cache, request, expected=0, command="verify"):
    runtime.mkdir(exist_ok=True)
    cache.mkdir(exist_ok=True)
    env = dict(os.environ, CBM_RUNTIME_DIR=str(runtime), CBM_CACHE_DIR=str(cache),
               CBM_TEST_DAEMON_RUNTIME_PARENT=str(runtime))
    result = subprocess.run(
        [str(binary), "cli", "--quiet", command], env=env, input=json.dumps(request),
        text=True, capture_output=True, timeout=60, check=False,
    )
    if result.returncode != expected:
        raise AssertionError(
            f"{binary.name} {command} exited {result.returncode}, expected {expected}\n"
            f"{result.stdout[:300]}\n{result.stderr[:300]}"
        )
    return json.loads(result.stdout) if command == "verify" else None


def claims():
    scalar = dict(language="c", symbol="limit",
                  source="int limit(int i,int n){if(i>n)return n;return i;}",
                  ensures="result <= n")
    yield "HV1", scalar, 0
    yield "HV1", dict(scalar, requires="i!=n", hint="split 1"), 0
    yield "HV1", dict(scalar, requires="i!=0 && n!=0", hint="split 2,1"), 0
    go = dict(scalar, language="go",
              source="func limit(i int32, n int32) int32 {if i>n{return n};return i}")
    yield "HV1", go, 0
    yield "HV1", dict(go, ensures="result > n"), 1
    yield "HV1", dict(language="c", symbol="shared",
                      source="int shared(int x){if(x>0)return x;return x;}",
                      ensures="result <= x"), 0
    definition = dict(schema=1, id="limit.bound", profile="c.i32.pure.v1", writes=[],
                      subject=dict(language="c", symbol="limit", signature="int(int,int)",
                                   parameters=["i", "n"]),
                      termination="total", requires=["i >= 0 || i < 0"],
                      ensures=["i > n => result == n", "!(i > n) => result == old(i)"])
    yield "HF1", dict(source=scalar["source"], contract=json.dumps(definition)), 0
    yield "HF1", dict(source="int limit(int i,int n){return i;}",
                      contract=json.dumps(definition)), 1
    yield "HV1", dict(scalar, ensures="result > n"), 1
    local = dict(language="c", symbol="f",
                 source="int f(int x,int cap){int v=x; if(x>cap){v=cap;} return v;}")
    yield "HS1", dict(local, ensures="result <= cap"), 0
    yield "HS1", dict(local, ensures="result == x"), 1
    difference = dict(local, requires="x >= 0 && cap >= 0",
                      source="int f(int x,int cap){if(x - cap > 0)return cap;return x;}")
    yield "HS1", dict(difference, ensures="result <= cap"), 0
    rust = dict(language="rust", symbol="next", requires="x < 255",
                source="fn next(x:u8)->u8{x.wrapping_add(1)}")
    yield "HW1", dict(rust, ensures="result > x"), 0
    word = dict(language="c", symbol="next",
                source="unsigned char next(unsigned char x){return x+1;}")
    yield "HW1", dict(word, ensures="result >= 0"), 0
    yield "HW1", dict(word, ensures="result > x"), 1
    pointer = dict(language="c", symbol="present",
                   source="int present(int *p){if(!p)return 0;return 1;}")
    yield "HN1", dict(pointer, requires="p!=0", ensures="result==1"), 0
    yield "HN1", dict(pointer, ensures="result==1"), 1
    yield "HN1", dict(pointer, ensures="result==0"), 1
    loop = dict(language="rust", symbol="advance",
                source="fn advance(mut i:i32,n:i32)->i32{while i<n{i+=1;}i}",
                invariant="current >= i", ensures="result == n")
    yield "HL1", dict(loop, requires="i <= n"), 0
    yield "HL1", loop, 1
    countdown = dict(language="c", symbol="down", requires="i >= 0",
                     source="int down(int i){while(i!=0){i-=1;}return i;}")
    yield "HL1", dict(countdown, ensures="result == 0"), 0
    yield "HL1", dict(countdown, requires="i == 9", ensures="result == i"), 1
    consumer = dict(language="python", symbol="take", source="def take(i,n,y): return y",
                    requires="y <= n", ensures="result <= n")
    yield "HC1", dict(composition=json.dumps(
        dict(provider=scalar, consumer=consumer, bind="y"))), 0
    direct = [
        ("c", "int lift(int x){return x;}", "int pick(int x){int y=lift(x);return y;}"),
        ("python", "def lift(x): return x",
         "def pick(x):\n    y=lift(x)\n    if y>0: return y\n"
         "    elif y==0: return x\n    else: return y\n"),
        ("rust", "fn lift(x:i32)->i32{x}", "fn pick(x:i32)->i32{let y=lift(x);y}"),
        ("typescript", "function lift(x:number){return x;}",
         "function pick(x:number){const y=lift(x);return y;}"),
    ]
    for language, definition, call in direct:
        provider = dict(language=language, symbol="lift", source=definition,
                        requires="x>=0", ensures="result>=x")
        caller = dict(language=language, symbol="pick", source=call,
                      requires="y>=x && y>=0", ensures="result>=x")
        yield "HC1", dict(composition=json.dumps(
            dict(provider=provider, consumer=caller, bind="y"))), 0
    mapped = dict(provider=dict(language="python", symbol="lift",
                                source="def lift(x,n): return x", requires="x>=n && n>=0",
                                ensures="result==old(x)"),
                  consumer=dict(language="python", symbol="pick",
                                source="def pick(n,x):\n    y=lift(x,n)\n    return y\n",
                                requires="y==x && x>=n && n>=0", ensures="result==x"),
                  bind="y", arguments=["x", "n"])
    yield "HC1", dict(composition=json.dumps(mapped)), 0
    guarded = "int f(int x,int cap){if(x>=0&&cap>=0&&x - cap > 0)return cap;return x;}"
    yield "HS1", dict(local, source=guarded, ensures="result <= x"), 0
    model = dict(objects=["handle"], states=["open", "closed"], initial="open",
                 accept=["closed"], transitions=[["open", "close", "closed"]],
                 blocks=[dict(object="handle", event="close", next=[])])
    yield "HP1", dict(protocol=json.dumps(model)), 0
    yield "HP1", dict(protocol=json.dumps(dict(model, accept=["open"]))), 1
    yield "HG1", dict(rule="acyclic", edge_type="CALLS", project="fixture"), 0
    scope = json.dumps({"from": ["fixture.*"], "to": ["fixture.*"]})
    yield "HG2", dict(rule="no_path", edge_type="CALLS", project="fixture", scope=scope), 1


def check_discovery(binary, root, expected):
    """Compare the public stdio schema to the actions accepted by this build."""
    root.mkdir()
    cache = root / "cache"
    cache.mkdir()
    env = dict(os.environ, CBM_RUNTIME_DIR=str(root), CBM_CACHE_DIR=str(cache),
               CBM_TEST_DAEMON_RUNTIME_PARENT=str(root))
    entries = [dict(id="identity", request=dict(action="check", language="c", symbol="f",
                                               source="int f(int x){return x;}", ensures="result==x"))]
    batch = dict(action="check", manifest=json.dumps(dict(run="session", overlay=True, claims=entries)))
    client = dict(id="client", request=entries[0]["request"], depends_on=["identity"])
    old = dict(run="before", claims=[client, entries[0]])
    edited = dict(entries[0], request=dict(entries[0]["request"], source="int f(int x){return 0;}"))
    new = dict(run="after", claims=[edited, client], overlay=True)
    pair = dict(action="compare", manifest=json.dumps(new), base_manifest=json.dumps(old),
                claim_id="identity")
    messages = [
        dict(id=1, method="initialize", params=dict(
            protocolVersion="2025-06-18", capabilities={},
            clientInfo=dict(name="verify-replay-test", version="1"))),
        dict(method="notifications/initialized"),
        dict(id=2, method="tools/list", params={}),
        dict(id=3, method="tools/call", params=dict(
            name="verify", arguments=dict(action="capabilities"))),
        dict(id=4, method="tools/call", params=dict(name="verify", arguments=batch)),
        dict(id=5, method="tools/call", params=dict(name="verify", arguments=pair)),
        dict(id=6, method="tools/call", params=dict(name="verify", arguments=pair)),
    ]
    stream = "".join(json.dumps(dict(item, jsonrpc="2.0")) + "\n" for item in messages)
    result = subprocess.run([str(binary)], cwd=root, env=env, input=stream, text=True,
                            capture_output=True, timeout=60, check=True)
    replies = {}
    for line in result.stdout.splitlines():
        item = json.loads(line)
        if "id" in item and "result" in item:
            replies[item["id"]] = item["result"]
    verify, = [t for t in replies[2]["tools"] if t["name"] == "verify"]
    fields = verify["inputSchema"]["properties"]
    advertised = fields["action"]["enum"]
    capabilities = replies[3]["structuredContent"]
    if capabilities.get("scalar_proof") != dict(formats=["HV1", "HV2"], order_lemma_slots=16):
        raise AssertionError(f"{binary.name} has inconsistent scalar proof capabilities")
    if fields["language"]["enum"] != capabilities["languages"] or "go" not in capabilities["languages"]:
        raise AssertionError("MCP language choices disagree with the scalar profiles")
    if (fields["assume_stdlib"]["enum"] != ["minmax.v1"]
            or capabilities["stdlib"]["assume_stdlib"] != "minmax.v1"
            or capabilities["stdlib"]["profile"] != "stdlib.i32.v1"):
        raise AssertionError("incorrect standard call profile")
    if (capabilities["predicate"]["profile"] != "predicate.i32.v1"
            or capabilities["predicate"]["result"] != "boolean"
            or capabilities["go_int"]["profile"] != "go.int.i32.v1"
            or capabilities["go_int"]["domain"] != "signed i32"
            or capabilities["go_int"]["arithmetic"] is not False):
        raise AssertionError("incorrect typed scalar profiles")
    if set(capabilities["conditional_return"]) != {"c", "typescript", "python"}:
        raise AssertionError("incorrect conditional return languages")
    if (capabilities["go"]["type"] != "int32" or capabilities["go"]["arithmetic"] is not False
            or capabilities["go"]["grouped_parameters"] is not True):
        raise AssertionError("wrong Go scalar profile")
    if ("hint" not in fields or capabilities.get("proof_hints") != ["split N", "split N,M,..."]
            or capabilities.get("max_hint_splits") != 4):
        raise AssertionError("missing split hint capability")
    if capabilities.get("nullness") != dict(profile="c.nullness.i32.v1", first_parameter="int *",
                                             dereference=False):
        raise AssertionError("incorrect C pointer profile")
    supported = capabilities["actions"]
    if advertised != supported or set(advertised) != expected:
        raise AssertionError(f"{binary.name} advertises {advertised} but supports {supported}")
    if ("base_source" in fields) != ("compare" in expected):
        raise AssertionError("comparison inputs disagree with the available actions")
    live = "check" in expected
    for tool in replies[2]["tools"]:
        if tool["name"] in {"get_code_snippet", "trace_path", "detect_changes", "search_graph", "get_file_outline",
                            "index_status", "get_graph_schema", "compare_graphs", "get_architecture",
                            "check_index_coverage", "query_graph", "search_code", "manage_adr", "ingest_traces"}:
            if ("suggest_verify" in tool["inputSchema"]["properties"]) != live:
                raise AssertionError("unexpected verification suggestion surface")
    if (("manifest" in fields) != live or ("manifest" in capabilities) != live
            or ("base_manifest" in fields) != live or ("claim_id" in fields) != live):
        raise AssertionError("incorrect manifest discovery")
    report = replies[4]["structuredContent"]
    cli = invoke(binary, root / "batch", cache, batch, 0 if live else 3)
    if live:
        if ("detail" in report or cli != report or report.get("ephemeral") is not True or report["proven"] != 1
                or report["overlay"]["run"] != "session"
                or capabilities["manifest"] != dict(max_claims=64, claim_id=True, compare=True,
                                                    overlay=True, persistent=False)):
            raise AssertionError("read-only batch mismatch")
        compared = invoke(binary, root / "batch", cache, pair, 1)
        rows = {row["id"]: row for row in compared["claims"]}
        causes = [(edge["from"], edge["to"]) for edge in compared["overlay"]["edges"]
                  if edge["type"] == "INVALIDATED_BY"]
        if (compared != replies[5]["structuredContent"] or compared != replies[6]["structuredContent"]
                or compared["detail"]["id"] != "identity"
                or compared["detail"]["result"]["witness"]["result"] != 0
                or compared["overlay"]["base"] != "before" or rows["identity"]["before"] != "PROVEN"
                or rows["identity"]["change"] != "regressed"
                or rows["client"]["change"] != "dependency_blocked"
                or causes != [("client:goal", "identity:goal")]):
            raise AssertionError("incorrect ephemeral comparison or dependency impact")
        for invalid in [dict(batch, source="other"), dict(batch, action="compare"),
                        dict(pair, action="check"), dict(pair, base_manifest=batch["manifest"], manifest=batch["manifest"]),
                        dict(batch, manifest=json.dumps(dict(export="session")))]:
            if invoke(binary, root / "batch", cache, invalid, 3)["status"] != "input_error":
                raise AssertionError("accepted mixed batch modes")
    elif (report.get("status") != "input_error" or "overlay" in report or "overlay" in cli
          or replies[5]["structuredContent"].get("status") != "input_error"):
        raise AssertionError("replay-only build accepted a manifest")
    print(binary.name, "MCP discovery matches capabilities", flush=True)


def check_substitution(producer, verifier, output, replay, cache):
    source = "int limit(int i,int n){if(i>n)return n;return i;}"
    subject = dict(language="c", symbol="limit", signature="int(int,int)", parameters=["i", "n"])
    bound = dict(schema=1, id="limit.bound", profile="c.i32.pure.v1", writes=[],
                 subject=subject, termination="total", requires=["true"], ensures=["result <= n"])
    minimum = dict(bound, ensures=["result <= n", "result <= i"])
    narrow = dict(bound, requires=["i >= 0"])
    for before, after, reason in [(minimum, bound, "weaker_postcondition"),
                                  (bound, narrow, "stronger_precondition"),
                                  (bound, minimum, "compatible")]:
        pair = dict(base_contract=json.dumps(before), contract=json.dumps(after))
        compare = dict(pair, action="compare", base_source=source, source=source)
        approved = reason == "compatible"
        report = invoke(producer, output, cache, compare, 0 if approved else 2)
        relation = report["compatibility"]
        if relation["reason"] != reason or not relation["certificate"].startswith("HR1."):
            raise AssertionError("wrong contract substitution result")
        request = dict(pair, action="replay", certificate=relation["certificate"])
        checked = invoke(verifier, replay, cache, request, 0 if approved else 1)
        if (checked.get("replay") is not True or checked["certificate"] != request["certificate"]
                or checked.get("countermodel") != relation.get("countermodel")):
            raise AssertionError("substitution replay differs")
        if not approved:
            model = relation["countermodel"]
            i, n = model["inputs"]["i"], model["inputs"]["n"]
            if reason == "stronger_precondition" and i >= 0:
                raise AssertionError("countermodel accepted by the replacement domain")
            if reason == "weaker_postcondition" and not i < model["allowed_result"] <= n:
                raise AssertionError("countermodel does not distinguish the guarantees")
        if approved:
            renaming = dict(after, subject=dict(subject, parameters=["n", "i"]))
            for altered in [dict(request, base_contract=pair["contract"], contract=pair["base_contract"]),
                            dict(request, contract=json.dumps(dict(after, termination="partial"))),
                            dict(request, contract=json.dumps(renaming))]:
                stale = invoke(verifier, replay, cache, altered, 2)
                if stale.get("status") != "stale" or "certificate" in stale:
                    raise AssertionError("accepted changed substitution inputs")
        damaged = dict(request, certificate=request["certificate"][:-1] + "!")
        rejected = invoke(verifier, replay, cache, damaged, 3)
        if rejected.get("status") != "invalid_evidence" or "certificate" in rejected:
            raise AssertionError("accepted damaged substitution")
        print("HR1", reason, "replayed and rejected edited payload", flush=True)


def check_export(root, producer, verifier):
    """No new publication or index is needed to retrieve stored proof terms."""
    ledger = root / "checks.db"
    manifest = root / "manifest.json"
    runtime = root / "ledger-runtime"
    runtime.mkdir()
    env = dict(os.environ, CBM_RUNTIME_DIR=str(runtime), CBM_CACHE_DIR=str(root / "ledger-cache"),
               CBM_TEST_DAEMON_RUNTIME_PARENT=str(runtime))

    def submit(request):
        manifest.write_text(json.dumps(request), encoding="utf-8")
        result = subprocess.run(
            [str(producer), "cli", "verify", "--ledger", str(ledger), "--args-file", str(manifest)],
            env=env, text=True, capture_output=True, timeout=60, check=True)
        return json.loads(result.stdout)

    requests = {name: dict(action="check", language="go", symbol="f",
                           source="func f(x int32) int32 {return x}", ensures=post)
                for name, post in [("upper", "result <= x"), ("identity", "result == x")]}
    submit(dict(run="baseline", claims=[dict(id=k, request=v) for k, v in requests.items()]))
    loop = next(request for prefix, request, status in claims()
                if prefix == "HL1" and "invariant" in request and status == 0)
    entries = [dict(id="identity", request=requests["identity"]),
               dict(id="advance", request=dict(loop, action="check"), depends_on=["identity"])]
    result = submit(dict(run="view", base="baseline", claims=entries + [
        dict(id="upper", request=requests["upper"])], overlay=True))
    graph = result["overlay"]
    nodes = {node["id"]: node for node in graph["nodes"]}
    if (len(nodes) != len(graph["nodes"]) or graph["run"] != "view"
            or result["replayed"] != 2 or "generation" in graph
            or nodes["advance:invariant"]["value"] != loop["invariant"]
            or nodes["advance:goal"]["eligible"] is not True):
        raise AssertionError("incorrect live projection")
    relations = set()
    for edge in graph["edges"]:
        if (edge["run"] != graph["run"] or edge["to"] not in nodes
                or nodes[edge["from"]]["statement"] != edge["statement"]):
            raise AssertionError("dangling or unscoped overlay edge")
        relations.add((edge["from"], edge["type"], edge["to"]))
    if not {("advance:goal", "DEPENDS_ON", "identity:goal"),
            ("advance:goal", "REQUIRES", "advance:invariant"),
            ("advance:contract", "REQUIRES", "advance:pre"),
            ("advance:goal", "ASSUMES", "advance:model"),
            ("advance:contract", "ENSURES", "advance:goal"),
            ("identity:goal", "PROVEN_BY", "identity:evidence")} <= relations:
        raise AssertionError("incomplete verification overlay")
    snapshot = ledger.read_bytes()
    query = {"export": "baseline"}
    for i, name in enumerate(sorted(requests)):
        page = submit(query)
        if (page["id"] != name or page["total"] != 2 or page["remaining"] != 1 - i
                or page["verified"] is not False or ("next_cursor" in page) != (i == 0)):
            raise AssertionError("incorrect ledger page")
        replay = dict(requests[name], action="replay", certificate=page["certificate"])
        result = invoke(verifier, root / "replay", root / f"export{i}", replay)
        if result.get("verdict") != "PROVEN" or result.get("replay") is not True:
            raise AssertionError("exported proof did not replay")
        query["cursor"] = page.get("next_cursor")
    if ledger.read_bytes() != snapshot:
        raise AssertionError("export mutated the ledger")
    print("Both ledger pages replayed without modifying the database", flush=True)


def pilot(root, producer, verifier):
    """Check isolated copies of two CBM declarations. Never edit the repository."""
    repo = root / "models"
    repo.mkdir()
    cache, output, replay = root / "index", root / "producer", root / "checker"
    project = "cbm_pilot"
    subjects = [
        ("ap_bound", "store/architecture_projection.c", "fallback <= ceiling", "result <= ceiling"),
        ("type_arity", "pipeline/doc_links_cs.c", "true", "result >= 0"),
    ]
    requests = {}
    for symbol, path, pre, post in subjects:
        data = (Path(__file__).resolve().parents[1] / "src" / path).read_bytes()
        lines = data.splitlines(keepends=True)
        signature = f"static int {symbol}(".encode()
        start, = [i for i, line in enumerate(lines) if line.startswith(signature)]
        # These fixtures are deliberately restricted to single-return declarations.
        if (not lines[start + 1].lstrip().startswith(b"return ")
                or lines[start + 2].strip() != b"}"):
            raise AssertionError(f"review changed pilot declaration in {path}")
        target = repo / f"{symbol}.c"
        target.write_bytes(b"".join(lines[start:start + 3]))
        requests[symbol] = dict(project=project, language="c", file=target.name, symbol=symbol,
                                qualified_name=f"{project}.{symbol}.{symbol}", requires=pre,
                                ensures=post)
        print(f"Isolated {symbol} from src/{path} lines {start + 1}-{start + 3}", flush=True)

    def index():
        invoke(producer, output, cache, dict(repo_path=str(repo), name=project, mode="full"),
               command="index_repository")

    def check(symbol, status, result=None):
        claim = requests[symbol]
        if result is None:
            result = invoke(producer, output, cache, dict(claim, action="check"), status)
        digest = hashlib.sha256((repo / claim["file"]).read_bytes()).hexdigest()
        if (result["subject"] != "model" or result["file_digest"] != digest
                or result["source_digest"] != digest or result["start_line"] != 1):
            raise AssertionError(f"unbound pilot subject {symbol}")
        request = dict(claim, action="replay", certificate=result["certificate"])
        checked = invoke(verifier, replay, cache, request, status)
        if (checked.get("replay") is not True or checked["binding"] != result["binding"]
                or checked["verdict"] != ("DISPROVEN" if status else "PROVEN")):
            raise AssertionError(f"independent replay failed for {symbol}")
        return request, checked

    index()
    manifest = dict(run="pilot", overlay=True, claims=[
        dict(id=name, request=dict(claim, action="check")) for name, claim in requests.items()])
    batch = dict(project=project, action="check", manifest=json.dumps(manifest), claim_id="ap_bound")
    view = invoke(producer, output, cache, batch)
    original, proof = check("ap_bound", 0, view["detail"]["result"])
    check("type_arity", 0)
    if view["overlay"]["generation"] != proof["store_generation"] or view["proven"] != 2:
        raise AssertionError("incorrect pilot generation or summary")
    target = repo / "ap_bound.c"
    before = target.read_bytes()
    after = before.replace(b"? ceiling : requested", b"? requested : requested")
    if before == after:
        raise AssertionError("review the pilot mutation")
    target.write_bytes(after)
    index()
    stale = invoke(verifier, replay, cache, original, 2)
    if stale.get("status") != "stale" or "certificate" in stale:
        raise AssertionError("prior evidence survived an edited model")
    changed = invoke(producer, output, cache, batch, 1)
    _, refutation = check("ap_bound", 1, changed["detail"]["result"])
    witness = refutation["witness"]
    inputs = witness["inputs"]
    if not (inputs["fallback"] <= inputs["ceiling"] < inputs["requested"]
            and inputs["requested"] > 0 and witness["result"] == inputs["requested"]):
        raise AssertionError("counterexample does not exercise the edited branch")
    print("Both pilot proofs replayed. Edited model rejected old evidence and produced",
          json.dumps(witness, sort_keys=True), flush=True)


def check_revisions(root, producer, cache, runtime):
    """Two independent indexes, with a known violation in the candidate."""
    env = dict(os.environ, CBM_RUNTIME_DIR=str(runtime), CBM_CACHE_DIR=str(cache),
               CBM_TEST_DAEMON_RUNTIME_PARENT=str(runtime))
    files = []
    for project, body, expected in [("prior", "x", 0), ("edited", "0", 1)]:
        repo = root / project
        repo.mkdir()
        (repo / "model.c").write_text(f"int identity(int x){{return {body};}}\n", encoding="utf-8")
        invoke(producer, runtime, cache, dict(repo_path=str(repo), name=project, mode="full"),
               command="index_repository")
        request = dict(project=project, action="check", language="c", file="model.c",
                       symbol="identity", qualified_name=f"{project}.model.identity", ensures="result==x")
        check = invoke(producer, runtime, cache, request, expected)
        request["expected_generation"] = check["store_generation"]
        manifest = dict(run=project, overlay=True, claims=[dict(id="identity", request=request)])
        path = root / f"{project}.json"
        path.write_text(json.dumps(manifest), encoding="utf-8")
        files.append(path)

    def compare(expected):
        result = subprocess.run(
            [str(producer), "cli", "verify", "--base-project", "prior", "--base-args-file", str(files[0]),
             "--project", "edited", "--args-file", str(files[1])],
            env=env, text=True, capture_output=True, timeout=60, check=False,
        )
        if result.returncode != expected:
            raise AssertionError(f"comparison exit {result.returncode}: {result.stderr[:250]}")
        return json.loads(result.stdout) if result.stdout else None

    result = compare(1)
    if (result["claims"][0]["change"] != "regressed" or result["replayed"]
            or result["base_project"] != "prior" or result["project"] != "edited"):
        raise AssertionError("incorrect cross-index comparison")
    edited = json.loads(files[1].read_text(encoding="utf-8"))
    request = edited["claims"][0]["request"]
    request["ensures"] = "result==0"
    files[1].write_text(json.dumps(edited), encoding="utf-8")
    if compare(2)["claims"][0]["change"] != "policy_drift":
        raise AssertionError("weaker replacement policy accepted")
    request["expected_generation"] = "stale"
    files[1].write_text(json.dumps(edited), encoding="utf-8")
    if compare(3) is not None:
        raise AssertionError("stale comparison published")


def check_ascii(root, producer, verifier):
    source = "int f(int x){if(x >= 'a' && x <= 'z')return x-('a'-'A');return x;}"
    decimal = "int f(int x){if(x >= 97 && x <= 122)return x-32;return x;}"
    req = dict(action="check", language="c", symbol="f", source=source,
               requires="x>=97 && x<=122", ensures="result<x")
    for a, b in ((source, decimal), (decimal, source)):
        pair = dict(req, action="compare", source=a, base_source=b)
        result = invoke(producer, root / "p", root / "cache", pair, 2)
        if (result["change"] != "profile_changed" or result["base"]["verdict"] != "PROVEN"
                or result["candidate"]["verdict"] != "PROVEN"):
            raise AssertionError(("ASCII assumption drift", result))
    for op, code in (("<", 0), ("==", 1)):
        claim = dict(req, ensures=f"result {op} x")
        out = invoke(producer, root / "p", root / "cache", claim, code)
        replay = dict(claim, action="replay", certificate=out["certificate"])
        checked = invoke(verifier, root / "v", root / "cache", replay, code)
        if ("ASCII" not in out["assumption"] or not checked.get("replay")
                or any(checked.get(k) != out.get(k) for k in ("witness", "verdict", "binding", "assumption"))):
            raise AssertionError(("character replay", checked))
        changed = dict(replay, source=source.replace("'A'", "'B'"))
        stale = invoke(verifier, root / "v", root / "cache", changed, 2)
        if stale.get("status") != "stale" or "certificate" in stale:
            raise AssertionError(("changed character", stale))


def exercise(root, producer, verifier):
    check_ascii(root, producer, verifier)
    actions = {"capabilities", "replay", "explain"}
    check_discovery(verifier, root / "checker", actions)
    check_discovery(producer, root / "producer", actions | {"check", "compare"})
    check_export(root, producer, verifier)
    cache = root / "index"
    output = root / "generate"
    replay = root / "replay"
    # The replay binary must be incapable of producing a replacement proof.
    first = next(claims())[1]
    denied = invoke(verifier, replay, root / "empty", dict(first, action="check"), 3)
    if denied.get("status") != "input_error" or "certificate" in denied:
        raise AssertionError("checker permitted proof search")
    repo = root / "project"
    repo.mkdir()
    (repo / "calls.c").write_text(
        "int identity(int i){return i;}\nint f(int x){return identity(x);}\n", encoding="utf-8")
    invoke(producer, output, cache, dict(repo_path=str(repo), name="fixture", mode="full"),
           command="index_repository")
    check_revisions(root, producer, cache, output)
    check_substitution(producer, verifier, output, replay, root / "relations")
    for number, (prefix, claim, status) in enumerate(claims()):
        result = invoke(producer, output, cache, dict(claim, action="check"), status)
        cert = result["certificate"]
        want = "PROVEN" if status == 0 else "DISPROVEN"
        if not cert.startswith(prefix + ".") or result["verdict"] != want:
            raise AssertionError(f"unexpected {prefix} producer result")
        request = dict(claim, action="replay", certificate=cert)
        if "hint" in claim:
            expected = "S05S04" if claim["hint"] == "split 2,1" else "S04"
            if expected not in cert:
                raise AssertionError("missing ordered split on the input premises")
            del request["hint"]
        # A graph theorem needs the pinned graph. Every other replay begins
        # with an empty cache and has only the statement and certificate.
        target = cache if prefix in {"HG1", "HG2"} else root / f"fresh{number}"
        checked = invoke(verifier, replay, target, request, status)
        if (checked.get("replay") is not True or checked.get("certificate") != cert
                or checked.get("verdict") != want or checked.get("witness") != result.get("witness")):
            raise AssertionError(f"mismatched {prefix} evidence")
        if claim.get("hint") == "split 2,1":
            repeated = dict(request, certificate=cert.replace("S05S04", "S05S05", 1))
            bad = invoke(verifier, replay, target, repeated, 3)
            if bad.get("status") != "invalid_evidence" or "certificate" in bad:
                raise AssertionError("accepted a repeated premise in a nested split")
        if claim.get("symbol") == "shared":
            if ".HV2" not in cert or not cert.endswith("L0"):
                raise AssertionError("missing compact scalar derivation")
            for altered in (cert[:-1] + "1", cert.replace(".HV2", ".HV1")):
                rejection = invoke(verifier, replay, target, dict(request, certificate=altered), 3)
                if rejection.get("status") != "invalid_evidence" or "certificate" in rejection:
                    raise AssertionError("accepted an unbound lemma or incorrect version")
        if prefix == "HN1":
            for report in (result, checked):
                if not all(term in report["assumption"] for term in
                           ("two's-complement", "preprocessing", "determinate int pointer")):
                    raise AssertionError("incomplete pointer assumptions")
                expected = "null" if claim["ensures"] == "result==1" else "non-null"
                if status and report["witness"]["inputs"]["p"] != expected:
                    raise AssertionError("incorrect pointer witness")
            for changed in (dict(request, source=claim["source"].replace("!p", "p")),
                            dict(request, certificate="HV1." + cert[4:])):
                if invoke(verifier, replay, target, changed, 2).get("status") != "stale":
                    raise AssertionError("accepted changed pointer source or proof profile")
        if prefix == "HL1" and claim["symbol"] == "down":
            changed = dict(request, source=claim["source"].replace("i!=0", "i>0"))
            if invoke(verifier, replay, target, changed, 2).get("status") != "stale":
                raise AssertionError("loop replay ignored a changed guard")
            if status == 1 and checked["witness"]["iterations"] != 9:
                raise AssertionError("incorrect countdown witness")
        if prefix == "HC1":
            model = json.loads(claim["composition"])
            expected = 2 + len(model["consumer"]["requires"].split("&&"))
            for report in (result, checked):
                if report.get("checked") != expected or report.get("obligations") != expected:
                    raise AssertionError("incomplete composition evidence")
            for stage in ("provider", "consumer"):
                edited = dict(model)
                edited[stage] = dict(model[stage], source=model[stage]["source"] + " ")
                changed = dict(request, composition=json.dumps(edited))
                stale = invoke(verifier, replay, target, changed, 2)
                if stale.get("status") != "stale" or "certificate" in stale:
                    raise AssertionError(f"composition evidence accepted after {stage} edit")
        if prefix == "HF1":
            explained = invoke(verifier, replay, target, dict(request, action="explain"), status)
            if (explained["claim_id"] != "limit.bound" or len(explained["input_clauses"]) != 2
                    or len(explained["violation_clauses"]) != 2):
                raise AssertionError("incorrect formula explanation")
            changed = dict(request, contract=request["contract"].replace("limit.bound", "other"))
            if invoke(verifier, replay, target, changed, 2).get("status") != "stale":
                raise AssertionError("formula evidence accepted after identity edit")
        if prefix == "HS1" and "x - cap" in claim["source"]:
            changed = dict(request, source=claim["source"].replace("x - cap > 0", "x > cap"))
            if invoke(verifier, replay, target, changed, 2).get("status") != "stale":
                raise AssertionError("subtraction evidence accepted after guard edit")
        elif prefix == "HS1":
            explained = invoke(verifier, replay, target, dict(request, action="explain"), status)
            blocks = explained["ssa"]
            merged = blocks[3]["joins"][0]
            if (blocks[3]["idom"] != 1 or merged["version"] != blocks[3]["value"]["version"]
                    or merged["incoming"] != [
                        dict(predecessor=1, version=blocks[0]["version"]),
                        dict(predecessor=2, version=blocks[2]["version"])]):
                raise AssertionError("incorrect SSA join or dominance")
        if prefix == "HW1" and claim["language"] == "rust":
            changed = dict(request, source="fn next(x:u8)->u8{x + 1}")
            if invoke(verifier, replay, target, changed, 2).get("status") != "stale":
                raise AssertionError("word evidence accepted after arithmetic mode edit")
        elif prefix == "HW1":
            explained = invoke(verifier, replay, target, dict(request, action="explain"), status)
            if explained.get("word") != dict(width=8, signed=False, mode="promoted",
                                             operator="+", operand=1, line=1):
                raise AssertionError("incorrect C conversion model")
        damaged = dict(request, certificate=cert[:-1] + "!")
        rejected = invoke(verifier, replay, target, damaged, 3)
        if rejected.get("status") != "invalid_evidence" or "certificate" in rejected:
            raise AssertionError(f"accepted edited {prefix} payload")
        print(prefix, want, "replayed and rejected edited payload", flush=True)


if __name__ == "__main__":
    # Keep local socket paths short even on macOS with a long per-user TMPDIR.
    with tempfile.TemporaryDirectory(prefix="cbm-v-", dir="/tmp" if os.name == "posix" else None) as d:
        run = pilot if sys.argv[3:] == ["--pilot"] else exercise
        run(Path(d).resolve(), Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve())
