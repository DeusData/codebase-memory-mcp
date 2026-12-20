# Hybrid Verification

`verify` checks one property of a function, an indexed graph, a pair of connected functions or an explicit lifecycle model. The same native C verifier serves the CLI and MCP. It runs locally on demand, without executing the submitted program or starting an external solver. Ordinary indexing needs no verification setup.

## Try a proof

Save this request as `limit.json`. The function returns the smaller of two signed integers.

~~~json
{
  "action": "check",
  "language": "c",
  "symbol": "limit",
  "source": "int limit(int d, int cap) { if (d > cap) return cap; return d; }",
  "ensures": "result <= cap"
}
~~~

~~~sh
codebase-memory-mcp cli verify --args-file limit.json
~~~

Expect `PROVEN`. On the first branch, `cap <= cap`. On the second, the failed test establishes `d <= cap`. Change `ensures` to `result >= 0` and expect `DISPROVEN`. A negative input can still pass through. Adding `"requires": "d >= 0 && cap >= 0"` proves the lower bound on that narrower domain.

To inspect the supported profiles without a repository, pipe JSON on stdin.

~~~sh
printf '%s\n' '{"action":"capabilities"}' | codebase-memory-mcp cli verify
~~~

In MCP, call the `verify` tool with the same request object as its arguments. For example, a `tools/call` request can check a Python function.

~~~json
{
  "jsonrpc": "2.0",
  "id": 1,
  "method": "tools/call",
  "params": {
    "name": "verify",
    "arguments": {
      "action": "check",
      "language": "python",
      "symbol": "limit",
      "source": "def limit(d, cap):\n    if d > cap: return cap\n    return d\n",
      "ensures": "result <= old(cap)"
    }
  }
}
~~~

Use `codebase-memory-mcp cli --json verify --args-file limit.json` to get the MCP result envelope. Read `structuredContent` for the verdict. The request uses unique string fields. Lifecycle and composition models are JSON-encoded strings.

## Understand a result

| Verdict | Meaning | Next step |
|---|---|---|
| `PROVEN` | A native checker accepted a proof for this property | Read `subject`, `scope` and any `assumption` before relying on it |
| `DISPROVEN` | A checked witness contradicts this property | Inspect the scalar input and return line, graph path or failing lifecycle transition |
| `UNKNOWN` | The verifier could not establish either outcome | Check `status` and `reason` for unsupported syntax, stale inputs, inconsistent preconditions or exhausted budgets |

A proof applies only to its named property and input domain. A graph proof concerns represented edges. A model proof concerns the supplied model. Neither establishes that every runtime behavior was represented. The trusted components include input binding, parsing and lowering, the graph projection, the checker and its execution environment. Compiler output, libraries and hardware are outside these claims.

### Replay and explanation

Keep the exact request and the returned `certificate`. Change `action` to `replay` and add that certificate as a string. Replay rechecks the supplied evidence without searching for a replacement. A stale binding requires a fresh `check`. Invalid evidence does not establish a counterexample.

For scalar checks, `explain` also requires a certificate. It adds branch and return `blocks`, source lines and, when available, `analysis`. The analysis reports structural immediate dominators, parameter intervals, reachability and return ranges. Its `evidence` is `inferred`. These estimates never decide the verdict.

For example, if `jq` is available, this optional shell example builds an explanation request directly from a successful check.

~~~sh
codebase-memory-mcp cli --json verify --args-file limit.json |
  jq --slurpfile req limit.json '$req[0] + {action:"explain", certificate:.structuredContent.certificate}' |
  codebase-memory-mcp cli verify
~~~

### Replay with proof search removed

An optional build links the same native checker without the scalar, loop, fixed-width and graph proof producers. It also compiles out lifecycle proof generation. The regular binary can produce the certificate. Save the original request with `action` changed to `replay` and the certificate added as `replay.json`.

~~~sh
make -f Makefile.cbm cbm-replay
build/c/codebase-memory-mcp-replay cli verify --args-file replay.json
~~~

This build accepts `capabilities`, `replay` and source `explain` requests. Its CLI uses CBM's normal daemon admission rules. Use an isolated runtime and cache for inline claims if another build is running. Indexed claims require the matching project snapshot. The checker validates the graph projection again from the index. It does not import a graph from the certificate.

Run `make -f Makefile.cbm test-verify-replay` to build both executables and exercise the handoff in separate processes. The test driver uses the Python standard library. The checker itself runs natively.

## Scalar functions

The `scalar.i32.v1` profile accepts a single complete, pure function. Each example below can replace `language` and `source` in `limit.json`.

| Language | Source after JSON decoding | Assumptions |
|---|---|---|
| `c` | `int limit(int d, int cap) { if (d > cap) return cap; return d; }` | C11, 32-bit two’s-complement `int`, no preprocessing effects |
| `python` | See the MCP example above | Exact built-in integers in the signed 32-bit range |
| `rust` | `fn limit(d: i32, cap: i32) -> i32 { if d > cap { cap } else { d } }` | Built-in `i32` inputs and result |
| `typescript` | `function limit(d: number, cap: number): number { if (d > cap) return cap; return d; }` | Finite integral numbers in that range, with both signed zeros treated as equal |

- Use simple ASCII identifiers and decimal literals from −2147483648 through 2147483647. Avoid leading zeros, reserved words and the contract names `result` and `old`.
- Write one comparison per condition using `==`, `!=`, `<`, `<=`, `>` or `>=`. TypeScript source also accepts `===` and `!==`. Return a parameter, a literal or a parameter plus or minus one unsigned decimal literal up to 2147483647. Early returns and terminating branches are supported. C and TypeScript also accept conditional returns such as `return d > cap ? cap : d;`. Rust can return a final expression. Use space indentation in Python and keep TypeScript return values on the same line as `return`.
- The recognizer accepts a restricted syntax. Comments, directives, decorators, function calls, general arithmetic and incomplete return paths can make a function unsupported.
- `requires` defaults to `true`. Otherwise give up to 16 comparisons between parameters or constants joined with `&&`. `ensures` is one comparison involving `result`. In the postcondition `old(d)` denotes the entry value of parameter `d`. All languages share the contract syntax.
- Limits include eight parameters, 128 blocks, control nesting depth 32, 63-byte names, 4,096 bytes of preconditions and 512 bytes of postcondition. Search and replay have separate work budgets.

### Check a bounded calculation

~~~json
{"action":"check","language":"rust","symbol":"next","source":"fn next(n: i32) -> i32 { n + 1 }","requires":"n < 2147483647","ensures":"result > n"}
~~~

The kernel checks the return range before accepting the inequality. Removing the precondition makes the largest input exceed the profile. The result is `UNKNOWN` with `status` set to `definedness_unknown`. An inferred interval in an explanation can flag `possible_i32_overflow` even where a stronger, path-sensitive proof succeeded. No wrapping, panic or undefined execution is treated as an ordinary return.

### Follow local values through branches

~~~json
{"action":"check","language":"c","symbol":"f","source":"int f(int x,int cap){int v=x; if(x>cap){v=cap;} return v;}","ensures":"result <= cap"}
~~~

The `ssa.i32.v1` profile assigns a distinct version to each input, write and join value. On the true edge the return reads `cap`. On the false edge it reads the original `x`. Both paths satisfy the bound. Replay with `action` set to `explain` to see the original `ssa` instructions, immediate dominators (`idom`), incoming versions at each join, and the specialized scalar `blocks`. Block numbers are zero-based. The entry has immediate dominator −1. Input versions start at 1 in parameter order.

All four languages support up to 16 initialized outer locals, copies and decimal constants. C uses `int`, Rust uses `let` or `let mut`, Python uses assignment, and TypeScript uses `let` or `const`. Writes respect binding mutability. Use braces for branch bodies in C, Rust and TypeScript, except for individual C and TypeScript returns. Python uses indented suites. Every path must return. Shadowing, uninitialized reads, side effects in assignments and implicit fallthrough are unsupported. Both the original and the specialized control flow must fit in 128 blocks. A branch with an out-of-range constant return can keep a claim open even if that branch is infeasible.

A guard such as `x - cap > 0` needs a separate range check. The checker derives upper bounds on both `x - cap` and `cap - x` from the entry contract by adding inequalities. For signed i32 these bounds must be at most 2147483647 and 2147483648 respectively. It then uses `x > cap` for the branch. Without suitable bounds the result is `UNKNOWN`. For example, `x >= 0 && cap >= 0` suffices when both variables still hold their entry values. A later write or a merge of different versions invalidates this reasoning.

### Check a fixed-width operation

~~~json
{"action":"check","language":"c","symbol":"next","source":"unsigned char next(unsigned char x){return x + 1;}","ensures":"result > x"}
~~~

This claim is refuted at `x = 255`. Addition produces 256 in the promoted type, then unsigned narrowing gives 0. The `word` object reports the width, signedness, operation, operand, mode and source line. `steps` counts admitted inputs.

| Source profile | Arithmetic model |
|---|---|
| C `signed char`, `unsigned char`, `signed short`, `unsigned short` | Two’s complement, 8-bit char, 16-bit short, signed 32-bit int promotion, no external preprocessing. Unsigned narrowing reduces modulo the width. Signed narrowing must be in range. Negative shift inputs are unsupported |
| Rust `i8`, `u8`, `i16`, `u16` | Built-in types. Ordinary addition, subtraction and multiplication require absence of overflow. Explicit `wrapping_add`, `wrapping_sub` and `wrapping_mul` use modular arithmetic. A valid left shift discards high bits |

Use one argument and the same return type, with one operation on the input and a decimal constant. The supported operators are `+`, `-`, `*`, `/`, `%`, `&`, `|`, `^`, `<<` and `>>`. Division truncates toward zero. Bounds must leave at most 65,536 consecutive candidate inputs before filtering individual holes. Empty domains and potentially undefined executions stay open, including when a different input already violates the postcondition. The checker recalculates every admitted row before accepting either outcome.

### Prove a counter loop terminates

The `loop.i32.v1` profile accepts one `while` loop followed by a return of the counter. This example proves both termination and the final value for every allowed pair of inputs.

~~~json
{
  "action": "check",
  "language": "c",
  "symbol": "advance",
  "source": "int advance(int i, int n) { while (i < n) { i += 1; } return i; }",
  "requires": "i <= n",
  "invariant": "current >= i && current <= n",
  "ensures": "result == n"
}
~~~

Here `i` and `n` refer to the entry values. Only `current` changes. Once the loop starts, each update increases the counter by one and keeps it at or below `n`. The remaining distance `max(0, n - current)` decreases on each iteration. At exit, the counter is both at least and at most `n`. The checker also covers the path that bypasses the loop. Remove `requires` and an input with `i > n` refutes the claim. Look for `witness.iterations` equal to zero.

- Use one to seven parameters. Compare the counter on the left with a distinct unchanged parameter or a signed constant using `<`, `<=`, `>` or `>=`. Use a single update toward the bound, such as `i += 2` or `i = i - 1`. Its magnitude must be a positive decimal literal no larger than 2147483647. Use braces for C, Rust and TypeScript. Rust needs `mut` on the counter. Python uses indentation.
- The verifier derives monotonicity and a bound on overshoot. An optional `invariant` adds up to eight comparisons joined with `&&`, with a total limit of 4,096 bytes. Reserve the name `current` when using this field. The checker proves each comparison at entry to the taken loop and after an arbitrary iteration. No invariant is assumed on the zero-iteration path.
- A proof reports `termination` and an `induction` object with the source lines, signed step, decreasing rank and count of checked obligations. Search returns `UNKNOWN` when it cannot prove an induction step or rule out an out-of-range update. Replaying a concrete refutation checks the input, execution and failed postcondition independently of any hints. For a larger stride the invariant can admit unreachable exit values. Only a concrete counterexample replayed from the original inputs earns `DISPROVEN`.

### Indexed input

Replace `source` with `project` and a project-relative `file` path using forward slashes. The verifier checks the file against the index hash and coverage records. Re-index if the bytes have changed. The default checks the entire file as one standalone function.

To isolate a function in a larger file, supply its exact `qualified_name` from `search_graph` along with `symbol`. Replace the example identifiers with those from your project.

~~~json
{
  "action": "check",
  "project": "demo",
  "file": "src/limits.c",
  "qualified_name": "demo.src.limits.limit",
  "language": "c",
  "symbol": "limit",
  "ensures": "result <= cap"
}
~~~

This yields `subject: model`. The selected span must be unique and non-overlapping. Surrounding declarations are excluded. The containing file may be up to 4 MiB. The selected span, whole-function source or lifecycle model must fit 64 KiB.

## Use a versioned contract

Use a schema 1 document to express multiple guarantees, Boolean combinations or a stable claim identity. A contract covers one pure acyclic i32 function, including supported local assignments. This one specifies a clamp.

~~~json
{
  "schema": 1,
  "id": "limit.bound",
  "subject": {
    "language": "c",
    "symbol": "limit",
    "signature": "int(int,int)",
    "parameters": ["i", "n"]
  },
  "profile": "c.i32.pure.v1",
  "requires": ["true"],
  "ensures": ["i > n => result == n", "!(i > n) => result == old(i)"],
  "writes": [],
  "termination": "total"
}
~~~

Save the document as `limit.contract.json`. Both the CLI and MCP take its text as the string field `contract`. This shell example prepares a request using a local sidecar.

~~~sh
python3 - <<'EXAMPLE' > request.json
import json
from pathlib import Path
print(json.dumps(dict(action="check", contract=Path("limit.contract.json").read_text(),
                      source="int limit(int i,int n){if(i>n)return n;return i;}")))
EXAMPLE
codebase-memory-mcp cli verify --args-file request.json
~~~

For indexed input, replace `source` with `project` and `file`, and repeat the exact file path in `subject.file`. A path in the document never initiates a read. Optionally pin the ordered input names in `subject.parameters`. Use the profile type for the return and every argument in the signature, with no spaces.

| Language | Profile | Two-argument signature |
|---|---|---|
| C | `c.i32.pure.v1` | `int(int,int)` |
| Python | `python.i32.pure.v1` | `int(int,int)` |
| Rust | `rust.i32.pure.v1` | `i32(i32,i32)` |
| TypeScript | `typescript.i32.pure.v1` | `number(number,number)` |

- `requires` and `ensures` each contain one to sixteen expressions. Every element must hold. The postcondition must mention `result`. The symbols `old`, `true`, `false` and `result` are reserved. Keep assertions inside the document. Top-level assertions and loop invariants cannot be mixed into it.
- Comparisons use mathematical order on signed i32 terms. Boolean operators in descending precedence are `!`, `&&`, `||` and right-associative `=>`. Parentheses, `true`, `false` and the entry value `old(name)` are supported. The verifier expands the input domain and the negation of the guarantee into alternatives. Each alternative is a conjunction of comparisons. The `explain` response lists both sets of clauses.
- `writes` must be empty. Local copies do not write outside this function. `termination` is `partial` or `total`. A total claim uses the acyclic control-flow check and definedness obligations. Every admitted input must reach a defined return before the checker will accept a Boolean proof or refutation. A single valid witness suffices for a refutation in the original scalar profile.
- Limits are 16 KiB per document and 4,096 bytes per combined side, including grouping added around array elements. Each side permits 1,024 syntax nodes, 32 nesting levels, 65,536 expansion steps, and 32 alternatives with at most 16 comparisons each. Inconsistent domains stay open. Claims exceeding the limits remain unproved.

### Compare an edit

Use `base_source` for the original function and `source` or `file` for the candidate. Both are checked against the same contract. This example returns `change: regressed`.

~~~json
{
  "action": "compare",
  "language": "c",
  "symbol": "limit",
  "base_source": "int limit(int d, int cap) { if (d > cap) return cap; return d; }",
  "source": "int limit(int d, int cap) { return d; }",
  "ensures": "result <= cap"
}
~~~

Inspect both `base` and `candidate`. A `lost_proof` means the candidate is open. A `signature_changed` result flags a changed ordered parameter list. A `profile_changed` result flags a change of proof profile, including integer width, signedness or wrapping mode. Both forms of drift prevent a successful CLI comparison. A `preserved` result covers just the requested contract. Use ledger runs to compare isolated indexed models.

### Check a replacement contract

Pass `base_contract` and `contract` as document strings alongside `base_source` and the candidate input to `compare`. Each body is checked against its own contract. Use an inline document for the baseline. For a file-bound candidate the baseline document is required. Pin identical ordered parameter names for both documents. Up to seven inputs are supported for compatibility. The remaining i32 slot ranges over all possible results.

The separate `compatibility` result checks that every old input satisfies the new precondition and that every result permitted by the new contract on an old input satisfies the original postcondition. The same claim ID, symbol, types, profile and effect restrictions are required. Changing a total guarantee to partial blocks approval. The checker also requires a feasible result under the new guarantee on the old domain. An impossible replacement stays open. If the candidate fails a changed but compatible contract, the comparison reports `candidate_refuted`. A `stronger_precondition` countermodel shows an input that would become illegal. A `weaker_postcondition` countermodel shows a newly permitted return value. The latter is a specification example and may be unreachable in either implementation.

Replay an `HR1` certificate with `action` set to `replay`, both original document strings and `compatibility.certificate` as `certificate`. Omit the bodies. Include the same top-level `file` for an indexed candidate. Replay the two separate body certificates with their respective original inputs. The CLI reports a comparison gap with exit 2 even when both bodies pass individually. Replaying a checked contract countermodel directly reports exit 1.

## Check a graph rule

Choose an existing `project`, one exact `edge_type` and any required qualified names. With a graph containing only `A → B → C` call edges, this request proves that every represented path from `A` to `C` passes through `B`.

~~~json
{"action":"check","project":"p","edge_type":"CALLS","rule":"via","from":"A","to":"C","via":"B"}
~~~

| Rule | Endpoint fields | What the checker validates |
|---|---|---|
| `no_path` | `from`, `to` | No positive-length path connects them. Equal endpoints test for a return path |
| `via` | `from`, `to`, `via` | Removing the intermediate node leaves no such path. The rule can hold if there was no path initially |
| `direct` | `to`, `via` | Every represented incoming edge to the target starts at the approved node |
| `acyclic` | None | A strict rank increase on each edge excludes directed cycles |

The projection includes every stored edge of the selected type, including heuristic resolutions. Empty edge sets, absent endpoints and a `direct` target with no incoming edge yield `UNKNOWN`. A counterexample includes up to 64 path nodes in the preview. Limits are one million project nodes, four million selected edges and a 64 MiB name pool. Certificates can reach their size limit first.

### Select groups of endpoints

~~~json
{"action":"check","project":"p","edge_type":"CALLS","rule":"via","scope":"{\"from\":[\"p.api.*\"],\"to\":[\"p.store.*\"],\"via\":[\"p.gateway.call\"],\"exclude\":[\"p.api.test\"]}"}
~~~

Give `scope` as a JSON object encoded in a string. Each role contains an array of exact qualified names or strict dotted descendants such as `p.api.*`. The latter excludes `p.api` itself. Use the same required roles as in the table above. Scoped `acyclic` takes only `exclude`. Omit top-level endpoints when providing a scope. The decoded string is limited to 8,192 bytes and 32 selectors total.

Each selector must match. Selectors in a role must be disjoint, and wrapper nodes must be distinct from endpoints. Exclusions remove nodes and their incident edges before the check. A fully excluded endpoint selector keeps the claim open. For scoped `via`, at least one source must reach a target and every connecting path must pass an approved wrapper. For scoped `direct`, each target needs at least one incoming edge and every such caller must be approved. Read `scope_counts` and `work` for selected sizes, exclusions and processing counts. Editing the scope text changes ledger policy. Even excluded edges participate in the original projection binding.

## Connect two contracts

This example passes the output of a C provider to a Python consumer. The model gives both functions the original value of `x`. The consumer also receives the provider's return value as `y`.

~~~json
{
  "action": "check",
  "composition": "{\"provider\":{\"language\":\"c\",\"symbol\":\"lift\",\"source\":\"int lift(int x){return x;}\",\"requires\":\"x >= 0\",\"ensures\":\"result >= x\"},\"consumer\":{\"language\":\"python\",\"symbol\":\"pick\",\"source\":\"def pick(x, y): return y\",\"requires\":\"y >= x && y >= 0 && x >= 0\",\"ensures\":\"result >= x\"},\"bind\":\"y\"}"
}
~~~

Expect five checked obligations. Two establish the individual contracts. The other three establish each consumer precondition using only the provider's preconditions and proven result relationship. A weaker provider summary may leave a premise unproved. An abstract counterexample to that implication cannot establish a concrete failure of the pair.

Use distinct symbols and identical shared parameter names in the same order. Append exactly one fresh consumer parameter named by `bind`. The model supports at most seven provider arguments and fifteen provider preconditions. Supply at most 256 KiB of decoded model text. The check covers this explicit transfer of integers. It makes no claim about source linking, foreign function interfaces or runtime dispatch. Each stage has its own language assumptions from the scalar table.

## Check an object lifecycle

The `protocol` string describes independent objects that follow the same finite-state machine. This request checks that a handle is opened before it is closed and reaches an accepted exit state.

~~~json
{
  "action": "check",
  "protocol": "{\"objects\":[\"handle\"],\"states\":[\"idle\",\"live\",\"closed\"],\"initial\":\"idle\",\"accept\":[\"closed\"],\"transitions\":[[\"idle\",\"open\",\"live\"],[\"live\",\"close\",\"closed\"]],\"blocks\":[{\"object\":\"handle\",\"event\":\"open\",\"next\":[1]},{\"object\":\"handle\",\"event\":\"close\",\"next\":[]}]}"
}
~~~

Each transition is `[state, event, next_state]`. Block 0 is the entry. A block can apply one event to one object or contain only `next`. Every listed successor is possible. An empty `next` marks an exit. Every block must be reachable and each object must participate. Loops are allowed, with no termination guarantee. There are no alias or branch-guard semantics. The model comes from the caller.

Use up to 16 objects, 32 states, 64 event names, 512 deterministic transitions, 256 blocks and 16 distinct successors per block. Graph, composition and lifecycle checks support `check` and `replay`.

## Keep a local comparison ledger

Persistence is CLI-only and explicit. Save this manifest as `baseline.json`.

~~~json
{
  "run": "before",
  "claims": [
    {
      "id": "upper",
      "request": {
        "action": "check",
        "language": "c",
        "symbol": "limit",
        "source": "int limit(int d, int cap) { if (d > cap) return cap; return d; }",
        "ensures": "result <= cap"
      }
    }
  ]
}
~~~

~~~sh
codebase-memory-mcp cli verify --ledger checks.db --args-file baseline.json
~~~

For a second run, copy the manifest to `candidate.json`, set `"run":"after"`, add `"base":"before"` at the top level and edit the function. Keep claim IDs stable.

~~~sh
codebase-memory-mcp cli verify --ledger checks.db --args-file candidate.json
~~~

Append `--project NAME` for indexed claims. Use a dedicated local ledger path. The CLI refuses unrelated databases. Each successful publication adds one immutable run. A malformed batch rolls back. The ledger keeps digests, dependencies, outcomes and certificates. It omits original source text, but certificates can encode names and program structure. Treat the file as project data.

Each claim can list `"depends_on":["upper"]` alongside `request`. This gates eligibility and propagates invalidation transitively. It supplies no additional logical premises. Consumers of a changed provider are checked again. Unchanged claims must pass certificate replay before reuse. Check `eligible` and `removed` as well as local verdicts. Removing requirements, changing contracts, modifying either serialized model, or changing trusted assumptions can block a pass.

Use unique run and claim IDs of 1–64 ASCII letters, digits, periods, underscores or hyphens. Unknown dependencies and cycles are rejected. Limits are 64 claims, 2 MiB per manifest, 8 MiB of certificates per run and 256 MiB per ledger.

### Read the run scorecard

The `scorecard` counts requested, proven, refuted and unknown claims before policy checks. `eligible` counts proofs that also meet policy and dependency requirements. The legacy top-level `proven` count equals `scorecard.eligible`. `blocked` counts claims with an ineligible dependency. `statuses`, `unknown_by_status` and `subjects` describe final responses. `unreported_subjects` counts responses without a resolved subject.

Compare `replay_attempts` to `replay_successes`. A stale certificate can trigger a fresh proof. `dependency_invalidations` counts each otherwise reusable claim skipped because a direct or transitive dependency changed. `policy_drift` takes precedence over `assumption_drift`. `removed` counts missing requirements and `evidence_bytes` counts stored proof and witness bytes. The ledger conservatively flags edited contract text, even if a separate substitution check proves compatibility.

## Native proof reference

| Certificate | Replay rule | Binding dependencies |
|---|---|---|
| `HV1` | Check a feasible input. Check any return offset for definedness. At every return, substitute the returned term into the negated goal. Split disequalities and check that directed integer inequalities sum to a contradiction. For a refutation, replay the concrete input through the typed blocks | Source bytes, language, symbol, contract, profile, typed blocks and indexed input identity when present |
| `HF1` | Check one admissible input, definedness on every input case and return path, and a contradiction for each possible violation or a concrete violating execution | Exact contract document and source, typed program, input clauses and negated postcondition clauses |
| `HR1` | Check domain inclusion and preservation of guarantees for a universally quantified result. A domain failure ends the check before the second implication | Both exact documents in baseline and candidate order, followed by typed formula proofs |
| `HS1` | Rebuild original control flow and SSA versions. Validate all incoming definitions and both signed subtraction bounds when present. Specialize each join by predecessor and check the resulting scalar proof | Exact source, contract, profile and scalar statement after substitution |
| `HW1` | Read one lowercase hexadecimal result of width/4 digits per admitted input in ascending order. Verify every operation and the final proof marker or first counterexample | Source claim, width, signedness, arithmetic mode, operation, operand, parameter, line and contract |
| `HL1` | Check a feasible input, invariant initiation and preservation, update range, progress and both exit cases. Replay a witness using its first exit and the preceding guard when present | Source identity, contract, exact invariant text, typed guard, signed step and line numbers |
| `HG1` | Check closure under selected edges, increasing ranks or incoming-edge restrictions. Refutations must trace actual connected edges | Project, generation, rule, endpoints, node ordering and selected edge topology |
| `HG2` | Rebuild the scoped projection and verify closure, ranks, caller coverage or a connected counterexample | Graph identity before exclusions, exact decoded scope text and selected rule |
| `HC1` | Replay both stage contracts and one implication per required consumer premise | Exact serialized composition model and all scalar proof terms |
| `HP1` | Check reachable blocks and inductive state sets per object, or replay a path to a forbidden transition or exit | Exact serialized lifecycle model |

The checker validates fresh and replayed evidence. The digest binds inputs. A matching digest alone cannot establish the property. Requests are limited to 2 MiB and certificates to 1 MiB. Keep evidence intact and use a compatible verifier version.

CLI status **0** means success, **1** a checked violation, **2** an open claim or comparison gap, and **3** a verification input, checker or ledger error. For automation, also check the JSON payload and handle ordinary CLI argument or file errors.
