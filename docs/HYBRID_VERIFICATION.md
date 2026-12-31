# Hybrid Verification

`verify` checks one property of a function, an indexed graph, a pair of connected functions or an explicit lifecycle model. It also checks or compares bounded groups of claims. The same native C verifier serves the CLI and MCP. It runs locally on demand, without executing the submitted program or starting an external solver. Ordinary indexing needs no verification setup.

## Prepare a check during exploration

The Verify investigation tier describes how to collect evidence. The native `verify` tool evaluates an explicit property. Call it with `{"action":"capabilities"}` to see supported profiles, actions, formats and limits. [Integration plan and qualification criteria](HYBRID_VERIFICATION_PLAN.md).

| Interface | Discovery and execution |
|---|---|
| Default | All 18 tools including index management |
| `--tool-profile analysis` | Read-only investigations including graph queries, comparison and verification |
| `--tool-profile core` | Experimental 11-tool set for read-only exploration, coverage, impact and verification |
| `--tool-profile scout` | Provisional discovery without verification |
| Replay-only binary | Replay, explanation and capability discovery. No proof search or check templates |

With the producer, add `"suggest_verify":true` and `"format":"json"` to an ordinary read. The option never runs the checker, edits the index or publishes a ledger. Budgeted responses can omit suggestions. Read the underlying page and coverage information first.

* `index_status` reports `store_generation` and whether it can be used as a pin. `compare_graphs` returns the corresponding values in `base` and `target` under their respective read snapshots. Skip legacy pins and reindex. The older `generation` field retains its coverage timestamp semantics.
* `search_graph` groups and `get_file_outline` results can include a file-level `function_language_candidate`. Inspect the function declaration before selecting an adapter. Compact ID-only and semantic-only searches omit candidates. Search drops candidates before reducing the ranked page.
* `check_index_coverage` reports a `verification_blocker` on individual requested paths with invalid identifiers, gaps, stale metadata or unconfirmed contents. Absence of that field does not imply support. Review all pages and scope diagnostics.
* `get_graph_schema` lists the optional overlay kinds and relations separately. An unscoped `get_architecture` summary can prepare an explicit request. Select the rule, edge type and applicable endpoints yourself. A summarized dependency graph can differ from the stored projection.
* `get_code_snippet` can return `verification.request` for a content-checked function in a C, Python, Go, Rust or TypeScript file. A file extension only identifies a candidate parser. Review the exact declaration, supply your own `ensures` and any justified `requires`, then send the completed request to `verify`. An isolated model excludes the surrounding file.
* `trace_path` offers a template for a single resolved root and the CALLS projection. Inbound or bidirectional traces fill `to`. Outbound traces fill `from`. Choose `no_path` or `via` and complete the endpoints. For `direct` supply just `to` and `via` as endpoints. Rules cover all stored edges of that type, including tests and paths beyond the trace depth.
* `detect_changes` with `"seeds":"list"` adds review guidance and a partial-page flag. Collect all pages under one snapshot, resolve seeds to reviewed requirements and include dependents. Check additions, deleted requirements and new edges separately. An empty impact list cannot certify preservation.

`expected_generation` on indexed source and graph requests checks the store generation while reading the snapshot. Use the store generation from the matching discovery result. The index timestamp identifies a different value. On mismatch, repeat discovery and review the new selection. A replay additionally needs the original certificate and its exact binding.

### Turn other evidence into reviewed claims

Use `suggest_verify: true` with JSON results. Optional guidance yields to existing rows and cursors when space is tight. No suggestion certifies an input or changes a policy.

* For `query_graph`, try `MATCH (n:Function) RETURN n.qualified_name AS qn` with an appropriate scope. A single complete page of 1–64 nonempty rows in the sole column `qn` can identify candidates under a store generation. Incomplete pages, warnings and other shapes return a blocker when space permits. The caller must review the query itself, including any filters, limits and aliases. Check coverage and resolve each name before building a manifest. No query establishes a universal selector domain.
* For `search_code`, compact and full JSON pages can offer a `get_code_snippet` request for the first ranked symbol. Inspect the assertion, branch and intended input domain before writing an explicit requirement. Raw matches and files alone supply no contract.
* For `ingest_traces`, a resolved pair can suggest a one-hop outbound `trace_path` request and identify the observed callee. This tool is still an explicit write. A sample cannot establish absence. Eviction suppresses the suggestion.
* In an ADR, a standalone line such as `verify: api.db` references a claim ID. `manage_adr` with `mode: get` can return up to 64 references in document order under `verification.claim_ids`. Check `truncated` before using them. Match the IDs with a reviewed manifest separately. Reading these references never applies a rule or updates the document.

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

## Choose a supported check

Use `{"action":"capabilities"}` to check the running build. The standard producer supports `check`, `compare`, `replay` and source `explain`. The replay-only build supports `capabilities`, `replay` and source `explain`. A comparison of two bodies or manifests returns individual outcomes. Replay each selected claim separately. A contract substitution check has its own certificate.

| Input | Profile or rule | Certificate | Selected limits |
|---|---|---|---|
| C, Python, Rust, TypeScript, experimental Go | Pure scalar i32 | HV1 with HV1 or HV2 proof terms | 8 parameters, 128 blocks, 16 preconditions. Go uses the [bounded profiles](#go-scalar-boundary) |
| C, Python, Rust, TypeScript, Go | [Boolean returns](#boolean-returns) | HV1 | Integer inputs and Boolean literal postconditions |
| Go | [Built-in int](#go-scalar-boundary) | HV1 | Signed i32 inputs and result, comparisons only |
| Python, TypeScript, Rust | [Standard calls](#check-standard-min-max-and-clamp-calls) with explicit assumption | HV1 | Two binary selections or one Rust clamp |
| C, Python, Rust, TypeScript | Initialized locals and joins | HS1 | 16 locals |
| C, Python, Rust, TypeScript | Monotone counter loop | HL1 | 1 loop, 1–7 parameters, 8 invariant comparisons |
| C | Pointer nullness | HN1 | One leading int pointer, no dereference |
| C, Rust | Fixed-width integer operation | HW1 | 8 or 16 bits, at most 65,536 candidate inputs |
| C, Python, Rust, TypeScript | Schema 1 contract | HF1 | 16,384 document bytes, 32 clauses, 16 atoms per clause |
| Two compatible schema 1 documents | Contract substitution | HR1 | 7 parameters, ordered names |
| Indexed edge projection | Exact endpoints or whole-projection acyclicity | HG1 | One edge type, matching store generation required |
| Indexed edge projection | Scoped groups | HG2 | 32 selectors, 8,192 scope bytes |
| Explicit provider and consumer | Composition | HC1 | Two stages, up to 7 provider parameters |
| Explicit finite-state model | Lifecycle | HP1 | Only transitions and objects in the supplied model |

A source input is bounded to 65,536 bytes. Requests are limited to 2 MiB and certificates to 1 MiB. A manifest can contain up to 64 claims. Check each profile's syntax and assumptions below before relying on a result. A file extension can suggest a profile even when the function uses unsupported syntax.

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
| `go` | `func limit(d int32, cap int32) int32 {if d>cap{return cap};return d}` | Built-in `int32` parameters and result, with no shadowing of the type |
| `python` | `def limit(d, cap): return cap if d > cap else d` | Exact built-in integers in the signed 32-bit range |
| `rust` | `fn limit(d: i32, cap: i32) -> i32 { if d > cap { cap } else { d } }` | Built-in `i32` inputs and result |
| `typescript` | `function limit(d: number, cap: number): number { if (d > cap) return cap; return d; }` | Finite integral numbers in that range, with both signed zeros treated as equal |

- Use simple ASCII identifiers and decimal literals from −2147483648 through 2147483647. Avoid leading zeros, reserved words and the contract names `result` and `old`.
- For a simple condition, use one comparison with `==`, `!=`, `<`, `<=`, `>` or `>=`. TypeScript source also accepts `===` and `!==`. Return a parameter, a literal or a parameter plus or minus one unsigned decimal literal up to 2147483647. Early returns and terminating branches are supported. C and TypeScript also accept conditional returns such as `return d > cap ? cap : d;`. Python accepts a single-line conditional return with one comparison per condition. In `return a if p else b if q else c`, the checker evaluates the `q` branch only when `p` is false. Only the selected return value must fit i32 on that path. Rust can return a final expression. Use space indentation in Python and keep TypeScript return values on the same line as `return`.
- C accepts `static inline int` functions. Rust accepts `pub(crate)` and supports `const fn` in the call-free scalar reader. Constant functions that call `clamp` stay unsupported. A final parameter comma is allowed in Python, Rust, TypeScript and Go. C, TypeScript and Python accept parentheses around a conditional return expression. Grouping and nested conditionals share the nesting limit.
- Python accepts printable ASCII `#` comments after the declaration starts. A multiline function may begin with one plain triple-quoted docstring using either quote style. Use printable ASCII, tabs and LF or CRLF inside it. The next statement must have the same indentation as the opening quotes. Prefixes, backslash escapes, joined literals and code on the closing line are unsupported. Comments and documentation remain part of the evidence binding, and witness lines count the original lines.
- The recognizer accepts a restricted syntax. Other comments, directives, decorators, function calls, general arithmetic and incomplete return paths can make a function unsupported.
- `requires` defaults to `true`. Otherwise give up to 16 comparisons between parameters or constants joined with `&&`. `ensures` is one comparison involving `result`. In the postcondition `old(d)` denotes the entry value of parameter `d`. All languages share the contract syntax.
- Limits include eight parameters, 128 blocks, control nesting depth 32, 63-byte names, 4,096 bytes of preconditions and 512 bytes of postcondition. Search and replay have separate work budgets.

### C character constants

For scalar requests with an `int` function, the local-value reader accepts single ASCII letters and digits in ordinary character constants. It also accepts a parenthesized difference of two such constants as an offset on a returned variable. The proof assumes ASCII execution character values. The assumption is visible in the result and bound to replay. Escapes, multicharacter constants, wide literals, other execution encodings and schema 1 documents are outside this subset.

```json
{
  "action": "check",
  "language": "c",
  "symbol": "upper",
  "source": "int upper(int x){if(x >= 'a' && x <= 'z')return x-('a'-'A');return x;}",
  "requires": "x >= 97 && x <= 122",
  "ensures": "result < x"
}
```

The example proves a strict decrease on lowercase ASCII letters. Removing the precondition admits inputs that pass through unchanged. Comparing the literal version with a decimal equivalent flags the difference in assumptions even when both satisfy the same guarantee.

### Boolean returns

The `predicate.i32.v1` profile checks a pure Boolean return over signed 32-bit integer inputs. Use the existing scalar request fields. The checker selects this profile from the function declaration and body.

```json
{
  "action": "check",
  "language": "python",
  "symbol": "inside",
  "source": "def inside(x, lo, hi) -> bool: return lo <= x and x <= hi",
  "requires": "lo <= x && x <= hi",
  "ensures": "result == true"
}
```

Write the postcondition as `result == true`, `result == false`, `result != true` or `result != false`. Use lowercase Boolean literals in the contract for every language. Source syntax follows each language. Counterexamples and explained returns use JSON Booleans. A Boolean cannot be compared to 0 or 1. The proof checker uses the two values internally and the result reports `result_type`, `input_domain` and the language assumptions.

| Language | Result declaration | Source expression |
|---|---|---|
| C | `_Bool` or standard `bool` | `return lo <= x && x <= hi;` |
| Python | Optional `-> bool` | `return lo <= x and x <= hi` |
| Rust | `-> bool` | `lo <= x && x <= hi` |
| TypeScript | Optional `: boolean` | `return lo <= x && x <= hi;` |
| Go | `bool` | `return lo <= x && x <= hi` |

TypeScript accepts standalone `//` comment lines after a line break. Use printable ASCII or tabs with LF or CRLF endings. Comments preserve witness line numbers and remain part of the source binding, so editing one requires fresh evidence. A line break after `return` still prevents a proof. Block comments and trailing comments are outside this syntax.

Return a Boolean literal or comparisons of parameters and decimal i32 constants. Comparisons support grouping, short-circuit conjunction and disjunction, and negation of a parenthesized group. The same conditions can guard branches with early returns. Conjunction binds more tightly than disjunction. Write Python `True`, `False`, `and`, `or` and `not` in the source. C assumes two’s-complement 32-bit int and the standard Boolean definitions. The other scalar input assumptions still apply. The limit of 32 counts comparisons along nested predicate conditions and a return expression. Implicit truthiness, arithmetic, calls, locals, loops, schema 1 and composition are outside this profile.

Python Boolean functions also accept `not x` for an exact integer parameter. This tests `x == 0`. In `not x or x > y`, both operands produce Booleans. A bare integer operand such as `x` in `x and x <= y` remains unsupported because the result can be the integer zero. Comparisons bind more tightly than `not`, so `not lo <= x < hi` negates the entire chain.

Python also accepts chained comparisons such as `lo <= x < hi` in Boolean returns, Boolean branch guards and the local-variable reader's conditions. Each link compares adjacent operands and stops on a false result. Operands must be integer parameters, supported local names or decimal constants. Calls, comparisons of Boolean subexpressions and comparison chains in other languages remain unsupported. Write the contract with separate comparisons joined by `&&`.

~~~json
{
  "action": "check",
  "language": "python",
  "symbol": "inside",
  "source": "def inside(x, lo, hi) -> bool:\n    \"\"\"Half-open interval.\"\"\"\n    if x < lo or x >= hi: return False\n    return lo <= x < hi",
  "requires": "lo <= x && x < hi",
  "ensures": "result == true"
}
~~~

This proves membership for the stated inputs. At `x == hi` the function returns false, including when both bounds are equal.

### Go scalar boundary

The original Go scalar profile checks a single function with individual or grouped `int32` parameters such as `func limit(d, cap int32) int32`, a single `int32` result, braced comparisons and explicit returns. Return a parameter or a signed 32-bit decimal constant. Use a newline or semicolon between a closed branch and the next statement. Keep `else` on the same line as the preceding brace. A parameter list may break after the opening parenthesis or a comma. Include a trailing comma when the closing parenthesis is on a separate line. A newline immediately after `return` remains unsupported. Write `d < -1` with a space so the tokens cannot form the receive operator.

Use `go.int.i32.v1` for a declaration using built-in `int` throughout. The checker infers the profile automatically. **Only inputs from −2147483648 through 2147483647 are covered**, including on 64-bit Go. Comparisons and returning an input or i32 constant preserve their meaning throughout this domain. No proof covers wider arguments. A caller relying on this result must establish the range.

```json
{
  "action": "check",
  "language": "go",
  "symbol": "larger",
  "source": "func larger(a, b int) int {if a > b {return a}; return b}",
  "ensures": "result >= b"
}
```

Both `int` and `int32` input groups can also return `bool` through the predicate profile. All parameters must use the same integer type. A numeric return must match that type. Replay binds the selected type and domain. Switching between `int` and `int32` requires fresh evidence even for a Boolean result. Source comparison reports `profile_changed` and a manifest comparison reports `assumption_drift` when only the type changes.

Both Go integer profiles exclude arithmetic, locals, loops, calls, deferred execution, interfaces, pointers, goroutines and schema 1 contract documents. Use the scalar `requires` and `ensures` fields. A result assumes the standalone declaration is valid in its package and the built-in type resolves as declared.

Each Go name gets its own ordered input slot. Every group must end in the selected built-in type. Missing types, mixed integer widths and duplicate parameter names are rejected. The grouped spelling and Python conditional expressions lower to existing signed comparisons and return blocks. The scalar proof format is unchanged. Earlier checkers may decline the new syntax. Changing the spelling changes the source digest and requires fresh evidence.

### Check standard min, max and clamp calls

Ordinary scalar checks return `UNKNOWN` for these calls. Set `assume_stdlib` to `minmax.v1` only after reviewing how **every** call resolves at runtime. Indexed suggestions leave that decision to the caller. A proof about an indexed function covers its isolated model. It cannot establish the surrounding module's bindings.

```json
{
  "action": "check",
  "language": "python",
  "symbol": "limit",
  "source": "def limit(x, lo, hi): return max(lo, min(x, hi))",
  "assume_stdlib": "minmax.v1",
  "requires": "lo <= hi",
  "ensures": "result <= hi"
}
```

The example is `PROVEN` under the stated assumptions. Removing the precondition admits `lo = 1` and `hi = 0`, for which this expression returns 1. Reversing the nesting to `min(hi, max(x, lo))` returns 0 instead. The verifier preserves call order.

| Language | Example expression | Additional obligation |
|---|---|---|
| Python | `max(lo, min(x, hi))` | Each name resolves to the original built-in on exact integers. |
| TypeScript | `Math.min(hi, Math.max(x, lo))` | Each member resolves to the original standard function without lookup effects. The scalar number and signed-zero assumptions still apply. |
| Rust | `x.clamp(lo, hi)` | A named i32 parameter calls standard `Ord::clamp`. Reversed bounds can panic. |

Use one return expression on a single line. Python and TypeScript accept one binary call or two with one nested on either side. Rust accepts one clamp. Use parameters or signed i32 decimal literals as leaves. Shadowing the relevant built-in names with function or parameter names, additional statements and arbitrary calls are unsupported. For Rust, use identical bounds, ordered constants or a direct ordering premise such as `lo <= hi`, `hi > lo` or `lo == hi`. Without that evidence even a possible counterexample stays `UNKNOWN` with `definedness_unknown`.

For a single Python or TypeScript call, one parameter may have a constant offset when the other argument is a literal. For example, the graph UI uses `Math.max(0, graphLine - 1)` to convert a one-based graph line to a nonnegative editor line. The comparison threshold and every selected result must fit signed i32. A discarded intermediate may lie outside that range because these additions and subtractions remain exact. Nested calls require plain leaves.

The result reports profile `stdlib.i32.v1`, the opt-in and its assumption. Replay and explanation require the same opt-in. Changing it between manifests causes policy drift and blocks dependent claims. Use this option only on scalar requests, separately from schema 1 contracts and loop invariants.

### Guide a scalar proof

~~~json
{"action":"check","language":"c","symbol":"f","source":"int f(int x){return x;}","requires":"x!=0 && x>=-10","ensures":"result<=x","hint":"split 1"}
~~~

Use `split N` to select the Nth comparison in `requires`, counting from one. The selected comparison must be a disequality. To guide several splits, list up to four distinct premise numbers separated by commas without spaces. For example, with `requires` set to `x!=0 && y!=0`, `split 2,1` splits on `y` first and on `x` inside both cases. Four selections request 16 leaves before any automatic splits. In the single-split example the producer checks both `x < 0` and `x > 0`. The checker reconstructs each alternative from the original condition. The hint supplies no premise, cannot execute code, and may be omitted on replay. The ledger may reuse an existing checked proof when only the hint changes. A hint can cost more work than automatic search. It applies to scalar and local-value checks, excluding word, loop and schema 1 claims.

### Check a C pointer for null

~~~json
{"action":"check","language":"c","symbol":"present","source":"int present(int *p){if(!p)return 0;return 1;}","requires":"p!=0","ensures":"result==1"}
~~~

The `c.nullness.i32.v1` profile accepts one leading `int *` followed by optional integer parameters. The pointer must have a determinate value. Branches may test it directly, negate it or compare it for equality or inequality with zero. Use explicit zero comparisons in the contract. Witnesses describe the pointer as `null` or `non-null`. A non-null result establishes nothing about the lifetime or size of the object. Dereferences, indexing, pointer arithmetic and comparisons with other variables are outside this profile.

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

C, Python, Rust and TypeScript support up to 16 initialized outer locals, copies and decimal constants. C uses `int`, Rust uses `let` or `let mut`, Python uses assignment, and TypeScript uses `let` or `const`. Writes respect binding mutability. Use braces for branch bodies in C, Rust and TypeScript, except for individual C and TypeScript returns. Python uses indented suites. Every path must return. Shadowing, uninitialized reads, side effects in assignments and implicit fallthrough are unsupported. Both the original and the specialized control flow must fit in 128 blocks. A branch with an out-of-range constant return can keep a claim open even if that branch is infeasible.

The SSA profile also supports short-circuit conditions. Use `&&` and `||` in C, Rust and TypeScript, or `and` and `or` in Python. Conjunction binds more tightly than disjunction. In `x >= 0 && cap >= 0 && x - cap > 0`, evaluation reaches the subtraction only when both inputs are nonnegative. Moving the subtraction to the front loses that guarantee.

A guard such as `x - cap > 0` needs a separate range check. The checker derives upper bounds on both `x - cap` and `cap - x` by combining the entry contract with the conditions on the path to the subtraction. For signed i32 these bounds must be at most 2147483647 and 2147483648 respectively. It then uses `x > cap` for the branch. Without suitable bounds the result is `UNKNOWN`. For example, `x >= 0 && cap >= 0` suffices when both variables still hold their entry values. A later write or a merge of different versions invalidates this reasoning.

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

For a disequality guard such as `while (i != 0) { i -= 1; }`, the verifier accepts only a unit update. With `i >= 0` on entry, the invariant keeps the counter at or above zero. The guard then implies that the counter is positive, so each update reduces the distance to zero without stepping past it. Equality at entry takes the zero-iteration path. For `i += 1` the starting value must instead be at or below the bound. If the checker cannot establish the starting side, it leaves the claim open. A larger step can skip the bound and is unsupported.

- Use one to seven parameters. Compare the counter on the left with a distinct unchanged parameter or a signed constant using `<`, `<=`, `>`, `>=` or `!=`. Use a single update toward the bound, such as `i += 2` or `i = i - 1`. Its magnitude must be a positive decimal literal no larger than 2147483647. Use braces for C, Rust and TypeScript. Rust needs `mut` on the counter. Python uses indentation.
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

This yields `subject: model`. The selected span must be unique and non-overlapping. Surrounding declarations are excluded. A function with a Python decorator or a Rust attribute stays `UNKNOWN`, because either can replace, wrap or disable it. The containing file may be up to 4 MiB. The selected span, whole-function source or lifecycle model must fit 64 KiB.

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

Inspect both `base` and `candidate`. A `lost_proof` means the candidate is open. A `signature_changed` result flags a changed ordered parameter list. A `profile_changed` result flags a change of proof profile, including changes to the execution assumptions, integer width, signedness or wrapping mode. Both forms of drift prevent a successful CLI comparison. A `preserved` result covers just the requested contract. Use ledger runs to compare isolated indexed models.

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

The projection includes every stored edge of the selected type, including heuristic resolutions. Empty edge sets, absent endpoints and a `direct` target with no incoming edge yield `UNKNOWN`.

A decisive result reports what the index run recorded about itself under `coverage`. `recording_status` and `unresolved_calls_complete` describe the recording. `files_with_gaps` counts files by gap kind, such as `parse_partial` or `unresolved_calls`. Read it before you treat a missing path as a fact about the source. An empty list does not prove that the graph is complete, because a call can be missing without a recorded gap.

A counterexample includes up to 64 path nodes in the preview. Limits are one million project nodes, four million selected edges and a 64 MiB name pool. Certificates can reach their size limit first.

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

Use distinct symbols and identical shared parameter names in the same order. For an explicit transfer, append exactly one fresh consumer parameter named by `bind`. The model supports at most seven provider arguments and fifteen provider preconditions. Supply at most 256 KiB of decoded model text. The check covers this explicit transfer of integers. It makes no claim about source linking, foreign function interfaces or runtime dispatch. Each stage has its own language assumptions from the scalar table.

### Check a direct call

When both stages use the same language, the consumer can bind the result in its first statement. For example, keep the C provider and `"bind":"y"` from the preceding example and replace the consumer object inside the decoded model with this one.

~~~json
{
  "language": "c",
  "symbol": "pick",
  "source": "int pick(int x){int y=lift(x);return y;}",
  "requires": "y>=x && y>=0",
  "ensures": "result>=x"
}
~~~

This checks four obligations. The provider must meet its contract, its summary must establish each of the two premises after the call, and the remaining consumer code must establish its result. The provider's precondition sets the input domain.

By default, pass every parameter unchanged and in declaration order. Use a fresh local named by `bind`. The supported forms are `int y=lift(x);` in C, `y=lift(x)` on its own indented line in Python, `let y=lift(x);` in Rust and `const y=lift(x);` in TypeScript. The checker assumes the name resolves to the supplied provider. It does not inspect runtime bindings. Replay requires the same serialized model.

### Rename or reorder direct-call arguments

Add an optional `arguments` array to the decoded composition model. List the caller's parameters in the order they appear in the call. Each must occur exactly once. The checker compares that list with the source, then substitutes the arguments simultaneously into both the provider's input conditions and its proven result relationship. This option applies only to direct calls.

~~~json
{
  "provider": {
    "language": "c", "symbol": "lift",
    "source": "int lift(int x,int n){return x;}",
    "requires": "x>=n && n>=0", "ensures": "result==old(x)"
  },
  "consumer": {
    "language": "c", "symbol": "pick",
    "source": "int pick(int a,int b){int y=lift(b,a);return y;}",
    "requires": "y==b && b>=a && a>=0", "ensures": "result==b"
  },
  "bind": "y", "arguments": ["b", "a"]
}
~~~

The input domain of `pick` is `b>=a && a>=0`. The provider's first parameter is bound to `b`, so its return establishes `y==b`. A premise of `y==a` would remain unproved. Changes to the argument list require fresh evidence.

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

## Check or compare manifests without saving runs

Use the same arguments with the MCP `verify` tool and the CLI. Send a JSON-encoded `manifest` string for `check`. For `compare`, add a JSON-encoded `base_manifest` and give the runs different names. Neither manifest can name a stored baseline, export evidence or nest another batch. Set the project on the outer request for indexed claims. The full request must fit in 2 MiB. Each run accepts up to 64 claims.

This example checks a changed identity function. Its consumer still satisfies its own contract but loses eligibility because it depends on the broken claim.

~~~sh
python3 - <<'PYTHON' | codebase-memory-mcp cli verify
import json

def run(name, body):
    provider = dict(action="check", language="c", symbol="f", source=body, ensures="result==x")
    consumer = dict(action="check", language="c", symbol="g",
                    source="int g(int x){return x;}", ensures="result==x")
    return json.dumps(dict(run=name, overlay=True, claims=[
        dict(id="identity", request=provider),
        dict(id="client", request=consumer, depends_on=["identity"])
    ]))

print(json.dumps(dict(action="compare", claim_id="identity",
                      base_manifest=run("before", "int f(int x){return x;}"),
                      manifest=run("after", "int f(int x){return 0;}"))))
PYTHON
~~~

Expect exit code 1. The `identity` row changes from `PROVEN` to `DISPROVEN` and reports `regressed`. The client reports `dependency_blocked`. An `INVALIDATED_BY` edge points from the client obligation to the provider when the dependency prevented certificate reuse. A removed requirement appears in `removed` and prevents a clean comparison.

The optional `claim_id` selects one candidate result in `detail.result`, including its witness or certificate when available. To replay it, take the selected claim’s original request, set `action` to `replay` and attach the returned certificate. Selection leaves the other claims and the overall exit code unchanged.

These responses carry `ephemeral: true`. The verifier checks the supplied baseline during the call, uses a private in-memory database for the comparison and discards it afterwards. Both runs use the same project view for indexed claims. To compare different inline implementations, supply their respective source bytes. To reuse a run across calls, use the local ledger below.

### Compare independently indexed revisions

Use two checkout directories and distinct project names. Record the actual revisions with the review. Select stable claim IDs and give the manifests different run IDs. Each request must be an indexed file or graph check with its own `expected_generation`. Keep the policy and dependencies identical when testing preservation. Run the following in the indicated argument order.

~~~sh
codebase-memory-mcp cli verify --base-project prior --base-args-file before.json \
  --project edited --args-file after.json
~~~

Both manifests are checked independently without a persistent ledger or cross-project certificate reuse. The report identifies both projects and store generations. Exact qualified endpoints and function names may differ by the leading project component. Scope strings, file paths and contracts remain literal policy inputs. Renames and rewritten scope text require review. The checker cannot establish that the checkouts share a repository or that a run ID is a Git revision.

Exit 0 requires eligible candidate proofs, exit 1 denotes a counterexample, exit 2 covers incomplete obligations or drift and exit 3 covers invalid inputs including stale pins. Removed claim IDs are listed separately. The existing MCP `base_manifest` comparison remains a single-project operation.

### Run the optional CBM model pilot

~~~sh
make -f Makefile.cbm cbm cbm-replay
python3 tests/test_verify_replay.py build/c/codebase-memory-mcp build/c/codebase-memory-mcp-replay --pilot
~~~

The pilot copies the exact three-line declarations of `ap_bound` and `type_arity` into an isolated index and checks their content digests. It verifies the architecture limit under `fallback <= ceiling` and the nonnegative arity result. It then changes the temporary upper-bound branch, rejects the old proof and replays a counterexample. These results cover isolated function models. They exclude the enclosing translation units, macros and callers.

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

Append `--project NAME` for indexed claims. Use a dedicated local ledger path. The CLI refuses unrelated databases. Each successful publication adds one immutable run. A malformed batch rolls back. If a writer exits with a hot rollback journal, leave the journal in place. Read-only export can fail until the next publication lets SQLite recover the ledger and rechecks its schema. The ledger keeps digests, dependencies, outcomes and certificates. It omits original source text, but certificates can encode names and program structure. Treat the file as project data.

Each claim can list `"depends_on":["upper"]` alongside `request`. This gates eligibility and propagates invalidation transitively. It supplies no additional logical premises. Consumers of a changed provider are checked again. Unchanged claims must pass certificate replay before reuse. Check `eligible` and `removed` as well as local verdicts. Removing requirements, changing contracts, modifying either serialized model, or changing trusted assumptions can block a pass.

Use unique run and claim IDs of 1–64 ASCII letters, digits, periods, underscores or hyphens. Unknown dependencies and cycles are rejected. Limits are 64 claims, 2 MiB per manifest, 8 MiB of certificates per run and 256 MiB per ledger.

### View a live verification graph

Set `"overlay":true` at the top level of a ledger manifest to include a graph in the publication response. For example, save this as `view.json` and run `codebase-memory-mcp cli verify --ledger checks.db --args-file view.json`.

~~~json
{"run":"view","overlay":true,"claims":[{"id":"positive","request":{"action":"check","language":"c","symbol":"f","source":"int f(int x){return x;}","requires":"x>0","ensures":"result>0"}}]}
~~~

Each node has a run-local ID such as `positive:goal`. A `Contract` carries a policy digest and connects to an `Obligation` through `ENSURES`. Read the obligation’s verdict in `value` and check `eligible` separately. A failed dependency can block a proven claim. Follow `DEPENDS_ON` from consumer to provider. Explicit scalar preconditions and supplied loop invariants use `REQUIRES`. Reported model assumptions use `ASSUMES`.

A checked proof or refutation adds a `PROVEN_BY` or `REFUTED_BY` edge. Its target carries the statement binding when available. Unknown results have neither edge. Each edge records its run and statement. Use the same statement ID to find the full claim row. For indexed runs, match the project and reported generation before joining results to an index. Standalone checks have no index generation.

The overlay is built from live checks and replays. It is absent by default and adds nothing to stored graph traversals or centrality calculations. Historical export requests reject the overlay option.

In Lens open **Architecture → Verification** and select a review mode.

* **Inspect saved report** accepts a CLI result or MCP structured result with `overlay` enabled, up to 2 MiB. Inspection stays in the browser. Matching identifiers do not authenticate pasted results.
* **Replay certificate** accepts the original verify arguments as JSON. Set `action` to `replay`, supply the certificate and remove any search hint. Inspect the returned verdict, status and reason. A replay can confirm a counterexample.
* **Compare revisions** accepts a `compare` request with `base_source` and a candidate, or two manifest strings as in the [example above](#check-or-compare-manifests-without-saving-runs). Set `overlay` on the candidate for the dependency view.

Only the two native actions submit arguments to the Lens server. Keep the complete RPC request under 1 MiB. Put the active project on the outer request and pin each indexed claim to the current `expected_generation`, including claims in both manifests. Use the CLI for separate projects, larger requests or durable ledger writes. Changing modes or snapshots clears the form. Cancel stops waiting for the response.

Select a claim to inspect status, reported replay, prerequisites and consumers. Follow **Root blocker** to the first failing dependency reported by the checker. Use `claim_id` for one detailed result. **Open source** is available for a relative file and line in that detail when both the report and the detail match the active project and store generation. Closing the dialog clears the report.

### Export saved evidence

Save `{"export":"before"}` as `page.json`, then run the following command against the existing ledger.

~~~sh
codebase-memory-mcp cli verify --ledger checks.db --args-file page.json
~~~

Each read-only page contains one claim in ID order, the run ID, its policy and trust digests, dependencies, stored verdict and certificate when available. `total` counts all claims and `remaining` counts later claims. For the next page, send `{"export":"before","cursor":"<next_cursor>"}` with the returned cursor. Stop when `next_cursor` is absent. A cursor binds the run content and page position. If the run changes, restart from the first page.

An export reports `verified: false`. Exit code zero confirms retrieval only. To establish a current verdict, resubmit the original claim with `action` set to `replay` and the exported `certificate`. Supply the pinned project view for graph claims. Export never writes the ledger or creates a missing database.

### Read the run scorecard

Adjacent graph checks over the same store, project and edge type can share one immutable snapshot during a batch. Scoped exclusions use private edge storage. `projection_loads` and `projection_reuses` count successful loads and reuse in the reported run. Proof work and binding checks still run per claim. A different edge type or a non-graph claim releases the snapshot.

The `scorecard` counts requested, proven, refuted and unknown claims before policy checks. `eligible` counts proofs that also meet policy and dependency requirements. The legacy top-level `proven` count equals `scorecard.eligible`. `blocked` counts claims with an ineligible dependency. `statuses`, `unknown_by_status` and `subjects` describe final responses. `unreported_subjects` counts responses without a resolved subject.

For a blocked row, follow `blocked_by` to the first ineligible direct provider in sorted claim-ID order. `root_blocker` follows that same chain to its first provider without a blocking dependency. A claim can have other causes too. Use the overlay to see all links. `scorecard.dependency_depth` gives the longest chain in edges. `dependency_visits` counts scheduler notifications, one per declared dependency. It excludes proof search and serialization.

Read `scorecard.changes` to distinguish a broken guarantee from its downstream effects. It counts the final `change` label of each requested claim exactly once. For example, `{"regressed":1,"dependency_blocked":2,"preserved":1}` means one previously proven claim now has a counterexample, two other claims depend on an ineligible result, and one proof still holds. Only observed labels appear. Missing baseline claims are counted separately in `removed`.

Compare `replay_attempts` to `replay_successes`. A stale certificate can trigger a fresh proof. `dependency_invalidations` counts each otherwise reusable claim skipped because a direct or transitive dependency changed. `policy_drift` takes precedence over `assumption_drift`. `removed` counts missing requirements and `evidence_bytes` counts stored proof and witness bytes. The ledger conservatively flags edited contract text, even if a separate substitution check proves compatibility.

Every decisive row repeats the `subject`, `scope` and `assumption` of its claim. Graph rows add `coverage`. These fields do not change `eligible` or the exit code, so a gate that depends on complete source must check `coverage` itself.

## Native proof reference

| Certificate | Replay rule | Binding dependencies |
|---|---|---|
| `HV1` | Check a feasible input. Check any return offset for definedness. At every return, substitute the returned term into the negated goal. Split disequalities and check that directed integer inequalities sum to a contradiction. For a refutation, replay the concrete input through the typed blocks | Source bytes, language, symbol, contract, profile, typed blocks and indexed input identity when present |
| `HF1` | Check one admissible input, definedness on every input case and return path, and a contradiction for each possible violation or a concrete violating execution | Exact contract document and source, typed program, input clauses and negated postcondition clauses |
| `HR1` | Check domain inclusion and preservation of guarantees for a universally quantified result. A domain failure ends the check before the second implication | Both exact documents in baseline and candidate order, followed by typed formula proofs |
| `HS1` | Rebuild original control flow and SSA versions. Validate all incoming definitions and both signed subtraction bounds when present. Specialize each join by predecessor and check the resulting scalar proof | Exact source, contract, profile and scalar statement after substitution |
| `HW1` | Read one lowercase hexadecimal result of width/4 digits per admitted input in ascending order. Verify every operation and the final proof marker or first counterexample | Source claim, width, signedness, arithmetic mode, operation, operand, parameter, line and contract |
| `HN1` | Check that the pointer is observed only through zero tests, then replay the scalar proof using zero for null and any nonzero value for non-null | C pointer profile, source identity and contract |
| `HL1` | Check a feasible input, invariant initiation and preservation, update range, progress and both exit cases. Replay a witness using its first exit and the preceding guard when present | Source identity, contract, exact invariant text, typed guard, signed step and line numbers |
| `HG1` | Check closure under selected edges, increasing ranks or incoming-edge restrictions. Refutations must trace actual connected edges | Project, generation, rule, endpoints, node ordering and selected edge topology |
| `HG2` | Rebuild the scoped projection and verify closure, ranks, caller coverage or a connected counterexample | Graph identity before exclusions, exact decoded scope text and selected rule |
| `HC1` | Replay both stage contracts and one implication per required consumer premise | Exact serialized composition model and all scalar proof terms |
| `HP1` | Check reachable blocks and inductive state sets per object, or replay a path to a forbidden transition or exit | Exact serialized lifecycle model |

### Reuse a signed order derivation

The source envelope stays the same. A nested scalar proof starts with `HV1` for the original encoding or `HV2` when it uses a compact lemma. For example, both returns of `int shared(int x){if(x>0)return x;return x;}` establish `result <= x` by the same directed sum. Replay checks the sum independently on each path.

In `HV2`, a literal `C` term contains a one-digit hexadecimal count and that many three-digit directed premise indices. A checked literal occupies the next of 16 slots, starting at zero and wrapping after slot 15. An `L` followed by one lowercase hexadecimal digit reuses that slot without allocating another. Each index selects the current premise at index divided by two, with the low bit selecting the reverse direction. The checker validates direction, variable cancellation and a strictly positive constant sum again. A reference cannot carry assumptions across paths or refer to another reference. Empty slots, forward references, missing terms and trailing bytes are invalid. The table is private to one scalar proof. `HV2` requires at least one reference. Older checkers need an upgrade to read compact proofs. The current checker still reads original `HV1` proofs.

The checker validates fresh and replayed evidence. The digest binds inputs. A matching digest alone cannot establish the property. Requests are limited to 2 MiB and certificates to 1 MiB. Keep evidence intact and use a compatible verifier version.

CLI status **0** means success, **1** a checked violation, **2** an open claim or comparison gap, and **3** a verification input, checker or ledger error. For automation, also check the JSON payload and handle ordinary CLI argument or file errors.
