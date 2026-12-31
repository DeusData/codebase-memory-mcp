# Hybrid verification integration plan

The first end-to-end question is “Does this edit preserve the guarantees that matter to its callers?” A reviewer must be able to find a function, select a guarantee, see exactly what was checked, and replay the proof or counterexample. Ordinary exploration must stay fast and useful on every language, including languages without a source adapter.

This document describes proposed work and acceptance checks. [Hybrid verification](HYBRID_VERIFICATION.md) describes the available interface. Keep reviewable commits on the same draft. Deliver in the order below and record test evidence with each change. Keep the existing default tool surface until the evaluation supports changing it.

## Qualification record

The draft now includes an experimental Core profile, opt-in JSON suggestions across fourteen tools, generation pins, a two-index CLI comparison, batch-local graph sharing and explicit Lens import, replay and comparison controls. See the [usage guide](HYBRID_VERIFICATION.md#prepare-a-check-during-exploration) for the available controls. No legacy tool is retired.

### Deterministic checks

Run `make -f Makefile.cbm test-verify-replay` for the process boundary, revision and ordering checks. The Linux x64 workflow runs this target once on the first shard or the unsharded job, reusing the watchdog producer with `TEST_SEAMS=1`. The independent ordering fixture uses a two-argument minimum function. Strict order and equality partition the full input domain for this function. The oracle enumerates representatives and compares the result with both arguments under all six comparisons. It also checks the actual witness inputs. This says nothing about completeness for general arithmetic or other functions.

| Per language | Proven | Refuted | Unsupported with reason | Replayed | Edited certificates rejected |
|---|---:|---:|---:|---:|---:|
| C, Python, Go, Rust and TypeScript, each | 2 | 10 | 1 | 12 | 12 |
| Total per ARM64 platform | 10 | 50 | 5 | 60 | 60 |

All 65 CLI results matched the full MCP JSON results on both macOS and Linux ARM64. The same cases in reverse order under Core produced identical results to the default profile. The separate producer and replay test also covers 36 positive and negative certificate fixtures. A two-index edit broke the identity requirement, a changed policy triggered drift and a stale generation prevented publication. A four-claim graph fixture loaded two projections and reused two. The incremental ledger fixture compares eight edits and recovery cases with clean CLI runs. It checks per-ID verdict, status, eligibility, binding and the actual stored policy, trust, dependencies and certificate bytes. The cases cover reordered claims and dependencies, a broken shared provider in a diamond, recovery, an equivalent edit, removal, renaming, retry after failed publication and missing cached evidence. Cyclic dependencies and invalid requests leave no new run or partial claims. A transaction failure test does not simulate power loss.

The generated C graph fixtures compare 64 and 128 links or modules. Each includes one extra edge at an unreachable target. Each four-claim batch uses one projection load and three reuses. The replay-only process uses no search visits. The test rejects a synthetic full edge scan per node. macOS and Linux ARM64 recorded identical counts for the first three shapes. The shared case uses one provider and one C file per caller.

| Shape | Selector checks | Projection edges | Search edge visits | Replay edge visits |
|---|---:|---:|---:|---:|
| Chain from one endpoint | 146 → 274 | 65 → 129 | 129 → 257 | 65 → 129 |
| Hub | 146 → 274 | 65 → 129 | 130 → 258 | 65 → 129 |
| Independent modules | 524 → 1,036 | 65 → 129 | 130 → 258 | 65 → 129 |
| Shared provider across files (Linux ARM64) | 402 → 786 | 65 → 129 | 130 → 258 | 65 → 129 |

The scheduler tests compare 32 and 64 claims using chains, hubs and fully connected acyclic graphs. Every layer is checked against a clean run after a provider failure, including eligibility, direct and transitive blocker IDs and stored certificate bytes. The two sparse shapes required 31 and 63 scheduler notifications. Dense graphs required 496 and 2,016, exactly the declared edge counts. A held SQLite reader forced publication to fail at commit. The original run remained usable and retrying the same run ID succeeded.

The independent Python arithmetic oracle tests C and Rust 8-bit operations with constants 1, 3 and 7 over every representable input. It checks all encoded table values, the first violating input and the conclusion. On Linux ARM64 the producer returned 108 proofs, 108 counterexamples and 30 definedness gaps. The replay-only binary accepted all 216 decisive results and rejected every altered middle row. This covers the tested operations and operands, not all integer expressions.

A separate loop oracle executes bounded examples in Python for source fixtures in C, Python, Rust and TypeScript. It covers both directions, strict and inclusive guards, disequality, equality at entry and skipped loops. Linux ARM64 returned 64 proofs and 64 counterexamples with matching trip counts and return values. Eight disequality cases that move away from zero stayed open. The replay-only binary reproduced all 128 decisive answers and rejected their edited certificates. Each case fixes the starting value. These tests complement the full-range native induction checks.

An abrupt writer exit after SQLite spilled dirty pages left a hot rollback journal. On macOS and Linux ARM64, read-only export refused to repair it. The next publication recovered the five original claims and reused the interrupted run ID. A separate unrelated database and its journal remained byte-identical. This tests process termination only. Larger packages, aggregate memory under concurrent load and power loss still need separate qualification.

The optional standard-call test (`tests/test_verify_stdlib.py`) exercises all 27 triples over the i32 minimum, zero and maximum for each of three expressions. These representatives cover every weak ordering of three inputs. The oracle checks equality and disequality against the expected result and validates witness inputs and outputs. Python and TypeScript each yield 54 decisive answers. Rust yields 36, with the other 18 withheld because reversed bounds can panic. All 144 certificates must replay and all 144 edited copies must fail. The test also follows three indexed suggestions through explicit opt-in, independent replay and stale file detection. It checks assumption drift in both directions. Seven separately assessed examples cover reversed bounds, missing assumptions, shadowing and an overstrong equality claim. These examples do not measure workflow utility or production coverage.

The typed scalar test (`tests/test_verify_typed.py`) exercises six Boolean declarations across C, Python, Rust, TypeScript and both Go input types, plus a numeric maximum over Go int. The matrix checks 342 claims against expected values and witness types, in reverse order under Core, and through independent replay with edited certificates. Four further claims cover negated and short-circuit returns on separate branches. The indexed controls exercise all seven declarations, reject changed files and check both directions of Go type drift. The signed i32 restriction applies on every host.

### Differential fuzzing

Run `make -f Makefile.cbm TEST_SEAMS=1 test-verify-fuzz` with a C compiler, Go, Rust, Node and Python installed. Two pinned seeds generate 10,000 functions, about half of them with token mutations. The test executes every proof on boundary inputs and every counterexample on its witness. It fails on any disagreement, on accepted source that the toolchain rejects, and when a language has no decisive result. Each comparison is repeated with the opposite guarantee, which the oracle must reject. Use `--seed` and `--count` to explore further. Sampled execution can find a wrong verdict. It cannot prove that none exists.

### Indexed language and CBM checks

The replay target runs `tests/test_verify_indexed.py` against two temporary projects. It discovers all five `clamp` functions with `search_graph`, then gets each generation-pinned request from `get_code_snippet`. The two claims are `result <= hi` and `result >= lo` under `lo <= hi`. The second explicitly depends on the first to test eligibility. The C fixture uses a conditional expression, Python a conditional return, Go a grouped parameter list, Rust an expression-valued branch and TypeScript early returns.

The test repeats the complete workflow on a second set of declarations. This set uses static inline C, a Python conditional in parentheses, multiline Go parameter groups, a crate-visible Rust constant function and an exported TypeScript conditional. The original cases remain in the test. Each set checks 30 independent replays across the original, an equivalent upper comparison and a broken upper return. It rejects 10 stale replay requests before reindexing and 10 stale generation pins afterward. Two-index CLI comparisons must preserve all 10 claims for the equivalent edit. For the broken edit each upper claim must have a witness with `lo <= hi < x == result`. Each lower claim must remain locally proven and blocked by its upper claim. These are controlled regressions. They do not measure the percentage of arbitrary production functions a profile supports.

`tests/test_verify_cbm.py` copies complete CBM source files to a private index. It checks four separate scopes.

* **Sampled depth.** The proof binds the exact function model of `cbm_mcp_bounded_depth` and the digest of `src/mcp/depth.c`. For all signed i32 inputs the result is bounded by both parameters, equals the requested depth up to the cap and equals the cap above it. Nonnegativity needs a nonnegative request and a nonnegative cap. The test uses a positive cap and replays a negative request. An equivalent comparison, an uncapped return and restoration exercise reindexing and stale evidence. Graph witnesses connect both consumers to the decision through `clamp_mcp_depth`. Native MCP tests cover bounded traversal and the separate fixpoint behavior. Configuration sampling, logging, macro effects and consumer semantics remain outside the scalar theorem.
* **File calls.** Without a represented libc target the graph question stays open. A separate projection includes the Unix interposer from `mem_override_libc.c`, checks that only `cbm_fopen` calls the represented target, and then catches an added bypass. This does not resolve platform preprocessing, Windows wide-character calls or path provenance.
* **Registry lifetime.** A supplied single-threaded model interleaves two objects through creation, registration, finalization, publication, read-only lookup and destruction. Negative controls check the exact object, state, event and block for early lookup, mutation after publication and use after destruction. Aliasing, worker schedules and the production registry implementation remain open.
* **Application bounds and positions.** Search and snippet suggestions bind four real functions to a private generation. Check both directions of the editor and graph line conversion, including the zero floor. Mutate the subtraction in a private copy and require stale evidence before reindexing, a stale generation after reindexing and a replayable counterexample at graph line 1. For the C request bound and TypeScript tooltip clamp, file coverage can include unrelated macro gaps or unresolved calls. In that case the indexed request must remain `UNKNOWN` without a certificate. A separate check on the exact snippet has subject `source` and makes no file-level claim.

### Pinned upstream declarations

Run the offline corpus check with LF checkouts in the following subdirectories of `$CORPUS`. Each declaration is pinned by path, line range and SHA-256. A missing file or changed range fails the run. The ordinary replay target does not need external repositories.

| Subdirectory | Upstream | Revision |
|---|---|---|
| c | redis/redis | `4f20cb48934463db5970bd476461b2d57af3f38d` |
| django | django/django | `fb1137658ff597ffac758c3246a9bf8f0e90c753` |
| go | kubernetes/kubernetes | `8c078bc32e90f0ea72f57169846b533e20b1ca71` |
| rust | meilisearch/meilisearch | `979167f13b5f53c8a4e0bd3b3a0edddf37a2e137` |
| typescript | microsoft/TypeScript | `b465fdbfe175304d9b977da137b2c178ae1091d3` |

```sh
make -f Makefile.cbm cbm cbm-replay
python3 -B tests/test_verify_real.py "$CORPUS" build/c/codebase-memory-mcp build/c/codebase-memory-mcp-replay
```

The test reads source as data without importing, executing or indexing upstream code. It checks case conversion, a conditional cache response, identity, maximum selection, a Boolean default and a position predicate. For each declaration it changes one expression, requires an exact counterexample to the first property and replays both versions with stale-source and altered-certificate controls. A second cache helper can return integer zero and must stay open under the Boolean profile. These examples were selected to exercise supported operations. They measure correctness on those contracts only. Each proof assumes the model's input types and environment, even if a real caller can also supply other values.

### Runtime sample

Run `python3 -B scripts/measure-verification-runtime.py build/c/codebase-memory-mcp` with Python 3.11 or later on Linux or macOS. Each session starts with an empty private runtime and cache. The first interval includes process launch, initialization and the first result. Warm calls measure one request at a time through the same MCP connection. The script checks every proof and requires identical responses within each session. Timing is informational.

On 2026-12-21 at 17:48 UTC, Linux ARM64 under Colima (kernel 6.8.0-117-generic, GCC 13.3.0, producer SHA-256 `c02a3895b88f35f306565854de6048b287e36b928a35082d48ad1a79b47ea510`) ran the fixed C minimum fixture during concurrent test and lint jobs. The binary was 324,942,088 bytes and the certificate 157 bytes.

| Interval | Samples | p50 ms | p95 ms | p99 ms |
|---|---:|---:|---:|---:|
| Start through first result | 10 | 480.243 | 989.556 | 989.556 |
| Subsequent results | 1,000 | 10.604 | 12.987 | 13.986 |

The operating system reported 1,973 ms total child CPU and 17,170,432 bytes peak child RSS through `RUSAGE_CHILDREN`. This measures waited children only. Detached processes and the aggregate memory of concurrent workers require separate accounting. Both upper startup percentiles select the largest of ten observations. No performance threshold or comparison to earlier builds follows from this sample.

### Exchange evidence between builds

Build the producer and replay binary from the same revision on each platform. On platform A run `python3 -B tests/test_verify_portability.py produce build/c/codebase-memory-mcp a.json`. Copy the generated file to platform B. Run `python3 -B tests/test_verify_portability.py check build/c/codebase-memory-mcp-replay a.json` there. Use the actual build paths on each platform. Reverse the roles with a new filename and compare the two files byte for byte.

The fixture transfers an ordered array of certificates only. Each checker reconstructs requests from the committed fixtures, replays the originals and rejects edited copies. Graph and indexed source proofs require their bound snapshot and are excluded from this exchange. Keep platform, compiler, architecture and build identities with the results.

On 2026-12-21 the native code at `836530f3e` produced 91 byte-identical certificates on macOS and Linux ARM64. Each replay-only build accepted all 91 from the other platform and rejected 91 edited copies. The fixture comprises 31 standalone examples plus the 60 decisive minimum-function checks above. The ordered files were 17,122 bytes each with SHA-256 `b7ad09e6e1ef4d0adb9870b5e83d118963563e395e10d97e9cbbedcffbb40f00`. This checks two operating systems on one CPU architecture. Windows and x86-64 remain untested in this exchange.

| Platform | Compiler | Producer SHA-256 prefix | Replay SHA-256 prefix |
|---|---|---|---|
| macOS ARM64 | Apple clang 21.0.0 | `9288b2e10b20bcac` | `84f030d169a939ac` |
| Linux ARM64 under Colima | GCC 13.3.0 | `5f921366ba322a28` | `1024d41fe5f81b73` |

### Exchange indexed snapshots

Use a fresh bundle directory visible at the same absolute path on both hosts. Run `python3 -B tests/test_verify_snapshot_exchange.py produce PRODUCER BUNDLE` on one and `python3 -B tests/test_verify_snapshot_exchange.py check REPLAY BUNDLE` on the other. Reverse the hosts with a new directory. Use only locally generated test fixtures. The script copies a SQLite backup of the generated project index into a private cache on the receiving host. It checks the source bytes, database digest, original store generation, binding, verdict, certificate and witness.

On 2026-12-21, macOS ARM64 (Apple clang 21, producer `81570299a536bd32`, replay `9886052bdae76ca0`) and Linux ARM64 (GCC 13.3, producer `c02a3895b88f35f3`, replay `6b3c7ac59b96d03c`) exchanged the fixture in both directions. Each receiving replay-only binary reproduced an indexed identity proof, an acyclic CALLS proof and a no-path counterexample. Each rejected three edited certificates as invalid evidence and three changed generation pins as stale. The database SHA-256 prefixes were `12bb457a0619f46b` from macOS and `acbef31569e64666` from Linux. This tests matching snapshots at the original path. It leaves relocation and other CPU architectures open.

### Discovery footprint

Run `python3 scripts/measure-verification-discovery.py build/c/codebase-memory-mcp build/c/codebase-memory-mcp-replay`. The output includes timestamp, platform, binary digests and per-tool bytes. The table records compact UTF-8 JSON bytes excluding the RPC envelope for the producer with the discovery changes in `a65db5e10` on Linux ARM64, 2026-12-21. The final column simulates adding the load annotation to verify. Actual clients decide what to load.

| Profile | Tools | Initialize | Tool list | Upfront array | With verify upfront |
|---|---:|---:|---:|---:|---:|
| Default | 18 | 1,477 | 23,188 | 5,573 | 6,872 |
| Analysis | 14 | 1,013 | 18,461 | 5,573 | 6,872 |
| Scout | 8 | 616 | 10,080 | 5,465 | Unavailable |
| Core | 11 | 577 | 15,620 | 5,573 | 6,872 |

These measurements do not measure agent selection, explanation quality, task success or session tokens. The paired evaluation, independent rule review and platform gates below still apply. The query, search, trace-ingestion and ADR integrations prepare manual review. They do not turn candidate data into policy.

### Paired agent study

Run `python3 scripts/score-verification-sessions.py trials.jsonl` after recording the four conditions defined in section 7. Use one JSON object per trial. Collect results from isolated sessions, randomize presentation with a recorded seed and blind the grader to condition. Attach the grade only after scoring the answer independently. Never record private prompts or source in the metrics file. Use stable IDs for the frozen inputs.

| Fields | Meaning |
|---|---|
| `task`, `seed`, `arm` | Task ID, integer seed and one of A, B, C or D. Include each condition exactly once per task, seed and process temperature. |
| `model`, `settings`, `dataset`, `prompt`, `machine`, `temperature` | Matching identifiers across the four conditions. Temperature denotes cold or warm process state. Include sampling settings in the settings ID. |
| `should_verify`, `correct`, `incorrect_decision` | Booleans for applicability, end-to-end task correctness and any incorrect decisive claim. Grade abstention according to the frozen task rubric. |
| `calls`, `retries`, `verify_calls`, `first_valid` | Total tool attempts including retries, repeat attempts, checker attempts and validity of the first checker request. Use null when the checker was never called. |
| `tokens`, `elapsed_ms`, `cpu_ms`, `peak_rss` | Whole-session token count, elapsed and CPU milliseconds, peak resident bytes. Use identical accounting in all conditions. |
| `explanation_score` | Optional independent grade normalized to [0, 1]. Missing grades are excluded and the sample count is reported. |

Selection on applicable tasks has its own denominator. Overall appropriate use includes ordinary tasks and can hide missed checks in an imbalanced task set. The scorer reports observed proportions with Wilson intervals, individual incorrect decisions, regressions on ordinary tasks relative to A, total tokens divided by correct tasks, and nearest-rank percentiles. Treat intervals as descriptive when trials share a repository or task. Repeat the experiment separately with upfront loading enabled to isolate its impact. The synthetic rows in `tests/test_verify_sessions.py` exercise accounting only. No agent success rate has been measured yet.

## 1. Establish the baseline and clear release blockers

* Capture the producer and replay build IDs, operating system, architecture, toolchain, index generation, dataset revision and seed. Separate measurements made on different machines. Record the full tool inventory, discovery bytes and output fixtures for the default, analysis and scout profiles.
* Classify the failing Windows x64 shard and C/C++ analysis job at the checkpoint. Reproduce each actionable failure in its smallest available environment. Preserve the analyzer, thresholds, time limits, DCO and aggregate checks. Verify the corrected head in hosted CI. Report local translation-layer limitations separately.
* Keep the installer fixture independent of installed clients. Include packaging, release-policy, cross-platform filename and client upgrade checks. Preserve user-edited skill files. Test both a fresh installation and an upgrade from the previous shipped content.
* Require independent review of trusted rules, adapters and evidence compatibility. Reject new runtime solvers or language service dependencies. Keep a replay-only build and a rollback path using the previous reader for existing evidence.

## 2. Establish what a verdict means

* Use one native service for MCP, CLI and Lens. Only explicit verification requests run proof search. Keep ledger writes, pinning and maintenance behind explicit local CLI operations. Keep analysis read-only and scout provisional. Advertise the actual capabilities of each build.
* Bind a request to its project, snapshot, subject, exact file and symbol or graph selectors, policy, assumptions, language profile and evidence version. Distinguish the store generation from the index timestamp. Check freshness within the pinned read. A changed binding requires a new check. Never fall back to a newly generated proof on explicit replay.
* Return a scoped verdict, status, reason and evidence kind. Separate supported source, isolated function models, explicit lifecycle or composition models and stored graph projections. Show assumptions, omitted inputs, dependency eligibility and replay status. Inference and resolver confidence can suggest questions but cannot establish a guarantee.
* Test stale views, missing edges, unresolved endpoints, partial extraction, empty domains, excluded selectors, contract drift, budget exhaustion and incompatible evidence. Distinguish the nonempty-path requirement of scoped via from the single-endpoint rule. Never certify a truncated projection. Show the difference between a local proof and a blocked dependency chain.
* Publish a capability matrix by language, profile, action, replay format and limit. Include experimental Go and distinguish its scalar subset from document support. Expand typed lemmas, induction, arithmetic, memory and effects only with written rules, negative fixtures, independent oracles and replay tests. Unsupported constructs stay open.

## 3. Make the next action discoverable

Update initialization guidance, the exploration and change-review prompts, installed skills and agent guidance, CLI help, README and Lens onboarding together. Distinguish the Verify investigation tier from the native checker. Try loading the checker up front as a measured experiment. Preserve the existing three-tool default until the experiment is evaluated. Check discovery limits and both text and JSON consumers.

| Entry point | Proposed integration | Required control |
|---|---|---|
| search_graph | Expose profile candidates on demand | No proof work per search result |
| get_code_snippet | Suggest an indexed check for one selected symbol, listing missing premises or postcondition | Never invent a requirement or promote an isolated model to whole-file evidence |
| trace_path | Offer no-path, mandatory-wrapper and direct-caller checks for compatible selections | Surface differences in edge types, tests, depth and scope |
| detect_changes | Use paged changed-symbol seeds to plan rechecks and show affected dependencies | Never infer complete coverage from a partial impact page |
| compare_graphs | Supply two independently pinned snapshot identities for guarantee comparison | Keep structural additions and removals available independently |
| get_architecture | Surface boundary rules, cycles, violations and coverage | Relate every result to its particular projection |
| check_index_coverage | Explain which inputs prevent a check | Preserve targeted lookup beyond status sampling limits |
| get_file_outline | List candidate profiles and declared contracts | Preserve exact source order and paging |
| query_graph | Select bounded subjects for a manifest | Reject incomplete sets for universal claims |
| index_status | Report freshness and availability of evidence | Keep sampled diagnostics distinct from exact coverage |
| get_graph_schema | Describe supported verification nodes and relations | Separate the optional overlay from ordinary graph counts |
| search_code | Suggest assertions for review | Treat matched text as a candidate only |
| ingest_traces | Link observations to witness investigation | A sample cannot prove an absence |
| manage_adr | Link reviewed architecture decisions to explicit rule IDs | No implicit policy edits or writes from a read tool |

Keep project listing, indexing and deletion separate from checking. Prefer existing parameters and typed follow-up requests. Add optional parameters only where they save work. Default responses, cursor semantics, permission boundaries and CLI flag handling must stay compatible. Finish discovery reads before invoking a verifier that owns its snapshot.

## 4. Verify change impact across revisions

1. Resolve the base and candidate independently. Record revision, project identity, content and generation for each. Existing live two-manifest comparison uses one project view. Keep it available for inline changes.
2. Select stable claim IDs from reviewed requirements. Collect all changed seeds and dependencies under a consistent snapshot. Include newly added definitions, removed requirements, changed scopes and formerly absent edges.
3. Recheck dirty providers first. Reuse a consumer only after validating its dependencies, unchanged trust assumptions and evidence. Separate body and summary dependencies. Fall back conservatively for incomplete dependencies or unsupported recursion.
4. Report preserved, regressed, lost, blocked, recovered, added, removed and drifted claims separately. Preserve the independent violation, incomplete and input-error exit statuses. Missing baselines, deleted obligations and weaker guarantees cannot silently pass.
5. For each edit compare incremental and clean results including subjects, bindings, verdicts, assumptions, dependency eligibility and evidence. Cover deletion, renaming, reordering, a diamond, a shared provider, cycles, cache loss and an interrupted publication.

## 5. Bound cost before expanding usage

* Share immutable projection data only within compatible requests for the same project, generation and edge type. Keep exclusions, roles, proof state, work counters and cancellation per claim. Hold no long-lived read transaction across tool calls.
* Exercise deep chains, hubs, independent modules, large shared packages, identical summaries and changed leaves. Measure projection loads, node and edge visits, proof steps and rechecked dependencies. Compare k and 2k with nonzero floors and a deliberately quadratic negative control. Use the existing 1.45–2.75 growth interval only for phases expected to double.
* Account for aggregate scratch memory, concurrency, certificate expansion, stored bytes, quotas, eviction and pinned baselines. Bound input, output and continuation work. Cancellation or an exhausted budget yields a diagnostic without a successful verdict. Verify zero extra verifier passes, persistent rows and graph changes when unused.

## 6. Show evidence in Lens

Offer an opt-in view for one run and generation. Summarize verdicts and blocked claims using text and symbols. Link statements, assumptions, obligations, dependencies, proofs and counterexamples. Selecting a result should reveal the subject, scope, source span, first blocker or reproduced witness, replay status and affected consumers. Support explicit replay and revision comparison where available. Keep stale or historical evidence visibly separate. Test keyboard navigation, narrow layouts, inaccessible source, empty results, stale generations and default graph centrality.

## 7. Evaluate and decide the permanent tool surface

Compare four conditions on identical frozen inputs and model settings. A uses existing exploration, B adds standalone verification, C adds integrated suggestions and D uses those integrations with the smaller Core profile. Also isolate the effect of loading verify up front. Cover architecture, contracts, equivalent and breaking edits, incomplete evidence, ordinary tasks and historical regression fixtures. Include negative examples where the right decision is to abstain. Blind-grade explanations separately from deterministic truth checks.

| Dimension | Acceptance or measurement |
|---|---|
| Soundness | Zero known incorrect decisive outcomes. Require full agreement with independent small-domain oracles. Never trade correctness for speed. |
| Evidence | Replay every accepted fixture and witness. Reject every altered, stale or incompatible negative fixture. Verify cross-OS and CLI/MCP parity. |
| Incremental and deterministic behavior | Exact normalized agreement with clean verification, repeated seeds, reordered input and different worker counts |
| Reach and usefulness | Report eligible / total, decisive / requested, proven, refuted and unknown by reason, language, profile and repository. Every unknown needs a reason. |
| Change safety | Detect every supported seeded regression and policy weakening. Separate lost proofs and blocked consumers from counterexamples. |
| Agent behavior | Proposed targets of at least 95% appropriate selection and valid first requests, at most 5% unnecessary use. Publish counts, uncertainty and ordinary-task regressions. |
| Cost | Tool calls, retries, discovery bytes, full-session tokens per correct task, cold and warm p50/p95/p99, CPU, peak RSS, binary and disk growth. Keep timing informational. |
| Compatibility | Default query fixtures, index contents, permission profiles, upgrades, offline operation, all platform and sanitizer gates |

Try an explicit eleven-tool Core profile with list_projects, index_status, search_graph, search_code, trace_path, get_code_snippet, get_file_outline, get_architecture, check_index_coverage, detect_changes and verify. Retain all existing profiles. Test schema discovery through index_status and file outlines through snippets as separate experiments. Preserve dedicated coverage, graph comparison and Git impact tools. Keep ingestion, ADR writes and deletion on the full surface.

Before retiring any name require paired task evidence, feature parity, a migration path, documented aliases and compatibility tests. If the smaller surface reduces findability or correctness, retain the original one. Publish the scorecard and unresolved limits before promoting the draft.
