#ifndef CBM_H
#define CBM_H

#include <stdint.h>
#include <stdbool.h>
#include "arena.h"
#include "tree_sitter/api.h"

/* Field lookups by NAME resolve the name with a linear strncmp scan over the
 * grammar's field table on every call -- 951 M strncmp calls on the Go corpus
 * (waste sanitizer, 2026-09-17) across ~1,200 call sites. Tree-sitter's own
 * implementation is exactly "field id for name, then child by field id"; this
 * caches the first half per thread (language, name) and keeps the second.
 * Every extractor includes this header, so every call site gets it. */
TSNode cbm_ts_child_by_field_name(TSNode node, const char *name, uint32_t name_length);
/* Variadic: call sites spell the name and its length as ONE macro argument
 * (TS_FIELD("body") expands to "body", 4), which must expand before the call. */
#define ts_node_child_by_field_name(...) cbm_ts_child_by_field_name(__VA_ARGS__)

/* Immutable, explicitly supplied test-declaration snapshot. */
typedef struct cbm_test_declarations cbm_test_declarations_t;

typedef enum {
    CBM_TEST_ROLE_NONE = 0,
    CBM_TEST_ROLE_CASE,
    CBM_TEST_ROLE_SUITE
} CBMTestDefinitionRole;

typedef enum {
    CBM_TEST_EXTRACT_OK = 0,
    CBM_TEST_EXTRACT_UNSUPPORTED_LANGUAGE,
    CBM_TEST_EXTRACT_UNSUPPORTED_PRESET,
    CBM_TEST_EXTRACT_UNSUPPORTED_NAME,
    CBM_TEST_EXTRACT_MISSING_ARGUMENT,
    CBM_TEST_EXTRACT_UNSUPPORTED_ARGUMENT,
    CBM_TEST_EXTRACT_AMBIGUOUS,
    CBM_TEST_EXTRACT_UNSUPPORTED_FORM,
    CBM_TEST_EXTRACT_OOM
} CBMTestExtractStatus;

// Language enum mirrors lang.Language in Go.
// Order must match lang_specs.c tables.
typedef enum {
    CBM_LANG_GO = 0,
    CBM_LANG_PYTHON,
    CBM_LANG_JAVASCRIPT,
    CBM_LANG_TYPESCRIPT,
    CBM_LANG_TSX,
    CBM_LANG_RUST,
    CBM_LANG_JAVA,
    CBM_LANG_CPP,
    CBM_LANG_CSHARP,
    CBM_LANG_PHP,
    CBM_LANG_LUA,
    CBM_LANG_SCALA,
    CBM_LANG_KOTLIN,
    CBM_LANG_RUBY,
    CBM_LANG_C,
    CBM_LANG_BASH,
    CBM_LANG_ZIG,
    CBM_LANG_ELIXIR,
    CBM_LANG_HASKELL,
    CBM_LANG_OCAML,
    CBM_LANG_OBJC,
    CBM_LANG_SWIFT,
    CBM_LANG_DART,
    CBM_LANG_PERL,
    CBM_LANG_GROOVY,
    CBM_LANG_ERLANG,
    CBM_LANG_R,
    CBM_LANG_HTML,
    CBM_LANG_CSS,
    CBM_LANG_SCSS,
    CBM_LANG_YAML,
    CBM_LANG_TOML,
    CBM_LANG_HCL,
    CBM_LANG_SQL,
    CBM_LANG_DOCKERFILE,
    // New languages (v0.5 expansion)
    CBM_LANG_CLOJURE,
    CBM_LANG_FSHARP,
    CBM_LANG_JULIA,
    CBM_LANG_VIMSCRIPT,
    CBM_LANG_NIX,
    CBM_LANG_COMMONLISP,
    CBM_LANG_ELM,
    CBM_LANG_FORTRAN,
    CBM_LANG_CUDA,
    CBM_LANG_COBOL,
    CBM_LANG_VERILOG,
    CBM_LANG_EMACSLISP,
    CBM_LANG_JSON,
    CBM_LANG_XML,
    CBM_LANG_MARKDOWN,
    CBM_LANG_MAKEFILE,
    CBM_LANG_CMAKE,
    CBM_LANG_PROTOBUF,
    CBM_LANG_GRAPHQL,
    CBM_LANG_VUE,
    CBM_LANG_SVELTE,
    CBM_LANG_MESON,
    CBM_LANG_GLSL,
    CBM_LANG_INI,
    // Scientific/math languages
    CBM_LANG_MATLAB,
    CBM_LANG_LEAN,
    CBM_LANG_FORM,
    CBM_LANG_MAGMA,
    CBM_LANG_WOLFRAM,
    CBM_LANG_SOLIDITY,
    CBM_LANG_TYPST,
    CBM_LANG_GDSCRIPT,
    CBM_LANG_GLEAM,
    CBM_LANG_POWERSHELL,
    CBM_LANG_PASCAL,
    CBM_LANG_DLANG,
    CBM_LANG_NIM,
    CBM_LANG_SCHEME,
    CBM_LANG_FENNEL,
    CBM_LANG_FISH,
    CBM_LANG_AWK,
    CBM_LANG_ZSH,
    CBM_LANG_TCL,
    CBM_LANG_ADA,
    CBM_LANG_AGDA,
    CBM_LANG_RACKET,
    CBM_LANG_ODIN,
    CBM_LANG_RESCRIPT,
    CBM_LANG_PURESCRIPT,
    CBM_LANG_NICKEL,
    CBM_LANG_CRYSTAL,
    CBM_LANG_TEAL,
    CBM_LANG_HARE,
    CBM_LANG_PONY,
    CBM_LANG_LUAU,
    CBM_LANG_JANET,
    CBM_LANG_SWAY,
    CBM_LANG_NASM,
    CBM_LANG_ASSEMBLY,
    CBM_LANG_ASTRO,
    CBM_LANG_BLADE,
    CBM_LANG_JUST,
    CBM_LANG_GOTEMPLATE,
    CBM_LANG_TEMPL,
    CBM_LANG_LIQUID,
    CBM_LANG_JINJA2,
    CBM_LANG_PRISMA,
    CBM_LANG_HYPRLANG,
    CBM_LANG_DOTENV,
    CBM_LANG_DIFF,
    CBM_LANG_WGSL,
    CBM_LANG_KDL,
    CBM_LANG_JSON5,
    CBM_LANG_JSONNET,
    CBM_LANG_RON,
    CBM_LANG_THRIFT,
    CBM_LANG_CAPNP,
    CBM_LANG_PROPERTIES,
    CBM_LANG_SSHCONFIG,
    CBM_LANG_BIBTEX,
    CBM_LANG_STARLARK,
    CBM_LANG_BICEP,
    CBM_LANG_CSV,
    CBM_LANG_REQUIREMENTS,
    CBM_LANG_HLSL,
    CBM_LANG_VHDL,
    CBM_LANG_SYSTEMVERILOG,
    CBM_LANG_DEVICETREE,
    CBM_LANG_LINKERSCRIPT,
    CBM_LANG_GN,
    CBM_LANG_KCONFIG,
    CBM_LANG_BITBAKE,
    CBM_LANG_SMALI,
    CBM_LANG_TABLEGEN,
    CBM_LANG_ISPC,
    CBM_LANG_CAIRO,
    CBM_LANG_MOVE,
    CBM_LANG_SQUIRREL,
    CBM_LANG_FUNC,
    CBM_LANG_REGEX,
    CBM_LANG_JSDOC,
    CBM_LANG_RST,
    CBM_LANG_BEANCOUNT,
    CBM_LANG_MERMAID,
    CBM_LANG_PUPPET,
    CBM_LANG_PO,
    CBM_LANG_GITATTRIBUTES,
    CBM_LANG_GITIGNORE,
    CBM_LANG_SLANG,
    CBM_LANG_LLVM_IR,
    CBM_LANG_SMITHY,
    CBM_LANG_WIT,
    CBM_LANG_TLAPLUS,
    CBM_LANG_PKL,
    CBM_LANG_GOMOD,
    CBM_LANG_APEX,
    CBM_LANG_SOQL,
    CBM_LANG_SOSL,
    CBM_LANG_KUSTOMIZE,            // kustomization.yaml — Kubernetes overlay tool
    CBM_LANG_K8S,                  // Generic Kubernetes manifest (apiVersion: detected)
    CBM_LANG_PINE,                 // Pine Script (TradingView indicator / strategy language)
    CBM_LANG_QML,                  // Qt QML (Qt Modeling Language — declarative UI + embedded JS)
    CBM_LANG_CFSCRIPT,             // CFML script dialect (.cfc components — Lucee/ColdFusion)
    CBM_LANG_CFML,                 // CFML tag dialect (.cfm templates — Lucee/ColdFusion)
    CBM_LANG_MOJO,                 // Mojo
    CBM_LANG_OBJECTSCRIPT_UDL,     // InterSystems ObjectScript UDL (.cls class files)
    CBM_LANG_OBJECTSCRIPT_ROUTINE, // InterSystems ObjectScript routine (.mac/.int/.rtn/.inc)
    CBM_LANG_OBJECTSCRIPT_EXPORT,  // InterSystems Studio Export XML (<Export generator="Cache">)
    CBM_LANG_ARKTS,       // ArkTS (HarmonyOS/OpenHarmony .ets — TypeScript superset + ArkUI)
    CBM_LANG_PLSQL,       // Oracle PL/SQL
    CBM_LANG_CHIALISP,    // Chialisp (.clsp/.clib/.clinc — Chia smart-coin s-expression language)
    CBM_LANG_PDF,         // PDF documents: the text layer, read without a grammar (doc_pdf.c)
    CBM_LANG_ASCIIDOC,    // AsciiDoc documents, read without a grammar (doc_adoc.c)
    CBM_LANG_OPENAPI,     // openapi.json / swagger.json: the JSON grammar, no node per key; their
                          // operations are Routes (openapi.c)
    CBM_LANG_DIAGRAM,     // diagram files (PlantUML, DOT, D2, draw.io, Excalidraw), read
                          // without a grammar (diagram.c)
    CBM_LANG_VISUALBASIC, // VB.NET (.vb — WinForms, class libraries)
    CBM_LANG_ST,          // IEC 61131-3 Structured Text (.st)
    CBM_LANG_VB6,         // Visual Basic 6 / VBA (.bas/.cls/.frm/.ctl/.dsr/.pag — tree-sitter-vba)
    CBM_LANG_COUNT
} CBMLanguage;

/* Languages that write an element read and a call alike, `name(i)`. A name that
 * a local variable or a parameter binds is indexed there, never called, so a
 * call record of it names no definition of the project. */
static inline bool cbm_lang_indexes_with_parens(CBMLanguage lang) {
    return lang == CBM_LANG_VB6 || lang == CBM_LANG_VISUALBASIC || lang == CBM_LANG_FORTRAN ||
           lang == CBM_LANG_MATLAB || lang == CBM_LANG_ADA || lang == CBM_LANG_SCALA;
}

// --- Extraction result structs ---

typedef struct {
    const char *name;           // short name
    const char *qualified_name; // project.path.name
    const char *label;          // "Function", "Method", "Class", "Variable", "Module"
    const char *file_path;      // relative path
    uint32_t start_line;
    uint32_t end_line;
    const char *signature;              // parameter text (NULL if none)
    const char *return_type;            // return type text (NULL if none)
    const char *receiver;               // Go method receiver (NULL if none)
    const char *docstring;              // leading doc comment (NULL if none)
    const char *parent_class;           // enclosing class QN for methods (NULL if none)
    const char **decorators;            // NULL-terminated array (NULL if none)
    const char **base_classes;          // NULL-terminated array (NULL if none)
    const char **param_names;           // NULL-terminated array (NULL if none)
    const char **param_types;           // NULL-terminated array (NULL if none)
    const char **signature_param_types; // ordered internal signature types; "?" means unknown
    int signature_param_count;          // number of entries in signature_param_types
    /* Kotlin and C#: one mark per signature_param_types entry, 'p' a plain
     * parameter, 'd' one with a default value, 'v' a vararg (C# `params`), '?'
     * in front when how many C# parameters there are is not known; NULL when every entry is plain
     * (and for every other language). */
    const char *signature_param_marks;
    const char **return_types; // NULL-terminated array (NULL if none)
    const char *route_path;    // HTTP route path from decorator (e.g., "/api/users") or NULL
    const char *route_method;  // HTTP method from decorator (e.g., "POST") or NULL
    // Path a client interface method requests (Retrofit @GET("v1/x")) or NULL;
    // route_method is then its verb.
    const char *client_route_path;
    int complexity;           // cyclomatic complexity
    int cognitive;            // cognitive complexity (nesting-weighted)
    int loop_count;           // number of loop constructs in the body
    int loop_depth;           // max nested-loop depth (bottleneck proxy)
    bool is_recursive;        // body contains a direct self-call (seed for "recursive")
    int param_count;          // number of parameters (large = complexity smell)
    int max_access_depth;     // deepest chained member/subscript access (a.b.c.d)
    int linear_scan_in_loop;  // count of linear-scan calls (find/contains/indexOf) inside loops
    int alloc_in_loop;        // count of allocation/append calls inside loops
    int orm_call_in_loop;     // count of ORM query calls inside loop bodies (N+1 queries)
    bool recursion_in_loop;   // a self-call occurs inside a loop body
    bool unguarded_recursion; // recursive with no self-call guarded by a conditional
    int lines;                // body line count
    uint32_t *fingerprint;    // MinHash fingerprint (arena-allocated, K values) or NULL
    int fingerprint_k;        // number of hash values (CBM_MINHASH_K or 0)
    bool is_exported;
    bool is_abstract;
    bool is_test;
    bool is_entry_point;
    const char *structural_profile; // AST structural profile (arena-allocated) or NULL
    const char *body_tokens; // space-separated raw identifier tokens from body (arena) or NULL
    /* Rust only: raw trait path from the exact `impl Trait for Type` block
     * that declared this method.  Kept at the tail so zero-initialised
     * callers in every other language remain ABI/source compatible. */
    const char *impl_trait;
    /* JS/TS only (#1916): a module-level binding initialised by
     * `axios.create(...)` records the client library here ("axios"), and the
     * literal `baseURL` string (or NULL when absent / not a string literal).
     * The Module def carries the pair when its default export is such a
     * client. The call resolver composes `<binding>.get('/p')` into an
     * HTTP_CALLS edge to base + path. Tail fields: zero-init stays valid. */
    const char *http_client;
    const char *http_base_url;
    /* Set when this FILE holds two or more definitions with this QN and label
     * (`#if`/`#else` twins, a macro redefined per platform, overloads): the
     * graph keeps one node per QN, and this lists every one of those
     * definitions' line spans, the surviving one included, as a JSON array
     * sorted by start line, in graph_buffer.c's variants schema:
     * [{"file_path":"a.c","start_line":10,"end_line":14},
     *  {"file_path":"a.c","start_line":20,"end_line":26}].
     * Carried by the definition the graph keeps for the file (the last by
     * start line), which makes it the node's `variants` property. NULL on
     * every other definition, and in every language outside
     * cbm_is_c_preprocessor_lang. */
    const char *variants;
    /* Ruby only: a `def self.m` / `class << self` method, which lives on the
     * singleton side of its class. False for every instance method and every
     * other language. */
    bool is_singleton;
    /* Kotlin only: a function declared with the `override` modifier
     * (cbm_kotlin_decl_is_override). False for every other definition and
     * language. Kept in is_singleton's padding: the record does not grow. */
    bool is_override;
    /* C# only: an extension method (`static R M(this T self, ...)`),
     * callable as `x.M(...)` on any `x` its first parameter's type admits. */
    bool is_extension;
    /* On such a method: it stands below `#if`, so a build may not have it. */
    bool is_conditional;
    /* C# only, on an extension whose receiver is one of the method's own type
     * parameters (`this TB b`): the first type its `where TB : X` clause
     * names; "" when it names none (`class`, `new()`, or no clause), so any
     * receiver fits. NULL when the receiver is no type parameter. */
    const char *extension_bound;
    /* Ruby only, on a class/module def: the `include`/`prepend`/`extend`
     * macros of its body as "|"-separated "<k>:<Const>" pairs, k one of i, p,
     * e, in source order ("i:Auditable|e:Finders"). NULL when none. */
    const char *mixin_refs;
    /* Callable identity (#2061): offset of the signature suffix inside
     * qualified_name (base QN = the first qn_sig_off bytes); 0 = no suffix.
     * Always 0 until a language enables its callable_identity mode. */
    uint32_t qn_sig_off;
    /* Call matching: defaulted parameters, indexed in declaration order. */
    uint64_t param_default_mask;
    uint8_t selector_param_count;
    const char *call_selector;
    /* C# only: declared namespace of a TOP-LEVEL type, "" for the global
     * namespace (proven only by a clean parse), NULL for nested types, an
     * unknown namespace and every other language. Per type, because the
     * file-level namespace_name records only a file's first namespace. */
    const char *decl_namespace;
    /* Kotlin only: the QN of the class, interface or object whose body
     * declares this type directly (a member type), NULL for a top-level or a
     * local type and every other language. Kotlin's graph QN of a nested type
     * does not nest; the JVM member-type walk reads this (as the owner of a
     * cross-file definition), and no node property carries it. */
    const char *decl_owner;
    CBMTestDefinitionRole test_role; /* NONE preserves legacy helper/test-file semantics */
    /* Configured raw definitions only; zero for all legacy rows. Exact spans
     * are bound to the owning result's source identity before cross-file use. */
    uint32_t test_name_start_byte, test_name_end_byte;
    uint32_t test_body_start_byte, test_body_end_byte;
    /* Facts a definition adds to its node's properties, as a NULL-terminated
     * key, value, key, value, ... list: a document's (an ADR's id, status,
     * date, deciders, title), or CBM_PROP_GENERATED on a member the compiler
     * writes and the source never spells. Keys are fixed literals; the
     * values are escaped where the properties are written. Tail field:
     * zero-init stays valid. */
    const char **extra_props;
    /* C-family platform variants (helpers.h cbm_platform_neutral_qn): the
     * platform-neutral QN of a non-static file-scope function whose path
     * carries a platform token (foo_win.c, src/unix/fs.c). The definition
     * keeps its own path QN; this becomes the node's `variant_key` property,
     * and the nodes of a project sharing one key are the platform variants of
     * one function (the test-impact walk treats a change in any of them as a
     * change of all, store_impact.h follow_variant_keys). NULL on every other
     * definition. Tail field: zero-init stays valid. */
    const char *variant_key;
    /* Go only (#2033): the raw aliased type text of an identity alias
     * `type A = B` ("B"). Carried to the cross-file registries so a method
     * call on A from another file follows the alias to B's method set. NULL
     * for a defined type `type A B` (its method set is its own) and in every
     * other language. Tail field: zero-init stays valid. */
    const char *alias_target;
    /* Go, Python and PHP only: the facts the declared-type scope step and the
     * cross-file registrars read (CBMDefTypeFacts), in the result arena; NULL
     * for a definition without one and in every other language. One pointer,
     * so the other languages pay 8 bytes per definition. Tail field:
     * zero-init stays valid. */
    const struct CBMDefTypeFacts *type_facts;
    /* JS/TS/TSX only: a `get prop(): T` or `set prop(v: T)` accessor
     * (`method_definition` with an unnamed `get` or `set` keyword child).
     * False for ordinary methods (including methods literally named `get`/`set`),
     * arrow-function fields, and every other language. Tail fields: zero-init
     * stays valid. */
    bool is_getter;
    bool is_setter;
    /* TS/TSX only: a member of a typed object literal: 1 + the index of the literal
     * in CBMFileResult.typed_literals. 0 for every other definition. */
    int typed_literal;
} CBMDefinition;

/* Declared-type facts that no graph property carries. The LSP registrars
 * and the pipeline's type-scope step use them. Each field is NULL when absent. */
typedef struct CBMDefTypeFacts {
    /* The names its type parameter lists declare, '|'-joined: Python PEP 695
     * (`def f[T, *Ts, **P]`, `class C[T]`), Go (`func F[K, V any]`, a generic
     * receiver `(s *Set[T])`, `type Box[T any]`), a Rust free function
     * (`fn f<'a, K, const N: usize>` gives "K|?": a const parameter is "?",
     * a lifetime is not listed). They never name a type of the project. */
    const char *type_params;
    /* Go: the type a package-level `var`/`const` declares, or the type its
     * single initializer spells (`T{}` is T, `&T{}` and `new(T)` are *T, a
     * const block's bare spec repeats the previous one's): the Variable's
     * type in the cross-file LSP (go_lsp.c, package-level values).
     * Python: the annotation of a module's variable, or what the call that makes
     * its value names, with "()" after it (`cart = Cart()` is "Cart()"), if no
     * other statement binds the variable (py_lsp.c, py_register_value). */
    const char *value_type;
    /* Go: the types a struct or an interface embeds, '|'-joined as written
     * ("logging.LogHolder|*Base"): the cross-file LSP promotes their members
     * and names them as fields (go_lsp.c, embedded-member hook). */
    const char *go_embedded;
    /* Python class: the names its body binds other than by a nested def or
     * class (assignments, annotated assignments with a value, imports,
     * for/with/except/match targets, walrus, global/nonlocal/del; an
     * annotation alone binds nothing), '|'-joined. A method annotation naming
     * one of them means the class attribute, not the module's name. */
    const char *class_bindings;
    /* Python function or class: the names its body declares `global` and
     * binds, '|'-joined. The body rebinds them in the module, so no
     * annotation of the file names them through the module's other binding. */
    const char *global_names;
    /* PHP class, interface, trait or enum (the member lookup): one kind letter
     * per base_classes entry ('e' extends, 'i' implements), plus a trailing
     * '+' when bases past the extractor's cap were not recorded; NULL = the
     * kinds are unknown. */
    const char *base_kinds;
    /* PHP: each base_classes entry as the fully qualified name it denotes
     * where the class is written (`\A\B\C`: the `use` aliases and the
     * namespace applied, as for mixins), aligned with base_classes; NULL when
     * the two lists do not line up. base_classes keeps the short name. */
    const char **base_fqns;
    /* PHP: the traits the body uses, as written (they stay out of
     * base_classes, which makes INHERITS edges), one kind letter each ('t'),
     * and the rules those uses apply to their members (`insteadof` / `as`,
     * encoded by extract_defs.c extract_php_member_bases). */
    const char **mixins;
    const char *mixin_kinds;
    const char *member_rules;
    /* PHP: the properties other types can read, of those the body and the constructor's
     * parameters declare with one class type, as "name:\A\B|name:\C" (the type's full name
     * as for base_fqns; `?X`, `X|null` and `X|false` count as X). Left out, so that no
     * reader gets a type from them: a union or intersection of classes, a builtin type,
     * `self`, an untyped property and a class's private one. A trait's private property is
     * "name:-\A\B": only the class that uses the trait has it. */
    const char *php_fields;
} CBMDefTypeFacts;

/* extra_props key of a generated member, one the compiler writes and the
 * source never spells: a Java record's implicit accessor carries
 * `generated: record`. The node keeps the property, and the pipeline registers
 * such a definition by qualified name only, so no short-name guess can land on
 * it (pipeline.h cbm_def_props_generated). An extractor may also name here
 * the kind of a definition only typed rules reach (`generated: signature`,
 * `generated: local`); such a definition carries CBM_PROP_TYPED_ONLY as well,
 * and that stronger rule decides how it is registered. */
#define CBM_PROP_GENERATED "generated"

/* extra_props key of a definition an extractor adds for typed rules alone (a
 * signature, a member-local declaration). Any language may set it (value
 * CBM_TYPED_ONLY_TRUE); the node keeps the property.
 *
 * The principle: the name strategies and by-name lookups treat a marked
 * definition as absent, so every answer they give is the one they give
 * without the node; rules that name an exact qualified name from typed or
 * scope facts reach it. Those routes are:
 *   - the shared scope layer (scope_closure.c, site_bind.c), its proven and
 *     its possible answers alike;
 *   - the declared-type step (the registry's exact map, type_scope.c);
 *   - the Java package type index;
 *   - a typed answer that names the definition's exact qualified name, from
 *     any engine (cbm_pipeline_lsp_target_node, the gateway the marking
 *     change's own typed rules use too; the Python import-from binding).
 *
 * The name strategies are every short-name one (unique name, suffix match,
 * qualified suffix, field type hint, fuzzy, and the tail-match and
 * unique-callable fallbacks of cbm_pipeline_lsp_target_node) and every textual
 * exact one (import map, same module, Python lexical_scope); the by-name
 * lookups are the graph buffer's (cbm_gbuf_find_by_name,
 * cbm_gbuf_find_named_by_qn). pipeline.h cbm_registry_add_typed_only also
 * says why a CBM_PROP_GENERATED member keeps the weaker qn-only rule. */
#define CBM_PROP_TYPED_ONLY "typed_only"
#define CBM_TYPED_ONLY_TRUE "true"

/* extra_props key of the object member that has the plain name of a JS/TS file
 * which members of two or more objects share (CBM_JS_CALLBACK_QN_SUFFIX) and which
 * no other definition of the file has. A name alone does not say which member is
 * meant, so what is found by name has no edge to it. Value "true"; the node keeps the
 * property. */
#define CBM_PROP_SHARED_MEMBER "shared_member"

/* extra_props key of the full proto name of a gRPC service ("shop.v1.Cart"),
 * on a .proto service that has a package and on what generated code declares for
 * one: in Go the client interface and Unimplemented<X>Server, in Python the
 * classes <X>Stub and <X>Servicer. It keys the service's Routes, so two services
 * that share a name in different packages stay apart. Also on a Go constant that
 * is spelled like one ("shop.v1.Cart"), for the clients that take the name as a
 * string (CBMCall.go_kit_grpc_client). */
#define CBM_PROP_GRPC_SERVICE "grpc_service"

/* extra_props key, on a Go struct, of the gRPC services it serves: those whose
 * generated Unimplemented<X>Server or Unsafe<X>Server it embeds. '|'-joined, each
 * "<X> <alias> <import path>", or "<X>" when the type is of its own package.
 * Also on a Python class with a base <X>Servicer of a *_pb2_grpc module. */
#define CBM_PROP_GRPC_SERVES "grpc_serves"

/* Whether a Go type name is the server base protoc-gen-go-grpc generates,
 * Unimplemented<X>Server: its exported methods are the rpcs of the service. */
bool cbm_go_grpc_server_base(const char *type);

/* The same for the QN of a Python class: <module>_pb2_grpc.<X>Servicer. */
bool cbm_py_grpc_server_base(const char *qn);

/* extra_props key of a C++/CUDA GoogleTest body (TEST_F, TEST_P, TYPED_TEST,
 * TYPED_TEST_P): its fixture class, the macro's first argument. The body is
 * a member of a class derived from the fixture, so a bare call in it can
 * reach the fixture's members, though the body is stored as a top-level
 * function (cbm_cpp_suppress_bare_method_call). TEST names a suite, not a
 * class, and carries none. */
#define CBM_PROP_TEST_FIXTURE "test_fixture"

/* extra_props key of a C++/CUDA class with a base clause of which no base
 * could be read (a macro, decltype, a dependent `typename`, a parse error),
 * value "true". Without it, a class that records no bases has none. */
#define CBM_PROP_BASES_UNREAD "bases_unread"

/* extra_props key of a C++/CUDA definition whose lines overlap an ERROR or
 * MISSING region of the raw parse, and of everything inside such a type,
 * value "true": its name, label or span may be a misparse
 * (cbm_cpp_suppress_bare_method_call keeps every edge it touches). */
#define CBM_PROP_PARSE_UNCERTAIN "parse_uncertain"

/* extra_props key of a module-level JS/TS constant that holds a URL or path, or
 * an object literal of them: "<member>=<url>" entries, one space apart, the
 * member empty for a plain string ("=/api/orders"; "USER=/api/users/me
 * NESTED.DEEP=/api/deep"). A call in a file that imports the constant takes
 * its URL from here (#1147). */
#define CBM_PROP_URL_CONSTANTS "url_constants"

/* `props` (a NULL-terminated key, value list, or NULL) with the pair `key`,
 * `value` added at its end, in `a`; `props` itself when the arena is full. */
const char **cbm_props_with_pair(CBMArena *a, const char **props, const char *key,
                                 const char *value);

/* OCaml: a `let rec` definition (a `rec` token in its value_definition) sees
 * its own name in its body; set to "true" in its node's properties, absent
 * otherwise. The registry's enclosing-module step binds a self-call of such a
 * definition to itself, and a self-call of any other to an outer binding. */
#define CBM_PROP_OCAML_REC "rec"
#define CBM_OCAML_REC_TRUE "true"

/* VB6: what a member can take, read by the call fit check
 * (cbm_registry_resolve_vb6_call): a Property with no index that holds a
 * scalar value ("property": `Property Get Left() As Single`), any other
 * Property ("property_args": an index, or an object or Variant result an
 * argument list applies to), a scalar variable or a constant ("scalar").
 * Arrays, Variant and object variables, Functions and Subs carry nothing.
 * Every definition of one property (Get, Let, Set) carries the same value. */
#define CBM_PROP_VB6_MEMBER "vb6_member"
#define CBM_VB6_MEMBER_PROPERTY "property"
#define CBM_VB6_MEMBER_PROPERTY_ARGS "property_args"
#define CBM_VB6_MEMBER_SCALAR "scalar"

/* Argument captured from a call expression */
typedef struct {
    const char *expr;      // raw expression text ("payload.info", "MY_URL", "'hello'")
    const char *value;     // raw resolved string value or NULL (constant propagation)
    const char *keyword;   // keyword name if keyword arg ("url", "topic_id"), NULL if positional
    int index;             // positional index (0-based)
    const char *url_value; // URL projection when different; never a topic/string identity
} CBMCallArg;

#define CBM_MAX_CALL_ARGS 8
/* CBMCall.enclosing_class beside 1 + a definition index (Dart only). */
#define CBM_CALL_CLASS_UNKNOWN 0
#define CBM_CALL_CLASS_UNDEFINED 0xFFFE
#define CBM_CALL_CLASS_NONE 0xFFFF
/* Swift trailing-closure capture bound (#2061): more than this on one call
 * marks the call truncated and the overload matcher fails closed. */
#define CBM_MAX_TRAILING_CLOSURES 8

/* The qualified name of a C-preprocessor macro (`#define NAME ...` in C, C++,
 * CUDA, Objective-C, GLSL, ISPC) is `<module QN>.<NAME>#macro`. C keeps macros
 * apart from ordinary identifiers, so a macro and a function, type, variable or
 * enumerator may legally share a name in one file; the fence gives the macro
 * an identity of its own, and the plain `<module QN>.<NAME>` always belongs to
 * the definition. `name` stays NAME and the label stays "Macro".
 *
 * Tie rule for anything that resolves a NAME or a plain QN to a node: the
 * definition is the target, and the macro only when no definition is visible. */
#define CBM_MACRO_QN_SUFFIX "#macro"

/* The qualified name of a Scala companion object -- an `object` with a
 * same-named class, trait or enum in the same scope -- is `<Owner QN>#object`,
 * and its members are `<Owner QN>#object.<member>`. The class and its companion
 * share one source name; the fence gives the object an identity of its own, and
 * the plain `<Owner QN>` always belongs to the type. An object without such a
 * type beside it keeps its plain QN. `name` stays Owner. A plain Scala
 * identifier never ends in `#object` (operator characters such as '#' do not
 * mix with letters outside backquotes), so no other definition spells it. */
#define CBM_SCALA_OBJECT_QN_SUFFIX "#object"

/* The qualified name of a function that is a member of a JS/TS object literal
 * (`{ run() {} }`, `{ run: () => {} }`) is `<scope QN>.<name>`, the scope being
 * the module or a namespace, whatever object it stands in. Where several of one
 * file share it, the last in the file keeps it and the n-th of the others is
 * `<scope QN>.<name>#callback<n>`, counted from 1 in file order over all script
 * blocks of a page: an ordinal, not a line, so moving lines above renames
 * nothing. `name` and label stay, and the node carries CBM_PROP_TYPED_ONLY, so
 * every lookup by name finds the last alone, and refuses it when only members have
 * the name (CBM_PROP_SHARED_MEMBER). The calls, references and writes in its body
 * are its own.
 *
 * Limits: a declaration of that name in the same scope (`function run() {}`)
 * shares the plain name with the last member, and the two are one node. A call to
 * a member by its object (`one.run()`) has no edge when members of several objects
 * share the name, also where the object is the one that the module exports. Two files
 * of one module name (api.js beside api.ts) have one node for a name: where members of
 * several objects share it in the first by path, a function of the other has no edge by
 * that name.
 *
 * The TypeScript engine names the caller in each of these bodies by the shared
 * name. Such a row belongs to a call or reference only at its exact source
 * occurrence, which stands in one body (cbm_js_callback_shares_qn). */
#define CBM_JS_CALLBACK_QN_SUFFIX "#callback"
/* The length of the shared name in `qn`, or 0 when `qn` does not end in that
 * suffix and an ordinal. A private method `#callback1` has no such ending: a '.'
 * stands before its '#'. */
size_t cbm_js_callback_base_len(const char *qn);
/* True when `caller_qn` is `shared_qn` plus that suffix and an ordinal. */
bool cbm_js_callback_shares_qn(const char *caller_qn, const char *shared_qn);

/* Byte offsets are meaningful only within the source buffer that produced
 * them. C/C++/CUDA run both raw and preprocessed extraction passes, and those
 * buffers can contain unrelated occurrences at the same numeric span. */
typedef enum {
    CBM_SOURCE_ORIGIN_RAW = 0,
    CBM_SOURCE_ORIGIN_PREPROCESSED,
} CBMSourceOrigin;

/* How a call with a written name is spelled, in a language whose syntax fixes the
 * kind of declaration such a call can name. PHP sets it: `f()` names a function
 * and only a function; `$x->m()`, `$x?->m()` and `X::m()` name a method and only a
 * method; `$f()`, `$x->$m()`, `X::$m()` and `new X` are CBM_CALL_FORM_OTHER, as is
 * every call of a language that does not set it. Rust sets it: `f()`, `m::f()` and
 * `f!()` are CBM_CALL_FORM_FUNCTION; `x.f()` and `T::f()` are CBM_CALL_FORM_MEMBER, which
 * names a method and, unlike PHP's, no field: a field is called as `(x.f)()`, and a
 * field beside a method of its name has a node of its own. `m` and `T` are told apart by
 * lower and upper case, which cbm_call_names_other_kind checks against the project. */
typedef enum {
    CBM_CALL_FORM_OTHER = 0,
    CBM_CALL_FORM_FUNCTION,
    CBM_CALL_FORM_METHOD,
    CBM_CALL_FORM_MEMBER,
} CBMCallForm;

typedef struct {
    const char *callee_name;       // raw callee text ("pkg.Func", "foo")
    const char *enclosing_func_qn; // QN of enclosing function (or module QN)
    const char *first_string_arg;  // first string literal argument (URL, topic, key) or NULL
    const char *http_method;       // HTTP verb from JS/TS options or a Java request, or NULL;
                                   // for mux_route, comma-separated methods, NULL for any
    const char *second_arg_name;   // second argument identifier (handler ref) or NULL
    /* First arg_count captured arguments, arena-allocated on first capture;
     * NULL when arg_count == 0. Was an inline args[CBM_MAX_CALL_ARGS] (256 of
     * the record's 320 bytes) -- the Go corpus census (2026-09-13) put 825k
     * calls at 251 MB with most of that empty slots. Readers index it exactly
     * as before; only `sizeof` changed. */
    CBMCallArg *args;
    int loop_depth;           // enclosing loop nesting at the call site
    int branch_depth;         // enclosing branch nesting at the call site
    int start_line;           // 1-based source line of the call (for def range-match)
    uint32_t site_start_byte; // exact AST occurrence span; end > start when present
    uint32_t site_end_byte;   // exclusive byte offset in the source file
    /* JS family: 1 + the file's call index of make() in `const { f } = make(); f()`.
     * Zero for ordinary calls. Indices survive growth, compaction and spill. */
    int js_producer_call;
    int16_t arg_count;                   // captured arguments (<= CBM_MAX_CALL_ARGS)
    uint8_t source_origin : 2;           // CBMSourceOrigin; avoid a 4-byte Windows enum bitfield
    uint8_t call_form : 2;               // CBMCallForm: the kind of declaration the call's
                                         // syntax can name. Set for PHP and Rust; OTHER for every
                                         // other language. Shares the byte of source_origin.
    uint8_t typed_receiver : 1;          // Objective-C and Dart: the callee is `Type.method`, the
                                         // declared type of its receiver (typed_callee); the
                                         // resolver takes it only where Type owns the method.
    bool in_loop_body : 1;               // in the body of an enclosing loop. loop_depth also counts
                                         // a loop's header: f in `for x in f():` has loop_depth 1
                                         // and not this. Shares a byte to keep the record's size.
    bool is_method : 1;                  // method/member call with an UNRESOLVED receiver. Perl:
                                         // arrow/method call ($obj->m). TS/JS/TSX: member call
                                         // x.foo() whose receiver is not this/super. Python:
                                         // x.foo() where x is not self/cls/super() and is not
                                         // rooted in an imported name. Read by the weak-member
                                         // guard and by the pxc synthetic-carrier dedup key in
                                         // pass_lsp_cross.c. Default false.
    bool requires_lsp_resolution : 1;    // synthetic semantic candidate (for example an implicit
                                         // C++ operator). Never fall back to textual resolution.
    bool callee_is_locally_bound : 1;    // bare call foo() whose callee identifier is bound as a
                                         // parameter of an enclosing function, so it cannot be the
                                         // module-level foo. Python, and Dart: there set at the end
                                         // of the walk when a local binding (a parameter, local,
                                         // loop, pattern or catch variable, local function) hides
                                         // the name at the call. JS/TS/TSX/ArkTS: a parameter, or a
                                         // local whose initializer clearly makes a value (a call,
                                         // `new`, a literal; never an alias such as `const h = g`),
                                         // or an array-pattern element. Read by the
                                         // weak-local-binding guard (Python, JS family) and by the
                                         // site hook's Dart answers (site_bind.c). A JSX element:
                                         // its name, or the `Ns` of `<Ns.Part />`, is bound to no
                                         // component (js_note_component). Default false.
    bool receiver_is_amd_dependency : 1; // JS/TS member call x.foo() whose receiver root x is a
                                         // parameter the factory of an enclosing AMD
                                         // define([...], fn) / require([...], fn) binds to a
                                         // dependency (#1128). Not an import (no IMPORTS
                                         // edge): read by the same-module bound-receiver
                                         // guard. Default false.
    bool receiver_is_self_attribute : 1; // Python member call whose receiver is an attribute
                                         // chain rooted at self/cls but not self/cls itself
                                         // (self.compiler.apply_converters()). An object the
                                         // class owns, not a parameter: read by the weak-member
                                         // guard's unique-name exemption. Default false.
    bool has_trailing_closure : 1;
    bool args_truncated : 1;
    /* Go only: the call registers a gorilla/mux route whose facts were read
     * from the whole builder chain (`r.Path("/x").Methods("POST").Handler(h)`):
     * first_string_arg is its path, http_method its methods and the last
     * argument its handler. */
    bool mux_route : 1;
    /* Swift multi-trailing-closure capture (#2061). `has_trailing_closure`
     * stays the "there is at least one trailing closure" flag manual callers
     * and existing tests set; `trailing_closure_count` is the actual number
     * captured (0 => fall back to the bool, treated as one unlabelled closure).
     * `trailing_closure_labels[i]` is closure i's argument label from the
     * grammar's `lambda_literal (simple_identifier ':')*` sequence (NULL when
     * unlabelled; entry 0 is always unlabelled). More closures than
     * CBM_MAX_TRAILING_CLOSURES sets `trailing_closure_truncated`, and the
     * overload matcher then fails closed rather than guessing a partial set. */
    uint8_t trailing_closure_count : 7; /* <= CBM_MAX_TRAILING_CLOSURES */
    /* JS family only: the call is written `name()` and no scope around it binds
     * `name`: no parameter, local, import or destructured member. Default false. */
    bool js_callee_unbound : 1;
    bool trailing_closure_truncated : 1;
    /* Dart only (false for every other language): the record's name is no
     * callee written bare. Dart records a call for a selector that follows an
     * identifier, and the call is bare only when that selector is the
     * argument part (`helper()`, `helper<T>()`); after any other selector
     * (`file.value`, `x[0]`, `x!`) the record names the receiver. A `new`
     * expression, a call under a parse error and an identifier under a dot
     * shorthand are no bare call either. Read by the site hook's Dart answers
     * (site_bind.c). */
    bool callee_not_bare : 1;
    /* Only the corresponding file-local or import strategy may use this evidence. */
    bool js_local_target : 1;
    bool js_loader : 1;
    /* VB6 only: the callee was written with a type character (`Left$(s, 3)`,
     * `Time$`); callee_name holds it without one. Such a call names a String
     * function, never a Property or a scalar variable (the resolver's fit
     * check, cbm_registry_resolve_vb6_call). Default false. */
    bool vb6_type_char : 1;
    /* VB6 only: `.Member` inside `With obj ... End With` where obj is not Me:
     * obj's member, so never the caller's own class member (the own-class
     * step skips it; the name lookup answers as for any bare name). Default
     * false. */
    bool vb6_with_member : 1;
    /* Python only: the extractor rewrote `iris.cls("Pkg.Name").Method()`
     * (IRIS Embedded Python, #1260) to the callee `Pkg.Name.Method`. The
     * literal names the class, so an answer whose class that chain does not
     * name is a guess (cbm_pipeline_resolve_bound_call refuses it). The
     * callee's shape alone does not mark it: `module.func()`, `super().m()`
     * and `self.m()` are dotted with is_method false too. Default false. */
    bool python_iris_class_call : 1;
    /* Go only: NewClient(conn, service, method, ...) of go-kit's gRPC transport.
     * args[1] and args[2] are the names: `value` is the string a literal or a
     * constant of this file gives; without one, `expr` is `Name` or `pkg.Name`
     * and can only be a declaration of another file. Not set when a name is
     * anything else (a variable, a parameter, an expression). Default false. */
    bool go_kit_grpc_client : 1;
    /* Dart only (CBM_CALL_CLASS_UNKNOWN for every other language): the
     * class-like declaration around a call inside one of its members' bodies,
     * whatever node the call is later sourced to (a method, a local function
     * in it, a constructor's body): 1 + the index of its definition in this
     * file's defs, or CBM_CALL_CLASS_UNDEFINED inside one that has no
     * definition (an unnamed extension, an extension type).
     * CBM_CALL_CLASS_NONE outside any class-like declaration.
     * CBM_CALL_CLASS_UNKNOWN means no fact, never "no class", and covers two
     * cases: no fact was recorded (another language, a failed lookup), or one
     * was withheld, for a call in class-level code (a field initialiser, a
     * constructor's initialiser list or redirection, a parameter's default),
     * where the walk does not model what a name binds. Read by the site
     * hook's Dart answers (site_bind.c). */
    uint16_t enclosing_class;
    const char **trailing_closure_labels;
} CBMCall;

/* VB.NET member call (x.M(...) / Me.F.M(...)) whose receiver's DECLARED type
 * is known from the source: a Dim/As declaration, an As New or New-typed
 * initializer, a parameter, a class field or property, a
 * DirectCast/CType/TryCast receiver, or an unbound upper-case root
 * (String.Format, where the root IS the type). The simple type name is
 * recorded (List(Of T) -> List); the dotted form is not kept. Four markers
 * extend the plain type name: an EMPTY string marks a self-rooted chain
 * (Me.F.M(...)) whose member F the class does not declare; "<chain>T.M"
 * marks a receiver reached through one member hop of a typed root
 * (`o.Items.Add` with `Dim o As OrderColl`, `Application.Log.Add` with a
 * project class Application) — the resolver reads member M's declared type
 * from the graph; "<type>T" marks a bare upper-case root nothing in the
 * file binds (`Regex.Matches`) — a static call when T names a type, so no
 * <Extension()> candidate may answer, and when T is no project type but a
 * module global declared in another file, the global's declared type
 * answers instead; "<external>" marks a chain of two or more unread hops
 * (System.IO.File.Exists). All four refuse the weak name-only pick.
 *
 * Kept out of CBMCall so the record keeps main's packing (review #3402): a
 * sparse side array on the file result, one entry per call that carries the
 * evidence, in increasing call-index order. Read by the resolve paths in
 * pass_calls.c / pass_parallel.c through cbm_vb_call_receiver_type(). */
typedef struct {
    uint32_t call_index;       // index into the file result's calls
    const char *receiver_type; // the declared type or a marker above; never NULL
} CBMVbCallReceiver;

typedef struct {
    CBMVbCallReceiver *items;
    int count;
    int cap;
} CBMVbCallReceiverArray;

/* JS/TS: the folded URL of a call that names an imported constant, each such
 * constant as "{@NAME}" or "{@NAME.KEY}": `${base()}/${API.USER}` is
 * "{}/{@API.USER}" (#1147). The resolve passes fill it in once every file's
 * constants are known (cbm_url_fold_resolve_refs). In call-index order. */
typedef struct {
    uint32_t call_index; // index into the file result's calls
    const char *url;     // NULL when a local binding hides an imported name
} CBMCallUrlRef;

typedef struct {
    CBMCallUrlRef *items;
    int count;
    int cap;
} CBMCallUrlRefArray;

// Syntax-specific import kinds. PHP's `use function` / `use const` name
// namespace members and must never be mapped to a class file (#1186).
typedef enum {
    CBM_IMPORT_KIND_DEFAULT = 0, // module / class / namespace (language default)
    CBM_IMPORT_KIND_FUNCTION,    // PHP `use function A\b`
    CBM_IMPORT_KIND_CONST,       // PHP `use const A\B`
    CBM_IMPORT_KIND_TEMPLATE,    // CFML tag with a template attribute
    /* JS `const { m, n: c } = require('./x')` (flat, relative; #3406): one row per
     * name, CBMImport.member is the exported m or n; the module row is kept. */
    CBM_IMPORT_KIND_REQUIRE_MEMBER,
    CBM_IMPORT_KIND_HTML_URL, // HTML src/href attribute, not an inline JS import
} CBMImportKind;

typedef enum {
    CBM_REEXPORT_NONE = 0,
    CBM_REEXPORT_NAMED,
    CBM_REEXPORT_STAR,
    /* `export * as ns from './m'`: exports the one name `ns` (the module
     * object), so a barrel walk never follows it for other names. */
    CBM_REEXPORT_NAMESPACE,
} CBMReexportKind;

/* #3446: the name of the Function an anonymous `module.exports = function…` or
 * `= (…) => …` at the top of a JS/TS file defines. A call through a whole-module
 * `require` of that file binds it under any local name. It holds no `.`: a QN
 * segment never does, and whatever splits a QN at its dots (parent and owner
 * derivation, the UI tree) would otherwise see a `<module` container. */
#define CBM_CJS_EXPORTS_NAME "<module_exports>"

typedef struct {
    /* JS/TS: the statement binds no local name (side-effect `import './x'`,
     * re-export, bare `require('x').y`), so local_name is not a binding the
     * file can call through (#1128): the path's last segment, or for a
     * re-export (`reexport` below) the name it exports. Default false. */
    bool local_name_synthesized;
    /* Byte offset of the import statement in the source, recorded by the
     * spec-driven import parser (parse_spec_imports); 0 where no parser sets
     * it. Scope facts (CBMScopeEvent INCLUDE) find their row by it. Fills
     * padding: the struct does not grow. */
    uint32_t start_byte;
    const char *local_name;  // local alias or name
    const char *module_path; // resolved module path / QN
    const char *member;      // JS named import or flat require member: the exported name the
                             // local binds (`get` in `import { get as navigate } from "axios"`,
                             // `n` in `const { n: c } = require("./x")`); NULL otherwise
    bool is_default;         // ES default import (`import X from "Y"`), JS/TS only (#1916)
    bool type_checking_only; // Python: inside a module-level `if TYPE_CHECKING:` block --
                             // binds the name for annotations, never at runtime (#1277)
    bool function_scope;     // Python: inside a def body -- binds the name in that
                             // function's scope only, never in the module's (#2285)
    CBMImportKind kind;      // syntax-specific import kind, when needed for resolution
                             // (CBM_IMPORT_KIND_REQUIRE_MEMBER: bound at the call, not by name)
    /* The shared cross-file layer's view of the row (site_bind.h), in this
     * order so the three take 16 bytes (the struct grows from 40 to 56). */
    /* OPEN: the names it does not bring (Scala `{A => _, _}`), hidden_count
     * of them; NULL when none. */
    const char **hidden;
    int hidden_count;
    /* What the row makes visible (CBM_VIS_*; 0: the language's default, as
     * before). Scala: an OPEN row's module_path is the prefix whose members
     * it brings, NAMED binds local_name to module_path. */
    uint8_t vis;
    /* CBMReexportKind: ES `export {a as b} from` or `export * from`; NONE
     * otherwise. Fills padding: the struct does not grow. */
    uint8_t reexport;
    bool angled; // C family: written `<x.h>`, so no file beside the includer is meant first
} CBMImport;

/* CBMImport.vis */
enum {
    CBM_VIS_DEFAULT = 0,
    CBM_VIS_OPEN = 1,  /* every member of module_path but `hidden` */
    CBM_VIS_NAMED = 2, /* local_name is module_path */
};

/* True when an import binds its local name in the importing file. An ES
 * re-export (`export { x } from './m'`, `export * from './m'`) binds nothing
 * there: `x` is exported, not in scope. */
static inline bool cbm_import_binds_local(const CBMImport *imp) {
    return imp && imp->reexport == CBM_REEXPORT_NONE;
}

/* True when an import binds its local name in the module scope at runtime. A
 * Python import under `if TYPE_CHECKING:` exists for annotations only: a call
 * through that name cannot happen. A Python import inside a def binds a local
 * of that function only: a call elsewhere in the file never goes through it.
 * Either way no file-wide CALLS import map may bind it (an import_map edge
 * through it would be fabricated by construction). A re-export binds no local
 * name at all. THE one rule every CALLS import-map builder applies; the
 * Python LSP binds both where they stand. */
static inline bool cbm_import_binds_runtime_name(const CBMImport *imp) {
    return cbm_import_binds_local(imp) && !imp->type_checking_only && !imp->function_scope;
}

/* Content-only ordered Python namespace facts; no resolved target identities.
 * The version travels in the lsp_surface "py" payload, and a stored payload of
 * another version does not decode: an incremental run then re-extracts in full,
 * so stored facts of an older extraction never mix with fresh ones.
 * 2: string-literal statements are no effect; `from __future__` imports bind.
 * 3: CBM_PY_NS_SETTLED. Without the flag a version-2 fact says nothing about
 * the name, a version-3 fact says that something may change it.
 * The reason CBM_PY_NS_REASON_IMPORT came without a new number: the facts are
 * read only inside the lsp_surface envelope, whose version is checked first,
 * and the same change moved that envelope to version 7, so no surface written
 * without that reason is ever read. A change to the facts that does not move
 * the envelope must move this number. */
#define CBM_PY_NAMESPACE_FACTS_VERSION 3u

typedef enum {
    CBM_PY_NS_NOT_CAPTURED = 0,
    CBM_PY_NS_NOT_APPLICABLE = 1,
    CBM_PY_NS_COMPLETE = 2,
    CBM_PY_NS_INCOMPLETE = 3
} CBMPyNamespaceStatus;
typedef enum {
    CBM_PY_NS_FAILURE_NONE = 0,
    CBM_PY_NS_FAILURE_INVALID_INPUT = 1,
    CBM_PY_NS_FAILURE_ALLOCATION = 2,
    CBM_PY_NS_FAILURE_LIMIT = 3
} CBMPyNamespaceFailure;
typedef enum {
    CBM_PY_NS_OWN_DEF = 1,
    CBM_PY_NS_IMPORT_MODULE = 2,
    CBM_PY_NS_IMPORT_NAME = 3,
    CBM_PY_NS_IMPORT_STAR = 4,
    CBM_PY_NS_SHADOW = 5,
    CBM_PY_NS_DELETE = 6,
    CBM_PY_NS_UNKNOWN = 7,
    CBM_PY_NS_ALL_SET = 8,
    CBM_PY_NS_ALL_APPEND = 9,
    CBM_PY_NS_ALL_UNKNOWN = 10,
    CBM_PY_NS_ALL_DELETE = 11
} CBMPyNamespaceFactKind;
typedef enum {
    CBM_PY_NS_DEF_NONE = 0,
    CBM_PY_NS_DEF_FUNCTION = 1,
    CBM_PY_NS_DEF_CLASS = 2
} CBMPyNamespaceDefKind;
typedef enum {
    CBM_PY_NS_SEQUENCE_NONE = 0,
    CBM_PY_NS_SEQUENCE_LIST = 1,
    CBM_PY_NS_SEQUENCE_TUPLE = 2
} CBMPyNamespaceSequenceKind;
typedef enum {
    CBM_PY_NS_REASON_NONE = 0,
    CBM_PY_NS_REASON_VALUE = 1,
    CBM_PY_NS_REASON_DECORATED = 2,
    CBM_PY_NS_REASON_UNPROVEN_CLASS = 3,
    CBM_PY_NS_REASON_COMPOUND = 4,
    CBM_PY_NS_REASON_EFFECT = 5,
    CBM_PY_NS_REASON_UNSUPPORTED = 6,
    CBM_PY_NS_REASON_PARSE = 7,
    /* An import statement the facts reject (a non-ASCII identifier in it, or
     * whitespace inside a dotted or relative path): an UNKNOWN like any other
     * unsupported statement, whose import list entries have no import fact. */
    CBM_PY_NS_REASON_IMPORT = 8
} CBMPyNamespaceUnknownReason;
/* The flags of a fact. BINDS_ROOT: an IMPORT_MODULE without an alias.
 * SETTLED, on an IMPORT_NAME, an IMPORT_STAR, an ALL_SET or an ALL_APPEND: an
 * UNKNOWN after it does not touch it. No other place of the module binds the
 * name, and none can write the module's namespace without naming the target
 * (extract_imports.c, "Imports that keep their name", lists what counts). The
 * module's first IMPORT_STAR then lists in `names` what the module also binds in
 * another way, for all of them.
 * Set only in a module where an UNKNOWN follows an import or __all__. */
enum { CBM_PY_NS_IMPORT_BINDS_ROOT = 1u << 0, CBM_PY_NS_SETTLED = 1u << 1 };

typedef struct {
    CBMPyNamespaceFactKind kind;
    CBMPyNamespaceDefKind def_kind;
    CBMPyNamespaceSequenceKind sequence_kind;
    CBMPyNamespaceUnknownReason reason;
    uint32_t flags;
    uint32_t relative_level;
    const char *local_name;
    const char *module_name;
    const char *member_name;
    const char **names;
    int name_count;
} CBMPyNamespaceFact;
typedef struct {
    uint32_t version;
    CBMLanguage language;
    CBMPyNamespaceStatus status;
    CBMPyNamespaceFailure failure;
    CBMPyNamespaceFact *items;
    int count;
    int cap;
} CBMPyNamespaceFacts;

typedef enum {
    CBM_USAGE_VALUE = 0,
    CBM_USAGE_CALL_REFERENCE,
} CBMUsageKind;

/* VB.NET member-access evidence of a usage or read/write record (review
 * #3402): the receiver's source text (`x` in `x.Count`, `RMHomeConst` in
 * `RMHomeConst.ADD`) and its declared type when the file states it (the same
 * evidence the call side array carries: cbm_vb_access_receiver_type).
 * Recorded because a member name alone must never bind a Field by short name
 * — only a receiver that names the candidate's owner may — and a typed
 * receiver lets the resolve passes bind the Field the receiver's type owns
 * (`npu.ChildDevices` with `Dim npu As X`). */
typedef struct {
    const char *receiver;      // receiver source text; NULL when not a member half
    const char *receiver_type; // receiver's declared type or a marker ("<chain>T.M",
                               // "<external>", "<type>T", "<untyped>"); NULL when unknown
} CBMVbMemberRef;

/* Sparse per-file side arrays hold the member evidence, one entry per
 * usage/read-write record that carries it, in increasing record-index order
 * (the same shape as CBMVbCallReceiver for calls): CBMUsage and CBMReadWrite
 * keep main's packing, and languages other than VB.NET pay nothing. Read by
 * the resolve passes through cbm_vb_usage_member() / cbm_vb_rw_member(). */
typedef struct {
    uint32_t usage_index; // index into the file result's usages
    CBMVbMemberRef ref;
} CBMVbUsageMember;

typedef struct {
    CBMVbUsageMember *items;
    int count;
    int cap;
} CBMVbUsageMemberArray;

typedef struct {
    uint32_t rw_index; // index into the file result's rw
    CBMVbMemberRef ref;
} CBMVbRwMember;

typedef struct {
    CBMVbRwMember *items;
    int count;
    int cap;
} CBMVbRwMemberArray;

/* TypeScript: the types an object literal is written with (extract_literals.c). Its
 * members override the methods of these types; the literal is no class, and no INHERITS
 * or IMPLEMENTS edge comes from it. */
typedef enum {
    CBM_LITERAL_TYPE_OF_FILE = 0,
    CBM_LITERAL_TYPE_IMPORTED,
    CBM_LITERAL_TYPE_OF_PAGE, // a page with script blocks: either one, by another block
} CBMLiteralTypeFrom;

typedef struct {
    const char *name; // an import as written, a type of the file with its namespaces
    uint32_t line;    // of a type declared in a function or a block, else 0
    CBMLiteralTypeFrom from;
    int filter; // 1 + index of the innermost Omit or Pick around it, 0: none
} CBMLiteralType;

typedef struct {
    const char **keys; // NULL-terminated
    int outer;         // the filter around this one, as CBMLiteralType.filter
    bool pick;         // only the keys stay (Pick), not all others (Omit)
} CBMLiteralFilter;

typedef struct {
    CBMLiteralType *types;
    CBMLiteralFilter *filters;
    int type_count;
    int filter_count;
} CBMTypedLiteral;

typedef struct {
    CBMTypedLiteral *items;
    int count;
    int cap;
} CBMTypedLiteralArray;

/* Java: the class whose field `this.x`, `super.x`, `T.this.x` or `T.x` names, as
 * seen from the definition that makes the reference. No local hides such an x. */
typedef enum {
    CBM_JAVA_OWNER_NONE = 0, /* a bare name, or the member of an object */
    CBM_JAVA_OWNER_THIS = 1, /* the class around; one more for each class further out */
    CBM_JAVA_OWNER_FARTHEST = 5,
    CBM_JAVA_OWNER_SUPER = 6,  /* what the class around inherits */
    CBM_JAVA_OWNER_UNKNOWN = 7 /* an anonymous or a local class: no node of the graph, but
                                * what it inherits may have one */
} CBMJavaOwner;

typedef struct {
    const char *ref_name;          // referenced identifier
    const char *enclosing_func_qn; // QN of enclosing function (or module QN)
    /* Fixed-width fields grouped so the record packs tight (the Go corpus
     * holds 4.68M of these; VB member evidence lives in the file result's
     * vb_usage_members side array). Field meanings unchanged. */
    uint32_t lexical_scope_id; // extraction-local scope instance; never graph identity
    uint32_t site_start_byte;  // exact reference-token span; end > start when present
    uint32_t site_end_byte;    // exclusive byte offset in the source file
    /* The bit-fields are all declared unsigned so they share one allocation
     * unit: a type change (enum, bool) starts a new unit under the Windows
     * ABI and grows the record past its 32-byte pin (test_extraction.c
     * asserts the packing). kind holds CBMUsageKind, source_origin holds
     * CBMSourceOrigin. */
    unsigned kind : 8;          // CBMUsageKind: ordinary USAGE or explicit callable reference
    unsigned source_origin : 8; // CBMSourceOrigin: raw source or C-family preprocessed buffer
    unsigned may_be_call_reference : 1; // syntactic candidate; exact LSP proof may upgrade its edge
    unsigned
        semantic_reference_blocked : 1; // lexical evidence blocks only unproven textual fallback
    unsigned semantic_reference_local_shadow : 1; // blocker belongs to a non-module lexical scope
    unsigned is_member_access : 1; // token is the member half of a selector/attribute
                                   // (Go x.f — field_identifier). The extractor strips
                                   // the receiver, so this is the only surviving record
                                   // of selector shape (#1962). Java: only the field half of
                                   // `this.x` and its like (java_owner). Default false.
    unsigned of_other_type : 1;    // Java and Kotlin, `X.f`: f is a member of the type X, which
                                   // is none of the classes around the reference
    unsigned java_owner : 3;       // Java: whose x `this.x` and its like name (CBMJavaOwner)
    unsigned element_name : 1;     // JS/TS, `<App />`: no use when the resolver calls App there
} CBMUsage;

typedef struct {
    const char *exception_name;    // exception class/type name
    const char *enclosing_func_qn; // QN of enclosing function
} CBMThrow;

/* The strategy of a field-owner row for `A::x`, a member named through its class. */
#define CBM_LSP_STRATEGY_SCOPED_FIELD "lsp_scoped_field"

typedef struct {
    const char *var_name;          // variable name
    const char *enclosing_func_qn; // QN of enclosing function
    /* The bit-fields and the origin share four bytes: the record packs tight, as
     * CBMUsage does. */
    bool is_write : 1;         // true = write, false = read
    bool is_member_access : 1; // var_name is the field half of a selector/member LHS
                               // (`t.err = x` → "err"); the receiver is stripped here,
                               // so this is the only record of selector shape (#1962)
    bool local_shadow : 1;     // VB6, Java: a local or parameter of the enclosing
                               // procedure binds var_name here (`Dim FontName`), so
                               // the write names no module member. Default false.
    bool of_other_type : 1;    // Java and Kotlin: as CBMUsage.of_other_type
    uint8_t java_owner : 3;    // Java: as CBMUsage.java_owner
    uint8_t source_origin;     // CBMSourceOrigin: as CBMUsage.source_origin
    uint32_t site_start_byte;  // the written name's start byte; 0 when not recorded
} CBMReadWrite;

typedef struct {
    const char *type_name;         // referenced type/class name
    const char *enclosing_func_qn; // QN of enclosing function
} CBMTypeRef;

typedef struct {
    const char *env_key;           // environment variable key
    const char *enclosing_func_qn; // QN of enclosing function
} CBMEnvAccess;

typedef struct {
    const char *var_name;          // variable being assigned
    const char *type_name;         // declared type or RHS constructor type
    const char *enclosing_func_qn; // enclosing function, class, or module QN
    uint32_t value_start_byte;     // Swift call initializer span; type_name may be unknown
    uint32_t value_end_byte;       // exclusive; zero when no initializer call was recorded
    uint32_t decl_end_byte;        // Swift: the binding is in scope from the end of its
    uint32_t scope_end_byte;       // declaration to the end of its block; zero = unknown
    bool constructed;              // Swift: type_name is the type the initializer call
                                   // constructs (`Foo(...)`), not an annotation or parameter
} CBMTypeAssign;

// String reference: URL, config key, or async target found in source.
// Extracted from string literals during AST walk.
typedef enum {
    CBM_STRREF_URL = 0,    // REST path or full URL
    CBM_STRREF_CONFIG = 1, // config file path or env var key
} CBMStringRefKind;

typedef struct {
    const char *value;             // the string literal content
    const char *enclosing_func_qn; // QN of enclosing function
    const char *key_path;          // dotted key path from YAML/JSON nesting (NULL if flat)
    CBMStringRefKind kind;         // URL, CONFIG
} CBMStringRef;

/* Infrastructure binding: topic/queue → endpoint URL.
 * Extracted from YAML/HCL/JSON subscription/scheduler configs.
 * Used by pass_route_nodes to connect async Route nodes to handler services. */
typedef struct {
    const char *source_name; // topic, queue, or schedule name
    const char *target_url;  // push_endpoint, uri, or http_target URL
    const char *broker;      // "pubsub", "cloud_tasks", "cloud_scheduler", "sqs", "kafka"
} CBMInfraBinding;

/* Pub/sub channel participation.  One record per emit() or on()/addListener()
 * call detected in source — the receiver (e.g. Socket.IO client, EventEmitter
 * instance) is intentionally NOT identified; matching is by channel_name
 * across files, which captures the common pattern of one logical bus per
 * service.  Transport disambiguates Socket.IO vs EventEmitter vs future
 * detectors (Kafka, Cloud Pub/Sub, etc.). */
typedef enum {
    CBM_CHANNEL_EMIT = 0,
    CBM_CHANNEL_LISTEN = 1,
} CBMChannelDirection;

typedef struct {
    const char *channel_name;      // literal channel name (e.g. "user.created")
    const char *transport;         // "socketio", "event_emitter", ...
    const char *enclosing_func_qn; // QN of the function containing the emit/on call
    CBMChannelDirection direction;
} CBMChannel;

/* Python: one annotated instance field of a class -- `x: T` or `x: T = v` in
 * the class body, `self.x: T = v` in __init__, or `self.x = p` where `p` is an
 * annotated __init__ parameter. Not a graph node: it only carries the field's
 * declared type to the cross-file LSP, so `obj.x.m()` on a class imported
 * from another file can be typed (#1277). */
typedef struct {
    const char *class_qn;   // QN of the owning class
    const char *field_name; // attribute name
    const char *type_text;  // raw annotation text, resolved later per file
} CBMFieldType;

// Rust: impl Trait for Struct
typedef struct {
    const char *trait_name;  // trait name (raw text)
    const char *struct_name; // struct/type name (raw text)
    /* Exact extracted QN of the implementing type.  Unlike struct_name this
     * does not need a later leaf-name guess, and the relation exists even for
     * an empty `impl Trait for Type {}` block. */
    const char *struct_qn;
} CBMImplTrait;

typedef enum {
    CBM_RESOLVED_INVOCATION = 0,
    CBM_RESOLVED_CALL_REFERENCE,
    /* C-family member access `a.b` / `a->b`: callee_qn is the Field `b` of the
     * type of `a`. One row per (caller, field), not per occurrence, and no site
     * span: the join is by enclosing function and member name. */
    CBM_RESOLVED_FIELD_REFERENCE,
} CBMResolvedKind;

/* Strategy of a row whose callee_qn is a method of a Python gRPC client,
 * "...cart_pb2_grpc.CartServiceStub.GetCart". No node has that QN: the row
 * becomes a GRPC_CALLS edge (cbm_pipeline_emit_grpc_stub). */
#define CBM_LSP_GRPC_STUB "lsp_grpc_stub"

// LSP-resolved invocation/reference: high-confidence type-aware resolution.
typedef struct {
    const char *caller_qn;         // enclosing function QN
    const char *callee_qn;         // resolved target QN (fully qualified)
    const char *strategy;          // "lsp_type_dispatch", "lsp_direct", etc.
    float confidence;              // 0.90-0.95
    const char *reason;            // diagnostic label for unresolved calls (NULL if resolved)
    CBMResolvedKind kind;          // invocation (CALLS) or explicit callable reference
    uint32_t site_start_byte;      // exact source occurrence; end > start when present
    uint32_t site_end_byte;        // exclusive byte offset in the source file
    CBMSourceOrigin source_origin; // raw source or C-family preprocessed buffer
    /* Callable identity (#2061): the resolved overload's signature suffix,
     * appended to callee_qn when the edge is written; NULL = none (always,
     * until a language enables its callable_identity mode). */
    const char *callee_sig;
    /* Go, an unresolved method call: the receiver is a pointer, so its type is
     * no interface (Go has no method call through a pointer to one). */
    bool pointer_receiver;
} CBMResolvedCall;

typedef struct {
    CBMResolvedCall *items;
    int count;
    int cap;
} CBMResolvedCallArray;

/* Refinement status: existing parser/no-op exits are separate from these
 * explicit evaluator failures. The caller retains prior completed output. */
typedef enum {
    CBM_LSP_COMPLETE = 0,
    CBM_LSP_MEMO_FAILED,
    CBM_LSP_DEPTH_EXCEEDED,
    CBM_LSP_SCOPE_FAILED,
} CBMLSPStatus;

// Growable arrays used during extraction.
typedef struct {
    CBMDefinition *items;
    int count;
    int cap;
} CBMDefArray;

typedef struct {
    CBMCall *items;
    int count;
    int cap;
} CBMCallArray;

typedef struct {
    CBMImport *items;
    int count;
    int cap;
} CBMImportArray;

/* Scope facts (extract_scope.c): what one file defines and includes, in
 * source order, for the languages with a scope row. A pure function of the
 * file's bytes; empty for every other language. The values are those of the
 * parked include-scope branch; the gaps are its ordered-row kinds (shell,
 * Make), which keep their numbers when they come. */
typedef enum {
    CBM_SCOPE_DEF = 1,     /* result->defs[index] is defined here */
    CBM_SCOPE_INCLUDE = 2, /* result->imports[index] takes effect after `pos` */
    CBM_SCOPE_ASSIGN = 3,  /* `name` is defined here by a form the graph has no node for */
    /* bytes [index, pos) are a qualified type reference written as `name`,
     * qualifier included ("google.protobuf.Empty", ".a.B"): a usage site of
     * the reference carries only its last identifier */
    CBM_SCOPE_QREF = 5,
    /* a parse the facts cannot trust: what is found past it is not proven */
    CBM_SCOPE_OPAQUE = 8,
    /* the file's package is `name` (Scala: the chain of its leading clauses) */
    CBM_SCOPE_PACKAGE = 9,
    /* bytes [index, pos) are the body of the definition whose full name is
     * `name` (Scala templates); flags OBJECT, PARENTS */
    CBM_SCOPE_BODY = 10,
    /* bytes [index, pos) bind `name` (NULL: any name) in a scope the shared
     * layer does not read: a parameter, a local definition, a pattern, an
     * import inside a body */
    CBM_SCOPE_SHADOW = 11,
    /* bytes [index, pos) are the type a `new` expression names (Scala): a call
     * there constructs, so a type definition is its target */
    CBM_SCOPE_NEW = 12,
    /* a written parent of the template whose full name is `qual` (Scala:
     * extends, with, a self type, the type of an anonymous `new T {..}`):
     * `name` as written without type arguments, NULL when it is no plain type
     * path (a refinement, a type parameter, a function type) or a body import
     * before the template may bind it; `pos` is the template's start byte;
     * flags OBJECT (the template is an object) and STATIC (it is a member of
     * an object or of the package) */
    CBM_SCOPE_PARENT = 13,
    /* a member of the template whose full name is `qual` that no DEF or
     * ASSIGN event carries (Scala: a class parameter, a case class's copy), or
     * with `name` NULL: its members are not read whole (a pattern definition,
     * an extension); flags as PARENT's */
    CBM_SCOPE_MEMBER = 14,
    /* the access of the definition whose full name is `qual`, at its DEF or
     * ASSIGN event's position, when it is not public (Scala): `name` is the
     * full name of the package or template inside which it is visible, NULL
     * for a qualifier the facts cannot place; flags CBM_SCOPE_ACC_* */
    CBM_SCOPE_ACCESS = 15,
} CBMScopeEventKind;

/* ACCESS flags (Scala); bit 5 stays CBM_SCOPE_CONDITIONAL's. */
enum {
    CBM_SCOPE_ACC_PRIVATE = 1u << 0,   /* private: not inherited */
    CBM_SCOPE_ACC_PROTECTED = 1u << 1, /* protected: inherited */
    CBM_SCOPE_ACC_THIS = 1u << 2,      /* [this]: the owner itself, not its companion */
    CBM_SCOPE_ACC_QUALIFIED = 1u << 3, /* [X]: visible inside X, the template or package `name` */
    CBM_SCOPE_ACC_PACKAGE = 1u << 4,   /* `name` is a package (else a template) */
    CBM_SCOPE_ACC_OBJECT = 1u << 6,    /* the template `name` is an object */
};

enum {
    /* DEF/ASSIGN: a member of a package or of an object, reachable by its
     * full name (Scala); without it a member of a class or trait */
    CBM_SCOPE_STATIC = 1u << 0,
    /* DEF/BODY: the definition is an object (or a package object) */
    CBM_SCOPE_OBJECT = 1u << 1,
    /* BODY: the template names a supertype (members may be inherited) */
    CBM_SCOPE_PARENTS = 1u << 2,
    CBM_SCOPE_REEXPORT = 1u << 4, /* INCLUDE: its names reach this file's includers */
    /* inside a parse error: may or may not hold where a later name is used */
    CBM_SCOPE_CONDITIONAL = 1u << 5,
    /* QREF: on the way out, the first component names a symbol that is no
     * type (Protobuf: a method of the enclosing service, a service of the
     * file): protoc resolves the reference to it and rejects the file */
    CBM_SCOPE_NOT_A_TYPE = 1u << 6,
    /* DEF/ASSIGN: a class, trait, object or enum (Scala): what a parent may
     * name */
    CBM_SCOPE_TEMPLATE = 1u << 7,
    /* INCLUDE of a symbol-import row (Scala; `name` is a named import's local
     * name, NULL for a wildcard): which names it binds is not read (a given
     * import) */
    CBM_SCOPE_IMPORT_GIVEN = 1u << 0,
    /* INCLUDE of a symbol-import row: a wildcard that hides some names */
    CBM_SCOPE_IMPORT_HIDES = 1u << 1,
    /* DEF/ASSIGN: a type (a type alias, a trait, a class without a case
     * companion): no term, so no target of a call but a `new` one (Scala) */
    CBM_SCOPE_TYPE = 1u << 3,
};

typedef struct {
    const char *name; /* defined name, or QREF's text; NULL for INCLUDE and OPAQUE */
    /* DEF: the full name where the row has packages or nesting (Protobuf:
     * package, enclosing messages, name: "a.b.Outer.Inner"). INCLUDE: the
     * importing file's package ("" when none), which its references are
     * relative to. QREF: the innermost scope around the reference, its first
     * scope to search (Protobuf: the enclosing message's full name, or the
     * file's package outside any message); NULL when it is unknown. NULL
     * elsewhere. */
    const char *qual;
    uint32_t pos;  /* byte offset after which the event is in effect */
    int32_t index; /* into defs (DEF) or imports (INCLUDE); QREF: start byte; else -1 */
    uint8_t kind;  /* CBMScopeEventKind */
    uint8_t flags; /* CBM_SCOPE_* */
} CBMScopeEvent;

typedef struct {
    CBMScopeEvent *items;
    int count;
    int cap;
} CBMScopeEventArray;

typedef struct {
    CBMUsage *items;
    int count;
    int cap;
} CBMUsageArray;

typedef struct {
    CBMThrow *items;
    int count;
    int cap;
} CBMThrowArray;

typedef struct {
    CBMReadWrite *items;
    int count;
    int cap;
} CBMRWArray;

typedef struct {
    CBMTypeRef *items;
    int count;
    int cap;
} CBMTypeRefArray;

typedef struct {
    CBMEnvAccess *items;
    int count;
    int cap;
} CBMEnvAccessArray;

typedef struct {
    CBMTypeAssign *items;
    int count;
    int cap;
} CBMTypeAssignArray;

typedef struct {
    CBMStringRef *items;
    int count;
    int cap;
} CBMStringRefArray;

typedef struct {
    CBMInfraBinding *items;
    int count;
    int cap;
} CBMInfraBindingArray;

/* A fact a Kubernetes manifest states about other objects (extract_k8s.c),
 * resolved by the K8s pass against the objects of the source's bundle.
 *   CBM_K8S_FACT_REF: object def_index names a kind/ns/name object at a
 *     reference path (via), drawn as edge (USAGE, INFRA_MAPS, DEPENDS_ON or
 *     CONNECTS_TO); ns NULL = the source's own namespace. A CONNECTS_TO
 *     reference (via "env") is the Service the value of environment variable
 *     `key` of container `container` addresses -- the value is not kept.
 *   CBM_K8S_FACT_CRD: the CRD def_index declares kind `kind` in group `name`.
 *   CBM_K8S_FACT_DEPLOY: object def_index (a Flux Kustomization, an Argo
 *     Application) deploys the repository directory `name` into namespace
 *     `ns` (NULL: the objects' own); via "flux" / "argo". via "kustomize"
 *     (def_index -1: the kustomization itself): a `helmCharts` entry
 *     inflates chart `name` of repository `url` at `version` as release
 *     `release` into namespace `ns`, with values file `path`.
 *   CBM_K8S_FACT_ROUTE: object def_index (an Ingress, an HTTPRoute) exposes
 *     `route` ("<host or *><path>") and sends it to the kind/ns/name backend
 *     (name NULL: none); via "ingress" / "httproute".
 *   CBM_K8S_FACT_SOURCE: object def_index (a Flux OCIRepository) fetches
 *     from the URL `name`; a HelmRelease whose chartRef names it deploys the
 *     chart there.
 *   CBM_K8S_FACT_IMAGE: object def_index runs its container `container`
 *     (NULL: unnamed) from image `name` (a literal reference, or a Helm
 *     template's placeholder `<...>`, which names none); via "container";
 *     `line` the image's line, start_line / end_line the container's.
 *   CBM_K8S_FACT_ENV: object def_index sets environment variable `name` in
 *     its container `container` (NULL: unnamed) at `line`; via = where the
 *     value comes from ("value", or the valueFrom kind) -- never the value.
 *   CBM_K8S_FACT_PATCH: a kustomization's `patches` entry at `line` patches
 *     the objects of its build named by kind / group / version / name / ns
 *     (any NULL: any) -- its `target`, else an inline patch document's own
 *     kind / group / name / ns; `path` is
 *     the patch file (as written, relative to the kustomization), NULL for an
 *     inline patch. kind and name both NULL: the patch file's documents name
 *     them. def_index -1: the kustomization itself is the source.
 *   CBM_K8S_FACT_FILE: a kustomization reads the file `path` (as written,
 *     relative to the kustomization) at `line`, named by `via`: an entry of a
 *     configMapGenerator's or secretGenerator's `files` (the path after
 *     `key=`), `envs` or `env`, or of `configurations`. The file is input to
 *     the build, not a member of it. def_index -1: the kustomization itself
 *     is the source. */
typedef enum {
    CBM_K8S_FACT_REF = 0,
    CBM_K8S_FACT_CRD,
    CBM_K8S_FACT_DEPLOY,
    CBM_K8S_FACT_ROUTE,
    CBM_K8S_FACT_SOURCE,
    CBM_K8S_FACT_IMAGE,
    CBM_K8S_FACT_ENV,
    CBM_K8S_FACT_PATCH,
    CBM_K8S_FACT_FILE
} CBMK8sFactKind;
typedef struct {
    CBMK8sFactKind fact;
    int def_index;
    const char *kind;
    const char *ns;
    const char *name;
    const char *via;
    const char *edge;
    const char *route;
    const char *container;
    const char *key;      /* CONNECTS_TO: the environment variable addressing it */
    const char *group;    /* PATCH: the API group named ("core"), NULL: any */
    const char *version;  /* PATCH: the API version named, NULL: any */
    const char *path;     /* PATCH: the patch file, NULL: inline */
    const char *selector; /* PATCH: the target's labelSelector, NULL: none */
    const char *url;      /* DEPLOY (kustomize): the chart repository */
    const char *release;  /* DEPLOY (kustomize): the release name */
    int line;
    int start_line; /* IMAGE: the container mapping's first line */
    int end_line;   /* IMAGE: its last line */
} CBMK8sFact;

typedef struct {
    CBMK8sFact *items;
    int count;
    int cap;
} CBMK8sFactArray;

typedef struct {
    CBMImplTrait *items;
    int count;
    int cap;
} CBMImplTraitArray;

typedef struct {
    CBMChannel *items;
    int count;
    int cap;
} CBMChannelArray;

/* One arrow of a diagram (diagram.c): from one DiagramElement definition of
 * the file to another, written as a DIAGRAM_ARROW edge. */
typedef struct {
    const char *from_qn;
    const char *to_qn;
    const char *label; /* the arrow's text, NULL for none */
    const char *style; /* what the arrow means as its format writes it: "flow",
                        * "message", "inherits", "composition", ... */
    uint32_t line;
} CBMDiagramArrow;

typedef struct {
    CBMDiagramArrow *items;
    int count;
    int cap;
} CBMDiagramArrowArray;

typedef struct {
    CBMFieldType *items;
    int count;
    int cap;
} CBMFieldTypeArray;

/* One reference found in a definition's complete doc comment, or in the file's
 * own doc (doclink.h has the syntax table and the per-language parsers).
 * Resolution happens later, per file, in the pipeline
 * (src/pipeline/doc_links.c). */
typedef struct {
    const char *source_qn; // QN of the documented definition (the edge source);
                           // for a file-level reference the file's module QN
    const char *raw;       // the reference as written, markup entities decoded
    uint32_t line;         // 1-based source line of the reference
    uint32_t def_line;     // 1-based start line of the documented definition
    uint16_t syntax;       // CBMDocLinkSyntax (doclink.h)
    uint16_t flags;        // CBM_DOCLINK_FLAG_* (doclink.h); set by the driver
} CBMDocLink;

typedef struct {
    CBMDocLink *items;
    int count;
    int cap;
    /* Memory ran out while this file's doc-link data was extracted (a token,
     * a reference value, a doc text or the scope blob was lost): the
     * resolving half fails the layer instead of publishing a silently
     * incomplete graph. */
    bool failed;
} CBMDocLinkArray;

/* C++: a definition that got back a namespace the raw parse lost (#3335).
 * `cached_tree` still lacks it, so the cross-file C-LSP, which walks that tree,
 * reads the scope of lines [start_line, end_line] here. */
typedef struct {
    const char *from; /* the QN the raw tree gives it */
    const char *to;   /* its QN in `defs` */
    uint32_t start_line;
    uint32_t end_line;
} CBMScopeMove;

/* Ordered by line; no two entries overlap. */
typedef struct {
    CBMScopeMove *items;
    int count;
} CBMScopeMoveArray;

// Full extraction result for one file.
typedef struct CBMFileResult {
    CBMArena arena; // owns local memory; composites may also retain child arenas below

    uint64_t markdown_collection_steps; // collector cursor moves/node visits, not parser internals
    uint64_t markdown_name_checks;      // heading-name lookup/group checks, excluding sorting
    CBMDefArray defs;
    CBMCallArray calls;
    CBMVbCallReceiverArray vb_call_receivers; // VB.NET only; keyed by calls index
    CBMCallUrlRefArray call_url_refs;         // JS/TS only; keyed by calls index
    CBMVbUsageMemberArray vb_usage_members;   // VB.NET only; keyed by usages index
    CBMVbRwMemberArray vb_rw_members;         // VB.NET only; keyed by rw index
    CBMTypedLiteralArray typed_literals;      // TS only; CBMDefinition.typed_literal
    CBMImportArray imports;
    CBMPyNamespaceFacts py_namespace;
    CBMUsageArray usages;
    CBMThrowArray throws;
    CBMRWArray rw;
    CBMTypeRefArray type_refs;
    CBMEnvAccessArray env_accesses;
    CBMTypeAssignArray type_assigns;
    CBMImplTraitArray impl_traits;       // Rust: impl Trait for Struct pairs
    CBMResolvedCallArray resolved_calls; // LSP-resolved invocations/references (high confidence)
    CBMStringRefArray string_refs;       // URL/config string literals from AST
    CBMInfraBindingArray infra_bindings; // topic→URL pairs from IaC configs
    CBMK8sFactArray k8s_facts;           // Kubernetes references and CRD declarations
    CBMChannelArray channels;            // Socket.IO / EventEmitter pub/sub participation
    CBMDiagramArrowArray diagram_arrows; // arrows between the file's DiagramElement defs
    CBMFieldTypeArray field_types;       // Python: annotated instance fields (#1277)

    const char *module_qn;      // module qualified name
    const char *namespace_name; // declared namespace/package (Java/Kotlin/C#/PHP), NULL if none
    const char **exports;       // NULL-terminated (NULL if none)
    const char **constants;     // NULL-terminated (NULL if none)
    const char **global_vars;   // NULL-terminated (NULL if none)
    const char **macros;        // NULL-terminated, C/C++ only (NULL if none)
    /* C, C++, CUDA: the repository files the preprocessed pass's #include
     * lookup read (repository-relative, sorted, NULL-terminated; NULL if none).
     * The file's graph depends on their bytes as well as its own, so an
     * incremental refresh re-extracts the file when one of them changes. */
    const char **included_files;
    /* C++, CUDA: the dotted paths of the namespaces the file opens, separated
     * by spaces (`namespace a::b {}` opens `a` and `a.b`); NULL if none. A file
     * that defines `ns::f` need not open `ns` itself: the pipeline reads the
     * paths of the files it includes to tell such a function from a method
     * (#3474). */
    const char *cpp_namespaces;
    /* C#: the namespaces and aliases the file's using directives give, '|'-joined, each as
     * CBMLSPDef.usings holds it; NULL if none. */
    const char *cs_usings;

    bool has_error;
    const char *error_msg;
    /* Best-effort parse-coverage signal (experimental). parse_incomplete is true
     * when the parse tree contains tree-sitter ERROR/MISSING nodes — constructs
     * in those regions are silently absent from the graph. error_ranges is a
     * compact "start-end,start-end" list of 1-based line ranges (arena-owned) or
     * NULL. This only marks what we can DETECT: the absence of a flag is NOT a
     * completeness guarantee. Callers should treat a flagged file as "prefer
     * grep here", never treat an unflagged file as provably complete. */
    bool parse_incomplete;
    /* True when the ranges cover so much of the file that they are no longer
     * useful advice — one range over 80% of the line count. The file WAS
     * indexed, but pointing a reader at almost every line tells them nothing,
     * so the report says "read the source" instead of listing the range.
     *
     * Its main customers are non-C languages. The refinement that narrows a
     * whole-file range using the preprocessed parse only runs for C, C++ and
     * CUDA, so a Python, Java or Ruby file whose root node is ERROR still
     * reports 1-N.
     *
     * Note the naming: this field and the phase string it produces are both
     * `parse_unusable`. The older `parse_incomplete` field emits the phase
     * `parse_partial` instead. That mismatch is historical, not deliberate —
     * do not copy it. */
    bool parse_unusable;
    /* The syntax tree holds an ERROR or MISSING node anywhere, as parsed,
     * before any error region is counted as recovered. Narrower flags:
     * has_error says the extraction failed (no tree, a timeout), and
     * parse_incomplete keeps only the regions left once the recovered ones
     * are subtracted, so a tree with an error can leave both false. Read by
     * the site hook's Dart call answers only. */
    bool tree_has_error;
    const char *error_ranges;
    int error_region_count;
    bool is_test_file;
    int imports_count;
    TSTree *cached_tree; // retained parse tree (caller frees via cbm_free_tree)
    /* The parse alone used more than its share of the per-file budget: the
     * per-file LSP walk and the cross-file resolve skip this file (its
     * unified-extractor defs stay). Set by cbm_extract_file_ex, honoured by
     * cbm_pxc_dispatch_file -- one site for every language. */
    bool lsp_skipped;
    /* The per-file walk met a member name with no object in front of it, in a Rust
     * literal or pattern (`Deck { total }`) of a type that this file does not
     * declare: only the cross-file resolve can say whose member it is. */
    bool open_member_names;
    /* The unified walk stopped at its CPU budget: defs/calls/usages found up
     * to that point are kept, the rest of the file is not walked. Implies
     * lsp_skipped. */
    bool walk_truncated;
    /* Size of this file's parse tree, and how much of it the unified walk got
     * through. Reported for a truncated or LSP-skipped file so the coverage
     * report says how much of it is missing, instead of leaving the gap
     * silent. */
    uint32_t tree_nodes;
    uint32_t walk_nodes_visited;
    CBMLanguage cached_lang; // language of cached tree (for parser selection)

    // Retained source bytes — copied into `arena` by the parallel
    // extract pass so the fused cross-file LSP step in resolve_worker
    // can run without re-reading the file from disk. NULL when the
    // file exceeded the per-file (100 MB) or total (2 GB) retention
    // cap; in that case the cross-file LSP step is skipped for this
    // file (defs/calls already extracted are unaffected).
    const char *source;
    int source_len;

    // Composite extraction results (currently ObjectScript Studio Export)
    // retain their per-unit results so shallow-copied carrier strings remain
    // valid for the composite's full lifetime. Owned and recursively released
    // by cbm_free_result(); ordinary single-file results leave these zeroed.
    struct CBMFileResult **owned_results;
    int owned_result_count;

    /* The file's own doc, set on its File node: the Go package comment or
     * the Rust inner docs (//!). NULL for other languages and undocumented
     * files. */
    const char *module_doc;
    /* As open_member_names, for C++ (`total`, `Base::total` in a method): the names of the
     * types, or bases of them, that this file does not declare, joined by '|'. Where
     * the project has no type of such a name either, no other file can answer. */
    const char *open_type_names;
    /* A consumed configured definition could not be mapped safely. Only an
     * allocation failure (OOM) still aborts publication: any other status is
     * degraded per file by cbm_test_declarations_degrade. error_msg is
     * arena-owned as usual. */
    CBMTestExtractStatus test_declarations_status;
    int test_declaration_index;     /* meaningful on failure; -1 = preset */
    uint32_t test_declaration_line; /* 0 = snapshot preflight */
    bool has_test_definition_owners;
    /* has_error was raised by a configured-definition issue alone. */
    bool test_error_only;
    /* The file's configured test forms could not be mapped: it carries no
     * configured test roles; the status names why (no pointer: compaction
     * and spill relocate only the strings they know). */
    bool test_declarations_degraded;
    CBMTestExtractStatus test_declarations_degraded_status;
    int test_owner_source_len;
    CBMLanguage test_owner_language;
    char test_owner_source_sha256[65]; /* exact raw source; identity, not authentication */
    /* The def walk named this file's GoogleTest macro heads TEST_Suite_Case
     * (cbm_cpp_test_macro_names_on): the C/C++ engine, per file and across
     * files, names the callers in those bodies the same way. */
    bool cpp_test_macro_names;

    /* Doc-comment references of this file's definitions (doclink.h), and the
     * file's doc-link scope: a language-tagged text blob with what OTHER
     * files' doc-link resolution needs from this file (C#: namespaces,
     * usings, type and member declarations). A pure function of the file's
     * bytes; NULL for languages without a scope scanner. */
    CBMDocLinkArray doc_links;
    const char *doc_scope;

    /* Scope facts: definitions and includes in source order (extract_scope.c);
     * empty outside the languages with a scope row. */
    CBMScopeEventArray scope;

    CBMScopeMoveArray scope_moves;
} CBMFileResult;

// --- Enclosing function cache ---
// Avoids repeated parent-chain walks for nodes within the same function body.
// Each entry records a function's byte range and its precomputed QN.
#define EFC_SIZE 64 // power of 2 for fast modulo

typedef struct {
    uint32_t start_byte;
    uint32_t end_byte;
    const char *qn;
} EFCEntry;

typedef struct {
    EFCEntry entries[EFC_SIZE];
    int count;
} EFCache;

// --- Extraction context passed to sub-extractors ---

// Module-level string constant map (for constant propagation)
#define CBM_MAX_STRING_CONSTANTS 256
typedef struct {
    const char *names[CBM_MAX_STRING_CONSTANTS];
    const char *values[CBM_MAX_STRING_CONSTANTS];
    const char *url_values[CBM_MAX_STRING_CONSTANTS]; // extraction-only URL projections
    bool is_url_builder[CBM_MAX_STRING_CONSTANTS];
    int count;
} CBMStringConstantMap;

// Forward declaration: ObjectScript macro table (defined in macro_table.h).
typedef struct CBMMacroTable CBMMacroTable;

/* The raw line span of a GoogleTest definition the def walk named with
 * cbm_cpp_test_macro_name, and its qualified name. */
typedef struct {
    uint32_t start_line;
    uint32_t end_line;
    const char *qualified_name;
} CBMTestSpan;

/* A top-level function definition of the preprocessed view (directly in the
 * translation unit or in a namespace body) by its bytes in that view, and the
 * raw test span its first and last lines map onto; span -1 when another
 * top-level definition of the view maps onto the same span. */
typedef struct {
    uint32_t start_byte;
    uint32_t end_byte;
    int span;
} CBMTestViewDef;

/* What the preprocessed second view of a C/C++ file needs to name a test body
 * as the raw view did: the raw test definitions sorted by (start_line,
 * end_line), the preprocessor's 1-based map from expanded lines to raw lines
 * (0 = no raw line) with the lines that belong to the file itself, and the
 * view's top-level definitions that map onto a raw test span, in document
 * order (cbm_test_span_index_view). */
typedef struct {
    const CBMTestSpan *spans;
    int count;
    const uint32_t *raw_line_by_line;
    const uint8_t *in_main_file;
    int line_count;
    const CBMTestViewDef *view_defs;
    int view_def_count;
} CBMTestSpanMap;

// Method-return-type table for ObjectScript variable type inference. Populated
// from definition nodes (method QN -> declared return type) so a later
// `Set x = obj.Method()` can resolve x's class.
#define CBM_RETURN_TYPE_TABLE_CAP 2048

typedef struct {
    const char *method_qn;
    const char *return_type;
} CBMReturnTypeEntry;

typedef struct {
    CBMReturnTypeEntry entries[CBM_RETURN_TYPE_TABLE_CAP];
    int count;
} CBMReturnTypeTable;

typedef struct {
    CBMArena *arena;
    /* Scratch for AST traversal, owned by the cbm_extract_file_ex call that
     * built this context and destroyed when it returns. Nothing a
     * CBMFileResult points at may be allocated here: `arena` is the result's
     * own, and it outlives extraction by the whole pipeline (#1997). NULL in a
     * context built without one, in which case the stacks fall back to
     * `arena`. */
    CBMArena *scratch;
    CBMFileResult *result;
    const char *source;
    int source_len;
    CBMLanguage language;
    const char *project;
    const char *rel_path;
    const char *module_qn;
    TSNode root;
    EFCache ef_cache;                            // enclosing function cache
    const char *enclosing_class_qn;              // for nested class QN computation
    CBMStringConstantMap string_constants;       // module-level NAME = "value" pairs
    bool fold_import_refs;                       // cbm_url_fold_import_ref is folding
    bool fold_import_ref_seen;                   // ... and met an imported name
    void *fold_import_names;                     // the import names by name (extract_url_fold.c),
                                                 // NULL until a URL asks; in `scratch`
    const CBMMacroTable *macro_table;            // ObjectScript $$$macro table (NULL if none)
    const CBMReturnTypeTable *return_type_table; // ObjectScript method return types (NULL if none)
    /* Set by extract_class_variables around its extract_var_names calls, so a
     * class-body variable def records which class declares it (parent_class)
     * without changing its module-level qualified name. NULL elsewhere. */
    const char *var_parent_class;
    /* Per-file walk budget in VISITED NODES (0 = unbounded). The unified cursor
     * walk stops once it is spent, so no single file can hold a worker for
     * minutes: a 23 MB single-expression C# test file cost 346 s in usage
     * stamping alone (tree-sitter's ts_node_parent descends from the root,
     * quadratic on a deep tree; 2026-09-14). What was extracted before the stop
     * is kept, and the file is named in the coverage report. Counted in nodes
     * rather than CPU time so that the same file always stops at the same node
     * — see CBM_WALK_MAX_NODES_DEFAULT for what a clock did here. */
    uint32_t walk_budget_nodes;
    bool walk_budget_exhausted;
    /* How many nodes the unified walk actually visited (whether or not it ran
     * out of budget) — the measurement the budget has to be expressed in. */
    uint32_t walk_nodes_visited;
    /* Doc-comment lookup state (extract_defs.c), NULL until first used and
     * allocated in `scratch`: the memo of parents' child arrays and the Perl
     * POD section index. */
    void *doc_memo;
    void *doc_pod_index;
    /* Markdown: the settled names of the file's headings (extract_defs.c),
     * NULL until the first heading; allocated in `scratch`. */
    void *md_headings;
    const cbm_test_declarations_t *test_declarations; /* borrowed for this call only */
    bool test_declarations_raw_source;
    struct CBMTestDefinitionMatch *test_definition_matches; /* traversal scratch */
    int test_definition_match_count;
    int test_definition_match_cap;
    /* Start line of every doc text doc_run_text built, keyed by the returned
     * pointer (doclink.c), so a definition's doc references get exact source
     * lines. NULL until the first doc; allocated in `scratch`. */
    void *doc_lines;
    /* A per-file slot for the language's doc-link hooks (parse_doc and
     * scan_scope, internal/cbm/doclink_<lang>.c): state that has to survive
     * between the hook calls of ONE file, e.g. an index of the file's doc
     * sections. NULL at the start of every file. What a hook stores here must
     * be allocated in `scratch` (or `arena`), so that it ends with the file.
     * The core never reads, interprets or frees it. It is the only place for
     * such state: a static or thread-local cache is not. */
    void *doclink_state;
    /* C#: the first named file-scoped namespace among the children of the
     * tree top cs_file_ns_top (extract_defs.c), found once per file. */
    const void *cs_file_ns_top;
    const char *cs_file_ns_name;
    uint32_t cs_file_ns_start;
    /* Go: what each block's statements bind (extract_calls.c), NULL until a route call asks;
     * allocated in `scratch`. */
    void *go_block_bindings;
    /* Go: the file's package-level constants (extract_calls.c), NULL until a gorilla/mux path
     * names one; allocated in `scratch`. */
    void *go_file_consts;
    /* Go: the last `r.Path(...)` asked for whether its chain goes on to a route (extract_calls.c),
     * and the answer, which is that of every step inside it. */
    const void *go_mux_step_asked;
    bool go_mux_step;
    /* VB.NET: the per-method/per-class declared-type tables every member
     * call's receiver lookup shares (extract_calls.c), NULL until the first
     * VB member call asks; allocated in `arena` (the receiver_type strings
     * outlive `scratch`). */
    void *vb_scope_types;
    void *receiver_types;   // declared types of locals, see typed_callee (extract_calls.c)
    void *fortran_bindings; // type bindings of the file, see fortran_bound_procedure
    /* Scala: the companion-object answers (helpers.c cbm_scala_is_companion_object),
     * NULL until the first object asks; allocated in `scratch` (or `arena`) and
     * tied to the `source` it was built for, so a copy of this context with
     * another source builds its own. Nothing in a CBMFileResult points at it. */
    void *scala_companions;
    /* C++/CUDA raw view: the GoogleTest definitions the def walk named
     * (CBMTestSpan, in `scratch`), in walk order. */
    CBMTestSpan *test_spans;
    int test_span_count;
    int test_span_cap;
    /* The preprocessed second view only: the raw view's test definitions and
     * the line map (cbm_test_span_owner_qn). NULL in every raw view. */
    const CBMTestSpanMap *pp_test_spans;
    /* PHP: the file's namespace changes and class `use` aliases in byte order,
     * and how far a class's trait names have been qualified with them
     * (extract_defs.c php_names_at); NULL until a class uses a trait;
     * allocated in `scratch`. */
    void *php_names;
    /* Rust: the file's inline modules with a name in upper case (extract_calls.c),
     * NULL until a path through such a name asks; allocated in `scratch`. */
    void *rust_upper_modules;
    /* Python: the calls that register on a router with a prefix (helpers.c
     * cbm_py_router_route_path), NULL until a route call asks; allocated in
     * `scratch` and tied to the `source` it was built for. */
    void *py_router_calls;
    /* JS/TS: the file's top-level constants as base URLs (extract_defs.c
     * js_base_consts), NULL until the first axios client asks. */
    struct CBMHashTable *js_base_consts;
    const char *cpp_namespace_names;
    /* JS family: the functions of the file that are object members, by start
     * byte, once the definitions walk is done; allocated in `scratch`. */
    struct CBMJsCallback *js_callbacks;
    /* TypeScript: the object literals met so far and the names in sight of them
     * (extract_literals.c), NULL until the first member of one. */
    struct CBMLiteralScopes *ts_literals;
    int js_callback_count;
    int js_callback_cap;
    /* A page with several script blocks: the names of the members met so far
     * (CBMHashTable), handed from block to block. NULL for a program of its own. */
    void *js_callback_names;
} CBMExtractCtx;

/* The name of the object member `node` is, or NULL (extract_defs.c). The string
 * is written in place when a later member of the file takes the plain name. */
const char *cbm_js_callback_qn(const CBMExtractCtx *ctx, TSNode node);

/* Connect `def`, a member of the object literal `object`, with the record of the types
 * that the literal is written with (extract_literals.c); nothing when it has none. The
 * second call, once the definitions of the program are walked, frees the tables. */
void cbm_ts_note_literal_member(CBMExtractCtx *ctx, TSNode object, CBMDefinition *def);
void cbm_ts_literals_done(CBMExtractCtx *ctx);
#ifdef CBM_ENABLE_TEST_SEAMS
/* Types, keys, declarations and scopes looked at for typed literals, cumulative. */
uint64_t cbm_ts_literal_test_work(void);
#endif

/* Take CBM_PROP_SHARED_MEMBER off the names that another definition of the file has as
 * well. Once per file, after its definitions, those of all script blocks included. */
void cbm_js_settle_shared_members(CBMExtractCtx *ctx);
/* Whether `extra_props` (key, value, ..., NULL) have `key`. */
bool cbm_props_have(const char *const *extra_props, const char *key);

/* Internal configured-definition seams. No declarations pointer enters a result. */
/* A configured test form the extractor cannot map degrades the FILE, not
 * the index (user decision 2026-10-04): its configured test roles, owner
 * spans and owner flag are dropped, the status reads OK again, an error the
 * issue alone raised is cleared, and test_declarations_degraded keeps the
 * reason for a per-file diagnostic. OK and OOM results are left unchanged:
 * an allocation failure still fails. Idempotent. */
void cbm_test_declarations_degrade(CBMFileResult *result);
/* The fixed description of a configured-definition status (static). */
const char *cbm_test_extract_status_message(CBMTestExtractStatus status);
bool cbm_test_declarations_validate(CBMFileResult *result,
                                    const cbm_test_declarations_t *declarations);
void cbm_test_declarations_finish(CBMExtractCtx *ctx);
/* Raw AST candidate only: no declaration/configuration decisions. A C split
 * invocation uses its adjacent compound body as scope; ordinary definitions
 * use their function node. Callers still validate raw bytes before ownership. */
bool cbm_test_definition_candidate(TSNode scope, CBMLanguage language, TSNode *name, TSNode *body);
const char *cbm_test_definition_qn(CBMExtractCtx *ctx, TSNode function);
bool cbm_test_definition_owners_match(const CBMFileResult *owners, const char *source,
                                      int source_len, bool cpp_mode, const char *module_qn);
const char *cbm_test_definition_owner_qn(const CBMFileResult *owners, TSNode function);

/* VB.NET: the receiver's declared type of a member access (extract_calls.c),
 * shared by the call path (the file result's vb_call_receivers side array)
 * and the member-access reference path (CBMVbMemberRef.receiver_type).
 * `access` is the member_access_expression whose object is the receiver to
 * type; `member_read` is true for a member READ (the reference path) and
 * false for a call. NULL when the file states nothing; a receiver the file
 * declares without a type (`Dim p`, an untyped field) answers "<untyped>"
 * for a read — the local shadows any module global of the name, so the
 * resolver must not type it through the module-globals index — and NULL for
 * a call, which keeps the same-as-main name match (review #3402).
 * CBMVbCallReceiver.receiver_type documents the other markers ("",
 * "<chain>T.M", "<external>"). The returned string lives in ctx->arena. */
char *cbm_vb_access_receiver_type(CBMExtractCtx *ctx, TSNode access, bool member_read);

/* The most Kotlin parameters the extractor stores for one declaration (the
 * signature lists' cap). A list of this length may have been cut: its shape
 * (minimum count, vararg) is unknown to every reader. */
#define CBM_KOTLIN_PARAM_CAP 31

/* Kotlin value parameters of `params` (function_value_parameters, or a primary
 * constructor's class_parameters): up to `cap` of them, each parameter's node
 * into `nodes` (when non-NULL) and its mark into `marks` ('p' plain, 'd' with a
 * default value, 'v' vararg; CBMDefinition.signature_param_marks). The
 * modifiers and the default value's expression that tree-sitter-kotlin puts
 * beside a parameter are no parameters. Returns the number of parameters. */
int cbm_kotlin_value_params(TSNode params, const char *source, TSNode *nodes, char *marks, int cap);

/* Whether a Kotlin declaration (a function_declaration) carries the
 * `override` modifier: a member_modifier of that text in its modifiers. The
 * extractor (CBMDefinition.is_override) and the Kotlin engine's own run read
 * it through this one function. */
bool cbm_kotlin_decl_is_override(TSNode decl, const char *source);

/* GoogleTest test-case macros (TEST, TEST_F, TEST_P, TYPED_TEST, TYPED_TEST_P)
 * parse as function definitions named by the bare macro. With the gtest preset
 * on, a C++/CUDA definition is named <MACRO>_<Suite>_<Case> (#1266), and every
 * place that names the caller of a call in such a body names it through this
 * one function: the def walk, the call-scope walk (compute_func_qn),
 * cbm_enclosing_func_qn_cached and the C/C++ engine (c_process_function).
 * `func_node` is the function_definition. NULL when `enabled` is false, `name`
 * is not one of the five macros, or the head carries no argument; the caller
 * keeps its own name then. */
char *cbm_cpp_test_macro_name(CBMArena *a, bool enabled, const char *name, TSNode func_node,
                              const char *source);
/* The `enabled` argument above for a file of `language`: C++ or CUDA with the
 * gtest preset on (on when nothing is configured). */
bool cbm_cpp_test_macro_names_on(CBMLanguage language, const cbm_test_declarations_t *declarations);
/* The preprocessed view reads a head after macro expansion and without its
 * comments, so it can spell a test differently from the raw view (a project
 * macro among the arguments, a project's own TEST macro). A top-level function
 * definition of that view whose first and last lines map to exactly one raw
 * test definition's span (CBMTestSpanMap), and the only top-level definition
 * of the view that does, is that test: its QN. Otherwise NULL and the caller
 * names the body as usual: a method of a local class, a function written on a
 * one-line test's line, two raw tests on one line. Used by the call scope, the
 * enclosing-function helper and the C/C++ engine, the three places that name
 * a caller. A binary search over the view's indexed definitions. */
const char *cbm_test_span_owner_qn(const CBMTestSpanMap *map, TSNode function);
/* Index the preprocessed view's top-level function definitions (directly in
 * the translation unit, or in namespace, extern-block, template and
 * conditional bodies; never inside a function or class body) that map onto a
 * raw test span, into map->view_defs (allocated in `a`). One pass over those
 * containers plus a binary search per definition. On allocation failure the
 * index stays empty and no body is named from a span. */
void cbm_test_span_index_view(CBMTestSpanMap *map, CBMArena *a, TSNode root);
#ifdef CBM_ENABLE_TEST_SEAMS
/* Steps of the test-span searches and the view index walk plus spans indexed,
 * since reset. */
void cbm_test_span_test_reset(void);
uint64_t cbm_test_span_test_work(void);
/* Object members settled, and steps of the lookup of their names. */
void cbm_js_callback_test_reset(void);
uint64_t cbm_js_callback_test_work(void);
void cbm_test_span_test_count(uint64_t work);
#endif

// --- Public API ---

// Bind third-party allocators (tree-sitter, sqlite3) to mimalloc as
// defense-in-depth, so they never depend on the fragile MI_OVERRIDE symbol
// override (#424). MUST be called as the very first statement of main(), before
// any sqlite3_open*/sqlite3_initialize (SQLITE_CONFIG_MALLOC returns
// SQLITE_MISUSE once sqlite has initialized).
// Idempotent (static guard); intended for single-threaded startup. cbm_init()
// also calls it so non-main entry points (pipeline passes) still get the binds.
// In the test build (no CBM_BIND_TS_ALLOCATOR) this is a no-op.
void cbm_alloc_init(void);
/* SQLite allocates from a dedicated mimalloc heap per thread while on; the
 * index worker turns it on (its default heap holds the graph). Off elsewhere:
 * a thread-per-connection daemon would pin connection-lifetime blocks to
 * dead threads. The switch exists in every build; it changes nothing where
 * the allocator binds are compiled out. */
void cbm_sqlite_dedicated_heap(bool on);

// Initialize the library. Call once at startup. Returns 0 on success.
int cbm_init(void);

// True when rel_path is in the crash-quarantine set — the newline-delimited list
// of files (CBM_INDEX_QUARANTINE_FILE) the crash supervisor pinned as crashers
// during its single-threaded recovery re-run. Loaded once, lazily; read-only
// after load. cbm_extract_file short-circuits such files to an empty result so no
// pass can crash on them; the pipeline extract loops call this to also REPORT the
// skip as phase="crash". Always false (cheap no-op) when the env var is unset.
bool cbm_index_is_quarantined(const char *rel_path);

// Phase a quarantined file was pinned under: "crash" (a fault signal) or "hang"
// (killed for making no progress). Returns NULL when rel_path is not quarantined.
// Drives the same lazy once-load as cbm_index_is_quarantined. Used by the pipeline
// extract loops to report the skip's phase in skipped[] (falls back to "crash").
const char *cbm_index_quarantine_phase(const char *rel_path);

// Crash-supervisor marker journal (parallel-safe): appends "S <rel_path>" /
// "D <rel_path>" to CBM_INDEX_MARKER_FILE. Files with an S but no D form the
// parent's crash/hang suspect set. No-ops when the env var is unset.
// cbm_extract_file journals its own start/done; long-running per-file phases
// (cross-LSP resolve) call these around their per-file work so a hang there
// is attributed to the RIGHT file instead of a stale extraction marker.
void cbm_index_mark_start(const char *rel_path);
void cbm_index_mark_done(const char *rel_path);

/* Compact a finished result: copy everything reachable from it -- every
 * record array at exact count, every string once (interned by content within
 * the file), the retained source -- into one exact-size arena, and destroy the
 * working arena the extractors wrote into. Measured on the Go corpus
 * (2026-09-13): 14.8 GB written per index, 3.4 GB reachable; the rest was
 * node-text copies and abandoned array generations no one could free because
 * the result owned the arena. Call once, after the last per-file write and
 * before the result is cached for later passes. Later appends into the arena
 * still work (growth restarts at the default block). A composite's owned
 * per-unit results are released: after the deep copy nothing points at them.
 * On allocation failure the result is left exactly as it was. */
void cbm_result_compact(CBMFileResult *result);

/* The working arena the extractors write into, per worker thread. Extraction
 * takes it (rewound, pages still mapped) instead of allocating a fresh arena
 * per file; compaction returns it instead of destroying it. Reusing the same
 * addresses directly is what stops the purge/re-commit churn that kept a
 * kernel worker at 15 GB resident with 4-5 GB charged. An arena that grew past
 * CBM_WORK_ARENA_KEEP_BYTES (one giant file) is destroyed, not kept. */
enum { CBM_WORK_ARENA_KEEP_BYTES = 16 * 1024 * 1024 };
void cbm_work_arena_take(CBMArena *into);
void cbm_work_arena_give(CBMArena *from);
/* Drop this thread's kept working arena (end of an extraction pass). */
void cbm_work_arena_release(void);
/* True on a thread that has given a working arena back, i.e. a pipeline
 * worker whose cbm_work_arena_release is guaranteed to run: only such a thread
 * may keep per-thread scratch between files. */
bool cbm_work_arena_keeping(void);
/* Let this thread keep its per-file extraction scratch between the files of a
 * sequential loop; the caller must call cbm_work_arena_release on the same
 * thread when the loop ends (every return path). */
void cbm_work_arena_keep_begin(void);
/* Free the compaction scratch this thread kept (cbm_work_arena_release calls it). */
void cbm_result_compact_release_thread(void);

/* Parse one whole file as if its last line ended with "\n" (#2078). The
 * parser sees the source plus one virtual newline when the last byte is not
 * already one; the returned tree is then clamped back to `source_len`, so no
 * node range, point or text reaches past the real bytes. Every whole-file parse
 * goes through here, so a retained tree and a fallback re-parse agree. */
TSTree *cbm_parse_source(TSParser *parser, const char *source, uint32_t source_len,
                         TSParseOptions opts);

// Extract all data from one file. Caller must call cbm_free_result().
// source must remain valid for the duration of the call.
// timeout_micros: per-file tree-sitter parse budget in microseconds of the
// calling thread's CPU time, with a wall-clock backstop of
// CBM_PARSE_WALL_CEILING_FACTOR x the budget (0 = no budget).
CBMFileResult *cbm_extract_file(const char *source, int source_len, CBMLanguage language,
                                const char *project, const char *rel_path, int64_t timeout_micros,
                                const char **extra_defines, // NULL-terminated, or NULL
                                const char **include_paths  // NULL-terminated, or NULL
);

// Pipeline-internal variant of cbm_extract_file() carrying ObjectScript
// per-project tables (macro table + method-return-type table). The public
// cbm_extract_file() is a thin wrapper that passes NULL, NULL for both.
CBMFileResult *cbm_extract_file_ex(
    const char *source, int source_len, CBMLanguage language, const char *project,
    const char *rel_path, int64_t timeout_micros,
    const char **extra_defines,                 // NULL-terminated, or NULL
    const char **include_paths,                 // NULL-terminated, or NULL
    const CBMMacroTable *macro_table,           // ObjectScript macros, or NULL
    const CBMReturnTypeTable *return_type_table // OS return types, or NULL
);

/* The indexed repository as the C-family preprocessed pass's #include lookup
 * sees it (#2993): `root` is the directory rel_path is relative to, and a
 * quoted include resolves only to a file is_indexed() accepts -- one of the
 * files the index run covers -- so the expansion is a function of the indexed
 * tree alone, never of the process working directory. */
typedef struct {
    const char *root;
    bool (*is_indexed)(const void *userdata, const char *rel_path);
    const void *userdata;
} CBMIncludeScope;

/* Additive immutable-snapshot entry point. NULL preserves legacy behavior.
 * Snapshot must outlive this call; returned data is independently result-owned.
 * A non-OK result status is an explicit configured-mapping failure, not a
 * successful empty inventory. error_msg may be NULL on diagnostic OOM.
 * include_scope: where quoted #include names resolve (preprocessor.h); NULL
 * resolves none. */
CBMFileResult *cbm_extract_file_ex_with_tests(
    const char *source, int source_len, CBMLanguage language, const char *project,
    const char *rel_path, int64_t timeout_micros, const char **extra_defines,
    const char **include_paths, const CBMMacroTable *macro_table,
    const CBMReturnTypeTable *return_type_table, const cbm_test_declarations_t *test_declarations,
    const CBMIncludeScope *include_scope);

// Free all memory associated with a result.
void cbm_free_result(CBMFileResult *result);

/* Allocate an empty result; cbm_free_result releases it. */
CBMFileResult *cbm_result_alloc(void);

/* Release a composite result's per-unit results (the owner of that array). */
void cbm_result_release_owned(CBMFileResult *result);

// Free only the cached tree from a result (caller retained it for reuse).
void cbm_free_tree(CBMFileResult *result);

// Free a standalone TSTree pointer (for Go layer cleanup).
void cbm_free_tree_ptr(TSTree *tree);

#ifdef CBM_ENABLE_TEST_SEAMS
// Test-only: source bytes this thread has read to locate lines for the #1071
// macro-invocation check, cumulative (#1735).
uint64_t cbm_test_macro_line_scan_bytes(void);
// Test-only: definitions this thread has visited settling the TypeScript member
// signatures that share a qualified name, cumulative.
uint64_t cbm_test_ts_member_settle_work(void);
#endif

// Reset the thread-local parser's internal state, releasing slab-allocated
// subtrees. Must be called BEFORE cbm_slab_reset_thread() so the slab rebuild
// doesn't corrupt live parser state.
void cbm_reset_thread_parser(void);

// Destroy the thread-local parser. Call on worker thread exit.
void cbm_destroy_thread_parser(void);

// This thread's reusable tree cursor, reset to `node`. Child walks run once per
// visited node; a cursor per walk was a malloc + free of its stack each time
// (49.8 M on the Go corpus, waste sanitizer 2026-09-17). Valid until the next
// call on this thread; released with the thread parser.
TSTreeCursor *cbm_thread_cursor(TSNode node);

// Reusable cursors for RECURSIVE walks: one per recursion depth on this thread,
// so a walk that recurses from inside its child loop never shares a cursor with
// its own callers. A slot already in use (another walker nested on this thread)
// hands out a private cursor instead; release deletes it. Released with the
// thread parser.
typedef struct {
    TSTreeCursor *cursor;
    TSTreeCursor private_cursor;
    int slot; /* -1: private */
} cbm_cursor_lease_t;
TSTreeCursor *cbm_cursor_acquire(cbm_cursor_lease_t *lease, int depth, TSNode node);
void cbm_cursor_release(cbm_cursor_lease_t *lease);

// Shutdown the library. Call once at exit.
void cbm_shutdown(void);

// Profiling: get accumulated parse/extraction times and file count.
typedef struct {
    uint64_t *parse_ns;
    uint64_t *extract_ns;
    uint64_t *files;
} cbm_profile_out_t;
void cbm_get_profile(cbm_profile_out_t out);
uint64_t cbm_get_lsp_ns(void);
uint64_t cbm_get_preprocess_ns(void);
uint64_t cbm_get_files_preprocessed(void);
void cbm_reset_profile(void);

#if defined(CBM_KOTLIN_DEDUP_TEST_API) && CBM_KOTLIN_DEDUP_TEST_API
// Test-build-only operation counter for Kotlin operator-carrier deduplication.
// Production builds do not expose or retain this instrumentation.
void cbm_kotlin_operator_dedup_test_reset(void);
uint64_t cbm_kotlin_operator_dedup_test_comparisons(void);
#endif

#if defined(CBM_CALL_REFERENCE_LOOKUP_TEST_API) && CBM_CALL_REFERENCE_LOOKUP_TEST_API
// Test-build-only work counter for resolving a node's field role while
// classifying value references. Production builds retain no instrumentation.
void cbm_usage_field_lookup_test_reset(void);
uint64_t cbm_usage_field_lookup_test_work(void);
uint64_t cbm_usage_slow_parent_fallback_test_count(void);
#endif

// Number of 1-based lines in a source buffer. The single line-count convention
// for coverage reporting (#1967): a trailing '\n' ends the last line and opens
// no new one; an empty buffer counts as 1 line. See the definition in cbm.c.
uint32_t cbm_source_line_count(const char *src, int src_len);

// Toggle C/C++ preprocessor Macro-node extraction (#375). The pipeline enables
// it only for full/advanced index modes (it dominates extraction on macro-dense
// codebases). Default ON. Set before extraction; read-only during.
void cbm_set_macro_extraction(int enabled);
int cbm_macro_extraction_enabled(void);

// --- Internal helpers used by extractors ---

CBMPyNamespaceStatus cbm_extract_python_namespace_facts(CBMExtractCtx *ctx);
bool cbm_py_namespace_facts_valid(const CBMPyNamespaceFacts *facts);
bool cbm_py_namespace_facts_copy(CBMArena *arena, const CBMPyNamespaceFacts *source,
                                 CBMPyNamespaceFacts *out);
#ifdef CBM_ENABLE_TEST_SEAMS
void cbm_py_namespace_test_capture_fail_after(int successful_allocations);
void cbm_py_namespace_test_copy_fail_after(int successful_allocations);
/* Lexical tracking failures, on this thread: the next `successful_...`
 * growths of a Dart walk's kept call sites, or re-entries of an existing
 * lexical scope (a body taking its signature's scope), succeed and every one
 * after them fails, until reset with -1 (the default: none fails). */
void cbm_dart_test_call_site_fail_after(int successful_allocations);
void cbm_extract_test_scope_reentry_fail_after(int successful_pushes);
/* Work of building Go structs' embedded-type texts (field-list entries
 * visited plus spelling bytes): the growth test counts it at three sizes. */
uint64_t cbm_extract_test_go_embedded_work(void);
// Bytes and pieces read for the base URLs of axios clients (extract_defs.c).
uint64_t cbm_extract_test_js_base_url_work(void);
/* Mark every definition with one of these short names, or whose qualified name
 * ends in an entry that has a '.' (at a '.' boundary), CBM_PROP_TYPED_ONLY as
 * extraction ends, in any language (NULL-terminated list, borrowed until reset
 * with NULL). */
void cbm_extract_test_mark_typed_only(const char *const *names);
#endif

// Growable array push functions (arena-allocated, no individual free needed).
void cbm_defs_push(CBMDefArray *arr, CBMArena *a, CBMDefinition def);
void cbm_calls_push(CBMCallArray *arr, CBMArena *a, CBMCall call);
/* VB.NET call side array (CBMVbCallReceiver): record the receiver-type
 * evidence for the call about to occupy `call_index`, and read it back.
 * Entries are pushed in increasing call-index order, so the read is a binary
 * search. NULL when the call carries none. */
void cbm_vb_call_receiver_push(CBMVbCallReceiverArray *arr, CBMArena *a, uint32_t call_index,
                               const char *receiver_type);
const char *cbm_vb_call_receiver_type(const CBMFileResult *result, int call_index);
/* The same for the URL of a JS/TS call over imported constants (CBMCallUrlRef). */
void cbm_call_url_ref_push(CBMCallUrlRefArray *arr, CBMArena *a, uint32_t call_index,
                           const char *url);
const char *cbm_call_url_ref(const CBMFileResult *result, int call_index);
/* Whether a URL is a secret itself: a webhook address, or one that carries a
 * token or a key in its path. The caller leaves the query out. Next to the
 * other checks for secrets, in pass_infrascan.c. */
bool cbm_is_secret_url(const char *url);
/* VB.NET member-evidence side arrays (CBMVbUsageMember / CBMVbRwMember):
 * record the receiver pair for the usage/rw record about to occupy the given
 * index, and read it back. Entries are pushed in increasing record-index
 * order, so the reads are binary searches. A push with both fields NULL
 * records nothing; the reads return NULL when the record carries none. */
void cbm_vb_usage_member_push(CBMVbUsageMemberArray *arr, CBMArena *a, uint32_t usage_index,
                              const char *receiver, const char *receiver_type);
const CBMVbUsageMember *cbm_vb_usage_member(const CBMFileResult *result, int usage_index);
void cbm_vb_rw_member_push(CBMVbRwMemberArray *arr, CBMArena *a, uint32_t rw_index,
                           const char *receiver, const char *receiver_type);
const CBMVbRwMember *cbm_vb_rw_member(const CBMFileResult *result, int rw_index);
void cbm_imports_push(CBMImportArray *arr, CBMArena *a, CBMImport imp);
void cbm_scope_events_push(CBMScopeEventArray *arr, CBMArena *a, CBMScopeEvent ev);
/* True unless every import of `imports` that binds `local_name` is
 * annotation-only (cbm_import_binds_runtime_name), so also true when no import
 * names it: the rule for the builders that key IMPORTS edges by local name. */
bool cbm_imports_local_binds_runtime_name(const CBMImportArray *imports, const char *local_name);
/* The same for the `len` bytes at `name` (not NUL-terminated): lets a caller
 * decide before it copies the name. */
bool cbm_imports_local_span_binds_runtime_name(const CBMImportArray *imports, const char *name,
                                               size_t len);
void cbm_usages_push(CBMUsageArray *arr, CBMArena *a, CBMUsage usage);
void cbm_throws_push(CBMThrowArray *arr, CBMArena *a, CBMThrow thr);
void cbm_rw_push(CBMRWArray *arr, CBMArena *a, CBMReadWrite rw);
void cbm_typerefs_push(CBMTypeRefArray *arr, CBMArena *a, CBMTypeRef tr);
void cbm_envaccess_push(CBMEnvAccessArray *arr, CBMArena *a, CBMEnvAccess ea);
void cbm_typeassign_push(CBMTypeAssignArray *arr, CBMArena *a, CBMTypeAssign ta);
void cbm_fieldtype_push(CBMFieldTypeArray *arr, CBMArena *a, CBMFieldType ft);
void cbm_stringref_push(CBMStringRefArray *arr, CBMArena *a, CBMStringRef sr);
void cbm_infrabinding_push(CBMInfraBindingArray *arr, CBMArena *a, CBMInfraBinding ib);
void cbm_k8sfact_push(CBMK8sFactArray *arr, CBMArena *a, CBMK8sFact f);
void cbm_impltrait_push(CBMImplTraitArray *arr, CBMArena *a, CBMImplTrait it);

#ifdef CBM_ENABLE_TEST_SEAMS
/* #1527 seam: how many of result's calls get a different innermost enclosing
 * Function/Method from the call-context sweep than from the reference
 * per-call scan (0 = identical), or -1 when the sweep could not allocate. */
int cbm_test_enclosing_sweep_mismatches(const CBMFileResult *result);
#endif
void cbm_resolvedcall_push(CBMResolvedCallArray *arr, CBMArena *a, CBMResolvedCall rc);
void cbm_channels_push(CBMChannelArray *arr, CBMArena *a, CBMChannel ch);
void cbm_diagram_arrows_push(CBMDiagramArrowArray *arr, CBMArena *a, CBMDiagramArrow da);

// --- Sub-extractor entry points ---

void cbm_extract_definitions(CBMExtractCtx *ctx);
/* Internal companion for embedded-language trees that contribute definitions
 * to an existing host-file Module rather than minting a second Module. */
void cbm_extract_definitions_without_module(CBMExtractCtx *ctx);
// dbt lineage for Jinja-templated SQL models: emits a Model def plus one usage
// per ref()/source() call. No-op unless the file parses as SQL and actually
// contains a dbt builtin call. Defined in extract_dbt.c.
void cbm_extract_dbt(CBMExtractCtx *ctx);
// PHP source with its inline-HTML regions blanked so the php_only grammar can
// parse past `?>` (#2000). Same length and line breaks as the input; returns
// `source` itself when nothing needs rewriting. Defined in php_inline_html.c.
const char *cbm_php_mask_inline_html(CBMArena *arena, const char *source, int source_len);
// C-family source with each `\` CR LF line splice rewritten as space `\` LF so
// the grammars built on tree-sitter-c read it as they read the LF splice
// (#1546). Same length and line breaks as the input; returns `source` itself
// when there is no such splice. Defined in cbm.c.
const char *cbm_c_mask_crlf_splices(CBMArena *arena, const char *source, int source_len);
void cbm_extract_imports(CBMExtractCtx *ctx);
void cbm_extract_usages(CBMExtractCtx *ctx);
void cbm_extract_semantic(CBMExtractCtx *ctx);
void cbm_extract_type_refs(CBMExtractCtx *ctx);
void cbm_extract_env_accesses(CBMExtractCtx *ctx);
void cbm_extract_type_assigns(CBMExtractCtx *ctx);
void cbm_extract_channels(CBMExtractCtx *ctx);
/* Diagrams (diagram.c): a Diagram definition per diagram -- a Markdown, reST
 * or AsciiDoc block, or a diagram file -- with a DiagramElement definition per
 * element and the arrows between them. */
void cbm_extract_diagrams(CBMExtractCtx *ctx);
/* Is a Markdown block a diagram fence, and the labels its parser reads from
 * it (space-joined; NULL for none): a Section's text keeps those labels in
 * place of the fence (extract_markdown_section_body). */
bool cbm_diagram_fence_is_diagram(const char *source, TSNode block);
const char *cbm_diagram_fence_labels(CBMExtractCtx *ctx, TSNode block);
/* A diagram file (CBM_LANG_DIAGRAM): its format comes from its extension. */
void cbm_extract_diagram_file(CBMExtractCtx *ctx);

/* OpenAPI / Swagger documents (openapi.c): a Route definition per operation and
 * a doc link per operationId. Self-gated: openapi.json / swagger.json, and YAML
 * or JSON files whose root says `openapi` or `swagger`. */
void cbm_extract_openapi(CBMExtractCtx *ctx);

/* Next.js App Router route handlers (extract_nextjs.c): the HTTP verb Functions
 * a route file exports carry the route path its directories name. Self-gated:
 * TS / JS route.ts and route.js under app/ or src/app/. */
void cbm_extract_nextjs_routes(CBMExtractCtx *ctx);

/* Canonicalize route-path parameter placeholders (":id", "{id}", "<id>",
 * "${...}") to a single "{}" token so that client call sites, server handlers
 * and OpenAPI operations rendezvous on the same Route QN regardless of
 * framework syntax. Parameter names are intentionally discarded ("/u/{id}" and
 * "/u/{slug}" both canonicalize to "/u/{}"). The result never exceeds the
 * input length, so out_sz >= strlen(in) + 1 always suffices. Returns out.
 * (route_path.c) */
const char *cbm_route_canon_path(const char *in, char *out, size_t out_sz);

// Single-pass unified extraction (replaces the 7 calls above except defs+imports).
void cbm_extract_unified(CBMExtractCtx *ctx);

/* True for a language with a scope row. */
bool cbm_extract_scope_has_row(CBMLanguage lang);
/* Nodes visited and index probes of every scope walk so far (growth tests). */
uint64_t cbm_extract_scope_nodes_visited(void);

/* Scope facts (extract_scope.c): result->scope for a language with a scope
 * row, nothing for any other language. The scope walk of one file runs in
 * steps, so that another walk's cursor can carry it (cbm.c: the unified
 * walk's). Begin after the file's definitions and imports, which it reads
 * then: NULL for a language without a row, and when memory ran out. A step
 * takes one node at its cursor depth, in depth-first order, and answers
 * whether the scope walk descends into it; below a node it does not descend
 * into, steps do nothing. The walk on its own goes from a cursor's node to the
 * end of the cursor's tree. End after the last step on every path. All but
 * the step accept NULL. */
typedef struct CBMScopeWalk CBMScopeWalk;
CBMScopeWalk *cbm_scope_begin(CBMExtractCtx *ctx);
bool cbm_scope_step(CBMScopeWalk *w, TSNode n, uint32_t depth);
void cbm_scope_walk_rest(CBMScopeWalk *w, TSTreeCursor *cur, uint32_t depth);
void cbm_scope_walk_tree(CBMScopeWalk *w);
void cbm_scope_end(CBMScopeWalk *w);
/* Steps the scope walk took on its own, on this thread (tests read the route). */
uint64_t cbm_extract_scope_solo_steps(void);
/* The unified walk with the file's scope walk stepping on its cursor (one
 * traversal for both); NULL: the unified walk alone. */
void cbm_extract_unified_scoped(CBMExtractCtx *ctx, CBMScopeWalk *scope);

// K8s / Kustomize semantic extractor (called when language is CBM_LANG_K8S or CBM_LANG_KUSTOMIZE).
void cbm_extract_k8s(CBMExtractCtx *ctx);

// --- Label predicates ---

// True when `label` names a TYPE-LIKE container definition — a node that can own
// methods/fields, be a base/embedded type, satisfy/declare an interface, and be a
// target of name→type resolution. The canonical set is:
//   Class, Struct, Interface, Enum, Type, Trait.
// Single source of truth for every type-resolution / registry-seeding /
// INHERITS·IMPLEMENTS / LSP-type-registrar consumer, so adding a new type-like
// label (e.g. "Struct" for Rust/Go/Swift/D structs) updates them all at once
// instead of scattering `|| strcmp(label,"Struct")==0` across the tree.
// `label` may be NULL (returns false). Defined in helpers.c.
bool cbm_label_is_type_like(const char *label);

// True for data-relation labels (Table, View — SQL DDL). Relations resolve as
// lineage targets only: registry members, but never type-like and never valid
// CALLS/THROWS/READS/WRITES targets. `label` may be NULL. Defined in helpers.c.
bool cbm_label_is_relation(const char *label);

// True for labels admitted to the cross-file name registry: Function, Method,
// every type-like container, Variable, Field, and the relation labels. Single
// source of truth for registry seeding — the full (pass_definitions.c),
// parallel (pass_parallel.c) and incremental (pipeline_incremental.c) pipelines
// all seed through this predicate so their registries never diverge.
// `label` may be NULL (returns false). Defined in helpers.c.
bool cbm_label_is_registry_symbol(const char *label);

/* Python symbol scope only: callers must establish the language explicitly.
 * A trailing .__init__ is omitted when a nonempty prefix precedes it; raw
 * Module/file identity is unchanged. NULL returns zero. */
size_t cbm_fqn_symbol_scope_len(const char *module_qn);

/* A file stem that the QNs of the file's definitions leave out while its
 * module QN keeps it: `index` (index.ts, index.svelte, index.php, ...) and
 * `__init__`. One rule for both sides: the QN builders (cbm_fqn_compute,
 * cbm_pipeline_fqn_compute) drop such a last path segment before a name, and
 * the registry's same-module step looks a file's own definitions up without
 * it (cbm_fqn_module_symbol_scope_len). Defined in helpers.c. */
bool cbm_fqn_stem_left_out(const char *stem, size_t len);

/* The stem the QN builders read from `rel_path`: its basename without the
 * last extension, as they strip it. Returns its length; `*stem` points into
 * `rel_path`. Defined in helpers.c. */
size_t cbm_fqn_path_stem(const char *rel_path, const char **stem);

/* Length of the QN prefix the definitions of the file whose module QN is
 * `module_qn` carry: the module QN without a last segment cbm_fqn_stem_left_out
 * names, when a nonempty prefix precedes it; `__init__` only for Python, the
 * one language whose package it marks. A language whose module is its
 * directory (Java, Go) keeps the whole module QN, whatever the directory is
 * called. A dotted stem ending in one (`foo.index.ts`) cannot be told from
 * `foo/index.ts` here: the registry therefore tries the whole module QN first.
 * NULL returns zero. */
size_t cbm_fqn_module_symbol_scope_len(const char *module_qn, CBMLanguage lang);

#endif // CBM_H
