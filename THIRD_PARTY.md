# Third-Party Licenses

This project vendors third-party code. We are grateful to the authors and
maintainers of these projects for making their work freely available.
Every vendored component directory carries the upstream `LICENSE`
(or `COPYING` / `NOTICE`) file alongside the sources.

## Tree-sitter Runtime

The tree-sitter C runtime is vendored in `internal/cbm/vendored/ts_runtime/`.

- **Project:** [tree-sitter](https://github.com/tree-sitter/tree-sitter)
- **License:** MIT
- **Copyright:** (c) 2018–2024 Max Brunsfeld

**Local modification** (`internal/cbm/vendored/ts_runtime/src/stack.c`, #913): a
single CBM patch bounds the recursive ambiguity-merge in `stack_node_add_link`
at `CBM_TS_STACK_MERGE_MAX_DEPTH` (512). Deeply nested grammar-ambiguous input
(e.g. Perl `f(f(f(...)))`) otherwise recurses once per level on the native C
stack and overflows it during parsing (SIGSEGV on the ~1 MB Windows thread
stack, and even the 8 MB POSIX stack at extreme depth) before any extractor
runs. Past the cap the ambiguity is left on the GLR stack instead of merged —
still a valid parse, never a wrong one — mirroring the existing
`MAX_LINK_COUNT` bail-out. The change is clearly marked `// CBM patch:` inline.
**On re-vendor (e.g. ts_runtime → 0.26.x): re-apply this bound.**

The shared scanner helpers in `internal/cbm/vendored/common/` (`scanner.h`,
`tag.h`) originate from
[tree-sitter-html](https://github.com/tree-sitter/tree-sitter-html) (MIT,
(c) 2014 Max Brunsfeld) and carry that project's `LICENSE` in
`internal/cbm/vendored/common/`.

The core runtime headers in `internal/cbm/vendored/common/tree_sitter/`
(`alloc.h`, `array.h`, `parser.h`) are part of the tree-sitter C runtime
([tree-sitter](https://github.com/tree-sitter/tree-sitter), MIT,
(c) 2018 Max Brunsfeld) and carry their own `LICENSE` in that directory.

## Tree-sitter Grammars

165 pre-generated parsers are vendored in `internal/cbm/vendored/grammars/<lang>/`
(generated `parser.c` plus `scanner.c` where applicable, compiled statically).
Each grammar is the work of its upstream authors and each grammar directory
contains the upstream `LICENSE` file.

The **canonical provenance record** — upstream repository, pinned commit, and
cross-registry verification status for every grammar — is
[`internal/cbm/vendored/grammars/MANIFEST.md`](internal/cbm/vendored/grammars/MANIFEST.md).

**Local modification** (`internal/cbm/vendored/grammars/jsonnet/scanner.c`,
upstream [sourcegraph/tree-sitter-jsonnet](https://github.com/sourcegraph/tree-sitter-jsonnet)
@ `ddd075f1939a`): upstream keeps the external scanner's state (inside a
string, and which quote) in file-scope globals, so every parser in the process
shares one copy, and its deserialize ignores the zero-length call that starts a
parse, so each parse inherits whatever the previous one left. Indexing workers
parse in parallel, so concurrent jsonnet parses corrupted each other's strings:
a different set of files came back `parse_partial` on every index, with their
definitions and edges. A file ending inside an unterminated string also left
every later `|||` text block in the process unparseable. The CBM patch moves the
state into a per-parser payload allocated by `..._external_scanner_create()` and
resets it at the start of every deserialize; lexing logic and the serialized
state are unchanged. It is recorded with the other scanner patches in
MANIFEST.md's "Local source patches" table and pinned by
`scripts/vendored-checksums.txt`. **On re-vendor: re-apply this patch**;
`make -f Makefile.cbm lint-vendored-scanners` fails while the globals are back.

License summary:

- Nearly all grammars are **MIT**-licensed.
- `clojure` ([sogaiu/tree-sitter-clojure](https://github.com/sogaiu/tree-sitter-clojure)) is **CC0-1.0**;
  `fennel` is **CC0-1.0**; `jinja2` and `just` are **Apache-2.0**;
  `pine` is **ISC** (declared by its upstream).
- The grammars authored in-house for this project (`chialisp`, `cobol`, `form`,
  `janet`, `magma`, `protobuf`, `wolfram`) are **MIT** under the project's own
  license, (c) DeusData. Each ships the repository's own LICENSE, byte-identical
  to the root copy; they carry no third-party copyright because there is no
  third party. `chialisp` is a generic s-expression grammar for the Chia
  smart-coin language, written for this project because no usable public
  grammar exists; its source and corpus tests live in
  `tools/tree-sitter-chialisp/`.
- Twenty-one further grammars (`arkts`, `assembly`, `bash`, `cfml`, `cfscript`, `cpp`,
  `css`, `dotenv`, `haskell`, `java`, `javascript`, `pascal`, `pine`, `powershell`, `qml`,
  `rust`, `sql`, `tsx`, `typescript`, `vba`, `vbnet`) are
  self-maintained forks that retain their original upstream authors' licenses —
  see the manifest for per-grammar provenance. `arkts` is a first-party derivative of
  [tree-sitter/tree-sitter-typescript](https://github.com/tree-sitter/tree-sitter-typescript)
  (MIT, (c) 2017 Max Brunsfeld; on the
  [tree-sitter-javascript](https://github.com/tree-sitter/tree-sitter-javascript)
  base, MIT, (c) 2014 Max Brunsfeld) with (c) 2026 DeusData ArkTS additions;
  its grammar source lives in `tools/tree-sitter-arkts/`. `bash`
  ([tree-sitter/tree-sitter-bash](https://github.com/tree-sitter/tree-sitter-bash),
  MIT, (c) 2017 Max Brunsfeld) is the upstream grammar with one (c) 2026 DeusData
  patch to its external scanner, so that a heredoc ends only on a line that is
  exactly its delimiter; the patch lives in `tools/tree-sitter-bash/patches/`. `java`
  ([tree-sitter/tree-sitter-java](https://github.com/tree-sitter/tree-sitter-java),
  MIT, (c) 2017 Ayman Nadeem) includes a (c) 2026 DeusData patch to accept
  `final` on record pattern components in `tools/tree-sitter-java/`. `javascript`
  ([tree-sitter/tree-sitter-javascript](https://github.com/tree-sitter/tree-sitter-javascript),
  MIT, (c) 2014 Max Brunsfeld) and `tsx`
  ([tree-sitter/tree-sitter-typescript](https://github.com/tree-sitter/tree-sitter-typescript)'s
  `tsx` dialect, MIT, (c) 2017 Max Brunsfeld, on the same javascript base) are
  the upstream grammars with one (c) 2026 DeusData patch that lets a lone `&`
  appear in JSX strings and text; their grammar sources live in
  `tools/tree-sitter-javascript/` and `tools/tree-sitter-tsx/`. `typescript`
  (the same upstream's `typescript` dialect, MIT, (c) 2017 Max Brunsfeld) and
  `tsx` share one grammar source, `tools/tree-sitter-tsx/define-grammar.js`,
  with three (c) 2026 DeusData rules so that a tagged template with type
  arguments, a call whose type argument is `typeof import(...)` and an array
  of an import type in a type argument parse. They were contributed by
  DavidHLP, Kiborgik and lorenzozanee, the third follows pradipk1978's
  upstream proposal, and the reports came from dazaiio, Kiborgik and
  infodao-sys; the `typescript` grammar file lives in
  `tools/tree-sitter-typescript/`. `rust`
  ([tree-sitter/tree-sitter-rust](https://github.com/tree-sitter/tree-sitter-rust),
  MIT, (c) 2017 Maxim Sokolov) is the upstream grammar with one (c) 2026 DeusData
  rule that accepts an attribute before any tuple element; `cpp`
  ([tree-sitter/tree-sitter-cpp](https://github.com/tree-sitter/tree-sitter-cpp),
  MIT, (c) 2014 Max Brunsfeld, on tree-sitter-c's grammar) is the upstream grammar
  with two (c) 2026 DeusData rules, for the explicit instantiation of a class
  template and for an empty braced default argument. Kiborgik contributed
  those rules and the Rust rule. The C++ fork also uses an external token
  to distinguish reflection splices from globally qualified subscripts (#3702);
  their grammar sources live in `tools/tree-sitter-rust/` and `tools/tree-sitter-cpp/`.
  `css` ([tree-sitter/tree-sitter-css](https://github.com/tree-sitter/tree-sitter-css),
  MIT, (c) 2018 Max Brunsfeld) is the upstream grammar with two (c) 2026 DeusData rules,
  for named container queries and Tailwind's `@custom-variant`, and four lines in its
  external scanner; the scanner marker follows spencer-thompson's idea in
  tree-sitter/tree-sitter-css#106. `powershell`
  ([airbus-cert/tree-sitter-powershell](https://github.com/airbus-cert/tree-sitter-powershell),
  MIT, (c) 2023 Airbus CERT) is upstream's v0.26.6 with one (c) 2026 DeusData rule that
  adds the -cin, -cnotin, -iin and -inotin operators, the first two also proposed by
  Abica in airbus-cert/tree-sitter-powershell#69. Both were contributed by Kiborgik;
  their grammar sources live in `tools/tree-sitter-css/` and
  `tools/tree-sitter-powershell/`.
  `pascal`
  ([Isopod/tree-sitter-pascal](https://github.com/Isopod/tree-sitter-pascal),
  MIT, (c) 2018 Benjamin Gray) is the upstream grammar with one (c) 2026
  DeusData patch that accepts non-ASCII letters in identifiers; its grammar
  source lives in `tools/tree-sitter-pascal/`. `haskell`
  ([tree-sitter/tree-sitter-haskell](https://github.com/tree-sitter/tree-sitter-haskell),
  MIT, (c) 2014 Max Brunsfeld) is the upstream grammar with one (c) 2026
  DeusData patch that stops an escaped char literal at its closing quote; its
  grammar source lives in `tools/tree-sitter-haskell/`. `sql`
  ([DerekStride/tree-sitter-sql](https://github.com/DerekStride/tree-sitter-sql),
  MIT, (c) 2021 Derek Stride) is the upstream grammar with one (c) 2026
  DeusData patch that accepts the SQLite syntax of real migration files
  (PRAGMA, AUTOINCREMENT, WITHOUT ROWID, trigger bodies, virtual tables); its
  grammar source lives in `tools/tree-sitter-sql/`. `vba` and `vbnet` are described
  in their own sections below.

### tree-sitter-vba

- **Project:** [harumiWeb/tree-sitter-vba](https://github.com/harumiWeb/tree-sitter-vba)
- **License:** MIT
- **Copyright:** (c) 2026 harumiWeb
- **Vendored at:** `internal/cbm/vendored/grammars/vba/`
- **Pinned commit:** `83c5c3c3c721` (v0.14.5)
- **Notes:** Visual Basic for Applications and Visual Basic 6 grammar (its
  `vba` dialect), maintained here as a self-maintained fork without local
  changes: upstream does not track its generated parser, so its grammar source
  (`common/define-grammar.js` and `vba/grammar.js`, byte-identical to
  upstream) and the regeneration recipe live in `tools/tree-sitter-vba/`, and
  the parser is generated in this repository with tree-sitter-cli 0.25.10.
  Upstream's `THIRD_PARTY_LICENSE.md` covers only its test fixtures, none of
  which is carried here. VB6/VBA extraction (#2564) uses it as
  `CBM_LANG_VB6`; provenance hashes are in
  `internal/cbm/vendored/grammars/MANIFEST.md`.

### tree-sitter-vbnet (with CodeGraph's real-world VB.NET patch)

- **Project:** [govindbanura/tree-sitter-vbnet](https://github.com/govindbanura/tree-sitter-vbnet)
- **License:** MIT
- **Copyright:** (c) 2025 Govind Banura
- **Patch:** `docs/grammars/tree-sitter-vbnet.patch` from
  [colbymchenry/codegraph](https://github.com/colbymchenry/codegraph)
  (CodeGraph), MIT, (c) 2026 Colby Mchenry. The patch rewrites much of the
  grammar and adds the external scanner (`scanner.c`), so CodeGraph's license
  text ships next to the code as `LICENSE-codegraph`.
- **Vendored at:** `internal/cbm/vendored/grammars/vbnet/`
- **Pinned commits:** grammar `538b7087bf80` (v0.1-beta); patch `fe7542b6f6a4`
- **Notes:** Visual Basic .NET grammar, maintained here as a self-maintained
  fork: the grammar source, the verbatim patch and the regeneration recipe live
  in `tools/tree-sitter-vbnet/`, and the parser is generated in this repository
  with tree-sitter-cli 0.25.10 (upstream checks in no generated sources). One
  local patch of ours, (c) 2026 DeusData, makes the scanner stop at text that
  cannot be XML (`tools/tree-sitter-vbnet/patches/xml-literal-tag-syntax.patch`).
  The grammar is vendored ahead of VB.NET extraction (#1179); provenance hashes
  are in `internal/cbm/vendored/grammars/MANIFEST.md`.

### tree-sitter-plsql

- **Project:** [AndreasMaierDe/tree-sitter-plsql](https://github.com/AndreasMaierDe/tree-sitter-plsql)
- **License:** MIT
- **Copyright:** (c) 2022 AndreasMaierDe
- **Vendored at:** `internal/cbm/vendored/grammars/plsql/`
- **Pinned commit:** `28aebef209be`
- **Notes:** Community-maintained grammar for Oracle PL/SQL; not in the
  nvim-treesitter or Helix registries (`community-niche` in the manifest). No
  external scanner. One local patch: `parser.c`'s
  `#include <tree_sitter/parser.h>` is changed to the quoted form used by every
  other vendored grammar, as documented in
  `internal/cbm/vendored/grammars/MANIFEST.md`. PL/SQL support was originally
  contributed in PR #1033 by Oğuz (@ouzsrcm).

### tree-sitter-iec61131-3-st

- **Project:** [HeytalePazguato/tree-sitter-iec61131-3-st](https://github.com/HeytalePazguato/tree-sitter-iec61131-3-st)
- **License:** MIT
- **Copyright:** (c) 2026 Jorge Centeno
- **Vendored at:** `internal/cbm/vendored/grammars/st/`
- **Pinned commit:** `00e24f50f8de`
- **Notes:** Community-maintained grammar for IEC 61131-3 Structured Text; not in
  the nvim-treesitter or Helix registries (`community-niche` in the manifest).
  Ships `parser.c` plus an external `scanner.c`. No local patches.

### tree-sitter-objectscript (UDL + routine)

- **Project:** [intersystems/tree-sitter-objectscript](https://github.com/intersystems/tree-sitter-objectscript)
- **License:** MIT
- **Copyright:** (c) 2025 InterSystems Corporation
- **Vendored at:** `internal/cbm/vendored/grammars/objectscript_udl/`, `internal/cbm/vendored/grammars/objectscript_routine/`
- **Pinned commit:** `25cf0f67a380` (tag `v1.11.0`; refreshed from `a7ffcdf` on 2026-11-13)
- **Notes:** InterSystems-maintained grammar for the ObjectScript language (InterSystems IRIS / Caché). Vendor-maintained; not in nvim-treesitter or Helix registries. Each `scanner.c`'s upstream `#include "../../common/scanner.h"` is repointed to a per-directory `objectscript_common.h` copied from upstream `common/scanner.h`; two loop counters in that copy are widened from `uint8_t` to `int`, and each `scanner.c` guards its deserialize `memcpy` against an empty state, as documented in `internal/cbm/vendored/grammars/MANIFEST.md`.

## Vendored C/C++ Libraries

| Library | Path | License | Project |
|---------|------|---------|---------|
| SQLite 3 | `vendored/sqlite3/` | Public Domain | [sqlite.org](https://www.sqlite.org/) |
| mimalloc | `vendored/mimalloc/` | MIT | [microsoft/mimalloc](https://github.com/microsoft/mimalloc) |
| yyjson | `vendored/yyjson/` | MIT | [ibireme/yyjson](https://github.com/ibireme/yyjson) |
| xxHash | `vendored/xxhash/` | BSD-2-Clause | [Cyan4973/xxHash](https://github.com/Cyan4973/xxHash) |
| TRE | `vendored/tre/` | BSD-2-Clause | [laurikari/tre](https://github.com/laurikari/tre) |
| LZ4 | `internal/cbm/vendored/lz4/` | BSD-2-Clause (library files) | [lz4/lz4](https://github.com/lz4/lz4) |
| Zstandard | `internal/cbm/vendored/zstd/` | BSD-3-Clause (dual BSD / GPLv2 — BSD selected) | [facebook/zstd](https://github.com/facebook/zstd) |
| simplecpp | `internal/cbm/vendored/simplecpp/` | 0BSD | [danmar/simplecpp](https://github.com/danmar/simplecpp) |
| Verstable | `internal/cbm/vendored/verstable/` | MIT | [JacksonAllan/Verstable](https://github.com/JacksonAllan/Verstable) |
| wyhash | `internal/cbm/vendored/wyhash/` | Unlicense (public domain) | [wangyi-fudan/wyhash](https://github.com/wangyi-fudan/wyhash) |

Local modifications to these libraries are documented next to the
vendored sources: `vendored/sqlite3/PATCHES.md` (raising the Unix VFS
`MAX_PATHNAME` ceiling from 512 to 4096 to match CBM's 4 KiB path support)
and `vendored/mimalloc/PATCHES.md` (the upstream source pin, mimalloc v3.5.3
at commit `d4881d33`, plus the macOS decommit-recommit change and one comment
rewording). Patches must be reapplied on every upstream refresh and are
covered by `scripts/vendored-checksums.txt`.

The graph-UI HTTP server is a first-party implementation
(`src/ui/httpd.c` + `src/ui/http_server.c`) — no third-party HTTP library
is used.

## Embedded Model Data

Semantic vector search uses static token embeddings derived from the
**nomic-embed-code** model, vendored in `vendored/nomic/`:

- **Model:** [nomic-ai/nomic-embed-code](https://huggingface.co/nomic-ai/nomic-embed-code)
- **License:** Apache License 2.0
- **Copyright:** (c) Nomic AI

See `vendored/nomic/NOTICE` for the exact derivation procedure
(per-token inference + int8 quantization via `scripts/extract_nomic_vectors.py`).

## Embedded Character Data (PDF text layer)

The PDF text-layer extractor (`internal/cbm/pdf/`) carries static tables
derived from the following sources. No upstream source code is included.

- **Adobe Glyph List** — the glyph-name subset in `internal/cbm/pdf/pdf_tables.c`
  (the names of the standard Latin encodings and common symbols, mapped to
  Unicode) follows [adobe-type-tools/agl-aglfn](https://github.com/adobe-type-tools/agl-aglfn)
  `glyphlist.txt`.
  - **License:** BSD-3-Clause
  - **Copyright:** Copyright 2002-2019 Adobe (http://www.adobe.com/).
- **Adobe core-14 font metrics** — the advance widths of the printable ASCII
  range of Helvetica and Times-Roman in `pdf_tables.c` (used only for a
  standard-14 font that omits its `/Widths`) are the values of Adobe's
  core-14 AFM files. The AFM files themselves are not distributed.
  - **Copyright:** Copyright (c) 1985, 1987, 1989, 1990, 1997 Adobe Systems
    Incorporated. All Rights Reserved.
- **Unicode Character Database** — `internal/cbm/pdf/pdf_unicode.c` (NFKC of
  each code point, canonical compositions, character classes) is generated
  by `scripts/gen-pdf-unicode.py` from CPython's `unicodedata` (Unicode
  16.0.0).
  - **License:** Unicode License v3 (text below)
  - **Copyright:** Copyright © 1991-2026 Unicode, Inc.
- The base encodings (Standard, WinAnsi, MacRoman, Symbol) are those of
  ISO 32000-1, Annex D.

Adobe Glyph List license (BSD-3-Clause):

```
Copyright 2002-2019 Adobe (http://www.adobe.com/).

Redistribution and use in source and binary forms, with or without
modification, are permitted provided that the following conditions are
met:

Redistributions of source code must retain the above copyright notice,
this list of conditions and the following disclaimer.

Redistributions in binary form must reproduce the above copyright
notice, this list of conditions and the following disclaimer in the
documentation and/or other materials provided with the distribution.

Neither the name of Adobe nor the names of its contributors may be
used to endorse or promote products derived from this software without
specific prior written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS
"AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT
LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR
A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT
HOLDER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL,
SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT
LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY
THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
(INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
```

Unicode License v3:

```
UNICODE LICENSE V3

COPYRIGHT AND PERMISSION NOTICE

Copyright © 1991-2026 Unicode, Inc.

NOTICE TO USER: Carefully read the following legal agreement. BY
DOWNLOADING, INSTALLING, COPYING OR OTHERWISE USING DATA FILES, AND/OR
SOFTWARE, YOU UNEQUIVOCALLY ACCEPT, AND AGREE TO BE BOUND BY, ALL OF THE
TERMS AND CONDITIONS OF THIS AGREEMENT. IF YOU DO NOT AGREE, DO NOT
DOWNLOAD, INSTALL, COPY, DISTRIBUTE OR USE THE DATA FILES OR SOFTWARE.

Permission is hereby granted, free of charge, to any person obtaining a
copy of data files and any associated documentation (the "Data Files") or
software and any associated documentation (the "Software") to deal in the
Data Files or Software without restriction, including without limitation
the rights to use, copy, modify, merge, publish, distribute, and/or sell
copies of the Data Files or Software, and to permit persons to whom the
Data Files or Software are furnished to do so, provided that either (a)
this copyright and permission notice appear with all copies of the Data
Files or Software, or (b) this copyright and permission notice appear in
associated Documentation.

THE DATA FILES AND SOFTWARE ARE PROVIDED "AS IS", WITHOUT WARRANTY OF ANY
KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF
MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT OF
THIRD PARTY RIGHTS.

IN NO EVENT SHALL THE COPYRIGHT HOLDER OR HOLDERS INCLUDED IN THIS NOTICE
BE LIABLE FOR ANY CLAIM, OR ANY SPECIAL INDIRECT OR CONSEQUENTIAL DAMAGES,
OR ANY DAMAGES WHATSOEVER RESULTING FROM LOSS OF USE, DATA OR PROFITS,
WHETHER IN AN ACTION OF CONTRACT, NEGLIGENCE OR OTHER TORTIOUS ACTION,
ARISING OUT OF OR IN CONNECTION WITH THE USE OR PERFORMANCE OF THE DATA
FILES OR SOFTWARE.

Except as contained in this notice, the name of a copyright holder shall
not be used in advertising or otherwise to promote the sale, use or other
dealings in these Data Files or Software without prior written
authorization of the copyright holder.
```

## Hybrid LSP — Reference Language Servers

The Hybrid LSP layer (`internal/cbm/lsp/`) is an original C implementation
written for this project. **It contains no source code from any language
server.** Its type-resolution behavior is structurally inspired by, and
validated for output compatibility against, the published behavior of the
following language servers and language specifications. They are listed here
as acknowledgment; their licenses are noted for reference:

| Language | Reference implementation / specification | Upstream license |
|----------|-------------------------------------------|------------------|
| TypeScript / JavaScript | tsserver ([microsoft/TypeScript](https://github.com/microsoft/TypeScript)), [typescript-go](https://github.com/microsoft/typescript-go) | Apache-2.0 |
| Python | [pyright](https://github.com/microsoft/pyright) | MIT |
| Go | gopls ([golang/tools](https://github.com/golang/tools)) | BSD-3-Clause |
| PHP | PHP language reference + Composer PSR-4 autoloading specification | — |
| C# | Roslyn ([dotnet/roslyn](https://github.com/dotnet/roslyn)) | MIT |
| C / C++ | clangd ([llvm/llvm-project](https://github.com/llvm/llvm-project)) | Apache-2.0 WITH LLVM-exception |
| Java | Java Language Specification; output parity with [Eclipse JDT LS](https://github.com/eclipse-jdtls/eclipse.jdt.ls) | EPL-2.0 (reference only) |
| Kotlin | Kotlin language specification; [fwcd/kotlin-language-server](https://github.com/fwcd/kotlin-language-server) | MIT |
| Rust | [rust-analyzer](https://github.com/rust-lang/rust-analyzer) | MIT OR Apache-2.0 |

### Standard-library type data

The stdlib type registries in `internal/cbm/lsp/generated/` were produced as
follows:

- **Python** (`python_stdlib_data.c`) — generated from
  [python/typeshed](https://github.com/python/typeshed) type stubs
  (commit `a7912d521e16ff63caf7a8b64b9072542be36777`), **Apache-2.0**,
  (c) the typeshed contributors. The generator is `scripts/gen-py-stdlib.py`.
- **Go** (`go_stdlib_data.c`) — generated by introspecting the public API of
  the Go standard library ([golang/go](https://github.com/golang/go),
  BSD-3-Clause).
- **Java, Kotlin, C#, PHP, C/C++, Rust** — hand-curated from public API
  documentation and language specifications; no upstream source code was
  extracted or transcribed.

## Embedded Graph UI

Release binaries built with `--with-ui` embed the compiled `graph-ui/`
frontend bundle. Its npm dependencies (React, three.js, @react-three/*,
radix-ui, lucide-react, tailwindcss, and friends) are all under permissive
licenses (MIT / ISC / Apache-2.0 / Zlib); the exact set is recorded in
`graph-ui/package.json` and `graph-ui/package-lock.json`, and the per-package
license texts of the production bundle are appended to the
`THIRD_PARTY_NOTICES.md` shipped inside the `-ui` release archives
(generated by `scripts/gen-ui-licenses.py`).
