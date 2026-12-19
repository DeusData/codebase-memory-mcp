/*
 * cbm self-maintained fork of tree-sitter-typescript's `tsx` dialect
 * (JSX lone ampersands, #1736, and generic tagged templates, #1975)
 *
 * Copyright (c) 2017 Max Brunsfeld            (tree-sitter-typescript, MIT)
 * Copyright (c) 2014 Max Brunsfeld            (tree-sitter-javascript base, MIT)
 * Copyright (c) 2026 DeusData                 (the #1736 and #1975 patches)
 *
 * The VENDORED parser ships upstream's MIT LICENSE byte-identical; our copyright
 * for the patch lives here, with the source, and in THIRD_PARTY.md.
 *
 * Fork provenance (pinned; the same commits our vendored typescript/arkts use):
 *   tree-sitter/tree-sitter-typescript @ 75b3874edb2dc714fb1fd77a32013d0f8699989f (v0.23.2)
 *     tsx/grammar.js            -> this file (require path made local)
 *     common/define-grammar.js  -> ./define-grammar.js (local JavaScript
 *                                  require and patches/generic-tagged-templates.patch)
 *     common/scanner.h          -> src/_common_scanner.h (byte-identical)
 *     tsx/src/scanner.c         -> src/scanner.c (include path made local)
 *   tree-sitter/tree-sitter-javascript @ 3a837b6f3658ca3618f2022f8707e29739c91364
 *     (v0.23.1, the version tree-sitter-typescript v0.23.2's package-lock pins)
 *     grammar.js -> ./javascript-grammar.js = upstream +
 *                   ../tree-sitter-javascript/patches/jsx-lone-ampersand.patch
 *
 * The shared call_expression rule also feeds ../tree-sitter-typescript/.
 * Regenerate both parsers when changing it. Each dialect pins its own CLI.
 *
 * Regenerate (ABI 15 -- the vendored runtime ceiling; NEVER use a CLI >= 0.26,
 * which emits ABI 16):
 *   cd tools/tree-sitter-tsx
 *   npx tree-sitter-cli@0.25.10 generate
 *   npx tree-sitter-cli@0.25.10 test
 *   cp src/parser.c ../../internal/cbm/vendored/grammars/tsx/parser.c
 *   cp src/tree_sitter/*.h ../../internal/cbm/vendored/grammars/tsx/tree_sitter/
 */

const defineGrammar = require('./define-grammar');

module.exports = defineGrammar('tsx');
