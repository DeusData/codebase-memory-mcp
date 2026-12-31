/*
 * cbm build of tree-sitter-typescript's `typescript` dialect, from the shared
 * fork source in ../tree-sitter-tsx.
 *
 * Copyright (c) 2017 Max Brunsfeld            (tree-sitter-typescript, MIT)
 * Copyright (c) 2014 Max Brunsfeld            (tree-sitter-javascript base, MIT)
 * Copyright (c) 2026 DeusData                 (the cbm hunks in ../tree-sitter-tsx)
 *
 * The VENDORED parser ships upstream's MIT LICENSE byte-identical; our copyright
 * for the changes lives with the source and in THIRD_PARTY.md.
 *
 * Provenance (the pin our vendored typescript parser comes from):
 *   tree-sitter/tree-sitter-typescript @ 75b3874edb2dc714fb1fd77a32013d0f8699989f (v0.23.2)
 *     typescript/grammar.js -> this file (require path made local)
 *     common/define-grammar.js lives once, in ../tree-sitter-tsx/define-grammar.js,
 *     so a rule change there reaches both dialects.
 *
 * Regenerate (ABI 14, upstream's own generator for this dialect; the tsx dialect
 * uses 0.25.10 / ABI 15, see ../tree-sitter-tsx/grammar.js):
 *   cd tools/tree-sitter-typescript
 *   npx tree-sitter-cli@0.24.4 generate --abi 14
 *   npx tree-sitter-cli@0.24.4 test
 *   cp src/parser.c ../../internal/cbm/vendored/grammars/typescript/parser.c
 * The generated src/ files are not tracked here (.gitignore): the vendored
 * parser.c is the tracked copy. src/scanner.c includes the vendored scanner.
 * The shared corpus cases in test/corpus are valid TSX too; run them there by
 * copying them into ../tree-sitter-tsx/test/corpus before its `test`.
 */

const defineGrammar = require('../tree-sitter-tsx/define-grammar');

module.exports = defineGrammar('typescript');
