/*
 * TypeScript and TSX share tree-sitter-typescript's dialect factory at
 * 75b3874edb2dc714fb1fd77a32013d0f8699989f (MIT, (c) 2017 Max Brunsfeld).
 * See ../tree-sitter-tsx/grammar.js for the JavaScript base and scanner pins.
 * Generic tagged templates (#1975) (c) 2026 DeusData.
 *
 * Regenerate from this directory, keeping the vendored scanner and ABI 14:
 *   npx tree-sitter-cli@0.24.4 generate --abi 14
 *   cp src/parser.c ../../internal/cbm/vendored/grammars/typescript/parser.c
 */
module.exports = require('../tree-sitter-tsx/define-grammar')('typescript');
