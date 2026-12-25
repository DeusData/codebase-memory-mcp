import { describe, expect, it } from 'vitest';
import { buildCoverageIndex, readCoverageAnswer } from '../app/tree-model';
import type { CoverageIndex, CoverageRecord } from '../app/tree-model';
import { DIAGNOSTIC_CATEGORIES, DIAGNOSTIC_LABELS, diagnosticAction, diagnosticCategory, diagnosticRecords, freshnessText, localDiagnosticReport } from './diagnostics-model';

describe('Existing index evidence in diagnostics', () => {
    const row = (state: CoverageRecord['state'], reason: string): CoverageRecord => ({ path: 'src/a.unknown', kind: 'file', state, reason, sources: ['check_index_coverage'] });
    it('does not infer unsupported languages from paths or arbitrary skip messages', () => {
        expect(diagnosticCategory(row('skipped', 'read failed / read'))).toBe('skipped');
        expect(diagnosticCategory(row('skipped', 'unsupported language / extract'))).toBe('unsupported');
        expect(diagnosticCategory(row('partial', '2-4'))).toBe('partial');
        expect(diagnosticCategory(row('unresolved', '[{"leaf":"printf","line":4}]'))).toBe('unresolved');
        expect(diagnosticCategory(row('not-indexed', 'gitignore'))).toBe('excluded');
        expect(diagnosticCategory(row('ignored', 'cbmignore'))).toBe('excluded');
        expect(diagnosticCategory(row('skipped', 'unknown'))).toBe('skipped');
        expect(diagnosticCategory(row('indexed', ''))).toBe('unknown');
        expect(diagnosticCategory(row('unexpected' as CoverageRecord['state'], 'mystery'))).toBe('unknown');
        expect(DIAGNOSTIC_LABELS.unknown).toBe('Unclassified coverage record');
        expect(diagnosticAction(row('indexed', ''))).toBe('Inspect the existing coverage evidence; completeness cannot be inferred from this record.');
        expect([...DIAGNOSTIC_CATEGORIES].sort()).toEqual(Object.keys(DIAGNOSTIC_LABELS).sort());
    });
    it('classifies unresolved_calls coverage entries separately from unclassified records and keeps worse states ahead', () => {
        const scopes = [{
            requestedScope: '.', scope: '.', status: 'complete', total: 3, hasMore: false,
            entries: [
                { path: 'src/Order.java', kind: 'unresolved_calls', detail: '[{"leaf":"externalPay","line":14}]' },
                { path: 'src/Mixed.java', kind: 'unresolved_calls', detail: '[{"leaf":"externalPay","line":9}]' },
                { path: 'src/Mixed.java', kind: 'parse_partial', detail: '12-18' },
            ],
        }];
        const index = buildCoverageIndex({ scopes });
        const order = index.records.get('src/Order.java')!;
        const mixed = index.records.get('src/Mixed.java')!;
        expect(diagnosticCategory(order)).toBe('unresolved');
        expect(DIAGNOSTIC_LABELS[diagnosticCategory(order)]).toBe('Unresolved calls');
        expect(diagnosticAction(order)).toContain('this file is indexed');
        expect(diagnosticAction(order)).toContain('verify unresolved calls');
        expect(diagnosticCategory(mixed)).toBe('partial');

        const report = localDiagnosticReport({
            project: 'fixture', checkedAt: '2026-09-09T12:00:00Z',
            reading: { index, scopes, answer: readCoverageAnswer({ metadata: { generation: 'g1', generation_matches: true } }) },
        });
        expect(report).toContain('- src/Order.java (file): Unresolved calls');
        expect(report).toContain('Recorded reason: [{"leaf":"externalPay","line":14}]');
        expect(report).toContain(`Next check: ${diagnosticAction(order)}`);
        expect(report).not.toContain('Unclassified coverage record');
    });
    it('orders unresolved calls below parse and skip failures and above exclusions', () => {
        const records = new Map<string, CoverageRecord>([
            ['a-excluded.ts', { path: 'a-excluded.ts', kind: 'file', state: 'not-indexed', reason: 'gitignore', sources: ['check_index_coverage'] }],
            ['b-unresolved.ts', { path: 'b-unresolved.ts', kind: 'file', state: 'unresolved', reason: '[]', sources: ['check_index_coverage'] }],
            ['c-unknown.ts', { path: 'c-unknown.ts', kind: 'file', state: 'indexed', reason: '', sources: ['check_index_coverage'] }],
            ['d-unsupported.ts', { path: 'd-unsupported.ts', kind: 'file', state: 'skipped', reason: 'unsupported language / extract', sources: ['check_index_coverage'] }],
            ['e-skipped.ts', { path: 'e-skipped.ts', kind: 'file', state: 'skipped', reason: 'read failed', sources: ['check_index_coverage'] }],
            ['f-partial.ts', { path: 'f-partial.ts', kind: 'file', state: 'partial', reason: '2-3', sources: ['check_index_coverage'] }],
        ]);
        const index: CoverageIndex = { records, truncations: [], counts: { partial: 1, skipped: 2, notIndexedDirs: 0, notIndexedFiles: 1, scopeEntries: 6 } };
        expect(diagnosticRecords(index).map((record) => diagnosticCategory(record))).toEqual([
            'partial', 'skipped', 'unsupported', 'unknown', 'unresolved', 'excluded',
        ]);
    });
    it('does not claim metadata matches prove equal content or untracked means pending', () => {
        expect(freshnessText('metadata_match')).toContain('not a content-hash guarantee');
        expect(freshnessText('not_tracked')).toContain('pending work is not confirmed');
        expect(freshnessText('metadata_changed')).toContain('changed since indexing');
        expect(freshnessText('')).toContain('not a clean result');
    });
    it('bounds a reviewable local report and retains source and uncertainty', () => {
        const entries = Array.from({ length: 205 }, (_, i) => ({ path: `src/f${i}.ts`, kind: 'parse_partial', detail: '2-3' }));
        const scopes = [{ requestedScope: '.', scope: '.', status: 'complete', total: 205, hasMore: false, entries }];
        const index = buildCoverageIndex({ scopes });
        const report = localDiagnosticReport({ project: 'fixture', checkedAt: '2026-09-09T12:00:00Z', reading: { index, scopes, answer: readCoverageAnswer({ metadata: { generation: 'g1', generation_matches: false }, caveat: 'best effort' }) } });
        expect(report).toContain('Index generation: g1');
        expect(report).toContain('not confirmed');
        expect(report).toContain('Report limited to 200 of 205 recorded paths');
        expect(report).toContain('Evidence source: check_index_coverage');
        expect(report).toContain('No source text or daemon log is attached');
        expect(report).not.toMatch(/\d+%/);
    });
});
