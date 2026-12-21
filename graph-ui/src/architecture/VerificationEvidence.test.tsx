// @vitest-environment jsdom
import { act } from 'react';
import { createRoot } from 'react-dom/client';
import { describe, expect, it } from 'vitest';
import { EvidenceView, readEvidence } from './VerificationEvidence';

const provider = { id: 'api', verdict: 'UNKNOWN', change: 'lost_proof', status: 'unsupported', eligible: false, replayed: false, reason: 'Unsupported call' };
const consumer = { ...provider, id: 'mobile', verdict: 'PROVEN', status: 'current', change: 'dependency_blocked', reason: undefined };
const batch = {
    run: 'new', generation: '7', claims: [consumer, provider], removed: ['previous'],
    overlay: {
        run: 'new', project: 'demo', generation: '7',
        nodes: [consumer, provider].map(c => ({ id: c.id + ':goal', kind: 'Obligation', value: c.verdict, statement: c.id })),
        edges: [{ run: 'new', from: 'mobile:goal', to: 'api:goal', type: 'DEPENDS_ON', statement: 'mobile' }],
    },
};

describe('imported verification', () => {
    it('rejects empty, mixed, duplicate, dangling and oversized evidence', () => {
        for (const value of [{}, { ...batch, claims: [] }, { ...batch, run: 'other' },
            { ...batch, generation: '6' }, { ...batch, claims: [consumer, consumer] },
            { ...batch, overlay: { ...batch.overlay, nodes: [] } }, { ...batch, claims: [{ ...provider, eligible: true }] }]) {
            expect(() => readEvidence(JSON.stringify(value))).toThrow();
        }
        expect(() => readEvidence(' '.repeat(2_100_000) + JSON.stringify(batch))).toThrow();
    });

    it('keeps eligibility separate, shows snapshot mismatch and links both directions', async () => {
        const data = readEvidence(JSON.stringify({ structuredContent: batch }));
        const host = document.createElement('div');
        const root = createRoot(host);
        const render = (project: string, generation?: string) =>
            act(async () => root.render(<EvidenceView data={data} project={project} generation={generation} />));
        await render('demo', '8');
        expect(host.textContent).toContain('Different generation');
        expect(host.textContent).toContain('0 eligible');
        expect(host.textContent).toContain('dependency_blocked');
        expect(host.textContent).toContain('previous');
        const button = Array.from(host.querySelectorAll('button')).find(b => b.textContent?.includes('Depends on'));
        expect(button).toBeDefined();
        await act(async () => button!.click());
        expect(host.textContent).toContain('Unsupported call');
        expect(host.textContent).toContain('Used by');
        await render('other', '7');
        expect(host.textContent).toContain('Different project');
        await render('demo');
        expect(host.textContent).toContain('unconfirmed');
        await render('demo', '7');
        expect(host.textContent).toContain('Identifiers match');
        expect(host.textContent).toContain('unverified import');
        await act(async () => root.unmount());
    });
});
