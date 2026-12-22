// @vitest-environment jsdom
import { act } from 'react';
import { createRoot } from 'react-dom/client';
import { describe, expect, it, vi } from 'vitest';
import VerificationEvidence, { EvidenceView, readEvidence } from './VerificationEvidence';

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
    it('requires a connected blocker and limits navigation to the selected, matching snapshot', async () => {
        const blocked = { ...consumer, blocked_by: 'api', root_blocker: 'api' };
        const detail = { id: 'api', result: { file: 'lib/a.c', project: 'demo', store_generation: '7', start_line: 12, qualified_name: 'demo.a' } };
        const report = { ...batch, claims: [blocked, provider], detail };
        for (const bad of [{ blocked_by: 'other' }, { root_blocker: 'mobile' }, { eligible: true }]) {
            expect(() => readEvidence(JSON.stringify({ ...report, claims: [{ ...blocked, ...bad }, provider] }))).toThrow();
        }
        const host = document.createElement('div');
        const root = createRoot(host);
        const onNavigate = vi.fn();
        const render = (generation: string, file = 'lib/a.c') => {
            const data = readEvidence(JSON.stringify({ ...report, detail: { ...detail, result: { ...detail.result, file } } }));
            return act(async () => root.render(<EvidenceView data={data} project="demo" generation={generation} onNavigate={onNavigate} />));
        };
        await render('7');
        expect(host.textContent).not.toContain('Open source');
        await act(async () => findButton(host, 'Root blocker').click());
        expect(host.textContent).toContain('Unsupported call');
        await act(async () => findButton(host, 'Open source').click());
        expect(onNavigate).toHaveBeenCalledWith('lib/a.c', 12, 'demo.a');
        await render('8');
        expect(host.textContent).not.toContain('Open source');
        for (const path of ['../lib.c', '/abs.c', 'C:/abs.c', 'src/../file.c', 'a\\b.c']) {
            await render('7', path);
            expect(host.textContent).not.toContain('Open source');
        }
        await act(async () => root.unmount());
    });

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

function findButton(host: HTMLElement, label: string) {
    const button = Array.from(host.querySelectorAll('button')).find(b => b.textContent?.includes(label));
    expect(button, label).toBeDefined();
    return button!;
}

async function change(host: HTMLElement, selector: string, value: string) {
    const field = host.querySelector<HTMLSelectElement | HTMLTextAreaElement>(selector)!;
    const setter = Object.getOwnPropertyDescriptor(Object.getPrototypeOf(field), 'value')!.set!;
    await act(async () => {
        setter.call(field, value);
        field.dispatchEvent(new Event(field.tagName === 'SELECT' ? 'change' : 'input', { bubbles: true }));
    });
}

describe('native verification', () => {
    it('checks both manifests before submission and labels the returned comparison', async () => {
        const host = document.createElement('div');
        const root = createRoot(host);
        const fetch = vi.fn().mockResolvedValue({ ok: true, text: async () => JSON.stringify({
            result: { content: [{ type: 'text', text: JSON.stringify(batch) }] }
        }) });
        const run = (name: string, generation: string) => JSON.stringify({
            run: name, overlay: true, claims: [{ id: 'api', request: { action: 'check', rule: 'no_path', expected_generation: generation } }]
        });
        vi.stubGlobal('fetch', fetch);
        try {
            await act(async () => root.render(<VerificationEvidence project="demo" generation="7" />));
            await change(host, 'select', 'compare');
            for (const [before, after] of [['6', '7'], ['7', '6'], ['7', '7']]) {
                await change(host, 'textarea', JSON.stringify({
                    action: 'compare', project: 'demo', base_manifest: run('old', before), manifest: run('new', after)
                }));
                await act(async () => findButton(host, 'Compare revisions').click());
                if (before !== after) {
                    expect(fetch).not.toHaveBeenCalled();
                    expect(host.querySelector('[role=alert]')?.textContent).toContain('expected_generation');
                }
            }
            expect(fetch).toHaveBeenCalledOnce();
            expect(host.textContent).toContain('native comparison');
            expect(host.textContent).not.toContain('unverified import');
            await act(async () => { host.querySelector('dialog')!.dispatchEvent(new Event('close')); });
            expect(host.querySelector('textarea')?.value).toBe('');
            expect(host.textContent).not.toContain('native comparison');
        } finally {
            vi.unstubAllGlobals();
            await act(async () => root.unmount());
        }
    });

    it('never sends imports, rejects unpinned requests and clears stale answers', async () => {
        const host = document.createElement('div');
        const root = createRoot(host);
        const render = (generation: string) => act(async () => root.render(<VerificationEvidence project="demo" generation={generation} />));
        const fetch = vi.fn().mockResolvedValue({ ok: true, text: async () => JSON.stringify({
            result: { content: [{ type: 'text', text: JSON.stringify({ replay: true, verdict: 'DISPROVEN' }) }] }
        }) });
        vi.stubGlobal('fetch', fetch);
        try {
            await render('7');
            await change(host, 'textarea', JSON.stringify(batch));
            await act(async () => findButton(host, 'Inspect run').click());
            expect(host.textContent).toContain('unverified import');
            await change(host, 'select', 'replay');
            expect(host.querySelector('textarea')?.value).toBe('');
            const request = { action: 'replay', project: 'demo', file: 'a.c', expected_generation: '7', certificate: 'HV1' };
            for (const changeArgs of [{ action: 'check' }, { project: 'other' }, { expected_generation: '6' },
                { expected_generation: undefined }, { certificate: '' }, { ledger: 'db' }]) {
                await change(host, 'textarea', JSON.stringify({ ...request, ...changeArgs }));
                await act(async () => findButton(host, 'Replay certificate').click());
                expect(host.querySelector('[role=alert]')).toBeTruthy();
            }
            await change(host, 'textarea', JSON.stringify(request));
            expect(fetch).not.toHaveBeenCalled();
            await act(async () => findButton(host, 'Replay certificate').click());
            expect(fetch).toHaveBeenCalledOnce();
            expect(JSON.parse(fetch.mock.calls[0][1].body).params).toEqual({ name: 'verify', arguments: request });
            expect(host.textContent).toContain('DISPROVEN');
            await change(host, 'textarea', '{}');
            expect(host.textContent).not.toContain('DISPROVEN');
            await change(host, 'select', 'compare');
            const args = { action: 'compare', base_source: 'before', source: 'after' };
            await change(host, 'textarea', JSON.stringify(args));
            let complete!: (value: unknown) => void;
            fetch.mockImplementationOnce(() => new Promise(resolve => { complete = resolve; }));
            await act(async () => findButton(host, 'Compare revisions').click());
            expect(fetch).toHaveBeenCalledTimes(2);
            await render('8');
            expect(fetch.mock.calls[1][1].signal.aborted).toBe(true);
            await act(async () => complete({ ok: true, text: async () => JSON.stringify({
                result: { content: [{ type: 'text', text: JSON.stringify({ change: 'regressed' }) }] }
            }) }));
            expect(host.textContent).not.toContain('regressed');
            expect(host.querySelector('textarea')?.value).toBe('');
        } finally {
            vi.unstubAllGlobals();
            await act(async () => root.unmount());
        }
    });
});
