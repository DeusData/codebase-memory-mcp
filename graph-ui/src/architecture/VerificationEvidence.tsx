import { useRef, useState } from 'react';

type Row = Record<string, unknown>;
type Claim = { id: string; verdict: string; change: string; eligible: boolean; replayed: boolean; status: string; reason?: string; before?: string };
type Evidence = {
    run: string; project?: string; generation?: string; claims: Claim[]; removed: string[];
    nodes: { kind: string; value?: string; statement: string }[];
    links: { provider: string; consumer: string }[];
    detail?: { id: string; result: string };
};
type Context = { project: string; generation?: string };

function requireField(value: unknown): asserts value {
    if (!value) throw new Error('Expected a complete verification batch with overlay enabled.');
}
function object(value: unknown): Row {
    requireField(value && typeof value === 'object' && !Array.isArray(value));
    return value as Row;
}
function list(value: unknown, limit: number): unknown[] {
    requireField(Array.isArray(value) && value.length <= limit);
    return value;
}
function text(value: unknown): string {
    requireField(typeof value === 'string' && value.length > 0);
    return value;
}
function optional(value: unknown) {
    return value === undefined ? undefined : text(value);
}
function id(value: unknown) {
    requireField(/^[a-zA-Z0-9._-]{1,64}$/.test(text(value)));
    return text(value);
}

// No network, persistent state, source resolution or execution of imported requests.
export function readEvidence(raw: string): Evidence {
    if (raw.length > 2097152 || new TextEncoder().encode(raw).length > 2097152)
        throw new Error('Use a smaller run. The import limit is 2 MiB.');
    const input = object(JSON.parse(raw));
    const result = object(input.result ?? input);
    const batch = object(result.structuredContent ?? result);
    const graph = object(batch.overlay);
    const run = id(batch.run);
    requireField(graph.run === run && graph.generation === batch.generation);
    const ids = new Set<string>();
    const claims = list(batch.claims, 64).map(item => {
        const c = object(item);
        const key = id(c.id);
        requireField(!ids.has(key) && ['PROVEN', 'DISPROVEN', 'UNKNOWN'].includes(text(c.verdict)));
        requireField(typeof c.eligible === 'boolean' && typeof c.replayed === 'boolean');
        requireField(!c.eligible || (c.verdict === 'PROVEN' && c.change !== 'dependency_blocked'));
        ids.add(key);
        return { id: key, verdict: text(c.verdict), change: text(c.change), eligible: c.eligible,
            replayed: c.replayed, status: text(c.status), reason: optional(c.reason), before: optional(c.before) };
    });
    requireField(claims.length);
    const statements = new Map<string, string>();
    const nodes = list(graph.nodes, 384).map(item => {
        const n = object(item);
        const key = text(n.id);
        const statement = id(n.statement);
        requireField(ids.has(statement) && key.startsWith(statement + ':') && !statements.has(key));
        statements.set(key, statement);
        return { statement, kind: text(n.kind), value: optional(n.value) };
    });
    for (const c of claims) requireField(statements.has(c.id + ':goal'));
    const links: Evidence['links'] = [];
    for (const item of list(graph.edges, 8192)) {
        const e = object(item);
        const consumer = statements.get(text(e.from));
        const provider = statements.get(text(e.to));
        requireField(e.run === run && consumer && provider && e.statement === consumer);
        if (text(e.type) === 'DEPENDS_ON') links.push({ consumer, provider });
    }
    const detail = batch.detail === undefined ? undefined : object(batch.detail);
    if (detail) requireField(ids.has(id(detail.id)));
    return { run, project: optional(graph.project), generation: optional(graph.generation), claims,
        removed: list(batch.removed, 64).map(id), nodes, links,
        detail: detail && { id: id(detail.id), result: JSON.stringify(object(detail.result), null, 2) } };
}

export function EvidenceView({ data, project, generation }: Context & { data: Evidence }) {
    const [selected, select] = useState('');
    const current = data.claims.find(c => c.id === selected) ?? data.claims[0];
    const freshness = data.project && data.project !== project ? 'Different project' :
        !data.project || !generation || !data.generation || generation === 'legacy' ? 'Snapshot unconfirmed' :
        data.generation !== generation ? 'Different generation' : 'Identifiers match';
    const count = (verdict: string) => data.claims.filter(c => c.verdict === verdict).length;
    return <article>
        <h3>{data.run} · {data.project ?? 'No project'} · {data.generation ?? 'No generation'}</h3>
        <p role="status">{freshness} · unverified import</p>
        <p>{count('PROVEN')} proven · {count('DISPROVEN')} refuted · {count('UNKNOWN')} unknown · {data.claims.filter(c => c.eligible).length} eligible · {data.claims.filter(c => c.change === 'dependency_blocked').length} blocked</p>
        {data.removed.length > 0 && <p>Removed obligations — {data.removed.join(', ')}</p>}
        <label>Claim <select value={current.id} onChange={event => select(event.target.value)}>
            {data.claims.map(c => <option key={c.id} value={c.id}>{c.id} · {c.change}</option>)}
        </select></label>
        <div aria-live="polite">
            <h3>{current.before && current.before + ' → '}{current.verdict} · {current.eligible ? 'eligible' : 'ineligible'}</h3>
            <p>{current.status} · {current.change} · {current.replayed ? 'replayed by producer' : 'no replay reported'}</p>
            {current.reason && <p>{current.reason}</p>}
            {data.links.map(({ provider, consumer }, i) => provider === current.id || consumer === current.id ?
                <button key={i} onClick={() => select(provider === current.id ? consumer : provider)}>
                    {provider === current.id ? 'Used by ' + consumer : 'Depends on ' + provider}</button> : null)}
            <dl>{data.nodes.filter(n => n.statement === current.id).map((n, i) =>
                <div key={i}><dt>{n.kind}</dt><dd>{n.value ?? 'Unavailable'}</dd></div>)}</dl>
            {data.detail?.id === current.id ?
                <details><summary>Reported scope and evidence</summary><pre>{data.detail.result}</pre></details> :
                <p>For detailed evidence, request this claim with claim_id and import the new result.</p>}
        </div>
    </article>;
}

export default function VerificationEvidence(props: Context) {
    const dialog = useRef<HTMLDialogElement>(null);
    const raw = useRef<HTMLTextAreaElement>(null);
    const [data, setData] = useState<Evidence>();
    const [error, setError] = useState('');
    function reset() {
        setData(undefined);
        setError('');
        if (raw.current) raw.current.value = '';
    }
    function load() {
        try {
            setData(readEvidence(raw.current?.value ?? ''));
            setError('');
        } catch (e) {
            setData(undefined);
            setError(e instanceof SyntaxError ? 'Paste valid JSON.' : (e as Error).message);
        }
    }
    return <>
        <button className="atlas-arch-tab" aria-haspopup="dialog" onClick={() => dialog.current?.showModal()}>Verification</button>
        <dialog ref={dialog} className="atlas-verification" aria-label="Verification evidence" onClose={reset}
            onKeyDown={event => event.stopPropagation()}>
            <button className="close" onClick={() => dialog.current?.close()}>Close</button>
            <h2>Verification evidence</h2>
            <p>Paste a CLI or MCP verify result from a manifest with overlay enabled. Data stays in this view until closed. Replay separately with the native checker.</p>
            <textarea aria-label="Verification result JSON" ref={raw} rows={4} spellCheck={false} onChange={() => { setData(undefined); setError(''); }} />
            <button onClick={load}>Inspect run</button>
            {error && <p role="alert">{error}</p>}
            {data && <EvidenceView data={data} {...props} />}
        </dialog>
    </>;
}
