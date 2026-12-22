import { useEffect, useRef, useState } from 'react';
import { callToolJson } from '../provider/rpc-transport';
import { reviewRequest, type ReviewAction } from './verificationRequest';

type Row = Record<string, unknown>;
type Claim = { id: string; verdict: string; change: string; eligible: boolean; replayed: boolean; status: string; reason?: string; before?: string; blocker?: string; root?: string };
type Evidence = {
    run: string; project?: string; generation?: string; claims: Claim[]; removed: string[];
    nodes: { kind: string; value?: string; statement: string }[];
    links: { provider: string; consumer: string }[];
    detail?: { id: string; result: Row };
};
type Context = { project: string; generation?: string; onNavigate?: (path: string, line: number, name: string) => void };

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
            replayed: c.replayed, status: text(c.status), reason: optional(c.reason), before: optional(c.before),
            blocker: optional(c.blocked_by), root: optional(c.root_blocker) };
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
    const byId = new Map(claims.map(c => [c.id, c]));
    const dependencies = new Set(links.map(edge => edge.consumer + '/' + edge.provider));
    for (const c of claims) {
        if (!c.blocker && !c.root) continue; // Earlier producers omitted both fields.
        requireField(!c.eligible && c.blocker && c.root);
        const seen = new Set<string>();
        let node: Claim = c;
        while (node.blocker) {
            requireField(!seen.has(node.id) && dependencies.has(node.id + '/' + node.blocker));
            seen.add(node.id);
            const provider = byId.get(node.blocker);
            requireField(provider && !provider.eligible);
            node = provider;
        }
        requireField(node.id === c.root);
    }
    const detail = batch.detail === undefined ? undefined : object(batch.detail);
    if (detail) requireField(ids.has(id(detail.id)));
    return { run, project: optional(graph.project), generation: optional(graph.generation), claims,
        removed: list(batch.removed, 64).map(id), nodes, links,
        detail: detail && { id: id(detail.id), result: object(detail.result) } };
}

function sourceLocation(result: Row, project: string, generation?: string) {
    const { file, start_line: line, qualified_name: name } = result;
    if (result.project !== project || result.store_generation !== generation ||
        typeof file !== 'string' || /[\\:\x00-\x1f]/.test(file) ||
        file.split('/').some(part => !part || part === '.' || part === '..') ||
        typeof line !== 'number' || !Number.isSafeInteger(line) || line < 1 ||
        typeof name !== 'string' || !name) return;
    return { file, line, name };
}

export function EvidenceView({ data, project, generation, onNavigate, native = false }: Context & { data: Evidence; native?: boolean }) {
    const [selected, select] = useState('');
    const current = data.claims.find(c => c.id === selected) ?? data.claims[0];
    const freshness = data.project && data.project !== project ? 'Different project' :
        !data.project || !generation || !data.generation || generation === 'legacy' ? 'Snapshot unconfirmed' :
        data.generation !== generation ? 'Different generation' : 'Identifiers match';
    const location = freshness === 'Identifiers match' && data.detail?.id === current.id
        ? sourceLocation(data.detail.result, project, generation) : undefined;
    const count = (verdict: string) => data.claims.filter(c => c.verdict === verdict).length;
    return <article>
        <h3>{data.run} · {data.project ?? 'No project'} · {data.generation ?? 'No generation'}</h3>
        <p role="status">{freshness} · {native ? 'native comparison' : 'unverified import'}</p>
        <p>{count('PROVEN')} proven · {count('DISPROVEN')} refuted · {count('UNKNOWN')} unknown · {data.claims.filter(c => c.eligible).length} eligible · {data.claims.filter(c => c.blocker || c.change === 'dependency_blocked').length} blocked</p>
        {data.removed.length > 0 && <p>Removed obligations · {data.removed.join(', ')}</p>}
        <label>Claim <select value={current.id} onChange={event => select(event.target.value)}>
            {data.claims.map(c => <option key={c.id} value={c.id}>{c.id} · {c.change}</option>)}
        </select></label>
        <div aria-live="polite">
            <h3>{current.before && current.before + ' → '}{current.verdict} · {current.eligible ? 'eligible' : 'ineligible'}</h3>
            <p>{current.status} · {current.change} · {current.replayed ? 'replayed by producer' : 'no replay reported'}</p>
            {current.reason && <p>{current.reason}</p>}
            {current.blocker && current.blocker !== current.root &&
                <button onClick={() => select(current.blocker!)}>Blocked by {current.blocker}</button>}
            {current.root && <button onClick={() => select(current.root!)}>Root blocker · {current.root}</button>}
            {location && onNavigate && <button onClick={() => onNavigate(location.file, location.line, location.name)}>
                Open source · {location.file}:{location.line}</button>}
            {data.links.map(({ provider, consumer }, i) => provider === current.id || consumer === current.id ?
                <button key={i} onClick={() => select(provider === current.id ? consumer : provider)}>
                    {provider === current.id ? 'Used by ' + consumer : 'Depends on ' + provider}</button> : null)}
            <dl>{data.nodes.filter(n => n.statement === current.id).map((n, i) =>
                <div key={i}><dt>{n.kind}</dt><dd>{n.value ?? 'Unavailable'}</dd></div>)}</dl>
            {data.detail?.id === current.id ?
                <details><summary>Reported scope and evidence</summary><pre>{JSON.stringify(data.detail.result, null, 2)}</pre></details> :
                <p>For detailed evidence, request this claim with claim_id and import the new result.</p>}
        </div>
    </article>;
}

type Mode = 'inspect' | ReviewAction;
const actions = { inspect: 'Inspect run', replay: 'Replay certificate', compare: 'Compare revisions' };

function ReviewForm({ mode, ...context }: Context & { mode: Mode }) {
    const raw = useRef<HTMLTextAreaElement>(null);
    const active = useRef<AbortController | null>(null);
    const [data, setData] = useState<Evidence>();
    const [answer, setAnswer] = useState<Row>();
    const [error, setError] = useState('');
    const [pending, setPending] = useState(false);
    useEffect(() => () => active.current?.abort(), []);
    function clear() {
        active.current?.abort();
        active.current = null;
        setPending(false);
        setError('');
        setData(undefined);
        setAnswer(undefined);
    }
    async function submit() {
        clear();
        const value = raw.current?.value ?? '';
        const controller = new AbortController();
        active.current = controller;
        try {
            if (mode === 'inspect') {
                setData(readEvidence(value));
                return;
            }
            const args = reviewRequest(value, mode, context.project, context.generation);
            setPending(true);
            const result = await callToolJson('verify', args, { signal: controller.signal });
            if (controller.signal.aborted) return;
            const row = object(result);
            if (mode === 'compare' && row.overlay) setData(readEvidence(JSON.stringify(row)));
            else setAnswer(row);
        } catch (e) {
            if (!controller.signal.aborted) setError(e instanceof SyntaxError ? 'Paste valid JSON.' :
                (e as Error).name === 'RpcError' ? 'Native review failed. Check the request and server version.' : (e as Error).message);
        } finally {
            if (!controller.signal.aborted) {
                active.current = null;
                setPending(false);
            }
        }
    }
    return <>
        {mode === 'inspect' ?
            <p>Paste a CLI or MCP result with overlay enabled. Inspection stays in this view and sends no request.</p> :
            <p>Submit verify arguments to this Lens server. {mode === 'replay' ?
                'Include action “replay”, the original claim and its certificate.' :
                'Include action “compare” and two sources or two manifest strings. Enable overlay on the candidate for a dependency view.'}</p>}
        <textarea aria-label={mode === 'inspect' ? 'Verification result JSON' : 'Verification request JSON'}
            ref={raw} rows={5} spellCheck={false} autoComplete="off" onChange={clear} />
        <button disabled={pending} onClick={() => void submit()}>{actions[mode]}</button>
        {pending && <button onClick={clear}>Cancel</button>}
        {error && <p role="alert">{error}</p>}
        {data && <EvidenceView data={data} {...context} native={mode !== 'inspect'} />}
        {answer && <article>
            <h3 role="status">Native result · {[answer.change, answer.verdict, answer.status].filter(v => typeof v === 'string').join(' · ') || 'See details'}</h3>
            {typeof answer.reason === 'string' && <p>{answer.reason}</p>}
            <details><summary>Full checker response</summary><pre>{JSON.stringify(answer, null, 2)}</pre></details>
        </article>}
    </>;
}

export default function VerificationEvidence(props: Context) {
    const dialog = useRef<HTMLDialogElement>(null);
    const [mode, setMode] = useState<Mode>('inspect');
    const [session, setSession] = useState(0);
    function reset() {
        setMode('inspect');
        setSession(previous => previous + 1);
    }
    const navigate: Context['onNavigate'] = props.onNavigate && ((path, line, name) => {
        dialog.current?.close();
        props.onNavigate?.(path, line, name);
    });
    return <>
        <button className="atlas-arch-tab" aria-haspopup="dialog" onClick={() => dialog.current?.showModal()}>Verification</button>
        <dialog ref={dialog} className="atlas-verification" aria-label="Verification evidence" onClose={reset}
            onKeyDown={event => event.stopPropagation()}>
            <button className="close" onClick={() => dialog.current?.close()}>Close</button>
            <h2>Verification evidence</h2>
            <label>Review mode <select value={mode} onChange={event => setMode(event.target.value as Mode)}>
                <option value="inspect">Inspect saved report</option>
                <option value="replay">Replay certificate</option>
                <option value="compare">Compare revisions</option>
            </select></label>
            <ReviewForm key={JSON.stringify([props.project, props.generation, mode, session])}
                {...props} mode={mode} onNavigate={navigate} />
        </dialog>
    </>;
}
