export type ReviewAction = 'replay' | 'compare';

function fields(value: unknown): Record<string, unknown> {
    if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error('Expected a JSON object.');
    return value as Record<string, unknown>;
}

// Lens submits only deliberate review requests. The native checker validates the actual claim.
export function reviewRequest(raw: string, action: ReviewAction, project: string, generation?: string) {
    // Reserve room for the tool name, method, numeric ID and RPC envelope.
    if (raw.length > 1048576 || new TextEncoder().encode(raw).length > 1048576 - 128)
        throw new Error('Use the CLI for requests near or above 1 MiB.');
    const args = fields(JSON.parse(raw));
    if (args.action !== action || 'ledger' in args || Object.values(args).some(value => typeof value !== 'string'))
        throw new Error('Paste verify arguments with the selected action and string fields only.');
    function checkPin(claim: Record<string, unknown>) {
        if ('project' in claim && claim.project !== project)
            throw new Error('Choose a request for the active project.');
        if (('file' in claim || 'rule' in claim || 'qualified_name' in claim) &&
            (!project || args.project !== project || !generation || generation === 'legacy' || claim.expected_generation !== generation))
            throw new Error('Indexed claims need the active project and its current expected_generation.');
    }
    checkPin(args);
    if (action === 'replay') {
        if (!args.certificate || 'hint' in args || 'manifest' in args || 'base_manifest' in args || 'base_source' in args)
            throw new Error('Supply the original claim with its certificate and no search hint.');
    } else if ('manifest' in args || 'base_manifest' in args) {
        for (const key of ['base_manifest', 'manifest']) {
            if (typeof args[key] !== 'string') throw new Error('Supply both manifests as JSON strings.');
            const { claims } = fields(JSON.parse(args[key]));
            if (!Array.isArray(claims) || !claims.length || claims.length > 64)
                throw new Error('Each manifest needs 1 to 64 claims.');
            for (const item of claims) checkPin(fields(fields(item).request));
        }
    } else if (!args.base_source || !(args.source || args.file)) {
        throw new Error('Supply base_source and a candidate source or indexed file.');
    }
    return args;
}
