import { canonical, snapshot } from './json.mjs';

// All results belong to one run. Entries must be bound to read-only tools.
export function createReadRun({ registry, store, load, namespace, now = () => Date.now() }) {
  if (
    !registry ||
    typeof store !== 'function' ||
    typeof load !== 'function' ||
    typeof namespace !== 'string' ||
    !namespace
  )
    throw new Error('INVALID_READ_RUN');
  for (const entry of Object.values(registry)) {
    if (
      !entry ||
      entry.readOnly !== true ||
      typeof entry.call !== 'function' ||
      typeof entry.account !== 'string' ||
      !entry.account ||
      typeof entry.accountKey !== 'string' ||
      !entry.accountKey
    )
      throw new Error('INVALID_READ_REGISTRY');
  }
  const stateKey = `${namespace}/state`;
  const state = load(stateKey) ?? { version: 1, entries: [], views: [] };
  if (state.version !== 1 || !Array.isArray(state.entries) || !Array.isArray(state.views))
    throw new Error('INVALID_READ_STATE');
  let reading = false;
  let readTail = Promise.resolve(),
    queuedReads = 0;
  function save() {
    store(stateKey, state);
  }
  function refreshViewState() {
    const latest = load(stateKey);
    if (latest === undefined || latest === null) return;
    if (latest.version !== 1 || !Array.isArray(latest.entries) || !Array.isArray(latest.views))
      throw new Error('INVALID_READ_STATE');
    state.entries = latest.entries;
    state.views = latest.views;
  }
  function transportDiagnostic(error) {
    const names = ['Error', 'TypeError', 'AbortError', 'TimeoutError', 'McpError', 'RpcError'];
    const codes = [
      'ECONNRESET',
      'ECONNREFUSED',
      'ENOTFOUND',
      'ETIMEDOUT',
      'EAI_AGAIN',
      'ABORT_ERR',
      'UND_ERR_CONNECT_TIMEOUT',
      'UND_ERR_SOCKET',
    ];
    const code = error?.code ?? error?.cause?.code;
    const status = error?.status ?? error?.statusCode;
    return {
      name: names.includes(error?.name) ? error.name : 'Error',
      ...(codes.includes(code) || Number.isSafeInteger(code) ? { code } : {}),
      ...(Number.isInteger(status) && status >= 100 && status <= 599 ? { httpStatus: status } : {}),
    };
  }
  function entryById(id) {
    const entry = Number.isSafeInteger(id) && id >= 0 ? state.entries[id] : undefined;
    if (!entry || entry.id !== id) throw new Error('UNKNOWN_READ_RESULT');
    return entry;
  }
  function validate(request) {
    const entry =
      request && typeof request.tool === 'string' && Object.hasOwn(registry, request.tool)
        ? registry[request.tool]
        : null;
    if (
      !entry ||
      !request.args ||
      typeof request.args !== 'object' ||
      Array.isArray(request.args) ||
      Object.keys(request).some((k) => !['tool', 'args', 'snapshot', 'retry'].includes(k)) ||
      (request.snapshot !== undefined && (typeof request.snapshot !== 'string' || !request.snapshot)) ||
      (request.retry !== undefined && typeof request.retry !== 'boolean')
    )
      throw new Error('INVALID_READ_REQUEST');
    const args = snapshot(request.args);
    if (!args || Array.isArray(args) || typeof args !== 'object') throw new Error('INVALID_READ_REQUEST');
    if (args.account !== undefined && args.account !== entry.account) throw new Error('ACCOUNT_MISMATCH');
    const key = JSON.stringify([
      request.tool,
      entry.accountKey,
      request.snapshot ?? 'initial',
      canonical(args),
    ]);
    return { request: { ...request, args }, entry, key };
  }
  async function read(requests, options = {}) {
    let plan, concurrency, stopAccountOnFailure, validationError;
    try {
      ({ concurrency = 4, stopAccountOnFailure = false } = options);
      if (
        !Array.isArray(requests) ||
        !requests.length ||
        requests.length > 48 ||
        !Number.isInteger(concurrency) ||
        concurrency < 1 ||
        concurrency > 4 ||
        typeof stopAccountOnFailure !== 'boolean'
      )
        throw new Error('INVALID_READ_PLAN');
      plan = Array.from(requests, validate);
    } catch (error) {
      validationError = error;
    }
    // A caller may submit separate stream plans together. Queue those plans so
    // their failure cannot abandon an already dispatched page or race its state.
    queuedReads++;
    const operation = readTail.then(() => {
      if (validationError) throw validationError;
      return readPlan(plan, concurrency, stopAccountOnFailure);
    });
    const settled = operation.finally(() => {
      queuedReads--;
      if (!queuedReads) readTail = Promise.resolve();
    });
    // An invalid plan also cancels later queued plans before they dispatch.
    readTail = settled;
    return settled;
  }
  async function readPlan(plan, concurrency, stopAccountOnFailure) {
    if (reading) throw new Error('INVALID_READ_PLAN');
    const groups = new Map(),
      records = new Array(plan.length);
    for (const [index, job] of plan.entries()) {
      if (!groups.has(job.entry.accountKey)) groups.set(job.entry.accountKey, []);
      groups.get(job.entry.accountKey).push({ ...job, index });
    }
    const queue = [...groups.values()];
    let executed = 0,
      reused = 0;
    reading = true;
    try {
      const workers = await Promise.allSettled(
        Array.from({ length: Math.min(concurrency, queue.length) }, async () => {
          while (queue.length) {
            const group = queue.shift();
            for (const job of group) {
              let saved = state.entries.findLast((e) => e.key === job.key);
              const reuse = saved && (saved.status === 'success' || !job.request.retry);
              const halted =
                stopAccountOnFailure &&
                state.entries.some(
                  (entry) => entry.accountKey === job.entry.accountKey && entry.accountStop === true,
                );
              if (!reuse && halted) {
                const timestamp = now();
                saved = {
                  id: state.entries.length,
                  key: job.key,
                  tool: job.request.tool,
                  accountKey: job.entry.accountKey,
                  snapshot: job.request.snapshot ?? 'initial',
                  startedAt: timestamp,
                  retrievedAt: timestamp,
                  durationMs: 0,
                  status: 'account_halted',
                  accountStop: true,
                };
                state.entries.push(saved);
                save();
              } else if (!reuse) {
                const startedAt = now();
                let result, status, received, transportError;
                try {
                  received = await job.entry.call(job.request.args, {
                    snapshot: job.request.snapshot ?? 'initial',
                  });
                  status =
                    !received || typeof received !== 'object' || Array.isArray(received)
                      ? 'transport_error'
                      : received?.isError
                        ? 'upstream_error'
                        : 'success';
                } catch (error) {
                  status = 'transport_error';
                  transportError = transportDiagnostic(error);
                }
                result = status === 'transport_error' ? undefined : received;
                const completedAt = now();
                const accountStop = stopAccountOnFailure && status !== 'success';
                saved = {
                  id: state.entries.length,
                  key: job.key,
                  tool: job.request.tool,
                  accountKey: job.entry.accountKey,
                  snapshot: job.request.snapshot ?? 'initial',
                  startedAt,
                  retrievedAt: completedAt,
                  durationMs: completedAt - startedAt,
                  status,
                  ...(accountStop ? { accountStop: true } : {}),
                  ...(transportError ? { transportError } : {}),
                  ...(result === undefined ? {} : { result }),
                };
                state.entries.push(saved);
                save();
                executed++;
              } else reused++;
              records[job.index] = {
                id: saved.id,
                tool: saved.tool,
                accountKey: saved.accountKey,
                status: saved.status,
                reused: Boolean(reuse),
                startedAt: saved.startedAt,
                retrievedAt: saved.retrievedAt,
                durationMs: saved.durationMs,
                ...(saved.transportError ? { transportError: saved.transportError } : {}),
              };
            }
          }
        }),
      );
      const failure = workers.find((worker) => worker.status === 'rejected');
      if (failure) throw failure.reason;
    } finally {
      reading = false;
    }
    return {
      records,
      coverage: {
        requested: plan.length,
        executed,
        reused,
        complete: records.every((e) => e.status === 'success'),
      },
    };
  }
  function get(id) {
    return entryById(id);
  }
  function decodeResult(result) {
    if (!result || typeof result !== 'object' || !Array.isArray(result.content)) return result;
    return {
      ...result,
      content: result.content.map((block) => {
        if (block?.type !== 'text' || typeof block.text !== 'string') return block;
        try {
          const value = JSON.parse(block.text);
          const { text, ...metadata } = block;
          return { ...metadata, format: 'json', value };
        } catch {
          return { ...block, format: 'text' };
        }
      }),
    };
  }
  function decode(id) {
    const saved = entryById(id);
    if (saved.result === undefined && saved.status !== 'success')
      return { status: saved.status, isError: true };
    return decodeResult(saved.result);
  }
  function openView(name, value) {
    refreshViewState();
    if (typeof name !== 'string' || !name || state.views.some((v) => v.name === name))
      throw new Error('READ_VIEW_EXISTS_OR_INVALID');
    if (value?.then) throw new Error('INVALID_READ_VIEW');
    const source = JSON.stringify(value);
    if (typeof source !== 'string') throw new Error('INVALID_READ_VIEW');
    state.views.push({ name, source, offset: 0, pendingEnd: null });
    save();
    return { name, totalChars: source.length };
  }
  function acknowledgeView(name, end) {
    refreshViewState();
    const item = state.views.find((v) => v.name === name);
    if (!item || item.pendingEnd === null || end !== item.pendingEnd) throw new Error('INVALID_VIEW_ACK');
    item.offset = end;
    item.pendingEnd = null;
    save();
  }
  function view(name, maxChars = 8000, { acknowledgeEnd } = {}) {
    refreshViewState();
    let item = state.views.find((v) => v.name === name);
    if (!item || !Number.isInteger(maxChars) || maxChars < 128 || maxChars > 16000)
      throw new Error('INVALID_READ_VIEW');
    // Only acknowledge a fragment after the caller has actually received it
    // without output truncation. Issuing a tool response is not proof of reading.
    if (acknowledgeEnd !== undefined) {
      acknowledgeView(name, acknowledgeEnd);
      item = state.views.find((v) => v.name === name);
    }
    const start = item.offset;
    let end = Math.min(start + maxChars, item.source.length);
    if (
      end < item.source.length &&
      /[\uD800-\uDBFF]/.test(item.source[end - 1]) &&
      /[\uDC00-\uDFFF]/.test(item.source[end])
    )
      end--;
    const jsonFragment = item.source.slice(start, end);
    item.pendingEnd = end;
    save();
    return {
      format: 'json_fragment_v1',
      name,
      start,
      end,
      totalChars: item.source.length,
      jsonFragment,
      sourceEnd: end === item.source.length,
      acknowledgeEnd: end,
      acknowledgedComplete: item.offset === item.source.length,
      nextOffset: end === item.source.length ? null : end,
    };
  }
  function coverage() {
    return {
      reads: state.entries.map(({ result, key, ...metadata }) => metadata),
      views: state.views.map(({ name, source, offset, pendingEnd }) => ({
        name,
        totalChars: source.length,
        acknowledgedChars: offset,
        remainingChars: source.length - offset,
        pendingEnd,
        complete: offset === source.length,
      })),
    };
  }
  return { read, get, decode, openView, view, acknowledgeView, coverage };
}
