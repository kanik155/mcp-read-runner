import { canonical, snapshot } from './json.mjs';

// A collector owns the page loop and records exactly which results were fetched.
export function createReadCollector({ run, makeRun, store, load, namespace }) {
  const stateKey = namespace + '/collector';
  function readState() {
    const value = load(stateKey) ?? { version: 1, phases: [], streams: [] };
    if (value.version !== 1 || !Array.isArray(value.phases) || !Array.isArray(value.streams))
      throw new Error('INVALID_COLLECTOR_STATE');
    return value;
  }
  let state = readState();
  let tail = Promise.resolve();
  const signatureOf = (value) => JSON.stringify(canonical(value));
  const save = () => store(stateKey, state);
  const keyOK = (key) => typeof key === 'string' && /^[A-Za-z0-9][A-Za-z0-9_:/.-]{0,159}$/.test(key);
  const pathOK = (path) =>
    Array.isArray(path) &&
    path.length <= 16 &&
    path.every((part) => typeof part === 'string' || (Number.isSafeInteger(part) && part >= 0));
  function at(value, path) {
    for (const part of path) {
      if (!value || typeof value !== 'object' || !Object.hasOwn(value, part)) return { found: false };
      value = value[part];
    }
    return { found: true, value };
  }
  function code(error) {
    return error instanceof Error &&
      [
        'INVALID_COLLECTOR_STATE',
        'INVALID_COLLECTOR_PHASE',
        'COLLECTOR_PHASE_SCOPE_CHANGED',
        'COLLECTOR_INVALID_READ_RESULT',
        'INVALID_COLLECTOR_STREAM',
        'COLLECTOR_STREAM_TOOL_MISMATCH',
        'COLLECTOR_STREAM_SCOPE_CHANGED',
        'COLLECTOR_PAGE_PATH_MISSING',
        'COLLECTOR_INVALID_OFFSET_PAGE',
        'COLLECTOR_OFFSET_NO_PROGRESS',
        'COLLECTOR_INVALID_CURSOR_PAGE',
        'COLLECTOR_CURSOR_CYCLE',
        'COLLECTOR_CURSOR_MISSING',
        'COLLECTOR_CURSOR_STATE_MISSING',
        'INVALID_COLLECTOR_STREAMS',
        'INVALID_COLLECTOR_STEP',
        'INVALID_READ_PLAN',
        'INVALID_READ_REQUEST',
        'ACCOUNT_MISMATCH',
        'INVALID_READ_STATE',
        'UNKNOWN_READ_RESULT',
      ].includes(error.message)
      ? error.message
      : 'COLLECTOR_OPERATION_FAILED';
  }
  function serial(operation) {
    const result = tail.then(async () => {
      try {
        state = readState();
        if (makeRun) run = makeRun();
        return await operation();
      } catch (error) {
        let coverage = {};
        try {
          coverage = summary();
        } catch {}
        return { version: 'read-collector-v1', status: 'failed', error: code(error), ...coverage };
      }
    });
    tail = result.then(
      () => undefined,
      () => undefined,
    );
    return result;
  }
  function phaseView(phase) {
    return {
      key: phase.key,
      status: phase.status,
      recordIds: phase.records.map((record) => record.id),
      records: phase.records,
      ...(phase.coverage ? { coverage: phase.coverage } : {}),
      ...(phase.error ? { error: phase.error } : {}),
    };
  }
  function streamView(stream) {
    return {
      key: stream.spec.key,
      tool: stream.spec.tool,
      status: stream.status,
      pages: stream.pages.length,
      recordIds: stream.pages.map((page) => page.id),
      ...(stream.error ? { error: stream.error } : {}),
    };
  }
  function summary(value = state) {
    return {
      phases: value.phases.map(phaseView),
      streams: value.streams.map(streamView),
      registeredPhasesComplete: value.phases.every((phase) => phase.status === 'complete'),
      registeredStreamsComplete:
        value.streams.length > 0 && value.streams.every((stream) => stream.status === 'complete'),
      needsAdvance: value.streams.some((stream) => stream.status === 'ready'),
      unresolvedStep: Boolean(value.pendingStep),
    };
  }
  function unresolved() {
    return state.pendingStep || state.phases.some((phase) => phase.status === 'running');
  }
  function waitForHandle() {
    return {
      version: 'read-collector-v1',
      status: 'unresolved',
      error: 'COLLECTOR_PHASE_HANDLE_REQUIRED',
      ...summary(),
    };
  }
  function checkedReadResult(result, expected) {
    if (
      !result ||
      !Array.isArray(result.records) ||
      result.records.length !== expected ||
      !result.coverage ||
      typeof result.coverage.complete !== 'boolean'
    )
      throw new Error('COLLECTOR_INVALID_READ_RESULT');
    return result.records;
  }
  function readPhase(input) {
    let copied,
      invalid = false;
    try {
      copied = snapshot(input);
    } catch {
      invalid = true;
    }
    return serial(async () => {
      input = copied;
      if (invalid) throw new Error('INVALID_COLLECTOR_PHASE');
      if (
        !input ||
        !keyOK(input.key) ||
        !Array.isArray(input.requests) ||
        !input.requests.length ||
        input.requests.length > 48 ||
        Object.keys(input).some((key) => !['key', 'requests', 'concurrency'].includes(key))
      )
        throw new Error('INVALID_COLLECTOR_PHASE');
      const requests = input.requests,
        concurrency = input.concurrency ?? 4;
      const signature = signatureOf([requests, concurrency]);
      const old = state.phases.find((phase) => phase.key === input.key);
      if (old) {
        if (old.signature !== signature) throw new Error('COLLECTOR_PHASE_SCOPE_CHANGED');
        if (old.status === 'running')
          return {
            version: 'read-collector-v1',
            reusedPhase: true,
            ...phaseView(old),
            status: 'unresolved',
            error: 'COLLECTOR_PHASE_HANDLE_REQUIRED',
          };
        return { version: 'read-collector-v1', reusedPhase: true, ...phaseView(old) };
      }
      if (unresolved()) return waitForHandle();
      const phase = { key: input.key, signature, status: 'running', records: [] };
      state.phases.push(phase);
      save();
      try {
        const result = await run.read(requests, { concurrency, stopAccountOnFailure: true });
        phase.records = checkedReadResult(result, requests.length).map((record, requestIndex) => ({
          ...record,
          requestIndex,
        }));
        phase.coverage = result.coverage;
        phase.status = result.coverage.complete ? 'complete' : 'failed';
      } catch (error) {
        phase.status = 'failed';
        phase.error = code(error);
      }
      save();
      return { version: 'read-collector-v1', reusedPhase: false, ...phaseView(phase) };
    });
  }
  function validateSpec(spec) {
    if (
      !spec ||
      !keyOK(spec.key) ||
      typeof spec.tool !== 'string' ||
      !spec.tool ||
      Object.keys(spec).some(
        (key) =>
          ![
            'key',
            'tool',
            'args',
            'seedRecordId',
            'seedPath',
            'pagePath',
            'pagination',
            'continuation',
          ].includes(key),
      ) ||
      !spec.args ||
      typeof spec.args !== 'object' ||
      Array.isArray(spec.args) ||
      !Number.isSafeInteger(spec.seedRecordId) ||
      spec.seedRecordId < 0 ||
      !pathOK(spec.seedPath ?? []) ||
      !pathOK(spec.pagePath ?? []) ||
      !spec.pagination ||
      !['cursor', 'offset'].includes(spec.pagination.type) ||
      !spec.continuation ||
      spec.continuation.argument === 'account' ||
      !['cursor_only', 'retain_arguments'].includes(spec.continuation.mode) ||
      typeof spec.continuation.argument !== 'string' ||
      !/^[A-Za-z][A-Za-z0-9_]*$/.test(spec.continuation.argument)
    )
      throw new Error('INVALID_COLLECTOR_STREAM');
    const pagination = spec.pagination;
    if (
      Object.keys(pagination).some(
        (key) =>
          !['type', 'cursorPath', 'morePath', 'donePath', 'itemsPath', 'offsetPath', 'totalPath'].includes(
            key,
          ),
      ) ||
      Object.keys(spec.continuation).some((key) => !['mode', 'argument'].includes(key))
    )
      throw new Error('INVALID_COLLECTOR_STREAM');
    for (const name of ['cursorPath', 'morePath', 'donePath', 'itemsPath', 'offsetPath', 'totalPath'])
      if (pagination[name] !== undefined && !pathOK(pagination[name]))
        throw new Error('INVALID_COLLECTOR_STREAM');
    if (
      (pagination.type === 'cursor' && !pathOK(pagination.cursorPath)) ||
      (pagination.type === 'offset' &&
        (!pathOK(pagination.itemsPath) ||
          !pathOK(pagination.totalPath) ||
          spec.continuation.mode !== 'retain_arguments'))
    )
      throw new Error('INVALID_COLLECTOR_STREAM');
    const seed = run.get(spec.seedRecordId);
    if (seed.tool !== spec.tool) throw new Error('COLLECTOR_STREAM_TOOL_MISMATCH');
    const originalArgs = JSON.parse(seed.key)[3];
    // The canonical read key binds the original filter and page size.
    if (JSON.stringify(originalArgs) !== signatureOf(spec.args))
      throw new Error('COLLECTOR_STREAM_SCOPE_CHANGED');
    if (
      pagination.type === 'offset' &&
      (!Number.isSafeInteger(spec.args[spec.continuation.argument] ?? 0) ||
        (spec.args[spec.continuation.argument] ?? 0) < 0)
    )
      throw new Error('INVALID_COLLECTOR_STREAM');
    return spec;
  }
  function applyPage(stream, id, path, expectedOffset, append) {
    const record = run.get(id);
    if (append)
      stream.pages.push({ id, path, ...(expectedOffset === undefined ? {} : { expectedOffset }) });
    delete stream.error;
    if (record.status !== 'success') {
      stream.status = 'failed';
      stream.error = 'COLLECTOR_PAGE_READ_FAILED';
      return;
    }
    const scoped = at(run.decode(id), path);
    if (!scoped.found) throw new Error('COLLECTOR_PAGE_PATH_MISSING');
    const pagination = stream.spec.pagination;
    if (pagination.type === 'offset') {
      const items = at(scoped.value, pagination.itemsPath),
        total = at(scoped.value, pagination.totalPath);
      const returned = pagination.offsetPath ? at(scoped.value, pagination.offsetPath) : { found: false };
      if (
        !items.found ||
        !Array.isArray(items.value) ||
        !total.found ||
        !Number.isSafeInteger(total.value) ||
        total.value < 0 ||
        (returned.found && returned.value !== expectedOffset)
      )
        throw new Error('COLLECTOR_INVALID_OFFSET_PAGE');
      const next = expectedOffset + items.value.length;
      if (next > total.value && items.value.length > 0) throw new Error('COLLECTOR_INVALID_OFFSET_PAGE');
      if (next >= total.value) {
        stream.status = 'complete';
        delete stream.nextOffset;
      } else if (!items.value.length) throw new Error('COLLECTOR_OFFSET_NO_PROGRESS');
      else {
        stream.status = 'ready';
        stream.nextOffset = next;
      }
      return;
    }
    const cursor = at(scoped.value, pagination.cursorPath);
    const more = pagination.morePath ? at(scoped.value, pagination.morePath) : { found: false };
    const done = pagination.donePath ? at(scoped.value, pagination.donePath) : { found: false };
    if (cursor.found && cursor.value !== null && typeof cursor.value !== 'string')
      throw new Error('COLLECTOR_INVALID_CURSOR_PAGE');
    if ((more.found && typeof more.value !== 'boolean') || (done.found && typeof done.value !== 'boolean'))
      throw new Error('COLLECTOR_INVALID_CURSOR_PAGE');
    if (cursor.found && typeof cursor.value === 'string' && cursor.value) {
      if (stream.seenCursors.includes(cursor.value)) throw new Error('COLLECTOR_CURSOR_CYCLE');
      stream.seenCursors.push(cursor.value);
      stream.nextCursor = cursor.value;
      stream.status = 'ready';
    } else if ((more.found && more.value === true) || (done.found && done.value === false))
      throw new Error('COLLECTOR_CURSOR_MISSING');
    else if (
      (cursor.found && (cursor.value === '' || cursor.value === null)) ||
      (more.found && more.value === false) ||
      (done.found && done.value === true)
    ) {
      stream.status = 'complete';
      delete stream.nextCursor;
    } else throw new Error('COLLECTOR_CURSOR_STATE_MISSING');
  }
  function parsePage(stream, id, path, expectedOffset, append = true) {
    try {
      applyPage(stream, id, path, expectedOffset, append);
      if (stream.status !== 'failed') delete stream.error;
    } catch (error) {
      stream.status = 'failed';
      stream.error = code(error);
    }
  }
  // A failed provider read or protection check stops that exact account for
  // the rest of this run. Selector mistakes are different: they may still be
  // repaired against an already retained page without another provider call.
  function haltFailedAccounts() {
    const halted = new Set();
    for (const stream of state.streams) {
      if (
        stream.status !== 'failed' ||
        !['COLLECTOR_PAGE_READ_FAILED', 'COLLECTOR_ACCOUNT_HALTED'].includes(stream.error)
      )
        continue;
      halted.add(run.get(stream.spec.seedRecordId).accountKey);
    }
    for (const stream of state.streams)
      if (stream.status === 'ready' && halted.has(run.get(stream.spec.seedRecordId).accountKey)) {
        stream.status = 'failed';
        stream.error = 'COLLECTOR_ACCOUNT_HALTED';
      }
    return halted;
  }
  function registerStreams(specs) {
    let copied,
      invalid = false;
    try {
      copied = snapshot(specs);
    } catch {
      invalid = true;
    }
    return serial(async () => {
      specs = copied;
      if (invalid) throw new Error('INVALID_COLLECTOR_STREAMS');
      if (unresolved()) return waitForHandle();
      if (!Array.isArray(specs) || !specs.length || specs.length > 48)
        throw new Error('INVALID_COLLECTOR_STREAMS');
      const checked = specs.map(validateSpec);
      if (new Set(checked.map((spec) => spec.key)).size !== checked.length)
        throw new Error('INVALID_COLLECTOR_STREAMS');
      const scope = (spec) =>
        signatureOf([
          spec.key,
          spec.tool,
          spec.args,
          spec.seedRecordId,
          spec.pagination.type,
          spec.continuation,
        ]);
      for (const spec of checked) {
        const existing = state.streams.find((stream) => stream.spec.key === spec.key);
        if (
          existing &&
          signatureOf(existing.spec) !== signatureOf(spec) &&
          (existing.status !== 'failed' || scope(existing.spec) !== scope(spec))
        )
          throw new Error('COLLECTOR_STREAM_SCOPE_CHANGED');
      }
      for (const spec of checked) {
        const existing = state.streams.find((stream) => stream.spec.key === spec.key);
        if (existing) {
          // Account safety stops are not selector errors and cannot be
          // cleared by re-registering a differently shaped stream.
          if (existing.status === 'failed' && existing.error === 'COLLECTOR_ACCOUNT_HALTED') continue;
          if (
            signatureOf(existing.spec) !== signatureOf(spec) ||
            (existing.status === 'failed' && existing.error === 'COLLECTOR_CURSOR_STATE_MISSING')
          ) {
            existing.spec = spec;
            const last = existing.pages.at(-1);
            parsePage(
              existing,
              last.id,
              existing.pages.length === 1 ? (spec.seedPath ?? []) : (spec.pagePath ?? []),
              last.expectedOffset,
              false,
            );
          }
          continue;
        }
        const stream = { spec, status: 'ready', pages: [], seenCursors: [] };
        state.streams.push(stream);
        const offset = spec.args[spec.continuation.argument] ?? 0;
        parsePage(stream, spec.seedRecordId, spec.seedPath ?? [], offset);
      }
      haltFailedAccounts();
      save();
      return {
        version: 'read-collector-v1',
        status: state.streams.some((stream) => stream.status === 'failed') ? 'failed' : 'registered',
        ...summary(),
      };
    });
  }
  function advance(options = {}) {
    let copied,
      invalid = false;
    try {
      copied = snapshot(options);
    } catch {
      invalid = true;
    }
    return serial(async () => {
      if (
        invalid ||
        !copied ||
        Object.keys(copied).some((key) => !['maxReads', 'maxPagesPerStream', 'concurrency'].includes(key))
      )
        throw new Error('INVALID_COLLECTOR_STEP');
      const { maxReads = 48, maxPagesPerStream = 10, concurrency = 4 } = copied;
      if (
        ![maxReads, maxPagesPerStream, concurrency].every(Number.isInteger) ||
        maxReads < 1 ||
        maxReads > 48 ||
        maxPagesPerStream < 1 ||
        maxPagesPerStream > 10 ||
        concurrency < 1 ||
        concurrency > 4
      )
        throw new Error('INVALID_COLLECTOR_STEP');
      if (unresolved()) return waitForHandle();
      state.pendingStep = true;
      save();
      let requested = 0,
        executed = 0,
        reused = 0;
      const advanced = new Map();
      try {
        while (requested < maxReads) {
          haltFailedAccounts();
          const selectedAccounts = new Set();
          const ready = state.streams
            .filter((stream) => {
              if (stream.status !== 'ready' || (advanced.get(stream.spec.key) ?? 0) >= maxPagesPerStream)
                return false;
              const accountKey = run.get(stream.spec.seedRecordId).accountKey;
              if (selectedAccounts.has(accountKey)) return false;
              selectedAccounts.add(accountKey);
              return true;
            })
            .slice(0, maxReads - requested);
          if (!ready.length) break;
          const requests = ready.map((stream) => {
            const spec = stream.spec;
            const args =
              spec.continuation.mode === 'cursor_only'
                ? Object.hasOwn(spec.args, 'account')
                  ? { account: spec.args.account }
                  : {}
                : snapshot(spec.args);
            args[spec.continuation.argument] =
              spec.pagination.type === 'cursor' ? stream.nextCursor : stream.nextOffset;
            return { tool: spec.tool, args };
          });
          const result = await run.read(requests, { concurrency, stopAccountOnFailure: true });
          const records = checkedReadResult(result, ready.length);
          requested += requests.length;
          executed += result.coverage.executed;
          reused += result.coverage.reused;
          for (const [index, stream] of ready.entries()) {
            advanced.set(stream.spec.key, (advanced.get(stream.spec.key) ?? 0) + 1);
            parsePage(stream, records[index].id, stream.spec.pagePath ?? [], stream.nextOffset);
          }
          haltFailedAccounts();
          save();
        }
      } finally {
        delete state.pendingStep;
        save();
      }
      return {
        version: 'read-collector-v1',
        status: state.streams.some((stream) => stream.status === 'failed')
          ? 'failed'
          : state.streams.some((stream) => stream.status === 'ready')
            ? 'partial'
            : 'complete',
        requested,
        executed,
        reused,
        ...summary(),
      };
    });
  }
  return Object.freeze({
    version: 'read-collector-v1',
    readPhase,
    registerStreams,
    advance,
    summary: () => summary(readState()),
  });
}
