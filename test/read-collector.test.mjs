import assert from 'node:assert/strict';
import test from 'node:test';
import { createReadRun } from '../src/read-run.mjs';
import { createReadCollector } from '../src/read-collector.mjs';

const ok = (value) => ({
  content: [{ type: 'text', text: JSON.stringify(value) }],
  structuredContent: value,
});
const entry = (call, account = 'A') => ({
  call,
  readOnly: true,
  account,
  accountKey: 'provider/' + account,
});
function fixture(registry, namespace = 'collector-test', memory = new Map()) {
  const api = {
    registry,
    namespace,
    load: (key) => memory.get(key),
    store: (key, value) => memory.set(key, structuredClone(value)),
  };
  const run = createReadRun(api);
  const collector = createReadCollector({ ...api, run, makeRun: () => createReadRun(api) });
  return { api, run, collector, memory, fresh: () => fixture(registry, namespace, memory) };
}
const cursorSpec = (id, args = { account: 'A', limit: 100 }, extra = {}) => ({
  key: 'messages',
  tool: 'read',
  args,
  seedRecordId: id,
  seedPath: ['structuredContent'],
  pagePath: ['structuredContent'],
  pagination: { type: 'cursor', cursorPath: ['next_cursor'] },
  continuation: { argument: 'cursor', mode: 'cursor_only' },
  ...extra,
});

test('fixed read phases use the records object and retain all four results before returning', async () => {
  let calls = 0;
  const f = fixture({
    read: entry(async (args) => {
      calls++;
      return ok({ page: args.page });
    }),
  });
  const requests = [1, 2, 3, 4].map((page) => ({ tool: 'read', args: { page } }));
  const result = await f.collector.readPhase({ key: 'initial', requests });
  assert.equal(result.status, 'complete');
  assert.deepEqual(result.recordIds, [0, 1, 2, 3]);
  assert.deepEqual(
    f
      .fresh()
      .run.coverage()
      .reads.map((record) => record.id),
    [0, 1, 2, 3],
  );
  assert.deepEqual(
    result.records.map((record) => record.requestIndex),
    [0, 1, 2, 3],
  );
  assert.equal((await f.fresh().collector.readPhase({ key: 'initial', requests })).reusedPhase, true);
  assert.equal(calls, 4);
  assert.equal(
    (await f.collector.readPhase({ key: 'initial', requests: [{ tool: 'read', args: { page: 99 } }] }))
      .error,
    'COLLECTOR_PHASE_SCOPE_CHANGED',
  );
  assert.equal(calls, 4);
});

test('phase inputs are snapshotted at submission and invalid plans perform no provider reads', async () => {
  const pages = [];
  const f = fixture({
    read: entry(async (args) => {
      pages.push(args.page);
      return ok(args);
    }),
  });
  const input = { key: 'initial', requests: [{ tool: 'read', args: { page: 1 } }] };
  const pending = f.collector.readPhase(input);
  input.requests[0].args.page = 99;
  assert.equal((await pending).status, 'complete');
  const invalid = await f.collector.readPhase({
    key: 'bad',
    requests: [{ tool: 'read', args: { account: 'wrong' } }],
  });
  assert.equal(invalid.status, 'failed');
  assert.equal(invalid.error, 'ACCOUNT_MISMATCH');
  assert.deepEqual(pages, [1]);
});

test('cursor pages run inside the fixed driver, keep empty pages, and resume from the ledger', async () => {
  const calls = [];
  const f = fixture({
    read: entry(async (args) => {
      calls.push(args);
      return ok({
        matches: [],
        next_cursor: !args.cursor
          ? 'opaque-page-2'
          : args.cursor === 'opaque-page-2'
            ? 'opaque-page-3'
            : '',
      });
    }),
  });
  const args = { account: 'A', limit: 100 };
  const seed = await f.collector.readPhase({ key: 'initial', requests: [{ tool: 'read', args }] });
  assert.equal(
    (await f.collector.registerStreams([cursorSpec(seed.recordIds[0], args)])).status,
    'registered',
  );
  const partial = await f.collector.advance({ maxReads: 1 });
  assert.equal(partial.status, 'partial');
  assert.equal(partial.needsAdvance, true);
  const done = await f.fresh().collector.advance();
  assert.equal(done.status, 'complete');
  assert.equal(done.registeredStreamsComplete, true);
  assert.deepEqual(done.streams[0].recordIds, [0, 1, 2]);
  assert.deepEqual(calls, [
    { account: 'A', limit: 100 },
    { account: 'A', cursor: 'opaque-page-2' },
    { account: 'A', cursor: 'opaque-page-3' },
  ]);
  assert.equal(JSON.stringify(done).includes('opaque-page'), false);
  assert.equal((await f.fresh().collector.advance()).executed, 0);
});

test('retained-argument cursor continuation preserves query, filters and page size', async () => {
  const calls = [];
  const f = fixture({
    read: entry(async (args) => {
      calls.push(args);
      return ok({ next_cursor: args.after ? '' : 'next' });
    }),
  });
  const args = { account: 'A', query: 'synthetic query', limit: 50, includeArchived: true };
  const seed = await f.collector.readPhase({ key: 'initial', requests: [{ tool: 'read', args }] });
  await f.collector.registerStreams([
    cursorSpec(seed.recordIds[0], args, { continuation: { argument: 'after', mode: 'retain_arguments' } }),
  ]);
  assert.equal((await f.collector.advance()).status, 'complete');
  assert.deepEqual(calls[1], { ...args, after: 'next' });
});

test('one helper seed can create independent lanes without rereading the first page', async () => {
  let calls = 0;
  const f = fixture({
    read: entry(async (args) => {
      calls++;
      return ok(
        args.cursor
          ? { next_cursor: '' }
          : { sections: { recent: { next_cursor: 'r' }, mentions: { next_cursor: 'm' } } },
      );
    }),
  });
  const seed = await f.collector.readPhase({
    key: 'initial',
    requests: [{ tool: 'read', args: { account: 'A', limit: 100 } }],
  });
  const specs = ['recent', 'mentions'].map((key) =>
    cursorSpec(
      seed.recordIds[0],
      { account: 'A', limit: 100 },
      { key, seedPath: ['structuredContent', 'sections', key] },
    ),
  );
  await f.collector.registerStreams(specs);
  const done = await f.collector.advance();
  assert.equal(calls, 3);
  assert.ok(done.streams.every((stream) => stream.status === 'complete'));
});

test('missing cursors with has-more are gaps; nonempty cursors are followed even on has-more=false', async () => {
  let calls = 0;
  const f = fixture({
    read: entry(async (args) => {
      calls++;
      return ok(
        args.cursor ? { has_more: false, next_cursor: '' } : { has_more: false, next_cursor: 'next' },
      );
    }),
  });
  const seed = await f.collector.readPhase({
    key: 'initial',
    requests: [{ tool: 'read', args: { account: 'A', limit: 100 } }],
  });
  const spec = cursorSpec(seed.recordIds[0]);
  spec.pagination.morePath = ['has_more'];
  await f.collector.registerStreams([spec]);
  assert.equal((await f.collector.advance()).status, 'complete');
  assert.equal(calls, 2);
  const g = fixture({ read: entry(async () => ok({ has_more: true })) });
  const other = await g.collector.readPhase({
    key: 'initial',
    requests: [{ tool: 'read', args: { account: 'A', limit: 100 } }],
  });
  const bad = cursorSpec(other.recordIds[0]);
  bad.pagination.morePath = ['has_more'];
  const result = await g.collector.registerStreams([bad]);
  assert.equal(result.status, 'failed');
  assert.equal(result.streams[0].error, 'COLLECTOR_CURSOR_MISSING');
  assert.equal((await g.collector.advance()).executed, 0);
});

test('cursor cycles stop the stream and cannot become a false terminal page', async () => {
  let calls = 0;
  const f = fixture({
    read: entry(async () => {
      calls++;
      return ok({ next_cursor: 'same' });
    }),
  });
  const seed = await f.collector.readPhase({
    key: 'initial',
    requests: [{ tool: 'read', args: { account: 'A', limit: 100 } }],
  });
  await f.collector.registerStreams([cursorSpec(seed.recordIds[0])]);
  const done = await f.collector.advance();
  assert.equal(done.status, 'failed');
  assert.equal(done.streams[0].error, 'COLLECTOR_CURSOR_CYCLE');
  assert.equal(done.registeredStreamsComplete, false);
  assert.equal(calls, 2);
  assert.equal(f.fresh().run.coverage().reads.length, 2);
});

test('offset pagination follows the full total and preserves all original query arguments', async () => {
  const calls = [];
  const f = fixture({
    read: entry(async (args) => {
      calls.push(args);
      const offset = args.startAt ?? 0;
      return {
        content: [
          {
            type: 'text',
            text: JSON.stringify({
              startAt: offset,
              total: 5,
              issues: Array.from({ length: Math.min(2, 5 - offset) }, (_, i) => i + offset),
            }),
          },
        ],
      };
    }),
  });
  const args = { account: 'A', query: 'open issues', maxResults: 2 };
  const seed = await f.collector.readPhase({ key: 'initial', requests: [{ tool: 'read', args }] });
  await f.collector.registerStreams([
    {
      key: 'assigned',
      tool: 'read',
      args,
      seedRecordId: seed.recordIds[0],
      seedPath: ['content', 0, 'value'],
      pagePath: ['content', 0, 'value'],
      pagination: { type: 'offset', itemsPath: ['issues'], totalPath: ['total'], offsetPath: ['startAt'] },
      continuation: { mode: 'retain_arguments', argument: 'startAt' },
    },
  ]);
  const done = await f.collector.advance();
  assert.equal(done.status, 'complete');
  assert.deepEqual(calls, [args, { ...args, startAt: 2 }, { ...args, startAt: 4 }]);
});

test('empty or clamped offset pages fail without an unbounded loop', async () => {
  for (const clamp of [false, true]) {
    let calls = 0;
    const f = fixture({
      read: entry(async (args) => {
        calls++;
        return ok({
          total: 5,
          startAt: clamp ? 0 : (args.startAt ?? 0),
          issues: args.startAt ? [] : [0, 1],
        });
      }),
    });
    const args = { account: 'A', maxResults: 2 };
    const seed = await f.collector.readPhase({ key: 'initial', requests: [{ tool: 'read', args }] });
    await f.collector.registerStreams([
      {
        key: 'assigned',
        tool: 'read',
        args,
        seedRecordId: seed.recordIds[0],
        seedPath: ['structuredContent'],
        pagePath: ['structuredContent'],
        pagination: {
          type: 'offset',
          itemsPath: ['issues'],
          totalPath: ['total'],
          offsetPath: ['startAt'],
        },
        continuation: { mode: 'retain_arguments', argument: 'startAt' },
      },
    ]);
    const result = await f.collector.advance();
    assert.equal(result.status, 'failed');
    assert.equal(calls, 2);
    assert.equal(
      result.streams[0].error,
      clamp ? 'COLLECTOR_INVALID_OFFSET_PAGE' : 'COLLECTOR_OFFSET_NO_PROGRESS',
    );
  }
});

test('page limits return explicit partial coverage and a later step resumes exactly once', async () => {
  let calls = 0;
  const f = fixture({
    read: entry(async (args) => {
      calls++;
      const page = Number(args.cursor ?? 0);
      return ok({ next_cursor: page < 23 ? String(page + 1) : '' });
    }),
  });
  const seed = await f.collector.readPhase({
    key: 'initial',
    requests: [{ tool: 'read', args: { account: 'A', limit: 100 } }],
  });
  await f.collector.registerStreams([cursorSpec(seed.recordIds[0])]);
  assert.equal((await f.collector.advance()).status, 'partial');
  assert.equal(calls, 11);
  assert.equal((await f.fresh().collector.advance()).status, 'partial');
  assert.equal(calls, 21);
  const final = await f.fresh().collector.advance();
  assert.equal(final.status, 'complete');
  assert.equal(calls, 24);
  assert.equal((await f.fresh().collector.advance()).executed, 0);
});

test('metadata selector repairs use retained results without changing filters or performing API reads', async () => {
  let calls = 0;
  const f = fixture({
    read: entry(async () => {
      calls++;
      return ok({ next_cursor: '' });
    }),
  });
  const seed = await f.collector.readPhase({
    key: 'initial',
    requests: [{ tool: 'read', args: { account: 'A', limit: 100 } }],
  });
  const spec = cursorSpec(seed.recordIds[0]);
  spec.pagination.cursorPath = ['wrong'];
  assert.equal((await f.collector.registerStreams([spec])).status, 'failed');
  assert.equal((await f.collector.registerStreams([cursorSpec(seed.recordIds[0])])).status, 'registered');
  assert.equal(f.collector.summary().registeredStreamsComplete, true);
  assert.equal(calls, 1);
  const changed = cursorSpec(seed.recordIds[0], { account: 'A', limit: 50 });
  assert.equal((await f.collector.registerStreams([changed])).status, 'failed');
  assert.equal(calls, 1);
});

test('provider failures remain recorded gaps, are not retried, and independent streams finish', async () => {
  let calls = 0;
  const f = fixture({
    read: entry(async (args) => {
      calls++;
      return args.cursor === 'denied'
        ? { isError: true, content: [{ type: 'text', text: 'DENIED' }] }
        : ok({ next_cursor: args.kind === 'bad' ? 'denied' : '' });
    }),
  });
  const requests = ['bad', 'good'].map((kind) => ({ tool: 'read', args: { account: 'A', kind } }));
  const seed = await f.collector.readPhase({ key: 'initial', requests });
  await f.collector.registerStreams(
    requests.map((request, i) => cursorSpec(seed.recordIds[i], request.args, { key: request.args.kind })),
  );
  const result = await f.collector.advance();
  assert.equal(result.status, 'failed');
  assert.deepEqual(
    result.streams.map((stream) => stream.status),
    ['failed', 'complete'],
  );
  assert.equal(calls, 3);
  assert.equal((await f.collector.advance()).executed, 0);
});

test('a denied account stops its pending streams while independent accounts continue', async () => {
  const calls = [];
  const handler = (name, account) =>
    entry(async (args) => {
      calls.push({ name, continuation: Boolean(args.cursor) });
      if (name === 'first' && args.cursor)
        return { isError: true, content: [{ type: 'text', text: 'DENIED' }] };
      return ok({ next_cursor: args.cursor ? '' : 'next-' + name });
    }, account);
  const f = fixture({
    first: handler('first', 'A'),
    second: handler('second', 'A'),
    independent: handler('independent', 'B'),
  });
  const requests = [
    { tool: 'first', args: { account: 'A' } },
    { tool: 'second', args: { account: 'A' } },
    { tool: 'independent', args: { account: 'B' } },
  ];
  const seed = await f.collector.readPhase({ key: 'initial', requests });
  const specs = requests.map((request, index) =>
    cursorSpec(seed.recordIds[index], request.args, { key: request.tool, tool: request.tool }),
  );
  await f.collector.registerStreams(specs);
  const result = await f.collector.advance();
  assert.equal(result.status, 'failed');
  assert.deepEqual(
    result.streams.map((stream) => [stream.key, stream.status, stream.error]),
    [
      ['first', 'failed', 'COLLECTOR_PAGE_READ_FAILED'],
      ['second', 'failed', 'COLLECTOR_ACCOUNT_HALTED'],
      ['independent', 'complete', undefined],
    ],
  );
  assert.equal(calls.filter((call) => call.name === 'second' && call.continuation).length, 0);
  assert.equal(calls.filter((call) => call.name === 'independent' && call.continuation).length, 1);
  assert.equal(result.registeredStreamsComplete, false);
  const before = calls.length;
  const altered = { ...specs[1], pagePath: ['content', 0, 'value'] };
  const attemptedRepair = await f.fresh().collector.registerStreams([altered]);
  assert.equal(
    attemptedRepair.streams.find((stream) => stream.key === 'second').error,
    'COLLECTOR_ACCOUNT_HALTED',
  );
  assert.equal((await f.fresh().collector.advance()).executed, 0);
  assert.equal(calls.length, before);
});

test('provider bodies remain intact and cursor values never enter summaries', async () => {
  const f = fixture({
    read: entry(async () => ok({ text: 'Synthetic document text', next_cursor: 'private-cursor-value' })),
  });
  const seed = await f.collector.readPhase({
    key: 'initial',
    requests: [{ tool: 'read', args: { account: 'A', limit: 100 } }],
  });
  const registered = await f.collector.registerStreams([cursorSpec(seed.recordIds[0])]);
  assert.equal(JSON.stringify([...f.memory]).includes('Synthetic document text'), true);
  assert.equal(JSON.stringify(seed).includes('private-cursor-value'), false);
  assert.equal(JSON.stringify(registered).includes('private-cursor-value'), false);
});

test('collector steps preserve four-account concurrency and same-account serialization', async () => {
  let active = 0,
    maximum = 0;
  const busy = new Set();
  const registry = Object.fromEntries(
    ['A', 'B', 'C', 'D', 'E'].map((account) => [
      account,
      entry(async (args) => {
        assert.equal(busy.has(account), false);
        busy.add(account);
        maximum = Math.max(maximum, ++active);
        await new Promise((resolve) => setTimeout(resolve, 5));
        busy.delete(account);
        active--;
        return ok({ next_cursor: args.cursor ? '' : 'next-' + account });
      }, account),
    ]),
  );
  const f = fixture(registry),
    requests = Object.keys(registry).map((tool) => ({ tool, args: { account: tool, limit: 50 } }));
  const seed = await f.collector.readPhase({ key: 'initial', requests });
  await f.collector.registerStreams(
    requests.map((request, index) =>
      cursorSpec(seed.recordIds[index], request.args, { key: request.tool, tool: request.tool }),
    ),
  );
  const final = await f.collector.advance();
  assert.equal(final.status, 'complete');
  assert.equal(maximum, 4);
  assert.equal(f.fresh().run.coverage().reads.length, 10);
});

test('an uncompleted phase requires its live handle instead of starting a duplicate read', async () => {
  let release,
    calls = 0;
  const wait = new Promise((resolve) => {
    release = resolve;
  });
  const f = fixture({
    read: entry(async () => {
      calls++;
      await wait;
      return ok({ next_cursor: '' });
    }),
  });
  const input = { key: 'initial', requests: [{ tool: 'read', args: { account: 'A', limit: 100 } }] };
  const pending = f.collector.readPhase(input);
  await new Promise((resolve) => setTimeout(resolve, 0));
  const other = f.fresh();
  const observed = await other.collector.readPhase(input);
  assert.equal(observed.status, 'unresolved');
  assert.equal(observed.error, 'COLLECTOR_PHASE_HANDLE_REQUIRED');
  assert.equal(calls, 1);
  release();
  assert.equal((await pending).status, 'complete');
  assert.equal((await other.collector.readPhase(input)).reusedPhase, true);
  assert.equal(calls, 1);
  assert.equal(other.collector.summary().registeredPhasesComplete, true);
});
