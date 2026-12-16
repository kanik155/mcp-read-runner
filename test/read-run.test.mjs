import assert from 'node:assert/strict';
import test from 'node:test';
import { createReadRun } from '../src/read-run.mjs';

function fixture(registry, namespace = 'fixture') {
  const memory = new Map();
  const api = {
    registry,
    namespace,
    load: (k) => memory.get(k),
    store: (k, v) => memory.set(k, structuredClone(v)),
  };
  return { api, run: createReadRun(api) };
}
const ok = (value) => ({ content: [{ type: 'text', text: JSON.stringify(value) }] });
const entry = (call, accountKey = 'provider/A', account = 'A') => ({
  readOnly: true,
  account,
  accountKey,
  call,
});

test('a stale view factory preserves reads and views saved by a newer factory', async () => {
  let calls = 0;
  const { api, run } = fixture({
    read: entry(async (args) => {
      calls++;
      return ok(args);
    }),
  });
  await run.read([{ tool: 'read', args: { page: 1 } }]);
  const stale = createReadRun({ ...api, registry: {} });
  const fresh = createReadRun(api);
  await fresh.read([{ tool: 'read', args: { page: 2 } }]);
  fresh.openView('newer', { text: 'newer view' });
  stale.openView('older', { text: 'older view' });
  const latest = createReadRun(api);
  assert.equal(calls, 2);
  assert.deepEqual(
    latest.coverage().reads.map((x) => x.id),
    [0, 1],
  );
  assert.equal(latest.decode(1).content[0].value.page, 2);
  assert.deepEqual(
    latest.coverage().views.map((x) => x.name),
    ['newer', 'older'],
  );
});

test('stale view and ACK operations retain later reads and advance the current fragment', async () => {
  const { api, run } = fixture({ read: entry(async (args) => ok(args)) });
  run.openView('body', { text: 'あ'.repeat(400) });
  const stale = createReadRun({ ...api, registry: {} });
  const first = run.view('body', 128);
  await createReadRun(api).read([{ tool: 'read', args: { page: 1 } }]);
  const next = stale.view('body', 128, { acknowledgeEnd: first.end });
  assert.equal(next.start, first.end);
  await createReadRun(api).read([{ tool: 'read', args: { page: 2 } }]);
  stale.acknowledgeView('body', next.end);
  const latest = createReadRun(api);
  assert.equal(latest.coverage().reads.length, 2);
  assert.equal(latest.coverage().views[0].acknowledgedChars, next.end);
});

test('reads deduplicate and resume within one namespace', async () => {
  const factory = createReadRun;
  let calls = 0;
  const { api } = fixture({
    read: entry(async () => {
      calls++;
      return ok({ text: '全文😀' });
    }),
  });
  const first = factory(api);
  const result = await first.read([
    { tool: 'read', args: { b: 2, a: 1 } },
    { tool: 'read', args: { a: 1, b: 2 } },
  ]);
  assert.equal(calls, 1);
  assert.deepEqual(result.coverage, { requested: 2, executed: 1, reused: 1, complete: true });
  assert.deepEqual(factory(api).decode(result.records[0].id).content[0].value, { text: '全文😀' });
  assert.equal((await factory(api).read([{ tool: 'read', args: { a: 1, b: 2 } }])).coverage.reused, 1);
  await factory({ ...api, namespace: 'new-run' }).read([{ tool: 'read', args: { a: 1, b: 2 } }]);
  await factory(api).read([{ tool: 'read', args: { a: 1, b: 2 }, snapshot: 'fresh-status' }]);
  assert.equal(calls, 3);
});

test('account groups are serial, independent accounts overlap, global concurrency stays bounded', async () => {
  let active = 0,
    high = 0;
  const accounts = new Map();
  const registry = Object.fromEntries(
    ['A', 'B', 'C', 'D', 'E'].map((account) => [
      account,
      entry(
        async () => {
          assert.equal(accounts.get(account) ?? 0, 0);
          accounts.set(account, 1);
          high = Math.max(high, ++active);
          await new Promise((resolve) => setTimeout(resolve, 10));
          active--;
          accounts.set(account, 0);
          return ok(account);
        },
        `provider/${account}`,
        account,
      ),
    ]),
  );
  const { run } = fixture(registry);
  await run.read(
    Object.keys(registry).flatMap((tool) => [0, 1].map((page) => ({ tool, args: { page } }))),
    { concurrency: 3 },
  );
  assert.equal(high, 3);
  assert.equal(run.coverage().reads.length, 10);
});

test('concurrent stream plans queue and retain every page instead of rejecting reentry', async () => {
  let active = 0,
    calls = 0;
  const { run } = fixture({
    read: entry(async (args) => {
      assert.equal(active++, 0);
      calls++;
      await new Promise((resolve) => setTimeout(resolve, 5));
      active--;
      return ok({ page: args.page });
    }),
  });
  const requests = [1, 2, 3].map((page) => ({ tool: 'read', args: { account: 'A', page } }));
  const results = await Promise.all(requests.map((request) => run.read([request])));
  assert.equal(calls, 3);
  assert.deepEqual(
    results.map((result) => result.records[0].id),
    [0, 1, 2],
  );
  assert.deepEqual(
    results.map((result) => run.decode(result.records[0].id).content[0].value.page),
    [1, 2, 3],
  );
  assert.equal(run.coverage().reads.length, 3);
  assert.ok(results.every((result) => result.coverage.complete));
});

test('queued plans snapshot inputs and retain deduplication without repeating provider reads', async () => {
  const pages = [];
  const { run } = fixture({
    read: entry(async (args) => {
      pages.push(args.page);
      return ok(args);
    }),
  });
  const request = { tool: 'read', args: { page: 1 } };
  const first = run.read([request]);
  const second = run.read([{ tool: 'read', args: { page: 1 } }]);
  request.args.page = 99;
  const [a, b] = await Promise.all([first, second]);
  assert.deepEqual(pages, [1]);
  assert.equal(a.coverage.executed, 1);
  assert.equal(b.coverage.reused, 1);
  assert.equal(a.records[0].id, b.records[0].id);
});

test('invalid queued plans wait for dispatched results and cancel later queued work before RPC', async () => {
  const pages = [];
  const { run } = fixture({
    read: entry(async (args) => {
      pages.push(args.page);
      await new Promise((resolve) => setTimeout(resolve, 5));
      return ok(args);
    }),
  });
  const results = await Promise.allSettled([
    run.read([{ tool: 'read', args: { page: 1 } }]),
    run.read([{ tool: 'read', args: { account: 'wrong', page: 2 } }]),
    run.read([{ tool: 'read', args: { page: 3 } }]),
  ]);
  assert.deepEqual(
    results.map((result) => result.status),
    ['fulfilled', 'rejected', 'rejected'],
  );
  assert.match(results[1].reason.message, /ACCOUNT_MISMATCH/);
  assert.deepEqual(pages, [1]);
  assert.equal(run.decode(0).content[0].value.page, 1);
  await run.read([{ tool: 'read', args: { page: 4 } }]);
  assert.deepEqual(pages, [1, 4]);
});

test('queued plans retain the four-account limit and per-account serialization', async () => {
  let active = 0,
    high = 0;
  const busy = new Set();
  const registry = Object.fromEntries(
    ['A', 'B', 'C', 'D', 'E'].map((account) => [
      account,
      entry(
        async () => {
          assert.equal(busy.has(account), false);
          busy.add(account);
          high = Math.max(high, ++active);
          await new Promise((resolve) => setTimeout(resolve, 5));
          busy.delete(account);
          active--;
          return ok(account);
        },
        `provider/${account}`,
        account,
      ),
    ]),
  );
  const { run } = fixture(registry);
  const results = await Promise.all(
    [1, 2].map((page) => run.read(Object.keys(registry).map((tool) => ({ tool, args: { page } })))),
  );
  assert.equal(high, 4);
  assert.equal(run.coverage().reads.length, 10);
  assert.ok(results.every((result) => result.coverage.complete));
});

test('provider failures stay gaps while a later valid queued plan is retained', async () => {
  let calls = 0;
  const { run } = fixture({
    read: entry(async () =>
      ++calls === 1 ? { isError: true, content: [{ type: 'text', text: 'DENIED' }] } : ok('second'),
    ),
  });
  const [failed, succeeded] = await Promise.all([
    run.read([{ tool: 'read', args: { page: 1 } }]),
    run.read([{ tool: 'read', args: { page: 2 } }]),
  ]);
  assert.equal(failed.coverage.complete, false);
  assert.equal(succeeded.coverage.complete, true);
  assert.equal(run.get(0).status, 'upstream_error');
  assert.equal(run.decode(1).content[0].value, 'second');
});

test('a retention error does not reject the plan while another dispatched provider read is still pending', async () => {
  const memory = new Map();
  let failOnce = true,
    secondFinished = false;
  const run = createReadRun({
    namespace: 'retention-error',
    registry: {
      first: entry(async () => ok('first')),
      second: entry(
        async () => {
          await new Promise((resolve) => setTimeout(resolve, 10));
          secondFinished = true;
          return ok('second');
        },
        'provider/B',
        'B',
      ),
    },
    load: (key) => memory.get(key),
    store: (key, value) => {
      if (failOnce) {
        failOnce = false;
        throw new Error('synthetic retention failure');
      }
      memory.set(key, structuredClone(value));
    },
  });
  await assert.rejects(
    run.read([
      { tool: 'first', args: {} },
      { tool: 'second', args: {} },
    ]),
    /synthetic retention failure/,
  );
  assert.equal(secondFinished, true);
  assert.equal(run.coverage().reads.length, 2);
  assert.equal(memory.get('retention-error/state').entries.length, 2);
});

test('entire plan rejects wrong accounts, unknown tools and invalid later arguments before RPC', async () => {
  let calls = 0;
  const { run } = fixture({
    read: entry(async () => {
      calls++;
      return ok(null);
    }),
  });
  const valid = { tool: 'read', args: {} };
  await assert.rejects(run.read([valid, { tool: 'read', args: { account: 'B' } }]), /ACCOUNT_MISMATCH/);
  await assert.rejects(
    run.read([valid, { tool: 'read', args: { account: ['A', 'B'] } }]),
    /ACCOUNT_MISMATCH/,
  );
  await assert.rejects(run.read([valid, { tool: 'write', args: {} }]), /INVALID_READ_REQUEST/);
  const cycle = {};
  cycle.self = cycle;
  await assert.rejects(run.read([valid, { tool: 'read', args: cycle }]), /circular/i);
  await assert.rejects(run.read([valid], { concurrency: 5 }), /INVALID_READ_PLAN/);
  assert.equal(calls, 0);
  assert.throws(
    () => fixture({ write: { ...entry(async () => ok(null)), readOnly: false } }),
    /INVALID_READ_REGISTRY/,
  );
});

test('upstream and transport failures remain gaps and require explicit retry; other accounts continue', async () => {
  let failedCalls = 0;
  const { run } = fixture({
    denied: entry(async () => {
      failedCalls++;
      return { isError: true, content: [{ type: 'text', text: 'DENIED' }] };
    }),
    thrown: entry(
      async () => {
        throw new Error('sensitive exception detail');
      },
      'provider/B',
      'B',
    ),
    good: entry(async () => ok({ complete: true }), 'provider/C', 'C'),
  });
  const requests = ['denied', 'thrown', 'good'].map((tool) => ({ tool, args: {} }));
  const result = await run.read(requests);
  assert.equal(result.coverage.complete, false);
  assert.deepEqual(
    result.records.map((r) => r.status),
    ['upstream_error', 'transport_error', 'success'],
  );
  assert.equal(JSON.stringify(run.coverage()).includes('sensitive'), false);
  await run.read(requests);
  assert.equal(failedCalls, 1);
  await run.read([{ tool: 'denied', args: {}, retry: true }]);
  assert.equal(failedCalls, 2);
});

test('transport failures retain standard cause and timing without exposing exception text or replaying reads', async () => {
  let calls = 0;
  const error = Object.assign(new TypeError('credential-bearing request must remain private'), {
    cause: { code: 'ECONNRESET' },
    status: 502,
  });
  const { run } = fixture({
    failed: entry(async () => {
      calls++;
      throw error;
    }),
    good: entry(async () => ok(null), 'provider/B', 'B'),
  });
  const result = await run.read(
    [
      { tool: 'failed', args: {} },
      { tool: 'failed', args: { page: 2 } },
      { tool: 'good', args: {} },
    ],
    { stopAccountOnFailure: true },
  );
  assert.deepEqual(
    result.records.map((record) => record.status),
    ['transport_error', 'account_halted', 'success'],
  );
  assert.deepEqual(result.records[0].transportError, {
    name: 'TypeError',
    code: 'ECONNRESET',
    httpStatus: 502,
  });
  assert.equal(Number.isFinite(result.records[0].startedAt), true);
  assert.equal(result.records[0].retrievedAt - result.records[0].startedAt, result.records[0].durationMs);
  assert.equal(JSON.stringify(run.coverage()).includes('credential-bearing'), false);
  assert.deepEqual(run.get(0).transportError, result.records[0].transportError);
  await run.read([{ tool: 'failed', args: {} }], { stopAccountOnFailure: true });
  assert.equal(calls, 1);
});

test('received results survive transformation failure without another upstream call', async () => {
  let calls = 0;
  const { api, run } = fixture({
    read: entry(async () => {
      calls++;
      return ok({ description: 'full / attachment', comments: ['last comment'] });
    }),
  });
  const result = await run.read([{ tool: 'read', args: {} }]);
  assert.throws(() => JSON.parse('invalid JSON'));
  const resumed = createReadRun(api);
  assert.equal(resumed.get(result.records[0].id).status, 'success');
  assert.equal(resumed.decode(result.records[0].id).content[0].value.comments[0], 'last comment');
  await resumed.read([{ tool: 'read', args: {} }]);
  assert.equal(calls, 1);
});

test('each text block decodes independently; trailing prose, CSV, metadata and nontext content remain intact', async () => {
  const raw = {
    isError: true,
    structuredContent: { error: 'partial' },
    content: [
      { type: 'text', text: '{"body":"😀全文"}', annotations: { priority: 1 } },
      { type: 'text', text: '{"cursor":null}' },
      { type: 'text', text: '{"x":1}\nadditional prose' },
      { type: 'text', text: 'Text,Cursor\n"Full / content",' },
      { type: 'resource_link', uri: 'https://example.test/reference' },
    ],
  };
  const { run } = fixture({ read: entry(async () => raw) });
  const result = await run.read([{ tool: 'read', args: {} }]);
  const decoded = run.decode(result.records[0].id);
  assert.deepEqual(decoded.content[0], {
    type: 'text',
    format: 'json',
    value: { body: '😀全文' },
    annotations: { priority: 1 },
  });
  assert.equal(decoded.content[1].value.cursor, null);
  assert.equal(decoded.content[2].text, raw.content[2].text);
  assert.equal(decoded.content[3].text, raw.content[3].text);
  assert.deepEqual(decoded.content[4], raw.content[4]);
  assert.deepEqual(run.get(result.records[0].id).result, raw);
  assert.equal(decoded.isError, true);
});

test('full views resume between isolates and cannot reopen/reprint; source equality and coverage are explicit', () => {
  const { api, run } = fixture({});
  const value = {
    body: '😀 "quoted"\n / attachment'.repeat(100),
    last: '最終ページ',
    comments: ['コメント'],
  };
  run.openView('account/A/full', value);
  assert.throws(() => run.openView('account/A/full', value), /READ_VIEW_EXISTS/);
  assert.throws(() => run.view('account/A/full', 127), /INVALID_READ_VIEW/);
  let text = '',
    previous = 0;
  while (true) {
    const resumed = createReadRun(api);
    const fragment = resumed.view('account/A/full', 128);
    assert.equal(fragment.start, previous);
    previous = fragment.end;
    text += fragment.jsonFragment;
    resumed.acknowledgeView('account/A/full', fragment.acknowledgeEnd);
    if (fragment.sourceEnd) break;
  }
  assert.deepEqual(JSON.parse(text), value);
  const resumed = createReadRun(api);
  assert.equal(resumed.coverage().views[0].remainingChars, 0);
  assert.equal(resumed.view('account/A/full', 128).jsonFragment, '');
});

test('a returned or truncated fragment is not counted as read until explicitly acknowledged', () => {
  const { api, run } = fixture({});
  run.openView('full', { body: '全文'.repeat(200) });
  const first = run.view('full', 128);
  assert.equal(run.coverage().views[0].acknowledgedChars, 0);
  const resumed = createReadRun(api);
  assert.deepEqual(resumed.view('full', 128), first);
  assert.throws(() => resumed.acknowledgeView('full', first.end + 1), /INVALID_VIEW_ACK/);
  const next = resumed.view('full', 128, { acknowledgeEnd: first.end });
  assert.equal(next.start, first.end);
  assert.equal(resumed.coverage().views[0].acknowledgedChars, first.end);
  assert.equal(resumed.coverage().views[0].complete, false);
});
