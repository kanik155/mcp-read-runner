import assert from 'node:assert/strict';
import test from 'node:test';
import { createReadSession } from '../index.mjs';

function tool(account, callTool) {
  return { account, readOnly: true, name: 'list_items', client: { callTool } };
}
const success = (value) => ({ content: [], structuredContent: value });
const req = (tool, args = {}) => ({ tool, args });

test('aliases keep a fixed client and tool, even when a caller later edits the bindings', async () => {
  const calls = [];
  const a = tool('north', async (request) => {
    calls.push(request);
    return success({ items: ['north'] });
  });
  const b = tool('south', async () => success({ items: ['south'] }));
  const session = createReadSession({ a, b });
  a.client = b.client;
  a.name = 'another_tool';
  const { records, coverage } = await session.read([req('a'), req('b'), req('a')]);
  assert.deepEqual(calls, [{ name: 'list_items', arguments: {} }]);
  assert.deepEqual(coverage, { requested: 3, executed: 2, reused: 1, complete: true });
  assert.deepEqual(
    records.map((r) => session.decode(r.id).structuredContent.items[0]),
    ['north', 'south', 'north'],
  );
});

test('the full plan is checked before sending the first request', async () => {
  let count = 0;
  const binding = tool('north', async () => success({ count: ++count }));
  assert.throws(() => createReadSession({ a: { ...binding, readOnly: false } }), /INVALID_READ_REGISTRY/);
  const session = createReadSession({ a: binding });
  for (const invalid of [
    req('a', { account: 'south' }),
    req('unknown'),
    req('a', { limit: NaN }),
    req('a', { fields: [undefined] }),
    req('toString'),
  ]) {
    await assert.rejects(session.read([req('a'), invalid]));
  }
  assert.equal(count, 0);
});

test('editing decoded results or summaries cannot modify later pages or another session', async () => {
  let count = 0;
  const binding = tool('north', async () => success({ id: ++count, next: null }));
  const session = createReadSession({ a: binding });
  const phase = await session.readPhase({ key: 'seed', requests: [req('a')] });
  const id = phase.recordIds[0];
  phase.records[0].status = 'changed';
  session.summary().phases[0].records.length = 0;
  session.decode(id).structuredContent.next = 'invented';
  assert.equal(session.summary().phases[0].records[0].status, 'success');
  assert.equal(session.decode(id).structuredContent.next, null);
  await createReadSession({ a: binding }).read([req('a')]);
  assert.equal(count, 2);
});

test('malformed tool results do not become successful empty reads', async () => {
  for (const raw of [undefined, null, {}, { content: null }, { content: [], isError: 'no' }]) {
    const session = createReadSession({ a: tool('north', async () => raw) });
    const result = await session.read([req('a')]);
    assert.equal(result.coverage.complete, false);
    assert.equal(result.records[0].status, 'transport_error');
  }
});

test('unknown cursor state and an explicit unfinished page both leave a gap', async () => {
  for (const [page, error] of [
    [{ done: false, next: null }, 'COLLECTOR_CURSOR_MISSING'],
    [{ next: 7 }, 'COLLECTOR_INVALID_CURSOR_PAGE'],
    [{}, 'COLLECTOR_CURSOR_STATE_MISSING'],
  ]) {
    const session = createReadSession({ a: tool('north', async () => success(page)) });
    const { records } = await session.read([req('a')]);
    const result = await session.registerStreams([
      {
        key: 'messages',
        tool: 'a',
        args: {},
        seedRecordId: records[0].id,
        seedPath: ['structuredContent'],
        pagePath: ['structuredContent'],
        pagination: { type: 'cursor', cursorPath: ['next'], donePath: ['done'] },
        continuation: { mode: 'cursor_only', argument: 'cursor' },
      },
    ]);
    assert.equal(result.status, 'failed');
    assert.equal(result.streams[0].error, error);
    assert.equal(result.registeredStreamsComplete, false);
  }
});

test('phase and direct reads share one ledger and a single provider queue', async () => {
  let calls = 0;
  const session = createReadSession({
    a: tool('north', async () => {
      calls++;
      await new Promise((resolve) => setImmediate(resolve));
      return success({ rows: [1, 2, 3] });
    }),
  });
  const [first, second] = await Promise.all([
    session.readPhase({ key: 'phase', requests: [req('a')] }),
    session.read([req('a')]),
  ]);
  assert.equal(first.recordIds[0], second.records[0].id);
  assert.equal(calls, 1);
});

test('phase snapshots reject invalid JSON before omitted fields can change the query', async () => {
  let calls = 0;
  const session = createReadSession({ a: tool('north', async () => success({ n: ++calls })) });
  const result = await session.readPhase({
    key: 'invalid',
    requests: [req('a'), req('a', { filter: undefined })],
  });
  assert.equal(result.status, 'failed');
  assert.equal(calls, 0);
});
