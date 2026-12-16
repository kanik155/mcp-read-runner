import { createReadSession } from '../index.mjs';

// Two in-memory clients implement the callTool interface. No server is needed.
function inbox(account, subjects) {
  const client = {
    async callTool({ name, arguments: args }) {
      if (name !== 'list_messages') throw new Error('Unknown tool');
      const i = Number(args.cursor ?? 0);
      return {
        content: [],
        structuredContent: {
          subjects: subjects.slice(i, i + 1),
          next: i + 1 < subjects.length ? String(i + 1) : null,
        },
      };
    },
  };
  return { client, name: 'list_messages', account, readOnly: true };
}

const session = createReadSession({
  north: inbox('north', ['Design review', 'Launch plan', 'Feedback']),
  south: inbox('south', ['Release notes', 'Bug triage']),
});

const first = await session.readPhase({
  key: 'inboxes',
  requests: ['north', 'south', 'north'].map((tool) => ({ tool, args: {} })),
});
if (first.status !== 'complete') throw new Error('Initial reads failed');
console.log('Initial requests', first.coverage);

const registered = await session.registerStreams(
  ['north', 'south'].map((tool, index) => ({
    key: tool,
    tool,
    args: {},
    seedRecordId: first.recordIds[index],
    seedPath: ['structuredContent'],
    pagePath: ['structuredContent'],
    pagination: { type: 'cursor', cursorPath: ['next'] },
    continuation: { mode: 'cursor_only', argument: 'cursor' },
  })),
);
if (registered.status !== 'registered') throw new Error('Invalid page metadata');

// Bound the work in a single step. Continue only while there are more pages.
for (let step = 1; step <= 5; step++) {
  const result = await session.advance({ maxPagesPerStream: 1 });
  console.log('Step', step, result.status, result.executed, 'new reads');
  if (result.status === 'complete') break;
  if (result.status !== 'partial') throw new Error('Pagination failed');
}

const summary = session.summary();
if (!summary.registeredStreamsComplete) throw new Error('Read budget exhausted');
for (const stream of summary.streams) {
  const items = stream.recordIds.flatMap((id) => session.decode(id).structuredContent.subjects);
  console.log(stream.key, items.join(' / '));
}
