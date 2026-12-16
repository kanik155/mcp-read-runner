import { createReadRun } from './src/read-run.mjs';
import { createReadCollector } from './src/read-collector.mjs';

/**
 * Bind each local alias to one already-connected client and one fixed MCP tool.
 * Supply a trusted allowlist. readOnly is an assertion by the host, not a
 * permission check against the remote server.
 *
 * @param {Record<string, {client: {callTool: Function}, name: string, account: string, readOnly: true}>} bindings
 */
export function createReadSession(bindings) {
  if (!bindings || typeof bindings !== 'object' || Array.isArray(bindings) || !Object.keys(bindings).length)
    throw new TypeError('INVALID_READ_REGISTRY');

  const registry = Object.create(null);
  for (const [alias, binding] of Object.entries(bindings)) {
    const { client, name, account, readOnly } = binding ?? {};
    if (
      !alias.trim() ||
      readOnly !== true ||
      typeof name !== 'string' ||
      !name.trim() ||
      typeof account !== 'string' ||
      !account.trim() ||
      typeof client?.callTool !== 'function'
    )
      throw new TypeError('INVALID_READ_REGISTRY');
    const invoke = client.callTool.bind(client);
    registry[alias] = {
      account,
      accountKey: account,
      readOnly,
      async call(args) {
        const response = await invoke({ name, arguments: args });
        if (
          !response ||
          !Array.isArray(response.content) ||
          (response.isError !== undefined && typeof response.isError !== 'boolean')
        )
          throw new TypeError('INVALID_TOOL_RESULT');
        return structuredClone(response);
      },
    };
  }

  // Keep results for one logical operation. New sessions always start empty.
  const memory = new Map();
  const context = {
    namespace: 'session',
    store: (key, value) => memory.set(key, value),
    load: (key) => memory.get(key),
  };
  const run = createReadRun({ ...context, registry });
  const collector = createReadCollector({ ...context, run });
  // Callers should never mutate the ledger by changing a returned response.
  const copyAsync =
    (fn) =>
    async (...args) =>
      structuredClone(await fn(...args));
  return Object.freeze({
    read: copyAsync(run.read),
    decode: (id) => structuredClone(run.decode(id)),
    coverage: () => structuredClone(run.coverage()),
    readPhase: copyAsync(collector.readPhase),
    registerStreams: copyAsync(collector.registerStreams),
    advance: copyAsync(collector.advance),
    summary: () => structuredClone(collector.summary()),
    openView: run.openView,
    view: run.view,
    acknowledgeView: run.acknowledgeView,
  });
}
