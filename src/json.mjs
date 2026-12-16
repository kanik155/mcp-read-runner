// Snapshot arguments before queueing. JSON defaults would quietly convert
// non-finite numbers to null and discard object fields whose value is undefined.
export function snapshot(value) {
  return JSON.parse(
    JSON.stringify(value, (_key, item) => {
      if (
        (typeof item === 'number' && !Number.isFinite(item)) ||
        ['undefined', 'function', 'symbol', 'bigint'].includes(typeof item)
      )
        throw new Error('INVALID_READ_REQUEST');
      return item;
    }),
  );
}

// Object member order is immaterial, but array order affects the request.
export function canonical(value) {
  if (Array.isArray(value)) return value.map(canonical);
  if (value && typeof value === 'object') {
    return Object.fromEntries(
      Object.keys(value)
        .sort()
        .map((key) => [key, canonical(value[key])]),
    );
  }
  return value;
}
