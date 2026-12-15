// Document store API tests: /kv (keyed tables) and /docdb (document
// collections), against a running server.
//
// The document store is off by default, so these run only when asked for:
//
//   TIMESTAR_DOCSTORE_ENABLED=true ./bin/timestar_http_server --port 8086
//   TIMESTAR_DOCSTORE=1 npm test -- docstore_api
//
// Without TIMESTAR_DOCSTORE=1 the whole file reports as skipped.

const axios = require('axios');
const http = require('http');

const HOST = process.env.TIMESTAR_HOST || 'localhost';
const PORT = process.env.TIMESTAR_PORT || 8086;
const BASE_URL = `http://${HOST}:${PORT}`;
const describeDocstore = process.env.TIMESTAR_DOCSTORE ? describe : describe.skip;

// Unique per run, so reruns against one server do not see each other's data.
const runId = `${Date.now()}-${Math.floor(Math.random() * 1e6)}`;
const NS = `apitest-${runId}`;

// axios throws on 4xx by default; these tests assert on statuses.
// Bodies go out exactly as given: axios would otherwise re-encode a string sent
// as application/json.
const client = axios.create({
  baseURL: BASE_URL,
  validateStatus: () => true,
  transformResponse: (d) => d,
  transformRequest: [(d) => d],
});
const json = (res) => JSON.parse(res.data);
const post = (path, body) => client.post(path, JSON.stringify(body), { headers: { 'Content-Type': 'application/json' } });
const putJson = (path, body, headers = {}) =>
  client.put(path, JSON.stringify(body), { headers: { 'Content-Type': 'application/json', ...headers } });

describeDocstore('Keyed tables (/kv)', () => {
  // A table with no sort key addresses its one item per partition as ".../item".
  const item = (partition, sortKey, table = 'DeviceShadow') =>
    sortKey === ''
      ? `/kv/${NS}/${table}/${encodeURIComponent(partition)}/item`
      : `/kv/${NS}/${table}/${encodeURIComponent(partition)}/items/${encodeURIComponent(sortKey)}`;

  beforeAll(async () => {
    try {
      await axios.get(`${BASE_URL}/health`);
    } catch (e) {
      throw new Error(`TimeStar server not reachable at ${BASE_URL}`);
    }
  });

  test('put, get and replace carry a revision', async () => {
    const path = item('device-1', 'default');
    expect((await client.get(path)).status).toBe(404);

    const created = await putJson(path, { version: 1, reportedState: { t: 21.5 } });
    expect(created.status).toBe(201);
    expect(created.headers.etag).toBe('"1"');
    expect(json(created)).toEqual({ status: 'success', rev: 1, created: true });

    const got = await client.get(path);
    expect(got.status).toBe(200);
    expect(got.headers['content-type']).toMatch(/application\/json/);
    expect(got.headers.etag).toBe('"1"');
    expect(got.data).toBe('{"version":1,"reportedState":{"t":21.5}}');

    const replaced = await putJson(path, { version: 2 });
    expect(replaced.status).toBe(200);
    expect(json(replaced)).toEqual({ status: 'success', rev: 2, created: false });
  });

  test('conditional writes: must-not-exist, revision, and document match', async () => {
    const path = item('device-cas', '', 'ShadowSyncState');
    const bytes = (s) => client.put(path, Buffer.from(s), { headers: { 'Content-Type': 'application/octet-stream' } });
    const bytesIf = (s, headers) =>
      client.put(path, Buffer.from(s), { headers: { 'Content-Type': 'application/octet-stream', ...headers } });

    expect((await bytesIf('one', { 'If-None-Match': '*' })).status).toBe(201);
    const exists = await bytesIf('two', { 'If-None-Match': '*' });
    expect(exists.status).toBe(412);
    expect(json(exists).error_code).toBe('CONDITION_FAILED');
    expect(typeof json(exists).error).toBe('string');
    expect(exists.headers.etag).toBe('"1"');

    expect((await bytesIf('two', { 'If-Match': '"1"' })).status).toBe(200);
    expect((await bytesIf('three', { 'If-Match': '"1"' })).status).toBe(412);
    expect((await client.get(path)).data).toBe('two');
    expect((await bytes('unconditional')).status).toBe(200);

    const shadow = item('device-cas', 'default');
    await putJson(shadow, { version: 4, reported: 1 });
    expect((await putJson(shadow, { version: 5 }, { 'If-Doc-Match': '{"version":5}' })).status).toBe(412);
    expect((await putJson(shadow, { version: 4, reported: 2 }, { 'If-Doc-Match': '{"version":4}' })).status).toBe(200);
    expect((await putJson(shadow, {}, { 'If-Doc-Match': '{"version":{"$in":[4]}}' })).status).toBe(400);
  });

  test('exactly one of many concurrent compare-and-set writers wins', async () => {
    const path = item('device-race', '', 'ShadowSyncState');
    await client.put(path, 'base', { headers: { 'Content-Type': 'text/plain' } });
    const attempts = await Promise.all(
      Array.from({ length: 24 }, (_, i) =>
        client.put(path, `writer-${i}`, { headers: { 'Content-Type': 'text/plain', 'If-Match': '"1"' } })
      )
    );
    expect(attempts.filter((r) => r.status === 200)).toHaveLength(1);
    expect(attempts.filter((r) => r.status === 412)).toHaveLength(23);
  });

  test('binary values round-trip byte for byte', async () => {
    const path = item('device-bin', 'blob', 'Blobs');
    const payload = Buffer.from([0, 1, 2, 255, 254, 0, 10, 13]);
    expect((await client.put(path, payload, { headers: { 'Content-Type': 'application/octet-stream' } })).status).toBe(201);
    const got = await axios.get(`${BASE_URL}${path}`, { responseType: 'arraybuffer' });
    expect(Buffer.from(got.data).equals(payload)).toBe(true);
    expect(got.headers['content-type']).toBe('application/octet-stream');

    const list = json(await client.get(`/kv/${NS}/Blobs/device-bin/items`));
    expect(list.items).toEqual([{ sortKey: 'blob', rev: 1, valueBase64: payload.toString('base64') }]);
  });

  test('listing is ordered, paged and limited to one table of one partition', async () => {
    const names = ['zeta', 'alarms', 'config', 'default'];
    for (const n of names) await putJson(item('device-list', n), { name: n });
    await putJson(item('device-list', 'x', 'OtherTable'), {});
    await putJson(item('device-list-2', 'default'), {});

    const all = json(await client.get(`/kv/${NS}/DeviceShadow/device-list/items`));
    expect(all.items.map((i) => i.sortKey)).toEqual(['alarms', 'config', 'default', 'zeta']);
    expect(all.items[0].value).toEqual({ name: 'alarms' });
    expect(all.next).toBeUndefined();

    const seen = [];
    let after;
    for (;;) {
      const q = after === undefined ? '?limit=3' : `?limit=3&after=${encodeURIComponent(after)}`;
      const page = json(await client.get(`/kv/${NS}/DeviceShadow/device-list/items${q}`));
      seen.push(...page.items.map((i) => i.sortKey));
      if (page.next === undefined) break;
      after = page.next;
    }
    expect(seen).toEqual(['alarms', 'config', 'default', 'zeta']);

    const pfx = json(await client.get(`/kv/${NS}/DeviceShadow/device-list/items?prefix=de`));
    expect(pfx.items.map((i) => i.sortKey)).toEqual(['default']);

    expect(json(await client.delete(`/kv/${NS}/DeviceShadow/device-list/items`))).toEqual({ status: 'success', deleted: 4 });
    expect((await client.get(item('device-list', 'x', 'OtherTable'))).status).toBe(200);
    expect((await client.get(item('device-list-2', 'default'))).status).toBe(200);
  });

  test('sort keys and partitions may hold slashes and spaces when percent-encoded', async () => {
    const path = item('part/with slash', 'sort/key with space');
    expect((await putJson(path, { ok: true })).status).toBe(201);
    expect((await client.get(path)).data).toBe('{"ok":true}');
    const list = json(await client.get(`/kv/${NS}/DeviceShadow/${encodeURIComponent('part/with slash')}/items`));
    expect(list.items.map((i) => i.sortKey)).toEqual(['sort/key with space']);
  });

  test('delete, with and without a condition', async () => {
    const path = item('device-del', 'default');
    await putJson(path, { v: 1 });
    expect((await client.delete(path, { headers: { 'If-Match': '"9"' } })).status).toBe(412);
    expect(json(await client.delete(path, { headers: { 'If-Match': '"1"' } }))).toEqual({ status: 'success', deleted: true });
    expect(json(await client.delete(path))).toEqual({ status: 'success', deleted: false });
    expect((await client.get(path)).status).toBe(404);
  });

  test('bad requests are refused with the canonical error body', async () => {
    const notFound = await client.get(`/kv/${NS}/T`);
    expect(notFound.status).toBe(404);
    const bad = await client.put(item('p', 'k'), '{nope', { headers: { 'Content-Type': 'application/json' } });
    expect(bad.status).toBe(400);
    expect(json(bad)).toMatchObject({ status: 'error', error_code: 'INVALID_REQUEST' });
    expect(json(bad).message).toBe(json(bad).error);
  });
});

describeDocstore('Document collections (/docdb)', () => {
  const coll = (name, action) => `/docdb/${NS}/${name}/${action}`;
  const insert = (name, documents) => post(coll(name, 'insert'), { documents });
  const query = async (name, q, extra = {}) => json(await post(coll(name, 'query'), { query: q, ...extra }));

  test('insert assigns ids, upserts, and echoes the documents', async () => {
    const res = json(await insert('valves', [{ id: 'v1', controller: { type: 'lorawan' } }, { name: 'no id' }]));
    expect(res.status).toBe('success');
    expect(res.count).toBe(2);
    expect(res.written).toBe(2);
    expect(res.documents[0]).toEqual({ id: 'v1', controller: { type: 'lorawan' } });
    expect(res.documents[1].id).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);

    const single = json(await post(coll('valves', 'insert'), { document: { id: 'v1', controller: { type: 'mqtt' } } }));
    expect(single.documents).toEqual([{ id: 'v1', controller: { type: 'mqtt' } }]);
    expect((await query('valves', { id: 'v1' })).documents).toEqual([{ id: 'v1', controller: { type: 'mqtt' } }]);

    // Identical again: nothing written.
    expect(json(await post(coll('valves', 'insert'), { document: { id: 'v1', controller: { type: 'mqtt' } } })).written).toBe(0);
  });

  test('queries: equality, dotted paths, ranges, arrays, id order', async () => {
    await insert('q', [
      { id: 'c', n: 3, tags: ['x', 'y'], nested: { type: 'a' } },
      { id: 'a', n: 1, tags: ['y'], nested: { type: 'b' } },
      { id: 'b', n: 2, tags: ['y', 'x'], nested: { type: 'a' }, opt: null },
    ]);
    const ids = async (q) => (await query('q', q)).documents.map((d) => d.id);
    expect(await ids({})).toEqual(['a', 'b', 'c']);
    expect(await ids({ 'nested.type': 'a' })).toEqual(['b', 'c']);
    expect(await ids({ n: { $gte: 2 } })).toEqual(['b', 'c']);
    expect(await ids({ n: { $gt: 1, $lt: 3 } })).toEqual(['b']);
    expect(await ids({ tags: ['x', 'y'] })).toEqual(['b', 'c']);
    expect(await ids({ tags: { $all: ['y'] } })).toEqual(['a', 'b', 'c']);
    expect(await ids({ opt: null })).toEqual(['b']);
    expect(await ids({ opt: { $ne: 1 } })).toEqual(['a', 'b', 'c']);
    expect(await ids({ n: { $gt: '1' } })).toEqual([]); // no comparison across types
    expect(await ids({ id: 'b', n: 2 })).toEqual(['b']);
    expect(await ids({ id: 'b', n: 3 })).toEqual([]);
    expect((await query('never-written', {})).documents).toEqual([]);
  });

  test('an unsupported query is an error, never an empty result', async () => {
    for (const q of [{ status: { $in: ['a'] } }, { $or: [{ a: 1 }] }, { shipping: { city: 'Perth' } }, { a: { $all: 'x' } }]) {
      const res = await post(coll('q', 'query'), { query: q });
      expect(res.status).toBe(400);
      expect(json(res).status).toBe('error');
      expect(typeof json(res).error).toBe('string');
    }
    expect((await post(coll('q', 'query'), {})).status).toBe(400);
    expect((await post(coll('q', 'delete'), {})).status).toBe(400);
  });

  test('limit and after page through a collection', async () => {
    await insert('paged', Array.from({ length: 25 }, (_, i) => ({ id: `d${String(i).padStart(2, '0')}`, i })));
    const first = await query('paged', {}, { limit: 10 });
    expect(first.count).toBe(10);
    expect(first.next).toBe('d09');
    const second = await query('paged', {}, { limit: 10, after: first.next });
    expect(second.documents[0].id).toBe('d10');
    const last = await query('paged', {}, { limit: 10, after: second.next });
    expect(last.count).toBe(5);
    expect(last.next).toBeUndefined();
  });

  test('a result larger than one page is streamed complete and in order', async () => {
    // ~3 MB of documents: several pages at the default 1 MB page size.
    const pad = 'p'.repeat(1400);
    for (let batch = 0; batch < 4; batch++) {
      const docs = Array.from({ length: 500 }, (_, i) => {
        const n = batch * 500 + i;
        return { id: `d${String(n).padStart(5, '0')}`, kind: n % 2 ? 'odd' : 'even', pad };
      });
      expect(json(await insert('big', docs)).written).toBe(500);
    }
    const res = await post(coll('big', 'query'), { query: { kind: 'even' }, explain: true });
    expect(res.status).toBe(200);
    expect(res.headers['transfer-encoding']).toBe('chunked');
    const body = json(res);
    expect(body.status).toBe('success');
    expect(body.count).toBe(1000);
    expect(body.documents).toHaveLength(1000);
    const ids = body.documents.map((d) => d.id);
    expect(ids).toEqual([...ids].sort());
    expect(new Set(ids).size).toBe(1000);
    expect(body.explain.examined).toBe(2000);
    expect(body.explain.returned).toBe(1000);
  }, 60000);

  test('update changes what matches and reports what it wrote', async () => {
    await insert('states', [
      { id: 's1', valveId: 'v1', open: false, cycles: 1 },
      { id: 's2', valveId: 'v2', open: true, cycles: 5 },
      { id: 's3', valveId: 'v1', open: true, cycles: 2 },
    ]);
    const res = json(await post(coll('states', 'update'), { query: { valveId: 'v1' }, update: { $set: { open: true } } }));
    expect(res.count).toBe(2);
    expect(res.written).toBe(1);
    expect(res.documents.map((d) => d.open)).toEqual([true, true]);

    const inc = json(await post(coll('states', 'update'), { query: { id: 's2' }, update: { $inc: { cycles: 1 }, $push: { log: 'x' } } }));
    expect(inc.documents).toEqual([{ id: 's2', valveId: 'v2', open: true, cycles: 6, log: ['x'] }]);

    const bad = await post(coll('states', 'update'), { query: {}, update: { $set: { id: 'other' } } });
    expect(bad.status).toBe(400);
    expect(json(bad).error).toMatch(/id cannot be changed/);
    const unknown = await post(coll('states', 'update'), { query: {}, update: { $bogus: { a: 1 } } });
    expect(unknown.status).toBe(400);
  });

  test('concurrent increments are never lost', async () => {
    await insert('counters', [{ id: 'c', n: 0 }]);
    const results = await Promise.all(
      Array.from({ length: 60 }, () => post(coll('counters', 'update'), { query: { id: 'c' }, update: { $inc: { n: 1 } } }))
    );
    expect(results.every((r) => r.status === 200)).toBe(true);
    expect((await query('counters', { id: 'c' })).documents).toEqual([{ id: 'c', n: 60 }]);
  });

  test('delete returns what it removed', async () => {
    await insert('daily', [
      { id: 'a', date: '2026-01-01' },
      { id: 'b', date: '2026-02-01' },
      { id: 'c', date: '2026-03-01' },
    ]);
    const old = json(await post(coll('daily', 'delete'), { query: { date: { $lt: '2026-02-15' } } }));
    expect(old.documents.map((d) => d.id)).toEqual(['a', 'b']);
    expect(json(await post(coll('daily', 'delete'), { query: { id: 'nope' } })).count).toBe(0);
    expect(json(await post(coll('daily', 'delete'), { query: {} })).count).toBe(1);
    expect((await query('daily', {})).documents).toEqual([]);
  });

  test('a namespace lists its collections', async () => {
    const ns = `${NS}-list`;
    const list = async () => json(await client.get(`/docdb/${ns}`));
    expect(await list()).toEqual({ status: 'success', collections: [], count: 0 });

    const names = ['b', 'a/b', 'a', 'c d'];
    for (const name of names) {
      const res = await post(`/docdb/${ns}/${encodeURIComponent(name)}/insert`, { documents: [{ id: '1' }, { id: '2' }] });
      expect(res.status).toBe(200);
    }
    expect(await list()).toEqual({ status: 'success', collections: ['a', 'a/b', 'b', 'c d'], count: 4 });

    await post(`/docdb/${ns}/b/delete`, { query: {} });
    expect((await list()).collections).toEqual(['a', 'a/b', 'c d']);
  });

  test('the index report is available for any collection', async () => {
    const res = await client.get(coll('valves', 'indexes'));
    expect(res.status).toBe(200);
    const body = json(res);
    expect(body.status).toBe('success');
    expect(['off', 'advise', 'auto']).toContain(body.mode);
    expect(Array.isArray(body.indexes)).toBe(true);
    expect(Array.isArray(body.usage)).toBe(true);
  });

  test('the change feed starts with resync and reports every write', async () => {
    const collection = 'watched';
    const events = [];
    let buffer = '';
    const req = http.get(`${BASE_URL}${coll(collection, 'subscribe')}`);
    const opened = new Promise((resolve, reject) => {
      req.on('response', (res) => {
        expect(res.statusCode).toBe(200);
        expect(res.headers['content-type']).toMatch(/text\/event-stream/);
        res.setEncoding('utf8');
        res.on('data', (chunk) => {
          buffer += chunk;
          let end;
          while ((end = buffer.indexOf('\n\n')) >= 0) {
            const frame = buffer.slice(0, end);
            buffer = buffer.slice(end + 2);
            const type = (frame.match(/^event: (.*)$/m) || [])[1];
            const data = (frame.match(/^data: (.*)$/m) || [])[1];
            if (type && data) events.push({ type, data: JSON.parse(data) });
          }
        });
        resolve();
      });
      req.on('error', reject);
    });
    await opened;
    const waitFor = async (n) => {
      for (let i = 0; i < 200 && events.length < n; i++) await new Promise((r) => setTimeout(r, 25));
      expect(events.length).toBeGreaterThanOrEqual(n);
    };
    try {
      await waitFor(1);
      expect(events[0]).toEqual({ type: 'resync', data: { resync: true } });

      await insert(collection, [{ id: 'a', v: 1 }]);
      await post(coll(collection, 'update'), { query: { id: 'a' }, update: { $set: { v: 2 } } });
      await post(coll(collection, 'update'), { query: { id: 'a' }, update: { $set: { v: 2 } } }); // changes nothing
      await post(coll(collection, 'delete'), { query: { id: 'a' } });
      await waitFor(4);

      const changes = events.slice(1).map((e) => e.data);
      expect(changes.map((c) => c.operation)).toEqual(['INSERT', 'UPDATE', 'DELETE']);
      expect(changes.map((c) => c.seq)).toEqual([1, 2, 3]);
      expect(changes[0]).toMatchObject({ id: 'a', document: { id: 'a', v: 1 }, previous: null, previousKnown: true });
      expect(changes[1]).toMatchObject({ document: { id: 'a', v: 2 }, previous: { id: 'a', v: 1 } });
      expect(changes[2]).toMatchObject({ document: null, previous: { id: 'a', v: 2 } });
    } finally {
      req.destroy();
    }
  }, 30000);
});
