// DynamoDB protocol endpoint tests.
//
// The endpoint claims DynamoDB's behaviour, so the test of record is
// DynamoDB itself: with a reference instance available, every request here is
// sent to both and the answers are compared.
//
//   TIMESTAR_DOCSTORE_ENABLED=true ./bin/timestar_http_server --port 8086
//   docker run -p 8011:8000 amazon/dynamodb-local -jar DynamoDBLocal.jar -inMemory -sharedDb
//   TIMESTAR_DOCSTORE=1 DYNAMODB_LOCAL_URL=http://localhost:8011 npm test -- dynamodb_api
//
// Without TIMESTAR_DOCSTORE=1 the file is skipped. Without DYNAMODB_LOCAL_URL
// only the tests that need no reference run (transport, namespaces, and the
// refusals that are this server's own).
//
// Differences that are deliberate, and therefore not compared:
//   - the order of a Scan (and so its LastEvaluatedKey): compared as sets,
//     and across all pages;
//   - the order of attributes inside an item (JSON objects compare unordered)
//     and of the members of a set;
//   - the wording of expression SYNTAX errors: the exception type is compared;
//   - table metadata that has no meaning here (throughput, sizes, ARNs).
// Anything else that differs is a bug in the endpoint.

const axios = require('axios');

const HOST = process.env.TIMESTAR_HOST || 'localhost';
const PORT = process.env.TIMESTAR_PORT || 8086;
const BASE_URL = `http://${HOST}:${PORT}`;
const REFERENCE_URL = process.env.DYNAMODB_LOCAL_URL;

const describeEndpoint = process.env.TIMESTAR_DOCSTORE ? describe : describe.skip;
const describeDifferential = process.env.TIMESTAR_DOCSTORE && REFERENCE_URL ? describe : describe.skip;

// Unique per run: a namespace here, a table-name prefix on the shared reference.
const runId = `${Date.now().toString(36)}${Math.floor(Math.random() * 1e6).toString(36)}`;
const NS = `ddbtest-${runId}`;
const T = (name) => `t${runId}_${name}`;

const client = axios.create({ validateStatus: () => true, transformResponse: (d) => d, transformRequest: [(d) => d] });

const HEADERS = (operation) => ({
  'Content-Type': 'application/x-amz-json-1.0',
  'X-Amz-Target': `DynamoDB_20120810.${operation}`,
  'X-Amz-Date': '20260101T000000Z',
  Authorization:
    'AWS4-HMAC-SHA256 Credential=fake/20260101/us-east-1/dynamodb/aws4_request, ' +
    'SignedHeaders=host;x-amz-date;x-amz-target, Signature=00',
});

function sortSets(value) {
  if (Array.isArray(value)) {
    return value.map(sortSets);
  }
  if (value && typeof value === 'object') {
    const [tag, ...rest] = Object.keys(value);
    if (!rest.length && ['SS', 'NS', 'BS'].includes(tag) && value[tag].every((m) => typeof m === 'string')) {
      return { [tag]: [...value[tag]].sort() };
    }
    return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, sortSets(v)]));
  }
  return value;
}

async function send(url, operation, body) {
  const res = await client.post(url, JSON.stringify(body), { headers: HEADERS(operation) });
  let data;
  try {
    data = sortSets(JSON.parse(res.data));
  } catch (e) {
    data = { unparsed: res.data };
  }
  return { status: res.status, data, headers: res.headers };
}

const timestar = (operation, body) => send(`${BASE_URL}/dynamodb/${NS}`, operation, body);
const reference = (operation, body) => send(REFERENCE_URL, operation, body);

// ---------------------------------------------------------------- comparing

const stripDot = (s) => (typeof s === 'string' ? s.replace(/\.$/, '') : s);

// What of a response is DynamoDB's contract.
function normalize(operation, res, opts = {}) {
  if (res.status !== 200) {
    const out = { status: res.status, type: String(res.data.__type || '').split('#').pop() };
    if (opts.message !== false) {
      out.message = stripDot(res.data.message ?? res.data.Message);
    }
    if (res.data.Item) {
      out.item = res.data.Item;
    }
    if (res.data.CancellationReasons) {
      out.reasons = res.data.CancellationReasons.map((r) => ({
        code: r.Code,
        // "None" carries no message on either side; DynamoDB Local words a
        // validation reason differently from the top-level error.
        message: r.Code === 'ConditionalCheckFailed' ? stripDot(r.Message) : undefined,
        item: r.Item,
      }));
      delete out.message;
    }
    return out;
  }
  const data = JSON.parse(JSON.stringify(res.data));
  delete data.ConsumedCapacity;
  if (operation === 'Scan' || operation === 'BatchGetItem') {
    const sortItems = (items) => items.map((i) => JSON.stringify(sortKeys(i))).sort();
    if (data.Items) {
      data.Items = sortItems(data.Items);
    }
    if (data.Responses) {
      for (const table of Object.keys(data.Responses)) {
        data.Responses[table] = sortItems(data.Responses[table]);
      }
    }
    if (opts.paged) {
      delete data.LastEvaluatedKey;
    }
  }
  return { status: 200, data };
}

function sortKeys(value) {
  if (Array.isArray(value)) {
    return value.map(sortKeys);
  }
  if (value && typeof value === 'object') {
    const out = {};
    for (const key of Object.keys(value).sort()) {
      out[key] = sortKeys(value[key]);
    }
    return out;
  }
  return value;
}

// A differing answer does not stop the test: every difference in a scenario
// is collected and reported together when the test ends, so one run shows
// them all.
let mismatches = [];
const clip = (s, n = 600) => (s.length > n ? `${s.slice(0, n)}…` : s);
function compare(label, ours, theirs) {
  try {
    expect(ours).toEqual(theirs);
  } catch (e) {
    mismatches.push(label);
  }
}
function reportMismatches() {
  const found = mismatches;
  mismatches = [];
  if (found.length) {
    throw new Error(`${found.length} answer(s) differ from DynamoDB:\n\n${found.slice(0, 40).join('\n\n')}`);
  }
}

// Sends one request to both and requires the same answer.
async function both(operation, body, opts = {}) {
  const ours = await timestar(operation, body);
  const theirs = await reference(operation, body);
  if (opts.ignore) {
    return ours;
  }
  compare(
    `${operation} ${clip(JSON.stringify(body))}\n  timestar: ${ours.status} ${clip(JSON.stringify(ours.data))}\n  dynamodb: ${theirs.status} ${clip(JSON.stringify(theirs.data))}`,
    normalize(operation, ours, opts),
    normalize(operation, theirs, opts)
  );
  return ours;
}

// Every page of a Query or Scan from one side.
async function allPages(call, operation, body) {
  const items = [];
  let scanned = 0;
  let key;
  for (let page = 0; page < 10000; ++page) {
    const res = await call(operation, key ? { ...body, ExclusiveStartKey: key } : body);
    if (res.status !== 200) {
      return { error: res };
    }
    items.push(...(res.data.Items || []));
    scanned += res.data.ScannedCount;
    key = res.data.LastEvaluatedKey;
    if (!key) {
      return { items, scanned };
    }
  }
  throw new Error('paging did not terminate');
}

// A paged read from both: the same items (in the same order for a Query).
async function bothPaged(operation, body) {
  const ours = await allPages(timestar, operation, body);
  const theirs = await allPages(reference, operation, body);
  const shape = (r) => {
    if (r.error) {
      return normalize(operation, r.error);
    }
    const items = r.items.map((i) => JSON.stringify(sortKeys(i)));
    return { items: operation === 'Scan' ? items.sort() : items, scanned: r.scanned };
  };
  const a = shape(ours);
  const b = shape(theirs);
  compare(`${operation} (every page) ${clip(JSON.stringify(body))}\n  timestar: ${clip(JSON.stringify(a))}\n  dynamodb: ${clip(JSON.stringify(b))}`, a, b);
  return ours;
}

// DynamoDB Local words a few key-validation messages differently from the
// service (it says "One of the required keys was not given a value" where
// DynamoDB says which key is missing). The endpoint uses the service's wording,
// so for these only the exception type is compared.
const LOCAL_WORDING = { message: false };

const S = (s) => ({ S: s });
const N = (n) => ({ N: String(n) });

const TABLE_KEYS = ['KeySchema', 'TableName', 'TableStatus'];
function describeShape(description) {
  const out = {};
  for (const key of TABLE_KEYS) {
    out[key] = description[key];
  }
  out.AttributeDefinitions = [...description.AttributeDefinitions].sort((a, b) => a.AttributeName.localeCompare(b.AttributeName));
  out.indexes = (description.GlobalSecondaryIndexes || [])
    .map((i) => ({ IndexName: i.IndexName, KeySchema: i.KeySchema, Projection: i.Projection, IndexStatus: i.IndexStatus }))
    .sort((a, b) => a.IndexName.localeCompare(b.IndexName));
  return out;
}

async function createBoth(body) {
  const ours = await timestar('CreateTable', body);
  const theirs = await reference('CreateTable', body);
  expect(ours.status).toBe(200);
  expect(theirs.status).toBe(200);
  expect(describeShape(ours.data.TableDescription)).toEqual(describeShape(theirs.data.TableDescription));
}

const simpleTable = (name, rangeType, indexes = [], extraDefinitions = []) => ({
  TableName: name,
  BillingMode: 'PAY_PER_REQUEST',
  KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }, ...(rangeType ? [{ AttributeName: 'sk', KeyType: 'RANGE' }] : [])],
  AttributeDefinitions: [
    { AttributeName: 'pk', AttributeType: 'S' },
    ...(rangeType ? [{ AttributeName: 'sk', AttributeType: rangeType }] : []),
    ...extraDefinitions,
  ],
  ...(indexes.length ? { GlobalSecondaryIndexes: indexes } : {}),
});

const gsi = (name, hash, range) => ({
  IndexName: name,
  KeySchema: [{ AttributeName: hash, KeyType: 'HASH' }, ...(range ? [{ AttributeName: range, KeyType: 'RANGE' }] : [])],
  Projection: { ProjectionType: 'ALL' },
});

// ------------------------------------------------------- without a reference

describeEndpoint('DynamoDB endpoint: transport', () => {
  const table = `Transport_${runId}`;

  beforeAll(async () => {
    try {
      await axios.get(`${BASE_URL}/health`);
    } catch (e) {
      throw new Error(`TimeStar server not reachable at ${BASE_URL}`);
    }
    const created = await timestar('CreateTable', simpleTable(table, null));
    expect(created.status).toBe(200);
  });

  test('answers in the protocol content type, with a request id', async () => {
    const res = await timestar('PutItem', { TableName: table, Item: { pk: S('a'), n: N(1) } });
    expect(res.status).toBe(200);
    expect(res.headers['content-type']).toBe('application/x-amz-json-1.0');
    expect(res.headers['x-amzn-requestid']).toMatch(/^[0-9A-V]{52}$/);
    expect(res.data).toEqual({});
  });

  test('an error is a 400 with a type a client can branch on', async () => {
    const res = await timestar('PutItem', {
      TableName: table,
      Item: { pk: S('a') },
      ConditionExpression: 'attribute_not_exists(pk)',
    });
    expect(res.status).toBe(400);
    expect(res.data.__type).toBe('com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException');
    expect(res.data.message).toBe('The conditional request failed');
  });

  test('namespaces come from the path and do not see each other', async () => {
    const elsewhere = `${BASE_URL}/dynamodb/${NS}-other`;
    const missing = await send(elsewhere, 'GetItem', { TableName: table, Key: { pk: S('a') } });
    expect(missing.status).toBe(400);
    expect(missing.data.__type).toMatch(/ResourceNotFoundException$/);
    // The bare paths are the default namespace.
    for (const url of [`${BASE_URL}/dynamodb`, `${BASE_URL}/`]) {
      const res = await send(url, 'ListTables', {});
      expect(res.status).toBe(200);
      expect(Array.isArray(res.data.TableNames)).toBe(true);
      expect(res.data.TableNames).not.toContain(table);
    }
    const here = await timestar('ListTables', {});
    expect(here.data.TableNames).toContain(table);
  });

  test('an unknown operation and a body that is not JSON are refused, and the connection survives', async () => {
    const unknown = await timestar('MakeCoffee', {});
    expect(unknown.status).toBe(400);
    expect(unknown.data.__type).toMatch(/UnknownOperationException$/);
    const noTarget = await client.post(`${BASE_URL}/dynamodb/${NS}`, '{}', { headers: { 'Content-Type': 'application/x-amz-json-1.0' } });
    expect(noTarget.status).toBe(400);
    const garbage = await client.post(`${BASE_URL}/dynamodb/${NS}`, '{not json', { headers: HEADERS('GetItem') });
    expect(garbage.status).toBe(400);
    expect(JSON.parse(garbage.data).__type).toMatch(/SerializationException$/);
    // Still serving on the same keep-alive connection.
    const ok = await timestar('GetItem', { TableName: table, Key: { pk: S('a') } });
    expect(ok.status).toBe(200);
    expect(ok.data.Item.pk).toEqual(S('a'));
  });

  test('what DynamoDB has and this server does not is refused by name', async () => {
    const refusals = [
      ['PutItem', { TableName: table, Item: { pk: S('s'), n: N('9007199254740993') } }, /cannot be stored exactly/],
      ['Scan', { TableName: table, Segment: 0, TotalSegments: 2 }, /Parallel scan/],
      ['TransactGetItems', { TransactItems: [] }, /TransactGetItems is not supported/],
      ['ExecuteStatement', { Statement: 'SELECT 1' }, /ExecuteStatement is not supported/],
      ['PutItem', { TableName: table, Item: { pk: S('s') }, Expected: {} }, /legacy parameter/],
      ['GetItem', { TableName: table, Key: { pk: S('s') }, ReturnConsumedCapacity: 'TOTAL' }, /ReturnConsumedCapacity/],
    ];
    for (const [operation, body, pattern] of refusals) {
      const res = await timestar(operation, body);
      expect(res.status).toBe(400);
      expect(res.data.__type).toMatch(/ValidationException$/);
      expect(res.data.message).toMatch(pattern);
    }
  });

  afterAll(async () => {
    await timestar('DeleteTable', { TableName: table });
  });
});

// ---------------------------------------------------------- with a reference

describeDifferential('DynamoDB endpoint: the same answers as DynamoDB', () => {
  const tables = [];
  const create = async (body) => {
    tables.push(body.TableName);
    await createBoth(body);
  };

  beforeAll(async () => {
    const res = await reference('ListTables', {});
    if (res.status !== 200) {
      throw new Error(`DynamoDB reference not reachable at ${REFERENCE_URL}`);
    }
  });

  afterAll(async () => {
    for (const name of tables) {
      await timestar('DeleteTable', { TableName: name });
      await reference('DeleteTable', { TableName: name });
    }
  });

  afterEach(reportMismatches);

  test('tables: create, describe, duplicates, deletion', async () => {
    const name = T('Tables');
    const body = simpleTable(name, 'N', [gsi('byG', 'g', 'h'), gsi('byH', 'h')], [
      { AttributeName: 'g', AttributeType: 'S' },
      { AttributeName: 'h', AttributeType: 'N' },
    ]);
    await create(body);
    await both('CreateTable', body);
    const ours = await timestar('DescribeTable', { TableName: name });
    const theirs = await reference('DescribeTable', { TableName: name });
    expect(describeShape(ours.data.Table)).toEqual(describeShape(theirs.data.Table));
    await both('DescribeTable', { TableName: T('Nope') });
    await both('GetItem', { TableName: T('Nope'), Key: { pk: S('a') } });
    await both('DeleteTable', { TableName: T('Nope') });
    await both('DescribeTimeToLive', { TableName: name });
    await both('UpdateTimeToLive', { TableName: name, TimeToLiveSpecification: { Enabled: true, AttributeName: 'expiresAt' } });
    await both('DescribeTimeToLive', { TableName: name });
    await both('CreateTable', { ...body, TableName: 'ab' });
  });

  test('items: every type round-trips, keys are validated', async () => {
    const name = T('Items');
    await create(simpleTable(name, 'N'));
    const item = {
      pk: S('dev-1'),
      sk: N(7),
      str: S('café "q" \\ \n\t'),
      n1: N('-12.50'),
      n2: N('1e21'),
      n3: N('0.0000001'),
      n4: N('123456789012345'),
      yes: { BOOL: true },
      nil: { NULL: true },
      empty: S(''),
      lst: { L: [N(1), S('two'), { L: [] }, { M: {} }] },
      map: { M: { a: { M: { b: { L: [{ BOOL: false }] } } }, $b: S('not a binary') } },
      blob: { B: 'AAECAwQ=' },
      marker: { M: { $b: S('AAEC') } },
    };
    await both('PutItem', { TableName: name, Item: item });
    await both('GetItem', { TableName: name, Key: { pk: S('dev-1'), sk: N(7) } });
    await both('GetItem', { TableName: name, Key: { pk: S('dev-1'), sk: N('7.0') } });
    await both('GetItem', { TableName: name, Key: { pk: S('dev-1'), sk: N(8) } });
    await both('GetItem', { TableName: name, Key: { pk: S('dev-1'), sk: N(7) }, ProjectionExpression: 'str, #m.a.b[0], lst[1], nope', ExpressionAttributeNames: { '#m': 'map' } });
    await both('GetItem', { TableName: name, Key: { pk: S('dev-1'), sk: N(7) }, ConsistentRead: true });

    await both('PutItem', { TableName: name, Item: { pk: S('a') } }, LOCAL_WORDING);
    await both('PutItem', { TableName: name, Item: { pk: S('a'), sk: S('1') } }, LOCAL_WORDING);
    await both('PutItem', { TableName: name, Item: { pk: S(''), sk: N(1) } });
    await both('PutItem', { TableName: name, Item: { pk: N(1), sk: N(1) } }, LOCAL_WORDING);
    await both('GetItem', { TableName: name, Key: { pk: S('a') } }, LOCAL_WORDING);
    await both('GetItem', { TableName: name, Key: { pk: S('a'), sk: N(1), extra: N(1) } }, LOCAL_WORDING);
    await both('GetItem', { TableName: name, Key: { pk: S('a'), sk: S('1') } }, LOCAL_WORDING);
    await both('PutItem', { TableName: name, Item: { pk: S('a'), sk: N(1), bad: { NULL: false } } });
    await both('PutItem', { TableName: name, Item: { pk: S('a'), sk: N(1), bad: {} } }, { message: false });
    await both('PutItem', { TableName: name, Item: { pk: S('a'), sk: N(1), bad: N('abc') } }, { message: false });

    await both('DeleteItem', { TableName: name, Key: { pk: S('dev-1'), sk: N(7) }, ReturnValues: 'ALL_OLD' });
    await both('DeleteItem', { TableName: name, Key: { pk: S('dev-1'), sk: N(7) }, ReturnValues: 'ALL_OLD' });
    await both('PutItem', { TableName: name, Item: { pk: S('x'), sk: N(1) }, ReturnValues: 'ALL_NEW' });
    await both('PutItem', { TableName: name, Item: { pk: S('x'), sk: N(1), v: N(1) }, ReturnValues: 'ALL_OLD' });
    await both('PutItem', { TableName: name, Item: { pk: S('x'), sk: N(1), v: N(2) }, ReturnValues: 'ALL_OLD' });
  });

  test('conditions', async () => {
    const name = T('Conditions');
    await create(simpleTable(name, null));
    const item = {
      pk: S('k'),
      a: N(5),
      b: S('abc'),
      flag: { BOOL: true },
      nil: { NULL: true },
      l: { L: [N(1), N(2), { M: { deep: S('x') } }] },
      m: { M: { inr: N(2), 'a.b': N(9) } },
      bin: { B: 'aGk=' },
      blank: S(''),
    };
    await both('PutItem', { TableName: name, Item: item });
    const values = {
      ':one': N(1), ':two': N(2), ':five': N(5), ':zero': N(0), ':a': S('a'), ':abc': S('abc'), ':ab': S('ab'),
      ':t': { BOOL: true }, ':nul': { NULL: true }, ':S': S('S'), ':N': S('N'), ':L': S('L'), ':M': S('M'),
      ':bin': { B: 'aGk=' }, ':binp': { B: 'aA==' },
    };
    const names = { '#dotted': 'a.b' };
    const expressions = [
      'a = :five', 'a = :one', 'a <> :one', 'a > :two AND a >= :five AND a <= :five AND NOT a < :five',
      'b = :abc', 'b > :ab', ':one < a', 'flag = :t', 'nil = :nul', 'l = l', 'a = :abc', 'a <> :abc', 'a > :a', 'a < :a',
      'flag > :t', 'b BETWEEN :one AND :five', 'absent = :one', 'absent <> :one', 'absent < :one', 'absent >= :one',
      'absent BETWEEN :one AND :five', 'absent IN (:one, :two)', 'begins_with(absent, :a)', 'contains(absent, :a)',
      'size(absent) > :zero', 'attribute_not_exists(absent)', 'attribute_exists(absent)',
      'a BETWEEN :one AND :five', 'a BETWEEN :five AND :five', 'a BETWEEN :one AND :two', 'a IN (:one, :five)',
      'a IN (:one, :two)', 'b IN (:abc)', 'a in (:five)', 'a between :one and :five',
      'attribute_exists(a)', 'attribute_exists(nil)', 'attribute_exists(blank)',
      'attribute_type(a, :N) AND attribute_type(b, :S) AND attribute_type(l, :L)', 'attribute_type(a, :S)',
      'attribute_type(m, :M)', 'begins_with(b, :ab)', 'begins_with(b, :abc)', 'begins_with(b, :a) AND begins_with(bin, :binp)',
      'contains(b, :a)', 'contains(l, :two)', 'contains(l, :five)', 'size(b) = :five OR size(l) > :two',
      'size(m) = :two', 'size(bin) = :two', 'size(blank) = :zero', 'size(a) > :zero',
      'm.inr = :two', 'l[0] = :one AND l[1] = :two', 'l[2].deep <> :a', 'attribute_exists(l[2].deep)',
      'attribute_exists(l[3])', 'attribute_exists(m.inr.deeper)', 'attribute_exists(a[0])',
      'attribute_exists(m.#dotted)', 'attribute_exists(m.a.b)',
      'a = :one OR a = :five AND b = :abc', '(a = :one OR a = :five) AND b = :a', 'NOT a = :one AND b = :abc',
      'NOT (a = :five OR b = :a)', 'NOT NOT a = :five', '((((a = :five))))', 'attribute_not_exists(absent) or a = :one',
      'bin = :bin', 'm.inr > a', 'a > m.inr',
      // Decided from the expression alone.
      '(a = :five)', '((a = :five))', 'NOT ((a = :five))', '((a = :five) AND b = :abc)', 'a BETWEEN :five AND :one',
      'a BETWEEN :one AND :abc', 'a BETWEEN :t AND :one', 'begins_with(b, :one)', 'attribute_type(a, :abc)', 'attribute_type(a, :one)',
      'a IN (a, :one)', 'a < :nul', 'contains(b, b)', 'a = a', 'flag = :t AND flag <> :nul', 'a = :nul', 'begins_with(b, b)',
      // Reserved words are refused unless written through a placeholder.
      'status = :one', 'missing = :one', 'm.inner = :two', 'size = :one', '#dotted = :one',
    ];
    for (const expression of expressions) {
      const used = Object.fromEntries(Object.entries(values).filter(([k]) => new RegExp(`${k}\\b`).test(expression)));
      const usedNames = Object.fromEntries(Object.entries(names).filter(([k]) => expression.includes(k)));
      // The verdict is whether a conditional delete of a copy goes through.
      await both('PutItem', { TableName: name, Item: { ...item, pk: S('copy') } });
      await both('DeleteItem', {
        TableName: name,
        Key: { pk: S('copy') },
        ConditionExpression: expression,
        ...(Object.keys(used).length ? { ExpressionAttributeValues: used } : {}),
        ...(Object.keys(usedNames).length ? { ExpressionAttributeNames: usedNames } : {}),
        ReturnValuesOnConditionCheckFailure: 'ALL_OLD',
      });
    }
    // On an item that is not there.
    for (const expression of ['attribute_not_exists(pk)', 'attribute_exists(pk)', 'a = :five', 'a <> :five']) {
      await both('DeleteItem', {
        TableName: name,
        Key: { pk: S('absent') },
        ConditionExpression: expression,
        ...(expression.includes(':five') ? { ExpressionAttributeValues: { ':five': N(5) } } : {}),
      });
    }
    // Malformed: the type is the contract, not the wording.
    const malformed = ['a = ', 'a == :one', '(a = :one', 'a = :one garbage', '', 'nosuchfn(a)', 'attribute_exists(a, b)', 'a = :one AND'];
    for (const expression of malformed) {
      await both('DeleteItem', { TableName: name, Key: { pk: S('k') }, ConditionExpression: expression, ExpressionAttributeValues: { ':one': N(1) } }, { message: false });
    }
    // Placeholders.
    await both('DeleteItem', { TableName: name, Key: { pk: S('k') }, ConditionExpression: 'a = :nope' }, { message: false });
    await both('DeleteItem', { TableName: name, Key: { pk: S('k') }, ConditionExpression: '#nope = :one', ExpressionAttributeValues: { ':one': N(1) } }, { message: false });
    await both('DeleteItem', { TableName: name, Key: { pk: S('k') }, ConditionExpression: 'a = :one', ExpressionAttributeValues: { ':one': N(1), ':spare': N(2) } });
    await both('DeleteItem', { TableName: name, Key: { pk: S('k') }, ConditionExpression: 'a = :one', ExpressionAttributeValues: { ':one': N(1) }, ExpressionAttributeNames: { '#spare': 'x' } });
    await both('DeleteItem', { TableName: name, Key: { pk: S('k') }, ExpressionAttributeNames: { '#spare': 'x' } });
  });

  test('updates', async () => {
    const name = T('Updates');
    await create(simpleTable(name, null));
    const key = { pk: S('u') };
    const base = { pk: S('u'), a: N(5), b: S('x'), m: { M: { x: N(1) } }, l: { L: [N(1), N(2), N(3), N(4)] } };
    const values = {
      ':one': N(1), ':two': N(2), ':five': N(5), ':zero': N(0), ':a': S('a'), ':tenth': N('0.1'),
      ':list': { L: [N(1), N(2)] }, ':map': { M: { depth: N(1) } }, ':t': { BOOL: true },
    };
    const updates = [
      'SET c = :one', 'SET a = a + :one, m.y = :a REMOVE m.x', 'SET a = :five - a', 'SET a = b, b = a',
      'SET #n = :two REMOVE m ADD c :one', 'ADD a :two', 'ADD c :one', 'ADD m.x :five', 'ADD b :one',
      'SET a = if_not_exists(a, :one), z = if_not_exists(z, :one)', 'SET c = if_not_exists(c, :zero) + :one',
      'SET l = list_append(l, :list)', 'SET l = list_append(:list, if_not_exists(zz, :list))', 'SET l = list_append(l, :one)',
      'SET l[1] = :a', 'SET l[9] = :a', 'REMOVE l[0], l[2]', 'REMOVE l[2], l[0]', 'REMOVE l[7]', 'REMOVE nothere',
      'SET absent.child = :one', 'SET b.child = :one', 'SET a[0] = :one', 'SET x = absent + :one', 'SET x = b + :one',
      'SET x = :a - :one', 'SET a = a + :tenth', 'SET m = :map', 'SET m.x = m.x + :one, a = a - :one',
      'SET pk = :a', 'REMOVE pk', 'REMOVE m.nope.deeper', 'REMOVE b.child', 'SET l[0].x = :one',
      'set a = :one remove b add c :two', 'SET l = list_append(l, a)', 'SET x = a + b', 'SET x = a + :a', 'SET name = :one',
      'SET m.z = :one, l[2] = :two', 'REMOVE m.x, l[0]', 'SET l[9] = :one', 'SET q = :one REMOVE zz',
    ];
    const names = { '#n': 'a' };
    const returns = ['NONE', 'ALL_OLD', 'UPDATED_OLD', 'ALL_NEW', 'UPDATED_NEW'];
    let i = 0;
    for (const expression of updates) {
      const used = Object.fromEntries(Object.entries(values).filter(([k]) => new RegExp(`${k}\\b`).test(expression)));
      const usedNames = Object.fromEntries(Object.entries(names).filter(([k]) => expression.includes(k)));
      await both('PutItem', { TableName: name, Item: base });
      await both('UpdateItem', {
        TableName: name,
        Key: key,
        UpdateExpression: expression,
        ...(Object.keys(used).length ? { ExpressionAttributeValues: used } : {}),
        ...(Object.keys(usedNames).length ? { ExpressionAttributeNames: usedNames } : {}),
        ReturnValues: returns[i++ % returns.length],
      });
      await both('GetItem', { TableName: name, Key: key });
    }
    // On an item that does not exist yet.
    for (const expression of ['SET c = :one', 'ADD c :one', 'SET c = if_not_exists(c, :zero) + :one', 'REMOVE c', 'SET c = c + :one', 'SET m.x = :one']) {
      const used = Object.fromEntries(Object.entries(values).filter(([k]) => new RegExp(`${k}\\b`).test(expression)));
      await both('DeleteItem', { TableName: name, Key: { pk: S('fresh') } });
      await both('UpdateItem', {
        TableName: name, Key: { pk: S('fresh') }, UpdateExpression: expression,
        ...(Object.keys(used).length ? { ExpressionAttributeValues: used } : {}), ReturnValues: 'ALL_NEW',
      });
      await both('GetItem', { TableName: name, Key: { pk: S('fresh') } });
    }
    await both('UpdateItem', { TableName: name, Key: { pk: S('bare') }, ReturnValues: 'ALL_NEW' });
    await both('UpdateItem', { TableName: name, Key: key, UpdateExpression: 'SET c = :one', ExpressionAttributeValues: { ':one': N(1) }, ConditionExpression: 'attribute_not_exists(pk)', ReturnValuesOnConditionCheckFailure: 'ALL_OLD' });
    // Malformed.
    for (const expression of ['SET a', 'SET a = :one, a = :two', 'SET m.x = :one REMOVE m', 'SET a = :one SET b = :one', '', 'FROB a', 'SET a = nosuch(:one)']) {
      await both('UpdateItem', { TableName: name, Key: key, UpdateExpression: expression, ExpressionAttributeValues: { ':one': N(1), ':two': N(2) } }, { message: false });
    }
  });

  test('query a partition: ranges, order, limits, paging, filters, projections', async () => {
    const numeric = T('QueryN');
    const text = T('QueryS');
    await create(simpleTable(numeric, 'N'));
    await create(simpleTable(text, 'S'));
    for (let i = 1; i <= 20; ++i) {
      await both('PutItem', { TableName: numeric, Item: { pk: S('dev'), sk: N(i * 10), kind: S(i % 2 ? 'odd' : 'even'), v: N(i) } });
      await both('PutItem', { TableName: numeric, Item: { pk: S('other'), sk: N(i) } });
    }
    for (const sk of [-5, 2.5, 1000]) {
      await both('PutItem', { TableName: numeric, Item: { pk: S('dev'), sk: N(sk) } });
    }
    for (const path of ['a/1', 'a/2', 'a/10', 'ab', 'b/1', 'a', 'A', 'é', 'a\u0000b']) {
      await both('PutItem', { TableName: text, Item: { pk: S('fn'), sk: S(path) } });
    }
    const q = (extra = {}, more = {}) => ({
      TableName: numeric,
      KeyConditionExpression: 'pk = :p',
      ...extra,
      ExpressionAttributeValues: { ':p': S('dev'), ...more },
    });
    await both('Query', q());
    await both('Query', q({ ScanIndexForward: false }));
    await both('Query', q({ ScanIndexForward: false, Limit: 3 }));
    await both('Query', q({ Limit: 23 }));
    await both('Query', q({ Limit: 24 }));
    const ranges = [
      ['sk = :a', { ':a': N(50) }], ['sk < :a', { ':a': N(20) }], ['sk <= :a', { ':a': N(20) }], ['sk > :a', { ':a': N(190) }],
      ['sk >= :a', { ':a': N(190) }], ['sk BETWEEN :a AND :b', { ':a': N(35), ':b': N(60) }], ['sk = :a', { ':a': N(55) }],
      ['sk BETWEEN :a AND :b', { ':a': N(60), ':b': N(35) }], ['sk > :a', { ':a': N(-100) }], ['sk < :a', { ':a': N('2.5') }],
    ];
    for (const [condition, more] of ranges) {
      for (const forward of [true, false]) {
        await both('Query', q({ KeyConditionExpression: `pk = :p AND ${condition}`, ScanIndexForward: forward }, more), { message: false });
        await both('Query', q({ KeyConditionExpression: `${condition} AND pk = :p`, ScanIndexForward: forward, Limit: 2 }, more), { message: false });
      }
    }
    await both('Query', q({ FilterExpression: 'kind = :k', Limit: 6 }, { ':k': S('odd') }));
    await both('Query', q({ FilterExpression: 'kind = :k AND v > :v' }, { ':k': S('odd'), ':v': N(10) }));
    await both('Query', q({ Select: 'COUNT' }));
    await both('Query', q({ Select: 'COUNT', FilterExpression: 'attribute_exists(kind)', Limit: 10 }));
    await both('Query', q({ KeyConditionExpression: 'pk = :p AND sk = :a', ProjectionExpression: 'v, #k', ExpressionAttributeNames: { '#k': 'kind' } }, { ':a': N(30) }));
    await both('Query', q({ Select: 'SPECIFIC_ATTRIBUTES', ProjectionExpression: 'sk', Limit: 2 }));
    for (const forward of [true, false]) {
      for (const limit of [1, 2, 7, 22, 23, 24]) {
        await bothPaged('Query', q({ Limit: limit, ScanIndexForward: forward }));
        await bothPaged('Query', q({ Limit: limit, ScanIndexForward: forward, FilterExpression: 'kind = :k' }, { ':k': S('even') }));
      }
    }
    const files = (condition, more, extra = {}) => ({
      TableName: text,
      KeyConditionExpression: `pk = :p AND ${condition}`,
      ExpressionAttributeValues: { ':p': S('fn'), ...more },
      ...extra,
    });
    for (const [condition, more] of [
      ['begins_with(sk, :a)', { ':a': S('a/') }], ['begins_with(sk, :a)', { ':a': S('a') }], ['begins_with(sk, :a)', { ':a': S('zz') }],
      ['sk BETWEEN :a AND :b', { ':a': S('a/1'), ':b': S('ab') }], ['sk > :a', { ':a': S('a/2') }], ['sk <= :a', { ':a': S('a') }],
      ['sk >= :a', { ':a': S('a') }], ['sk = :a', { ':a': S('a\u0000b') }], ['sk < :a', { ':a': S('a\u0000b') }],
    ]) {
      await both('Query', files(condition, more));
      await both('Query', files(condition, more, { ScanIndexForward: false, Limit: 2 }));
    }
    await both('Query', { TableName: text, KeyConditionExpression: 'pk = :p', ExpressionAttributeValues: { ':p': S('fn') } });

    // What a query may not say.
    await both('Query', { TableName: numeric, KeyConditionExpression: 'sk > :a', ExpressionAttributeValues: { ':a': N(1) } }, LOCAL_WORDING);
    await both('Query', q({ KeyConditionExpression: 'pk = :p AND sk = :a' }, { ':a': S('text') }));
    await both('Query', q({ FilterExpression: 'sk > :a' }, { ':a': N(1) }));
    await both('Query', q({ Limit: 0 }), { message: false });
    await both('Query', { TableName: numeric }, { message: false });
    await both('Query', q({ KeyConditionExpression: 'pk = :p OR sk = :a' }, { ':a': N(1) }), { message: false });
    await both('Query', q({ KeyConditionExpression: 'pk > :p' }), { message: false });
    await both('Query', q({ KeyConditionExpression: 'pk = :p AND begins_with(sk, :a)' }, { ':a': N(1) }), { message: false });
    await both('Query', q({ ExclusiveStartKey: { pk: S('dev') } }), { message: false });
    await both('Query', q({ Select: 'COUNT', ProjectionExpression: 'v' }), { message: false });
  });

  test('global secondary indexes', async () => {
    const name = T('Indexed');
    await create(
      simpleTable(name, null, [gsi('byEmail', 'email'), gsi('byOrg', 'org', 'joined')], [
        { AttributeName: 'email', AttributeType: 'S' },
        { AttributeName: 'org', AttributeType: 'S' },
        { AttributeName: 'joined', AttributeType: 'N' },
      ])
    );
    for (let i = 0; i < 40; ++i) {
      await both('PutItem', {
        TableName: name,
        Item: { pk: S(`user-${i}`), email: S(`u${i}@example.com`), org: S(i % 3 === 0 ? 'acme' : 'globex'), joined: N(1000 - i), n: N(i) },
      });
    }
    await both('PutItem', { TableName: name, Item: { pk: S('sparse'), org: S('acme') } });
    const byEmail = (email) => ({ TableName: name, IndexName: 'byEmail', KeyConditionExpression: 'email = :e', ExpressionAttributeValues: { ':e': S(email) } });
    const byOrg = (extra = {}, more = {}) => ({
      TableName: name, IndexName: 'byOrg', KeyConditionExpression: 'org = :o', ...extra, ExpressionAttributeValues: { ':o': S('acme'), ...more },
    });
    await both('Query', byEmail('u7@example.com'));
    await both('Query', byEmail('nobody@example.com'));
    await both('Query', byOrg());
    await both('Query', byOrg({ ScanIndexForward: false, Limit: 3 }));
    await both('Query', byOrg({ KeyConditionExpression: 'org = :o AND joined BETWEEN :a AND :b' }, { ':a': N(990), ':b': N(1000) }));
    await both('Query', byOrg({ KeyConditionExpression: 'org = :o AND joined > :a', ScanIndexForward: false }, { ':a': N(980) }));
    await both('Query', byOrg({ FilterExpression: 'n > :n', Limit: 5 }, { ':n': N(6) }));
    await both('Query', byOrg({ Select: 'COUNT' }));
    await both('Query', byOrg({ Select: 'ALL_PROJECTED_ATTRIBUTES', Limit: 1 }));
    for (const forward of [true, false]) {
      for (const limit of [1, 3, 13, 14, 15]) {
        await bothPaged('Query', byOrg({ Limit: limit, ScanIndexForward: forward }));
      }
    }
    // The index follows its item.
    await both('UpdateItem', { TableName: name, Key: { pk: S('user-7') }, UpdateExpression: 'SET email = :e', ExpressionAttributeValues: { ':e': S('seven@example.com') } });
    await both('Query', byEmail('u7@example.com'));
    await both('Query', byEmail('seven@example.com'));
    await both('UpdateItem', { TableName: name, Key: { pk: S('user-7') }, UpdateExpression: 'REMOVE email' });
    await both('Query', byEmail('seven@example.com'));
    await both('DeleteItem', { TableName: name, Key: { pk: S('user-0') } });
    await both('Query', byOrg());
    await bothPaged('Scan', { TableName: name, IndexName: 'byEmail', Limit: 7 });
    await bothPaged('Scan', { TableName: name, IndexName: 'byOrg' });

    await both('PutItem', { TableName: name, Item: { pk: S('bad'), email: N(5) } }, { message: false });
    await both('PutItem', { TableName: name, Item: { pk: S('bad'), email: S('') } }, { message: false });
    await both('UpdateItem', { TableName: name, Key: { pk: S('user-9') }, UpdateExpression: 'SET joined = :j', ExpressionAttributeValues: { ':j': S('yesterday') } }, { message: false });
    await both('Query', byOrg({ ConsistentRead: true }));
    await both('Query', { TableName: name, IndexName: 'nope', KeyConditionExpression: 'a = :a', ExpressionAttributeValues: { ':a': S('x') } }, { message: false });
    await both('Query', byOrg({ ExclusiveStartKey: { pk: S('user-3') } }), { message: false });
    await both('Query', byOrg({ FilterExpression: 'joined > :n' }, { ':n': N(1) }), { message: false });
  });

  test('scan', async () => {
    const name = T('Scanned');
    await create(simpleTable(name, 'N'));
    for (let p = 0; p < 20; ++p) {
      for (let s = 0; s < 3; ++s) {
        await both('PutItem', { TableName: name, Item: { pk: S(`p${p}`), sk: N(s), id: S(`p${p}#${s}`), even: N(p % 2) } });
      }
    }
    await both('Scan', { TableName: name });
    await both('Scan', { TableName: name, Select: 'COUNT' });
    await both('Scan', { TableName: name, FilterExpression: 'even = :one AND sk > :zero', ExpressionAttributeValues: { ':one': N(1), ':zero': N(0) } });
    await both('Scan', { TableName: name, FilterExpression: 'pk = :p', ExpressionAttributeValues: { ':p': S('p3') }, ProjectionExpression: 'id' });
    for (const limit of [1, 7, 59, 60, 61]) {
      await bothPaged('Scan', { TableName: name, Limit: limit });
      await bothPaged('Scan', { TableName: name, Limit: limit, FilterExpression: 'even = :one', ExpressionAttributeValues: { ':one': N(1) } });
    }
    await both('Scan', { TableName: name, Limit: 0 }, { message: false });
  });

  test('batches', async () => {
    const left = T('Left');
    const right = T('Right');
    await create(simpleTable(left, null));
    await create(simpleTable(right, 'N'));
    const puts = [...Array(12).keys()].map((i) => ({ PutRequest: { Item: { pk: S(`l${i}`), v: N(i) } } }));
    await both('BatchWriteItem', {
      RequestItems: { [left]: puts, [right]: [{ PutRequest: { Item: { pk: S('r'), sk: N(1) } } }, { PutRequest: { Item: { pk: S('r'), sk: N(2) } } }] },
    });
    await both('BatchGetItem', {
      RequestItems: {
        [left]: { Keys: [{ pk: S('l3') }, { pk: S('l11') }, { pk: S('missing') }], ProjectionExpression: 'v' },
        [right]: { Keys: [{ pk: S('r'), sk: N(2) }] },
      },
    });
    await both('BatchWriteItem', {
      RequestItems: { [left]: [{ DeleteRequest: { Key: { pk: S('l0') } } }, { DeleteRequest: { Key: { pk: S('l1') } } }, { PutRequest: { Item: { pk: S('new') } } }] },
    });
    await bothPaged('Scan', { TableName: left });
    await both('BatchWriteItem', { RequestItems: { [left]: [{ PutRequest: { Item: { pk: S('dup') } } }, { DeleteRequest: { Key: { pk: S('dup') } } }] } });
    await both('BatchGetItem', { RequestItems: { [left]: { Keys: [{ pk: S('a') }, { pk: S('a') }] } } });
    await both('BatchGetItem', { RequestItems: { [T('Nope')]: { Keys: [{ pk: S('a') }] } } }, { message: false });
    await both('BatchWriteItem', { RequestItems: { [left]: [...Array(26).keys()].map((i) => ({ PutRequest: { Item: { pk: S(`m${i}`) } } })) } }, { message: false });
    await both('BatchWriteItem', { RequestItems: { [left]: [{ PutRequest: { Item: { nokey: S('x') } } }] } }, LOCAL_WORDING);
  });

  test('transactions', async () => {
    const accounts = T('Accounts');
    const ledger = T('Ledger');
    await create(simpleTable(accounts, null, [gsi('byHolder', 'holder')], [{ AttributeName: 'holder', AttributeType: 'S' }]));
    await create(simpleTable(ledger, 'N'));
    for (let i = 0; i < 8; ++i) {
      await both('PutItem', { TableName: accounts, Item: { pk: S(`acct-${i}`), balance: N(100), holder: S(`h${i % 2}`) } });
    }
    const transfer = (from, to, amount, entry) => ({
      TransactItems: [
        { Update: { TableName: accounts, Key: { pk: S(`acct-${from}`) }, UpdateExpression: 'SET balance = balance - :a', ConditionExpression: 'balance >= :a', ExpressionAttributeValues: { ':a': N(amount) } } },
        { Update: { TableName: accounts, Key: { pk: S(`acct-${to}`) }, UpdateExpression: 'SET balance = balance + :a', ConditionExpression: 'attribute_exists(pk)', ExpressionAttributeValues: { ':a': N(amount) } } },
        { Put: { TableName: ledger, Item: { pk: S('ledger'), sk: N(entry), amount: N(amount) }, ConditionExpression: 'attribute_not_exists(pk)' } },
      ],
    });
    for (let i = 0; i < 8; ++i) {
      await both('TransactWriteItems', transfer(i, (i + 1) % 8, 30 + i, i));
    }
    await bothPaged('Scan', { TableName: accounts });
    await both('TransactWriteItems', transfer(1, 2, 100000, 99));
    await both('TransactWriteItems', transfer(3, 4, 1, 0));
    await both('TransactWriteItems', transfer(3, 77, 1, 50));
    await bothPaged('Scan', { TableName: accounts });
    await bothPaged('Query', { TableName: ledger, KeyConditionExpression: 'pk = :p', ExpressionAttributeValues: { ':p': S('ledger') } });
    await both('TransactWriteItems', {
      TransactItems: [
        { ConditionCheck: { TableName: accounts, Key: { pk: S('acct-5') }, ConditionExpression: 'attribute_exists(balance)' } },
        { Delete: { TableName: accounts, Key: { pk: S('acct-6') } } },
        { Put: { TableName: accounts, Item: { pk: S('acct-new'), balance: N(0), holder: S('h9') } } },
      ],
    });
    await both('Query', { TableName: accounts, IndexName: 'byHolder', KeyConditionExpression: 'holder = :h', ExpressionAttributeValues: { ':h': S('h9') } });
    await both('TransactWriteItems', {
      TransactItems: [
        { ConditionCheck: { TableName: accounts, Key: { pk: S('acct-5') }, ConditionExpression: 'attribute_not_exists(pk)', ReturnValuesOnConditionCheckFailure: 'ALL_OLD' } },
        { Put: { TableName: accounts, Item: { pk: S('never'), holder: S('h0') } } },
      ],
    });
    await both('GetItem', { TableName: accounts, Key: { pk: S('never') } });
    await both('TransactWriteItems', {
      TransactItems: [{ Delete: { TableName: accounts, Key: { pk: S('acct-1') } } }, { Put: { TableName: accounts, Item: { pk: S('acct-1') } } }],
    }, { message: false });
    // A runtime error inside one action. DynamoDB cancels the transaction with
    // a ValidationError reason for that action; DynamoDB Local instead fails
    // the whole request with a plain ValidationException. The endpoint follows
    // the service, so this is asserted rather than compared; either way,
    // nothing may have been applied (checked against the reference below).
    {
      const body = {
        TransactItems: [
          { Update: { TableName: accounts, Key: { pk: S('acct-2') }, UpdateExpression: 'SET nope.child = :a', ExpressionAttributeValues: { ':a': N(1) } } },
          { Put: { TableName: accounts, Item: { pk: S('never-2') } } },
        ],
      };
      const ours = await timestar('TransactWriteItems', body);
      expect(ours.status).toBe(400);
      expect(ours.data.__type).toMatch(/TransactionCanceledException$/);
      expect(ours.data.CancellationReasons.map((r) => r.Code)).toEqual(['ValidationError', 'None']);
      expect((await reference('TransactWriteItems', body)).status).toBe(400);
    }
    await both('GetItem', { TableName: accounts, Key: { pk: S('never-2') } });
    await bothPaged('Scan', { TableName: accounts });
  });

  test('edges: number spellings, odd names, empty and deep values, key limits, start keys, index changes', async () => {
    const name = T('Edges');
    await create(simpleTable(name, 'N'));
    const key = { pk: S('k'), sk: N(1) };

    // Every spelling of a number comes back in one form.
    const spellings = ['1.0E2', '00012', '.5', '5.', '+7', '-0', '1e-7', '0.1e1', '1E+2', '123456789012345', '-0.000', '1e0', '100e-2', '0.10', '1e21', '1.5e-10'];
    for (const n of spellings) {
      await both('PutItem', { TableName: name, Item: { ...key, n: N(n) } }, { message: false });
      await both('GetItem', { TableName: name, Key: key });
    }
    for (const n of ['', 'abc', '1e', '0x10', ' 1', '1 ', 'NaN', 'Infinity', '1,5', '--1', '1e400', '1e-400', '1e126', '1e-131', '.', 'e5']) {
      await both('PutItem', { TableName: name, Item: { ...key, n: N(n) } }, { message: false });
    }
    // The range key is the number, not its spelling.
    await both('PutItem', { TableName: name, Item: { pk: S('num'), sk: N('1e2'), v: S('first') } });
    await both('PutItem', { TableName: name, Item: { pk: S('num'), sk: N('100.0'), v: S('second') } });
    await both('Query', { TableName: name, KeyConditionExpression: 'pk = :p', ExpressionAttributeValues: { ':p': S('num') } });

    // Names and values that need care.
    const odd = {
      ...key,
      'with space': S('a'), 'dot.ted': S('b'), 'ünï': S('ç'), '#hash': S('c'), ':colon': S('d'), 'q"uote': S('e'), 'back\\slash': S('f'),
      e1: { M: {} }, e2: { L: [] }, e3: { B: '' }, e4: S(''), e5: { M: { '': S('empty name inside a map') } },
      nul: S('a\u0000b'), ctl: S('\u0001\u001f\t\n'), big: S('x'.repeat(50000)),
    };
    await both('PutItem', { TableName: name, Item: odd }, { message: false });
    await both('GetItem', { TableName: name, Key: key });
    await both('PutItem', { TableName: name, Item: { ...key, '': S('empty top-level name') } }, { message: false });
    await both('GetItem', { TableName: name, Key: key, ProjectionExpression: '#a, #b, #c.#d', ExpressionAttributeNames: { '#a': 'with space', '#b': 'dot.ted', '#c': 'e5', '#d': '' } }, { message: false });
    await both('UpdateItem', { TableName: name, Key: key, UpdateExpression: 'SET #a = :v, #b.#c = :v REMOVE #d', ExpressionAttributeNames: { '#a': 'new name', '#b': 'e1', '#c': 'in.side', '#d': 'ünï' }, ExpressionAttributeValues: { ':v': N(1) }, ReturnValues: 'ALL_NEW' });

    // Nesting: 32 levels are allowed.
    const nest = (depth) => (depth === 0 ? S('leaf') : { L: [nest(depth - 1)] });
    for (const depth of [5, 31, 32, 33, 40]) {
      await both('PutItem', { TableName: name, Item: { pk: S('deep'), sk: N(depth), v: nest(depth) } }, { message: false });
      await both('GetItem', { TableName: name, Key: { pk: S('deep'), sk: N(depth) } });
    }

    // Key size limits.
    const text = T('EdgesS');
    await create(simpleTable(text, 'S'));
    for (const [pkLen, skLen] of [[2048, 1024], [2049, 10], [10, 1025]]) {
      await both('PutItem', { TableName: text, Item: { pk: S('p'.repeat(pkLen)), sk: S('s'.repeat(skLen)) } }, { message: false });
    }
    for (const sk of ['a', 'b', 'c', 'd', 'é', 'z\u0000', '']) {
      await both('PutItem', { TableName: text, Item: { pk: S('ks'), sk: S(sk) } }, { message: false });
    }
    await both('PutItem', { TableName: text, Item: { pk: S('other'), sk: S('m') } });

    // Start keys: between items, past the end, before the start, in another partition, malformed.
    const q = (extra) => ({ TableName: text, KeyConditionExpression: 'pk = :p', ExpressionAttributeValues: { ':p': S('ks') }, ...extra });
    for (const start of ['bb', 'zzz', '0', 'c']) {
      await both('Query', q({ ExclusiveStartKey: { pk: S('ks'), sk: S(start) } }));
      await both('Query', q({ ExclusiveStartKey: { pk: S('ks'), sk: S(start) }, ScanIndexForward: false }));
    }
    await both('Query', q({ ExclusiveStartKey: { pk: S('other'), sk: S('m') } }), { message: false });
    await both('Query', q({ ExclusiveStartKey: { pk: S('ks') } }), { message: false });
    await both('Query', q({ ExclusiveStartKey: { pk: S('ks'), sk: N(1) } }), { message: false });
    await both('Query', q({ KeyConditionExpression: 'pk = :p AND sk > :a', ExpressionAttributeValues: { ':p': S('ks'), ':a': S('b') }, ExclusiveStartKey: { pk: S('ks'), sk: S('a') } }), { message: false });
    await both('Query', q({ Select: 'ALL_ATTRIBUTES', ProjectionExpression: 'sk' }), { message: false });
    await both('Query', q({ ProjectionExpression: 'sk, sk' }), { message: false });
    await both('Query', q({ ProjectionExpression: 'status' }), { message: false });

    // A table with only a partition key.
    const plain = T('EdgesPlain');
    await create(simpleTable(plain, null));
    for (let i = 0; i < 5; ++i) {
      await both('PutItem', { TableName: plain, Item: { pk: S(`p${i}`), grp: S(i % 2 ? 'odd' : 'even'), n: N(i) } });
    }
    await both('Query', { TableName: plain, KeyConditionExpression: 'pk = :p', ExpressionAttributeValues: { ':p': S('p3') } });
    await both('Query', { TableName: plain, KeyConditionExpression: 'pk = :p AND n > :n', ExpressionAttributeValues: { ':p': S('p3'), ':n': N(1) } }, { message: false });
    await both('GetItem', { TableName: plain, Key: { pk: S('p3'), n: N(3) } }, { message: false });

    // An index added to a table that already holds items, then removed.
    const add = await both('UpdateTable', {
      TableName: plain,
      AttributeDefinitions: [{ AttributeName: 'grp', AttributeType: 'S' }, { AttributeName: 'n', AttributeType: 'N' }],
      GlobalSecondaryIndexUpdates: [{ Create: { IndexName: 'byGrp', KeySchema: [{ AttributeName: 'grp', KeyType: 'HASH' }, { AttributeName: 'n', KeyType: 'RANGE' }], Projection: { ProjectionType: 'ALL' } } }],
    }, { ignore: true });
    expect(add.status).toBe(200);
    for (let wait = 0; wait < 50; ++wait) {
      const described = await reference('DescribeTable', { TableName: plain });
      if (described.data.Table.GlobalSecondaryIndexes?.[0]?.IndexStatus === 'ACTIVE') {
        break;
      }
      await new Promise((r) => setTimeout(r, 100));
    }
    const byGrp = (extra) => ({ TableName: plain, IndexName: 'byGrp', KeyConditionExpression: 'grp = :g', ExpressionAttributeValues: { ':g': S('even') }, ...extra });
    await both('Query', byGrp({}));
    await both('Query', byGrp({ ScanIndexForward: false, Limit: 2 }));
    await both('Query', byGrp({ KeyConditionExpression: 'grp = :g AND n >= :n', ExpressionAttributeValues: { ':g': S('even'), ':n': N(2) } }));
    await both('PutItem', { TableName: plain, Item: { pk: S('p9'), grp: S('even'), n: N(9) } });
    await both('Query', byGrp({}));
    await both('Query', byGrp({ ExclusiveStartKey: { pk: S('p2'), grp: S('even'), n: N(2) } }));
    await both('Query', byGrp({ ExclusiveStartKey: { pk: S('p2'), grp: S('even'), n: N(2) }, ScanIndexForward: false }));
    await both('Query', byGrp({ ExclusiveStartKey: { pk: S('nobody'), grp: S('even'), n: N(3) } }));
    await both('Query', byGrp({ ExclusiveStartKey: { pk: S('p2'), grp: S('even') } }), { message: false });
    await both('Query', byGrp({ KeyConditionExpression: 'grp = :g AND begins_with(n, :n)', ExpressionAttributeValues: { ':g': S('even'), ':n': N(2) } }), { message: false });

    // Limits on the size of a request.
    await both('TransactWriteItems', { TransactItems: [] }, { message: false });
    await both('TransactWriteItems', { TransactItems: [...Array(101).keys()].map((i) => ({ Put: { TableName: plain, Item: { pk: S(`t${i}`) } } })) }, { message: false });
    await both('BatchGetItem', { RequestItems: { [plain]: { Keys: [...Array(101).keys()].map((i) => ({ pk: S(`b${i}`) })) } } }, { message: false });
    await both('BatchGetItem', { RequestItems: { [plain]: { Keys: [] } } }, { message: false });
    await both('BatchWriteItem', { RequestItems: { [plain]: [] } }, { message: false });
    await both('BatchWriteItem', { RequestItems: {} }, { message: false });
    await bothPaged('Scan', { TableName: plain });
  });

  // Random operations, each compared, then the whole table compared.
  test('AttributesToGet, and booleans spelled as strings', async () => {
    const name = T('Legacy');
    await create(simpleTable(name, null));
    const Key = { pk: S('k') };
    for (const b of [{ BOOL: 'true' }, { BOOL: 'false' }, { BOOL: 'TRUE' }, { NULL: 'true' }, { NULL: 'false' }, { L: [{ BOOL: 'false' }] }]) {
      await both('PutItem', { TableName: name, Item: { ...Key, b } });
      await both('GetItem', { TableName: name, Key });
    }
    await both('UpdateItem', { TableName: name, Key, UpdateExpression: 'SET b = :b', ConditionExpression: 'b <> :b', ExpressionAttributeValues: { ':b': { BOOL: 'true' } }, ReturnValues: 'ALL_NEW' });
    await both('PutItem', { TableName: name, Item: { ...Key, x: N(1), 'm.n': S('dotted'), m: { M: { n: S('nested') } }, status: S('s') } });
    const reads = [['x', 'status', 'nope'], ['m.n'], ['m'], ['pk'], ['nope'], [], ['x', 'x'], ['']];
    for (const AttributesToGet of reads) {
      await both('GetItem', { TableName: name, Key, AttributesToGet });
      await both('Scan', { TableName: name, AttributesToGet });
      await both('BatchGetItem', { RequestItems: { [name]: { Keys: [Key], AttributesToGet } } }, AttributesToGet[0] === AttributesToGet[1] ? LOCAL_WORDING : {});
    }
    const AttributesToGet = ['x'];
    await both('GetItem', { TableName: name, Key, AttributesToGet, ProjectionExpression: 'x' });
    await both('GetItem', { TableName: name, Key, AttributesToGet, ExpressionAttributeNames: { '#x': 'x' } });
    await both('BatchGetItem', { RequestItems: { [name]: { Keys: [Key], AttributesToGet, ProjectionExpression: 'x' } } });
    await both('Scan', { TableName: name, AttributesToGet, FilterExpression: 'x = :v', ExpressionAttributeValues: { ':v': N(1) } });
    await both('Scan', { TableName: name, AttributesToGet, ProjectionExpression: 'x', FilterExpression: 'x = :v', ExpressionAttributeValues: { ':v': N(1) } });
    await both('Query', { TableName: name, AttributesToGet, KeyConditionExpression: 'pk = :p', ExpressionAttributeValues: { ':p': S('k') } });
    for (const Select of ['COUNT', 'SPECIFIC_ATTRIBUTES', 'ALL_ATTRIBUTES']) {
      await both('Scan', { TableName: name, AttributesToGet, Select });
    }
  });

  test('sets: what they accept, ADD and DELETE, conditions', async () => {
    const name = T('Sets');
    await create(simpleTable(name, null));
    const key = { pk: S('k') };
    const put = (s, opts) => both('PutItem', { TableName: name, Item: { ...key, s } }, opts);
    const get = () => both('GetItem', { TableName: name, Key: key });
    for (const set of [{ SS: [] }, { NS: [] }, { BS: [] }, { SS: ['a', 'a'] }, { NS: ['1', '1.0'] }, { BS: ['AA==', 'AA=='] }, { SS: ['b', '', 'a'] }, { NS: ['10', '2', '1.50', '1e2'] }, { BS: ['/w==', 'AA==', 'AQ=='] }, { M: { x: { SS: ['q'] } } }, { L: [{ NS: ['1'] }, { SS: ['1'] }] }]) {
      await put(set);
      await get();
    }
    await put({ NS: ['x'] }, LOCAL_WORDING);
    await put({ SS: ['b', 'a'] });
    const update = (UpdateExpression, values, opts) => both('UpdateItem', { TableName: name, Key: key, UpdateExpression, ReturnValues: 'ALL_NEW', ...(values ? { ExpressionAttributeValues: values } : {}) }, opts);
    const ss = (...m) => ({ ':v': { SS: m } });
    await update('ADD s :v', ss('c', 'a'));
    await update('Add n :v', ss('c', 'a'));
    await update('ADD s :v', { ':v': { NS: ['1'] } });
    await update('ADD z :v', { ':v': S('x') });
    await update('ADD z :v', { ':v': { L: [] } });
    await update('DELETE s :v', ss('a', 'zz'));
    await update('DELETE s :v', ss('b', 'c'));
    await update('DELETE s :v', ss('b', 'c'));
    await update('DELETE n :v', { ':v': { NS: ['1'] } });
    await update('DELETE n :v', { ':v': S('a') });
    await update('DELETE n :v', { ':v': N(1) });
    await update('SET n = n + :v', ss('a'));
    await update('ADD m.k :v', ss('a'));
    await update('DELETE q.k :v', ss('a'));
    await update('SET s = :v DELETE n :w', { ':v': { SS: ['a'] }, ':w': { SS: ['c'] } });
    await update('SET s.x = :v', ss('a'));
    await update('SET s[0] = :v', { ':v': S('a') });
    await update('DELETE pk :v', ss('a'));
    await update('SET s = list_append(s, :v)', { ':v': { L: [] } });
    await update('SET m = :m', { ':m': { M: { ids: { NS: ['1', '2'] } } } });
    await update('ADD m.ids :v', { ':v': { NS: ['3', '2.0'] } });
    await update('DELETE m.ids :v', { ':v': { NS: ['1', '2', '3'] } });
    await update('SET l = :l', { ':l': { L: [{ SS: ['a'] }, N(1)] } });
    await update('ADD l[0] :v', ss('b'));
    await update('DELETE l[0] :v', ss('a', 'b'));
    await both('PutItem', { TableName: name, Item: { ...key, s: { SS: ['b', 'a'] }, n: { NS: ['1', '2'] }, b: { BS: ['AA=='] }, l: { L: [{ SS: ['x'] }] } } });
    const a = { ':v': { SS: ['a'] } };
    for (const [FilterExpression, ExpressionAttributeValues] of [
      ['s = :v', { ':v': { SS: ['a', 'b'] } }], ['s <> :v', { ':v': { SS: ['a', 'b'] } }], ['s = :v', a], ['contains(s, :v)', { ':v': S('a') }], ['contains(s, :v)', a],
      ['contains(n, :v)', { ':v': N('2.0') }], ['contains(n, :v)', { ':v': S('2') }], ['contains(b, :v)', { ':v': { B: 'AA==' } }], ['size(s) = :v', { ':v': N(2) }],
      ['attribute_type(s, :v)', { ':v': S('SS') }], ['attribute_type(b, :v)', { ':v': S('BS') }], ['s < :v', a], ['s BETWEEN :v AND :v', a], ['begins_with(s, :v)', a],
      ['s IN (:v)', { ':v': { SS: ['b', 'a'] } }], ['contains(l, :v)', { ':v': { SS: ['x'] } }], ['contains(pk, :v)', a], ['s = :v', { ':v': { SS: [] } }],
    ]) {
      await both('Scan', { TableName: name, FilterExpression, ExpressionAttributeValues });
    }
    await both('GetItem', { TableName: name, Key: { pk: { SS: ['a'] } } }, LOCAL_WORDING);
  }, 120000);

  test('binary keys: order, ranges, prefixes, paging, an index, what is refused', async () => {
    const name = T('Binary');
    const b = (...bytes) => ({ B: Buffer.from(bytes).toString('base64') });
    await create({
      TableName: name, BillingMode: 'PAY_PER_REQUEST',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }, { AttributeName: 'sk', KeyType: 'RANGE' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'B' }, { AttributeName: 'sk', AttributeType: 'B' }, { AttributeName: 'g', AttributeType: 'B' }],
      GlobalSecondaryIndexes: [{ IndexName: 'byG', KeySchema: [{ AttributeName: 'g', KeyType: 'HASH' }, { AttributeName: 'sk', KeyType: 'RANGE' }], Projection: { ProjectionType: 'ALL' } }],
    });
    for (const sk of [[0], [0, 0], [0, 255], [1], [1, 0], [1, 1], [127], [128], [255], [255, 255], [65, 66]]) {
      await both('PutItem', { TableName: name, Item: { pk: b(0, 1), sk: b(...sk), g: b(0, 0, 0), n: N(sk.length) } });
    }
    await both('PutItem', { TableName: name, Item: { pk: b(0), sk: b(9), g: b(0, 0) } });
    for (const [IndexName, hash, p] of [[undefined, 'pk', b(0, 1)], ['byG', 'g', b(0, 0, 0)]]) {
      for (const ScanIndexForward of [true, false]) {
        for (const [range, values] of [['', {}], [' AND sk = :v', { ':v': b(1) }], [' AND sk > :v', { ':v': b(1) }], [' AND sk <= :v', { ':v': b(1, 0) }], [' AND sk BETWEEN :v AND :w', { ':v': b(0, 0), ':w': b(128) }], [' AND begins_with(sk, :v)', { ':v': b(0) }], [' AND begins_with(sk, :v)', { ':v': b(255) }]]) {
          const body = { TableName: name, IndexName, ScanIndexForward, KeyConditionExpression: `${hash} = :p${range}`, ExpressionAttributeValues: { ':p': p, ...values } };
          await both('Query', body);
          await bothPaged('Query', { ...body, Limit: 2 });
        }
      }
    }
    await both('GetItem', { TableName: name, Key: { pk: b(0, 1), sk: b(255) } });
    await both('UpdateItem', { TableName: name, Key: { pk: b(0, 1), sk: b(255) }, UpdateExpression: 'SET g = :g', ExpressionAttributeValues: { ':g': b(7) }, ReturnValues: 'ALL_NEW' });
    await both('Query', { TableName: name, IndexName: 'byG', KeyConditionExpression: 'g = :g', ExpressionAttributeValues: { ':g': b(7) } });
    await both('Query', { TableName: name, KeyConditionExpression: 'pk = :p AND begins_with(sk, :v)', ExpressionAttributeValues: { ':p': b(0, 1), ':v': S('a') } }, LOCAL_WORDING);
    await both('Query', { TableName: name, KeyConditionExpression: 'pk = :p', ExpressionAttributeValues: { ':p': S('a') } }, LOCAL_WORDING);
    await both('GetItem', { TableName: name, Key: { pk: S('AAE='), sk: b(1) } }, LOCAL_WORDING);
    for (const Item of [{ pk: S('x'), sk: b(1) }, { pk: { B: '' }, sk: b(1) }, { pk: b(1), sk: { B: '' } }, { pk: b(1), sk: b(1), g: S('x') }, { pk: b(1), sk: b(1), g: { B: '' } }]) {
      await both('PutItem', { TableName: name, Item }, LOCAL_WORDING);
    }
    await bothPaged('Scan', { TableName: name, Limit: 3 });
    await both('DeleteItem', { TableName: name, Key: { pk: b(0, 1), sk: b(0) }, ReturnValues: 'ALL_OLD' });
  }, 120000);

  test('a random workload leaves both stores answering alike', async () => {
    const name = T('Random');
    await create(
      simpleTable(name, 'N', [gsi('byG', 'g', 'h')], [
        { AttributeName: 'g', AttributeType: 'S' },
        { AttributeName: 'h', AttributeType: 'N' },
      ])
    );
    // DYNAMODB_SEED / DYNAMODB_STEPS widen the search when hunting a difference.
    let seed = Number(process.env.DYNAMODB_SEED || 20261211);
    const steps = Number(process.env.DYNAMODB_STEPS || 600);
    const rand = (n) => {
      seed = (seed * 1103515245 + 12345) & 0x7fffffff;
      return seed % n;
    };
    const pick = (list) => list[rand(list.length)];
    const key = () => ({ pk: S(`p${rand(4)}`), sk: N(rand(6)) });
    const some = (list) => {
      const out = list.filter(() => rand(3) === 0);
      return out.length ? out : [list[0]];
    };
    const randomSet = () => pick([{ SS: some(['a', 'b', 'c', '']) }, { NS: some(['1', '2', '1.5', '-3']) }, { BS: some(['AA==', '/w==', 'aGk=']) }]);
    const randomValue = (depth = 0) => {
      if (rand(9) === 0) {
        return randomSet();
      }
      const kind = rand(depth > 1 ? 5 : 8);
      switch (kind) {
        case 0: return N(rand(20) - 5);
        case 1: return N(pick(['0.5', '1.25', '100', '-3.75', '1e3', '0.001']));
        case 2: return S(pick(['', 'a', 'ab', 'abc', 'b', 'xyz']));
        case 3: return { BOOL: rand(2) === 0 };
        case 4: return { NULL: true };
        case 5: return { B: pick(['aGk=', 'aA==', '', 'AAEC']) };
        case 6: return { L: [...Array(rand(4)).keys()].map(() => randomValue(depth + 1)) };
        default: return { M: Object.fromEntries([...Array(rand(3)).keys()].map((i) => [pick(['x', 'y', 'z']) + (i ? '' : ''), randomValue(depth + 1)])) };
      }
    };
    const randomItem = () => {
      const item = key();
      for (const attribute of ['a', 'b', 'c', 'l', 'm']) {
        if (rand(3) !== 0) {
          item[attribute] = attribute === 'a' ? N(rand(10)) : attribute === 'b' ? S(pick(['a', 'ab', 'abc', 'b'])) : attribute === 'l' ? { L: [...Array(rand(4)).keys()].map(() => N(rand(5))) } : attribute === 'm' ? { M: { x: N(rand(5)), ...(rand(2) ? { y: S(pick(['a', 'b'])) } : {}) } } : randomValue();
        }
      }
      if (rand(3) !== 0) {
        item.g = S(pick(['red', 'green']));
      }
      if (rand(3) !== 0) {
        item.h = N(rand(5));
      }
      if (rand(2) === 0) {
        item.tags = { SS: some(['a', 'b', 'c']) };
      }
      return item;
    };
    const conditions = [
      () => ['a = :v', { ':v': N(rand(10)) }], () => ['a <> :v', { ':v': N(rand(10)) }], () => ['a < :v', { ':v': N(rand(10)) }],
      () => ['a >= :v', { ':v': N(rand(10)) }], () => ['b = :s', { ':s': S(pick(['a', 'ab', 'b'])) }],
      () => ['begins_with(b, :s)', { ':s': S(pick(['a', 'ab', 'x'])) }], () => ['contains(b, :s)', { ':s': S(pick(['a', 'b', 'c'])) }],
      () => ['attribute_exists(m.x)', {}], () => ['attribute_not_exists(l[1])', {}], () => ['attribute_exists(c)', {}],
      () => ['a BETWEEN :v AND :w', { ':v': N(rand(5)), ':w': N(5 + rand(5)) }], () => ['a IN (:v, :w, :s)', { ':v': N(rand(10)), ':w': N(rand(10)), ':s': S('a') }],
      () => ['size(b) > :v', { ':v': N(rand(3)) }], () => ['size(l) = :v', { ':v': N(rand(4)) }], () => ['m.x > a', {}],
      () => ['b < :v', { ':v': N(1) }], () => ['contains(l, :v)', { ':v': N(rand(5)) }], () => ['attribute_type(c, :t)', { ':t': S(pick(['S', 'N', 'BOOL', 'NULL', 'L', 'M', 'B'])) }],
      () => ['NOT a = :v', { ':v': N(rand(10)) }], () => ['a = :v OR attribute_not_exists(b)', { ':v': N(rand(10)) }],
      () => ['(a > :v AND b <> :s) OR m.y = :s', { ':v': N(rand(10)), ':s': S(pick(['a', 'b'])) }], () => ['c = :c', { ':c': randomValue(1) }],
      () => ['attribute_not_exists(pk)', {}], () => ['attribute_exists(pk)', {}], () => ['g = :s AND h > :v', { ':s': S('red'), ':v': N(1) }],
      () => ['contains(tags, :s)', { ':s': S(pick(['a', 'b'])) }], () => ['tags = :t', { ':t': { SS: some(['a', 'b', 'c']) } }], () => ['size(tags) >= :v', { ':v': N(2) }],
      () => ['attribute_type(tags, :t)', { ':t': S('SS') }], () => ['tags <> :t', { ':t': { NS: ['1'] } }],
    ];
    const updates = [
      () => ['SET a = :v', { ':v': N(rand(10)) }], () => ['SET a = a + :v', { ':v': N(rand(3)) }], () => ['ADD a :v', { ':v': N(rand(5) - 2) }],
      () => ['SET a = if_not_exists(a, :v) + :w', { ':v': N(0), ':w': N(1) }], () => ['SET m.x = :v', { ':v': N(rand(5)) }],
      () => ['SET m = :m', { ':m': { M: { x: N(rand(5)) } } }], () => ['SET l = list_append(l, :l)', { ':l': { L: [N(rand(5))] } }],
      () => ['SET l[0] = :v', { ':v': N(rand(5)) }], () => ['REMOVE b', {}], () => ['REMOVE m.y, l[1]', {}], () => ['ADD b :v', { ':v': N(1) }],
      () => ['SET g = :s, h = :v', { ':s': S(pick(['red', 'green', 'blue'])), ':v': N(rand(5)) }], () => ['REMOVE g', {}], () => ['REMOVE h', {}],
      () => ['SET b = :s REMOVE a ADD cnt :v', { ':s': S(pick(['a', 'abc'])), ':v': N(1) }], () => ['SET c = :c', { ':c': randomValue(1) }],
      () => ['SET a = m.x', {}], () => ['SET m.x = a + :v, a = m.x', { ':v': N(1) }], () => ['REMOVE l[0], l[2], c', {}], () => ['SET h = a', {}],
      () => ['ADD tags :t', { ':t': { SS: some(['a', 'b', 'c', 'd']) } }], () => ['DELETE tags :t', { ':t': { SS: some(['a', 'b', 'c']) } }],
      () => ['DELETE tags :t ADD a :v', { ':t': { SS: ['a'] }, ':v': N(1) }], () => ['ADD tags :t', { ':t': { NS: ['1'] } }], () => ['ADD m.ids :t', { ':t': { NS: some(['1', '2', '3']) } }],
      () => ['SET tags = :t', { ':t': randomSet() }], () => ['ADD c :t', { ':t': randomSet() }], () => ['DELETE c :t', { ':t': randomSet() }],
    ];
    const withExpression = (field, [expression, values]) => ({ [field]: expression, values });
    const merge = (...parts) => {
      const out = {};
      const values = {};
      for (const part of parts) {
        if (!part) {
          continue;
        }
        const { values: v, ...rest } = part;
        Object.assign(out, rest);
        Object.assign(values, v);
      }
      if (Object.keys(values).length) {
        out.ExpressionAttributeValues = values;
      }
      return out;
    };

    for (let step = 0; step < steps; ++step) {
      const action = rand(20);
      const condition = rand(3) === 0 ? withExpression('ConditionExpression', pick(conditions)()) : null;
      if (action < 6) {
        await both('PutItem', { TableName: name, Item: randomItem(), ...merge(condition), ReturnValues: pick(['NONE', 'ALL_OLD']) });
      } else if (action < 13) {
        await both('UpdateItem', {
          TableName: name, Key: key(), ...merge(withExpression('UpdateExpression', pick(updates)()), condition),
          ReturnValues: pick(['NONE', 'ALL_OLD', 'UPDATED_OLD', 'ALL_NEW', 'UPDATED_NEW']),
          ...(rand(2) ? { ReturnValuesOnConditionCheckFailure: 'ALL_OLD' } : {}),
        });
      } else if (action < 15) {
        await both('DeleteItem', { TableName: name, Key: key(), ...merge(condition), ReturnValues: pick(['NONE', 'ALL_OLD']) });
      } else if (action < 16) {
        await both('GetItem', { TableName: name, Key: key() });
      } else if (action < 18) {
        const filter = rand(2) ? withExpression('FilterExpression', pick(conditions.slice(0, 22))()) : null;
        const body = { TableName: name, KeyConditionExpression: 'pk = :p', ...merge(filter, { values: { ':p': S(`p${rand(4)}`) } }), ScanIndexForward: rand(2) === 0 };
        await both('Query', rand(2) ? { ...body, Limit: 1 + rand(5) } : body);
        await bothPaged('Query', { ...body, Limit: 1 + rand(4) });
      } else if (action < 19) {
        const body = { TableName: name, IndexName: 'byG', KeyConditionExpression: 'g = :g', ExpressionAttributeValues: { ':g': S(pick(['red', 'green', 'blue'])) }, ScanIndexForward: rand(2) === 0 };
        await both('Query', body);
        await bothPaged('Query', { ...body, Limit: 1 + rand(4) });
      } else {
        const filter = rand(2) ? withExpression('FilterExpression', pick(conditions)()) : null;
        await bothPaged('Scan', { TableName: name, ...merge(filter), Limit: 1 + rand(10) });
      }
    }
    await bothPaged('Scan', { TableName: name });
    await bothPaged('Scan', { TableName: name, IndexName: 'byG' });
  }, 300000);
});
