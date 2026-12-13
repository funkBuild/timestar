// dynamoose and the raw AWS SDK v3 against a DynamoDB endpoint: the client's
// view of the protocol (table creation with an index, items of every type,
// queries, updates, conditions, batches, transactions).
//
// It is not part of `npm test`: dynamoose and the AWS SDK are not dependencies
// of this package. Run it from a project that has them, against TimeStar and,
// for comparison, against DynamoDB Local — it must pass on both:
//
//   NODE_PATH=/path/to/project/node_modules ENDPOINT=http://localhost:8086/dynamodb/smoke node dynamoose_smoke.js
//   NODE_PATH=/path/to/project/node_modules ENDPOINT=http://localhost:8000 node dynamoose_smoke.js
const dynamoose = require('dynamoose');
const { DynamoDBClient, TransactWriteItemsCommand, UpdateItemCommand, QueryCommand } = require('@aws-sdk/client-dynamodb');
const { marshall, unmarshall } = require('@aws-sdk/util-dynamodb');
const assert = require('assert');

const endpoint = process.env.ENDPOINT;
const config = { endpoint, region: 'us-east-1', credentials: { accessKeyId: 'local', secretAccessKey: 'local' } };
const ddb = new dynamoose.aws.ddb.DynamoDB(config);
dynamoose.aws.ddb.set(ddb);
const raw = new DynamoDBClient(config);
const run = Date.now().toString(36);

(async () => {
  const schema = new dynamoose.Schema(
    {
      projectId: { type: String, hashKey: true },
      deviceId: { type: String, rangeKey: true },
      name: String,
      status: { type: String, index: { name: 'statusIndex', type: 'global', rangeKey: 'lastSeen' } },
      lastSeen: Number,
      tags: { type: Array, schema: [String] },
      config: { type: Object, schema: { interval: Number, enabled: Boolean } },
      firmware: Buffer,
      seenAt: Date,
    },
    { timestamps: true, saveUnknown: false }
  );
  const Device = dynamoose.model(`Device_${run}`, schema, { create: true, waitForActive: true, expires: { ttl: 3600 * 1000, attribute: 'ttl' } });
  await new dynamoose.Table(`Device_${run}`, [Device], { create: true, waitForActive: true }).initialize?.().catch(() => {});

  const d1 = await Device.create({ projectId: 'p1', deviceId: 'd1', name: 'one', status: 'online', lastSeen: 100, tags: ['a', 'b'], config: { interval: 5, enabled: true }, firmware: Buffer.from([0, 1, 2, 255]), seenAt: new Date(1700000000000) });
  assert.strictEqual(d1.name, 'one');
  await Device.create({ projectId: 'p1', deviceId: 'd2', name: 'two', status: 'offline', lastSeen: 50 });
  await Device.create({ projectId: 'p2', deviceId: 'd3', name: 'three', status: 'online', lastSeen: 75 });
  await assert.rejects(Device.create({ projectId: 'p1', deviceId: 'd1', name: 'again' }), (e) => /ConditionalCheckFailed/.test(e.name || e.code || String(e)));

  const got = await Device.get({ projectId: 'p1', deviceId: 'd1' });
  assert.deepStrictEqual(got.tags, ['a', 'b']);
  assert.deepStrictEqual(got.config, { interval: 5, enabled: true });
  assert.ok(Buffer.isBuffer(got.firmware) || got.firmware instanceof Uint8Array);
  assert.deepStrictEqual([...got.firmware], [0, 1, 2, 255]);
  assert.strictEqual(got.seenAt.getTime(), 1700000000000);
  assert.ok(got.createdAt instanceof Date && got.updatedAt instanceof Date);

  const inProject = await Device.query('projectId').eq('p1').exec();
  assert.deepStrictEqual(inProject.map((d) => d.deviceId), ['d1', 'd2']);
  const desc = await Device.query('projectId').eq('p1').sort('descending').limit(1).exec();
  assert.deepStrictEqual(desc.map((d) => d.deviceId), ['d2']);
  assert.ok(desc.lastKey);
  const begins = await Device.query('projectId').eq('p1').where('deviceId').beginsWith('d').filter('name').eq('two').exec();
  assert.deepStrictEqual(begins.map((d) => d.deviceId), ['d2']);
  const online = await Device.query('status').eq('online').using('statusIndex').exec();
  assert.deepStrictEqual(online.map((d) => d.deviceId), ['d3', 'd1']); // ordered by lastSeen
  const count = await Device.query('projectId').eq('p1').count().exec();
  assert.strictEqual(count.count, 2);
  const attrs = await Device.query('projectId').eq('p1').attributes(['deviceId']).exec();
  assert.deepStrictEqual(Object.keys(attrs[0].toJSON()), ['deviceId']);

  const updated = await Device.update({ projectId: 'p1', deviceId: 'd1' }, { $SET: { name: 'renamed', config: { interval: 9, enabled: false } }, $ADD: { lastSeen: 5 }, $REMOVE: ['tags'] });
  assert.strictEqual(updated.name, 'renamed');
  assert.strictEqual(updated.lastSeen, 105);
  assert.strictEqual(updated.config.interval, 9);
  assert.strictEqual(updated.tags, undefined);
  const cond = new dynamoose.Condition().where('name').eq('nope');
  await assert.rejects(Device.update({ projectId: 'p1', deviceId: 'd1' }, { name: 'x' }, { condition: cond }), (e) => /ConditionalCheckFailed/.test(e.name || String(e)));

  const scanned = await Device.scan().exec();
  assert.strictEqual(scanned.length, 3);
  const filtered = await Device.scan('status').eq('online').exec();
  assert.strictEqual(filtered.length, 2);
  const batch = await Device.batchGet([{ projectId: 'p1', deviceId: 'd1' }, { projectId: 'p2', deviceId: 'd3' }, { projectId: 'p9', deviceId: 'none' }]);
  assert.strictEqual(batch.length, 2);
  await Device.batchPut([{ projectId: 'p3', deviceId: 'b1' }, { projectId: 'p3', deviceId: 'b2' }]);
  await Device.batchDelete([{ projectId: 'p3', deviceId: 'b1' }]);
  assert.strictEqual((await Device.scan().exec()).length, 4);

  await dynamoose.transaction([
    Device.transaction.update({ projectId: 'p1', deviceId: 'd2' }, { name: 'tx' }),
    Device.transaction.create({ projectId: 'p4', deviceId: 't1', name: 'made in a transaction' }),
    Device.transaction.condition({ projectId: 'p2', deviceId: 'd3' }, new dynamoose.Condition().where('status').eq('online')),
  ]);
  assert.strictEqual((await Device.get({ projectId: 'p4', deviceId: 't1' })).name, 'made in a transaction');
  await assert.rejects(
    dynamoose.transaction([
      Device.transaction.update({ projectId: 'p1', deviceId: 'd2' }, { name: 'never' }),
      Device.transaction.create({ projectId: 'p4', deviceId: 't1', name: 'exists already' }),
    ]),
    (e) => /TransactionCanceled/.test(e.name || String(e))
  );
  assert.strictEqual((await Device.get({ projectId: 'p1', deviceId: 'd2' })).name, 'tx');

  // The raw SDK, as iot-core's hand-written call sites use it.
  const table = `Device_${run}`;
  const rawUpdate = await raw.send(new UpdateItemCommand({
    TableName: table, Key: marshall({ projectId: 'p1', deviceId: 'd2' }),
    UpdateExpression: 'SET #c = if_not_exists(#c, :zero) + :one', ConditionExpression: 'attribute_exists(projectId)',
    ExpressionAttributeNames: { '#c': 'counter' }, ExpressionAttributeValues: marshall({ ':zero': 0, ':one': 1 }), ReturnValues: 'ALL_NEW',
  }));
  assert.strictEqual(unmarshall(rawUpdate.Attributes).counter, 1);
  let cancelled;
  try {
    await raw.send(new TransactWriteItemsCommand({
      TransactItems: [
        { Put: { TableName: table, Item: marshall({ projectId: 'p5', deviceId: 'x' }), ConditionExpression: 'attribute_not_exists(projectId)' } },
        { ConditionCheck: { TableName: table, Key: marshall({ projectId: 'p1', deviceId: 'd2' }), ConditionExpression: '#c = :n', ExpressionAttributeNames: { '#c': 'counter' }, ExpressionAttributeValues: marshall({ ':n': 99 }) } },
      ],
    }));
  } catch (e) {
    cancelled = e;
  }
  assert.strictEqual(cancelled.name, 'TransactionCanceledException');
  assert.deepStrictEqual(cancelled.CancellationReasons.map((r) => r.Code), ['None', 'ConditionalCheckFailed']);
  const page = await raw.send(new QueryCommand({ TableName: table, KeyConditionExpression: 'projectId = :p', ExpressionAttributeValues: marshall({ ':p': 'p1' }), Limit: 1 }));
  assert.strictEqual(page.Items.length, 1);
  assert.ok(page.LastEvaluatedKey);

  const ttl = await ddb.describeTimeToLive({ TableName: table });
  console.log('ttl:', JSON.stringify(ttl.TimeToLiveDescription));
  await ddb.deleteTable({ TableName: table });
  console.log('OK: dynamoose', require('dynamoose/package.json').version, 'and @aws-sdk/client-dynamodb', require('@aws-sdk/client-dynamodb/package.json').version);
})().catch((e) => {
  console.error('FAILED:', e);
  process.exit(1);
});
