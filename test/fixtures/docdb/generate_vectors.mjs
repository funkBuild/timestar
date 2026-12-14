// Generates the golden vectors that hold TimeStar's document matcher, updater
// and canonical JSON writer to iot-core's JavaScript implementation.
//
//   node test/fixtures/docdb/generate_vectors.mjs /path/to/iot-core
//
// Writes matcher_vectors.jsonl, updater_vectors.jsonl and json_vectors.jsonl
// next to this script (one JSON object per line). The generation is seeded, so
// re-running it against an unchanged iot-core reproduces the files byte for
// byte; a diff after re-running means iot-core's behaviour changed.
//
// Every vector records what the JavaScript implementation did. Where TimeStar
// deliberately differs, the vector carries a tag naming the difference
// (see "Decisions" in docs/docstore-implementation-plan.md); the C++ tests
// skip exactly those tags and nothing else.
//
//   crossType     a relational comparison between unlike types that JavaScript
//                 coerced into `true` (TimeStar: never matches / never replaces)
//   stringPath    a path that reaches into a string or number ("name.length")
//   coercion      $inc / $mul on a non-number (JavaScript concatenates or coerces)
//   nonObjectPath an update path that walks through a primitive, or addresses
//                 an array with a non-index key (TimeStar: an error)
//   keyOrder      (json) an object with integer-like keys, which JavaScript reorders

import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'

const iotCore = process.argv[2]
if (!iotCore) {
  console.error('usage: node generate_vectors.mjs /path/to/iot-core')
  process.exit(2)
}
const here = path.dirname(fileURLToPath(import.meta.url))
const load = async (rel) => (await import(pathToFileURL(path.join(iotCore, rel)).href)).default
const QueryMatcher = await load('src/documentdb/query_matcher.js')
const DocumentUpdater = await load('src/documentdb/document_updater.js')

// The clock $currentDate sees. The C++ test passes the same instant.
export const FIXED_NOW_MS = 1765447200123
const RealDate = Date
globalThis.Date = class extends RealDate {
  constructor(...args) {
    if (args.length === 0) super(FIXED_NOW_MS)
    else super(...args)
  }
  static now() {
    return FIXED_NOW_MS
  }
}

// ---------------------------------------------------------------- randomness
let seed = 0x5eed1234
const rand = () => {
  seed |= 0
  seed = (seed + 0x6d2b79f5) | 0
  let t = Math.imul(seed ^ (seed >>> 15), 1 | seed)
  t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t
  return ((t ^ (t >>> 14)) >>> 0) / 4294967296
}
const int = (n) => Math.floor(rand() * n)
const pick = (xs) => xs[int(xs.length)]
const chance = (p) => rand() < p

const NUMBERS = [0, 1, -1, 2, 5, 10, 1.5, -2.25, 100, 1e21, 1e-7, 123456789.125]
const STRINGS = ['', 'a', 'b', 'abc', 'abd', '10', '1', 'true', 'null', 'lorawan', 'x y', 'q"uote', 'back\\slash', 'line\nbreak']
const scalar = () => {
  const k = int(10)
  if (k < 4) return pick(NUMBERS)
  if (k < 8) return pick(STRINGS)
  if (k === 8) return chance(0.5)
  return null
}
const scalarArray = () => Array.from({ length: int(4) }, scalar)
const KEYS = ['a', 'b', 'c', 'n', 's', 'arr', 'obj', 'flag']
const SUBKEYS = ['x', 'y', 'type', 'deep']
const value = (depth) => {
  const k = int(12)
  if (k < 7 || depth > 2) return scalar()
  if (k < 9) return scalarArray()
  if (k === 9) return Array.from({ length: int(3) }, () => value(depth + 1))
  const o = {}
  for (const key of SUBKEYS) if (chance(0.5)) o[key] = value(depth + 1)
  return o
}
const doc = () => {
  const d = { id: 'doc-' + int(1000) }
  for (const key of KEYS) if (chance(0.6)) d[key] = value(0)
  return d
}
const PATHS = [
  'a', 'b', 'c', 'n', 's', 'arr', 'obj', 'flag', 'missing',
  'obj.x', 'obj.y', 'obj.type', 'obj.deep', 'obj.deep.x', 'obj.missing',
  'arr.0', 'arr.1', 'arr.length', 'a.x', 's.length', 's.0', 'obj.x.0', 'arr.0.x',
]

// ------------------------------------------------------------------- helpers
const isPlainObject = (v) => v !== null && typeof v === 'object' && !Array.isArray(v)
const likeTypes = (a, b) =>
  (typeof a === 'number' && typeof b === 'number') || (typeof a === 'string' && typeof b === 'string')

// Walks a path as the matcher does, noting whether a step reached into a
// string or number (which TimeStar does not treat as having fields).
const walk = (root, dotted) => {
  let o = root
  let throughPrimitive = false
  for (const seg of dotted.split('.')) {
    if (!o) return { value: undefined, throughPrimitive }
    if (typeof o === 'string' || typeof o === 'number' || typeof o === 'boolean') {
      if (o[seg] !== undefined) throughPrimitive = true
    }
    o = o[seg]
  }
  return { value: o, throughPrimitive }
}

const RELATIONAL = { $gt: (a, b) => a > b, $gte: (a, b) => a >= b, $lt: (a, b) => a < b, $lte: (a, b) => a <= b }

// ------------------------------------------------------------------- matcher
const condition = () => {
  const k = int(10)
  if (k < 4) return scalar()
  if (k < 5) return scalarArray()
  const ops = {}
  const n = 1 + int(2)
  for (let i = 0; i < n; i++) {
    const op = pick(['$eq', '$ne', '$gt', '$gte', '$lt', '$lte', '$all'])
    if (op === '$all') ops[op] = scalarArray()
    else if (op === '$eq' || op === '$ne') ops[op] = chance(0.15) ? scalarArray() : scalar()
    else ops[op] = scalar()
  }
  return ops
}
const query = () => {
  const q = {}
  const n = int(4)
  for (let i = 0; i < n; i++) q[pick(PATHS)] = condition()
  return q
}

const matcherTags = (q, d) => {
  const tags = new Set()
  for (const [p, cond] of Object.entries(q)) {
    const { value: v, throughPrimitive } = walk(d, p)
    if (throughPrimitive) tags.add('stringPath')
    if (isPlainObject(cond)) {
      for (const [op, operand] of Object.entries(cond)) {
        if (RELATIONAL[op] && !likeTypes(v, operand) && RELATIONAL[op](v, operand)) tags.add('crossType')
      }
    }
  }
  return [...tags]
}

const matcherVectors = []
const addMatcher = (q, d) => {
  let matches
  try {
    matches = new QueryMatcher(q).matches(d)
  } catch {
    matches = 'throws'
  }
  matcherVectors.push({ query: q, doc: d, matches, tags: matcherTags(q, d) })
}

// The cases iot-core's own specs pin (test/documentdb/query_matcher.spec.js).
for (const [q, d] of [
  [{ name: 'John' }, { name: 'John', age: 30 }],
  [{ name: 'Jane' }, { name: 'John', age: 30 }],
  [{ 'address.city': 'New York' }, { address: { city: 'New York' } }],
  [{ age: { $gt: 25 } }, { age: 30 }],
  [{ age: { $gt: 35 } }, { age: 30 }],
  [{ age: { $gte: 30 } }, { age: 30 }],
  [{ age: { $lt: 30 } }, { age: 30 }],
  [{ age: { $lte: 30 } }, { age: 30 }],
  [{ tags: ['a', 'b'] }, { tags: ['b', 'a'] }],
  [{ tags: ['a', 'b'] }, { tags: ['a', 'c'] }],
  [{ tags: { $all: ['a', 'b'] } }, { tags: ['a', 'b', 'c'] }],
  [{ tags: { $all: ['a', 'd'] } }, { tags: ['a', 'b', 'c'] }],
  [{ name: 'John', age: { $gte: 25, $lt: 40 }, 'address.city': 'NY' }, { name: 'John', age: 30, address: { city: 'NY' } }],
  [{}, { anything: 1 }],
  [{ a: {} }, { a: 5 }],
  [{ a: null }, {}],
  [{ a: null }, { a: null }],
  [{ a: { $ne: 1 } }, {}],
  [{ a: { $eq: [1] } }, { a: [1] }],
  [{ a: [1, '1'] }, { a: ['1', 1] }],
  [{ a: [1, '1'] }, { a: [1, '1'] }],
  [{ a: [10, 9, 1] }, { a: [1, 9, 10] }],
  [{ a: [] }, { a: [] }],
  [{ a: [{}] }, { a: [{}] }],
  [{ 'arr.length': 2 }, { arr: [1, 2] }],
  [{ 'arr.1': 'b' }, { arr: ['a', 'b'] }],
  [{ 'controller.type': 'lorawan' }, { controller: { type: 'lorawan' } }],
  [{ date: { $lt: '2026-01-01' } }, { date: '2025-12-31' }],
  [{ id: 'x', n: { $gt: 1 } }, { id: 'x', n: 2 }],
]) {
  addMatcher(q, d)
}
for (let i = 0; i < 3000; i++) addMatcher(query(), doc())

// ------------------------------------------------------------------- updater
const UPATHS = ['a', 'b', 'n', 'arr', 'obj', 'obj.x', 'obj.deep.x', 'fresh', 'fresh.sub', 'arr.0', 'arr.5', 'obj.x.y', 's']
const number = () => pick(NUMBERS.filter((x) => Math.abs(x) < 1e6))
const command = () => {
  const cmd = pick([
    '$set', '$set', '$unset', '$inc', '$mul', '$rename', '$min', '$max', '$currentDate',
    '$addToSet', '$pop', '$pull', '$push', '$pullAll', 'bare',
  ])
  const p = pick(UPATHS)
  switch (cmd) {
    case 'bare':
      return [pick(['a', 'b', 'fresh', 'dotted.key']), value(0)]
    case '$set':
      return [cmd, { [p]: value(0) }]
    case '$unset':
      return [cmd, { [p]: '' }]
    case '$inc':
    case '$mul':
      return [cmd, { [p]: number() }]
    case '$rename':
      return [cmd, { [p]: pick(UPATHS) }]
    case '$min':
    case '$max':
      return [cmd, { [p]: scalar() }]
    case '$currentDate':
      return [cmd, { [p]: pick([true, { type: 'date' }, { type: 'timestamp' }, false, 1]) }]
    case '$addToSet':
    case '$push':
      return [cmd, { [p]: chance(0.4) ? scalarArray() : scalar() }]
    case '$pop':
      return [cmd, { [p]: pick([1, -1, 0, 2]) }]
    case '$pull':
      return [cmd, { [p]: chance(0.4) ? { [pick(['$eq', '$ne', '$gt', '$gte', '$lt', '$lte', '$bogus'])]: scalar() } : scalar() }]
    case '$pullAll':
      return [cmd, { [p]: scalarArray() }]
  }
}
const update = () => {
  const u = {}
  const n = 1 + int(2)
  for (let i = 0; i < n; i++) {
    const [k, v] = command()
    if (v === null && k.startsWith('$')) continue
    u[k] = v
  }
  return Object.keys(u).length ? u : { $set: { a: 1 } }
}

// Where an update path walks: through a primitive, or onto an array with a
// key that is not an index.
const pathProblem = (d, dotted) => {
  let o = d
  const segs = dotted.split('.')
  for (let i = 0; i < segs.length; i++) {
    const seg = segs[i]
    if (Array.isArray(o) && !/^(0|[1-9]\d*)$/.test(seg)) return true
    if (o !== null && typeof o !== 'object' && o) return true // truthy primitive
    if (i === segs.length - 1) return false
    o = o == null ? undefined : o[seg]
    if (!o) return false // falsy: replaced by {} from here on
  }
  return false
}
const getNested = (d, dotted) => dotted.split('.').reduce((o, k) => (o || {})[k], d)

const updaterTags = (u, d) => {
  const tags = new Set()
  for (const [cmd, operand] of Object.entries(u)) {
    if (!cmd.startsWith('$')) continue
    for (const [p, v] of Object.entries(operand)) {
      if (pathProblem(d, p)) tags.add('nonObjectPath')
      if (cmd === '$rename' && pathProblem(d, v)) tags.add('nonObjectPath')
      const cur = getNested(d, p)
      if ((cmd === '$inc' || cmd === '$mul') && cur && typeof cur !== 'number') tags.add('coercion')
      if ((cmd === '$min' || cmd === '$max') && cur !== undefined && !likeTypes(v, cur)) tags.add('crossType')
      if (cmd === '$pull' && isPlainObject(v) && Array.isArray(cur)) {
        for (const [op, operand2] of Object.entries(v)) {
          if (RELATIONAL[op] && cur.some((item) => !likeTypes(item, operand2) && RELATIONAL[op](item, operand2))) {
            tags.add('crossType')
          }
        }
      }
    }
  }
  return [...tags]
}

const updaterVectors = []
const addUpdater = (d, u) => {
  // A later command sees what an earlier one did, so tags are computed
  // against the document as each command finds it: apply them one at a time.
  const tags = new Set()
  let staged = structuredClone(d)
  for (const [cmd, operand] of Object.entries(u)) {
    for (const t of updaterTags({ [cmd]: operand }, staged)) tags.add(t)
    try {
      staged = JSON.parse(JSON.stringify(new DocumentUpdater(structuredClone({ [cmd]: operand })).applyUpdate(staged)))
    } catch {
      break
    }
  }
  // Applied from a CLONE of the update. DocumentUpdater stores a $set value in
  // the document by reference, so a later command on the same path ($set an
  // object, then $inc a field of it) also rewrites the update document itself
  // — and the next document it is applied to gets a different answer. A vector
  // records one fresh application; TimeStar applies an update to every
  // document independently.
  let result
  try {
    result = { doc: JSON.parse(JSON.stringify(new DocumentUpdater(structuredClone(u)).applyUpdate(structuredClone(d)))) }
  } catch (e) {
    result = { error: String(e.message) }
  }
  updaterVectors.push({ doc: d, update: u, result, tags: [...tags] })
}

// The cases iot-core's own specs pin (test/documentdb/document_updater.spec.js).
for (const [d, u] of [
  [{ a: 1, b: 2 }, { a: 3, c: 4 }],
  [{ a: 1, b: 2 }, { $set: { a: 3, c: 4 } }],
  [{ a: 1, b: 2 }, { $unset: { a: '' } }],
  [{ a: 1 }, { $inc: { a: 2, b: 5 } }],
  [{ a: 2 }, { $mul: { a: 3 } }],
  [{ a: 0 }, { $mul: { a: 3 } }],
  [{}, { $mul: { a: 3 } }],
  [{ a: 1 }, { $rename: { a: 'b' } }],
  [{}, { $rename: { a: 'b.c' } }],
  [{ a: 5 }, { $min: { a: 3 } }],
  [{ a: 5 }, { $max: { a: 9 } }],
  [{}, { $min: { a: 3 } }],
  [{ a: [1, 2] }, { $addToSet: { a: [2, 3] } }],
  [{ a: [1, 2, 3] }, { $pop: { a: 1 } }],
  [{ a: [1, 2, 3] }, { $pop: { a: -1 } }],
  [{}, { $pop: { a: 1 } }],
  [{ a: [1, 2, 3, 4] }, { $pull: { a: { $gte: 3 } } }],
  [{ a: [1, 2, 3] }, { $pull: { a: 2 } }],
  [{ a: [1] }, { $push: { a: [2, 3] } }],
  [{ a: [1, 2, 3, 2] }, { $pullAll: { a: [2] } }],
  [{ a: { b: 1 } }, { $set: { 'a.c.d': 2 } }],
  [{}, { $unset: { 'a.b': '' } }],
  [{ a: [1, 2] }, { $set: { 'a.4': 9 } }],
  [{ a: [1, 2, 3] }, { $unset: { 'a.1': '' } }],
  [{ a: 1 }, { $currentDate: { at: true, ms: { type: 'timestamp' } } }],
  [{ a: 1 }, { $bogus: { a: 1 } }],
  [{ id: 'k', scheduledCommands: [1, 2] }, { $set: { scheduledCommands: [] } }],
]) {
  addUpdater(d, u)
}
for (let i = 0; i < 2500; i++) addUpdater(doc(), update())

// ------------------------------------------------------------ canonical JSON
const hasIntegerKey = (v) =>
  Array.isArray(v) ? v.some(hasIntegerKey) : isPlainObject(v) && Object.entries(v).some(([k, x]) => /^(0|[1-9]\d*)$/.test(k) || hasIntegerKey(x))
const jsonVectors = []
const addJson = (v) => jsonVectors.push({ value: v, text: JSON.stringify(v), tags: hasIntegerKey(v) ? ['keyOrder'] : [] })
for (const n of [
  0, 1, -1, 1.5, 0.1, 0.000001, 1e-7, 1.5e-10, 123456789012345680000, 1e21, 1.7976931348623157e308, 5e-324,
  9007199254740991, 9007199254740992, 100, 1e3, 12345.678, -0.5, 4.35, 0.1 + 0.2, 1 / 3, 2 ** 53 + 2, 1e20, 123e-20,
]) {
  addJson(n)
}
for (const s of ['', 'plain', 'q"uote', 'back\\slash', 'tab\there', 'nl\nhere', '\u0001\u001f', 'é ü 日本', ' ', '/slash']) addJson(s)
for (let i = 0; i < 400; i++) addJson(doc())

const write = (name, vectors) =>
  fs.writeFileSync(path.join(here, name), vectors.map((v) => JSON.stringify(v)).join('\n') + '\n')
write('matcher_vectors.jsonl', matcherVectors)
write('updater_vectors.jsonl', updaterVectors)
write('json_vectors.jsonl', jsonVectors)

const count = (vs, tag) => vs.filter((v) => v.tags.includes(tag)).length
console.log(`matcher: ${matcherVectors.length} (crossType ${count(matcherVectors, 'crossType')}, stringPath ${count(matcherVectors, 'stringPath')}, throws ${matcherVectors.filter((v) => v.matches === 'throws').length}, true ${matcherVectors.filter((v) => v.matches === true).length})`)
console.log(`updater: ${updaterVectors.length} (nonObjectPath ${count(updaterVectors, 'nonObjectPath')}, coercion ${count(updaterVectors, 'coercion')}, crossType ${count(updaterVectors, 'crossType')}, errors ${updaterVectors.filter((v) => v.result.error).length})`)
console.log(`json: ${jsonVectors.length} (keyOrder ${count(jsonVectors, 'keyOrder')})`)
