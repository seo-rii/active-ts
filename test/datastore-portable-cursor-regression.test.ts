import test from 'node:test';
import assert from 'node:assert/strict';
import { createDatastoreStoreAdapter } from '../src/adapters/store/datastore.js';
import {
	ActiveTsConfigurationError,
	ActiveTsValidationError,
	MemoryStoreAdapter,
	Model,
	createActiveTs,
	datastoreKey,
	datastoreReadOptions,
	defineModel,
	type QueryPlan,
	type QueryResult,
	type ResolvedModelMeta,
	type StoreAdapter
} from '../src/index.js';

// `group`, `rank` and `flag` have no fieldType: a filter on them takes the
// portable candidate path (`=`) or the scan fallback (`isNull`, `!=`), which
// filter and sort in process. `label` is typed, so a plan that only filters on
// it stays native.
function modelMeta(name: string, extra: Partial<ResolvedModelMeta> = {}): ResolvedModelMeta {
	return { model: class {}, name, store: 'default', idField: 'id', readValidation: 'off', indexes: [],
		searchIndexes: [], relations: new Map(), hooks: {}, views: new Map(), policies: new Map(), scopes: new Map(),
		fieldCodecs: new Map(), fieldTypes: new Map([['label', 'string']]), ...extra };
}
const meta = modelMeta('portable_cursor_record');

type Stored = { kind: string; namespace?: string; parent?: [string, number]; data: Record<string, unknown> };

// Ranks tie, are null or missing, and mix numbers, strings and booleans.
const ranks: unknown[] = ['b', undefined, null, 'a', 'b', 2, 1.5, null, true, undefined, 'a', '', false, 2, 'c', 'b'];
function baseRows(kind = meta.name, namespace?: string): Stored[] {
	const rows: Stored[] = ranks.map((rank, index) => ({ kind, namespace, data: {
		id: index + 1, group: 'a', label: `row-${index + 1}`, ...(index % 2 === 0 ? {} : { flag: index % 3 }),
		...(rank === undefined ? {} : { rank })
	} }));
	rows.push({ kind, namespace, data: { id: 'text-id', group: 'a', rank: 'b', label: 'row-text', flag: 1 } });
	rows.push({ kind, namespace, data: { id: 100, group: 'other', rank: 'a', label: 'row-other', flag: 1 } });
	// Insertion order must not matter.
	return rows.reverse();
}

function fakeDatastore(stored: Stored[], options: { pageSize?: number; stallAt?: number } = {}) {
	const KEY = Symbol('datastore-key');
	const calls = { runQuery: 0, readOptions: [] as unknown[], native: [] as string[] };
	type State = { namespace?: string; kind: string; filters: Array<[string, string, unknown]>; ancestor?: string[];
		limit?: number; start: number };
	const createQuery = (first: string, second?: string) => {
		const state: State = { namespace: second === undefined ? undefined : first, kind: second ?? first, filters: [], start: 0 };
		const query = {
			state,
			filter(field: string, op: string, value: unknown) { state.filters.push([field, op, value]); return query; },
			hasAncestor(key: { path: string[] }) { state.ancestor = key.path; return query; },
			order(field: string) { calls.native.push(`order:${field}`); return query; },
			offset(value: number) { calls.native.push(`offset:${value}`); return query; },
			select(field: string) { calls.native.push(`select:${field}`); return query; },
			limit(value: number) { state.limit = value; return query; },
			start(cursor: string) { state.start = Number(cursor.slice('sdk:'.length)); return query; }
		};
		return query;
	};
	const idName = (id: unknown) => `${typeof id}:${String(id)}`;
	const keyPath = (row: Stored) => [
		...(row.parent ? [row.parent[0], idName(row.parent[1])] : []), row.kind, idName(row.data.id)
	];
	const matches = (row: Stored, state: State) => {
		if (row.kind !== state.kind || row.namespace !== state.namespace) return false;
		if (state.ancestor && state.ancestor.some((part, index) => keyPath(row)[index] !== part)) return false;
		return state.filters.every(([field, op, value]) => {
			if (op !== '=') throw new Error(`unexpected native operator ${op}`);
			return row.data[field] === value;
		});
	};
	const runQuery = async (query: ReturnType<typeof createQuery>, readOptions?: unknown) => {
		calls.runQuery++;
		calls.readOptions.push(readOptions);
		const { state } = query;
		const matched = stored.filter((row) => matches(row, state));
		const size = Math.min(state.limit ?? Infinity, options.pageSize ?? Infinity);
		const page = matched.slice(state.start, state.start + size);
		const end = state.start + page.length;
		const entities = page.map((row) => Object.defineProperty(structuredClone(row.data), KEY, {
			enumerable: true, value: { path: keyPath(row), namespace: row.namespace }
		}));
		// The legacy emulator can repeat an end cursor while reporting more results.
		if (options.stallAt !== undefined && end >= options.stallAt) {
			return [entities, { moreResults: 'NOT_FINISHED', endCursor: `sdk:${state.start}` }];
		}
		return [entities, end < matched.length
			? { moreResults: 'NOT_FINISHED', endCursor: `sdk:${end}` }
			: { moreResults: 'NO_MORE_RESULTS' }];
	};
	const transaction = () => ({ run: async () => undefined, commit: async () => undefined, rollback: async () => undefined,
		get: async () => [null], runQuery, insert: async () => undefined, update: async () => undefined,
		delete: async () => undefined });
	const client = { KEY, key: (input: unknown) => input, double: (value: number) => value,
		get: async () => [undefined], save: async () => undefined, update: async () => undefined,
		delete: async () => undefined, createQuery, runQuery, transaction };
	return { client, calls };
}

const candidate = (extra: Partial<QueryPlan> = {}): QueryPlan => ({
	where: [{ field: 'group', op: '=', value: 'a' }], or: [], sort: [{ field: 'rank', direction: 'asc' }], include: [], ...extra
});
const scan = (extra: Partial<QueryPlan> = {}): QueryPlan => ({
	where: [{ field: 'flag', op: 'isNull', value: undefined }], or: [], sort: [{ field: 'rank', direction: 'desc' }],
	include: [], ...extra
});
const nativePlan = (extra: Partial<QueryPlan> = {}): QueryPlan => ({
	where: [{ field: 'label', op: '=', value: 'row-1' }], or: [], sort: [], include: [], ...extra
});

async function collectPages(store: StoreAdapter, model: ResolvedModelMeta, plan: QueryPlan, limit: number, bound: number) {
	const rows: unknown[] = [];
	const pages: QueryResult[] = [];
	let cursor: string | undefined;
	for (let page = 0; page <= bound; page++) {
		const current = await store.query(model, { ...plan, limit, ...(cursor ? { cursor } : {}) });
		assert.ok(current.list.length <= limit);
		rows.push(...current.list);
		pages.push(current);
		if (!current.more) {
			assert.equal(current.cursor, undefined, 'the last page has no cursor');
			return { rows, pages };
		}
		assert.equal(typeof current.cursor, 'string', `page ${page} reports more rows without a cursor`);
		assert.notEqual(current.cursor, cursor);
		cursor = current.cursor;
	}
	return assert.fail('Cursor pagination did not terminate.');
}

async function memoryWith(model: ResolvedModelMeta, stored: Stored[]) {
	const memory = new MemoryStoreAdapter();
	for (const row of stored) if (row.kind === model.name) await memory.create(model, row.data.id as number, row.data);
	return memory;
}

const invalidCursor = (error: unknown) =>
	error instanceof ActiveTsConfigurationError && error.message === 'Invalid Datastore continuation cursor.';

function decodeEnvelope(cursor: string) {
	return JSON.parse(Buffer.from(cursor, 'base64url').toString('utf8')) as Record<string, unknown>;
}
function encodeEnvelope(envelope: unknown) {
	return Buffer.from(JSON.stringify(envelope), 'utf8').toString('base64url');
}

test('Datastore candidate queries page with keyset cursors over the in-process order', async () => {
	const stored = baseRows();
	const memory = await memoryWith(meta, stored);
	// Four candidates per SDK page: every query reads several candidate pages.
	const { client, calls } = fakeDatastore(stored, { pageSize: 4 });
	const datastore = await createDatastoreStoreAdapter({ client });
	const candidatePages = Math.ceil(stored.filter((row) => row.data.group === 'a').length / 4);
	for (const sort of [
		[{ field: 'rank', direction: 'asc' }],
		[{ field: 'rank', direction: 'desc' }],
		[{ field: 'rank', direction: 'desc' }, { field: 'id', direction: 'desc' }],
		[{ field: 'flag', direction: 'asc' }, { field: 'rank', direction: 'desc' }],
		[]
	] satisfies QueryPlan['sort'][]) {
		for (const select of [undefined, ['label'], ['rank', 'flag']]) {
			const plan = candidate({ sort, ...(select ? { select } : {}) });
			const label = `${JSON.stringify(sort)} select=${JSON.stringify(select)}`;
			const unpaged = await datastore.query(meta, plan);
			assert.equal(unpaged.more, false);
			assert.equal(unpaged.cursor, undefined);
			assert.equal(unpaged.list.length, ranks.length + 1);
			assert.deepEqual(unpaged.list, (await memory.query(meta, plan)).list, label);
			for (const limit of [1, 3, 7]) {
				const before = calls.runQuery;
				const { rows, pages } = await collectPages(datastore, meta, plan, limit, unpaged.list.length);
				assert.deepEqual(rows, unpaged.list, `${label} limit=${limit}`);
				assert.equal(pages.length, Math.ceil(unpaged.list.length / limit));
				// Every page reads every candidate page again.
				assert.equal(calls.runQuery - before, pages.length * candidatePages);
			}
		}
	}
	assert.deepEqual(calls.native, [], 'order, offset, limit and projection stay in process');

	// A cursor without a limit returns the rest of the result.
	const first = await datastore.query(meta, candidate({ limit: 5 }));
	const unpaged = await datastore.query(meta, candidate());
	const rest = await datastore.query(meta, candidate({ cursor: first.cursor }));
	assert.equal(rest.more, false);
	assert.deepEqual([...first.list, ...rest.list], unpaged.list);

	// The envelope is versioned and distinct from the native `v: 2` one.
	const envelope = decodeEnvelope(first.cursor!);
	assert.deepEqual(Object.keys(envelope).sort(), ['kind', 'query', 'seen', 'v', 'values']);
	assert.equal(envelope.v, 1);
	assert.equal(envelope.kind, 'datastore-keyset');
	assert.match(envelope.query as string, /^[A-Za-z0-9_-]{43}$/);
	assert.deepEqual(envelope.values, [first.list[4].rank ?? null, first.list[4].id]);
	assert.equal(envelope.seen, 1);

	// The model query API pages the same way.
	class PortableCursorRecord extends Model<{ id: number | string; group: string; rank?: unknown }> {}
	defineModel<{ id: number | string; group: string; rank?: unknown }>({ name: meta.name })
		.id('id')
		.validate((input) => input as { id: number | string; group: string })
		.attach(PortableCursorRecord);
	const Record = PortableCursorRecord.use(createActiveTs({ stores: { default: datastore } }));
	const ids: unknown[] = [];
	let cursor: string | undefined;
	for (let page = 0; page < 10; page++) {
		const query = Record.query().where('group', '=', 'a').orderBy('-rank').limit(6);
		const result = await (cursor ? query.cursor(cursor) : query).load();
		ids.push(...result.list.map((row) => row.data.id));
		cursor = result.cursor;
		if (!result.more) break;
		assert.ok(cursor);
	}
	const descending = await datastore.query(meta, candidate({ sort: [{ field: 'rank', direction: 'desc' }] }));
	assert.deepEqual(ids, descending.list.map((row) => row.id));
});

test('Datastore query scan fallback pages with keyset cursors and keeps incomplete scans cursorless', async () => {
	const stored = baseRows();
	const memory = await memoryWith(meta, stored);
	const { client, calls } = fakeDatastore(stored);
	const datastore = await createDatastoreStoreAdapter({ client, allowQueryScanFallback: true });
	for (const plan of [
		scan(),
		scan({ sort: [{ field: 'rank', direction: 'asc' }], select: ['label'] }),
		scan({ where: [{ field: 'rank', op: '!=', value: 'b' }] }),
		scan({ where: [{ field: 'group', op: '=', value: 'a' }, { field: 'rank', op: 'isNotNull', value: undefined }], sort: [] })
	]) {
		const unpaged = await datastore.query(meta, plan);
		assert.ok(unpaged.list.length > 7, 'the largest page size still needs a second page');
		assert.deepEqual(unpaged.list, (await memory.query(meta, plan)).list);
		for (const limit of [1, 3, 7]) {
			const before = calls.runQuery;
			const { rows, pages } = await collectPages(datastore, meta, plan, limit, unpaged.list.length);
			assert.deepEqual(rows, unpaged.list, `${JSON.stringify(plan.where)} limit=${limit}`);
			assert.equal(calls.runQuery - before, pages.length, 'every page scans the kind again');
		}
	}
	const first = await datastore.query(meta, scan({ limit: 2 }));
	assert.equal(decodeEnvelope(first.cursor!).kind, 'datastore-keyset');

	// A scan that stops early has not seen every row, so its order cannot
	// anchor a continuation: the page reports `more` without a cursor.
	const everyRow = scan({ where: [{ field: 'group', op: 'isNotNull', value: undefined }] });
	const complete = await datastore.query(meta, { ...everyRow, limit: 2 });
	assert.equal(typeof complete.cursor, 'string');
	const stalled = await createDatastoreStoreAdapter({
		client: fakeDatastore(stored, { pageSize: 6, stallAt: 12 }).client, allowQueryScanFallback: true
	});
	const partial = await stalled.query(meta, { ...everyRow, limit: 2 });
	assert.equal(partial.list.length, 2);
	assert.equal(partial.more, true);
	assert.equal(partial.cursor, undefined);
	const continued = await stalled.query(meta, { ...everyRow, limit: 2, cursor: complete.cursor });
	assert.equal(continued.more, true);
	assert.equal(continued.cursor, undefined);
});

test('Datastore in-process cursors continue after the page when the first page used an offset', async () => {
	const stored = baseRows();
	const memory = await memoryWith(meta, stored);
	const { client, calls } = fakeDatastore(stored);
	const datastore = await createDatastoreStoreAdapter({ client, allowQueryScanFallback: true });
	for (const plan of [candidate(), scan()]) {
		const unpaged = (await datastore.query(meta, plan)).list;
		const first = await datastore.query(meta, { ...plan, offset: 2, limit: 3 });
		const memoryFirst = await memory.query(meta, { ...plan, offset: 2, limit: 3 });
		assert.deepEqual(first.list, unpaged.slice(2, 5));
		assert.deepEqual(first.list, memoryFirst.list);
		assert.equal(first.more, true);
		const next = await datastore.query(meta, { ...plan, limit: 3, cursor: first.cursor });
		assert.deepEqual(next.list, unpaged.slice(5, 8));
		assert.deepEqual(next.list, (await memory.query(meta, { ...plan, limit: 3, cursor: memoryFirst.cursor })).list);

		// offset() and cursor() stay mutually exclusive, as on the native path and
		// in the memory store, and the plan is rejected before any read.
		const before = calls.runQuery;
		const combined = (error: unknown) => error instanceof ActiveTsValidationError &&
			/cannot combine offset\(\) with cursor\(\)/.test(error.message);
		await assert.rejects(() => datastore.query(meta, { ...plan, offset: 1, limit: 3, cursor: first.cursor }), combined);
		await assert.rejects(() => memory.query(meta, { ...plan, offset: 1, limit: 3, cursor: memoryFirst.cursor }), combined);
		await assert.rejects(() => datastore.query(meta, nativePlan({ offset: 1, limit: 3, cursor: first.cursor })), combined);
		assert.equal(calls.runQuery, before);
	}
});

test('Datastore in-process cursors page ancestor queries and rows that share an id across ancestors', async () => {
	const parentKind = 'portable_cursor_parent';
	const childMeta = modelMeta('portable_cursor_child', {
		datastore: { ancestor: ({ data }) => data ? datastoreKey(parentKind, (data as { parentId: number }).parentId) : undefined }
	});
	// Every parent holds ids 1..4 with one rank, so a kind-wide page boundary
	// falls between rows that tie on the rank and on the id.
	const stored: Stored[] = [];
	for (const parentId of [10, 11, 12]) {
		for (const id of [1, 2, 3, 4]) {
			stored.push({ kind: childMeta.name, parent: [parentKind, parentId],
				data: { id, parentId, group: 'a', rank: id % 2 ? 'odd' : 'even' } });
		}
	}
	const { client, calls } = fakeDatastore(stored, { pageSize: 5 });
	const datastore = await createDatastoreStoreAdapter({ client, allowQueryScanFallback: true });
	const ancestor = (parentId: number) => ({ datastoreAncestor: datastoreKey(parentKind, parentId) });
	const withScan = (plan: QueryPlan): QueryPlan => ({ ...plan,
		where: [{ field: 'group', op: '=', value: 'a' }, { field: 'missing', op: 'isNull', value: undefined }] });

	for (const base of [candidate(), candidate({ sort: [{ field: 'rank', direction: 'desc' }] }), withScan(candidate())]) {
		const scoped = { ...base, meta: ancestor(11) };
		const scopedRows = (await datastore.query(childMeta, scoped)).list;
		assert.deepEqual(scopedRows.map((row) => row.parentId), [11, 11, 11, 11]);
		for (const limit of [1, 3]) {
			assert.deepEqual((await collectPages(datastore, childMeta, scoped, limit, 4)).rows, scopedRows);
		}

		const kindWide = (await datastore.query(childMeta, base)).list;
		assert.equal(kindWide.length, 12);
		assert.equal(new Set(kindWide.map((row) => `${row.rank}:${row.id}`)).size, 4, 'ids repeat across ancestors');
		for (const limit of [1, 2, 3, 7]) {
			const { rows, pages } = await collectPages(datastore, childMeta, base, limit, 12);
			assert.deepEqual(rows, kindWide, `limit=${limit}`);
			assert.equal(new Set(rows.map((row: any) => `${row.parentId}:${row.id}`)).size, 12);
			const envelope = decodeEnvelope(pages[0].cursor!);
			assert.equal(envelope.v, 2);
			assert.match(envelope.ancestor as string, /^[A-Za-z0-9_-]{43}$/);
			assert.equal(envelope.seen, undefined);
		}

		// A cursor is bound to the ancestor scope it was issued for.
		const scopedPage = await datastore.query(childMeta, { ...scoped, limit: 1 });
		const kindPage = await datastore.query(childMeta, { ...base, limit: 1 });
		const before = calls.runQuery;
		await assert.rejects(() => datastore.query(childMeta, { ...base, limit: 1, meta: ancestor(10), cursor: scopedPage.cursor }), invalidCursor);
		await assert.rejects(() => datastore.query(childMeta, { ...base, limit: 1, cursor: scopedPage.cursor }), invalidCursor);
		await assert.rejects(() => datastore.query(childMeta, { ...scoped, limit: 1, cursor: kindPage.cursor }), invalidCursor);
		assert.equal(calls.runQuery, before);
	}
});

test('Datastore in-process cursors break logical id ties independently of SDK order', async () => {
	const parent = 'portable_cursor_parent';
	const child = modelMeta('portable_cursor_child', {
		datastore: { ancestor: ({ data }) => data ? datastoreKey(parent, (data as { parentId: number }).parentId) : undefined }
	});
	for (const plan of [candidate(), scan()]) {
		const stored: Stored[] = [10, 11, 12].map((parentId) => ({
			kind: child.name, parent: [parent, parentId], data: { id: 1, group: 'a', rank: 7, parentId }
		}));
		const { client, calls } = fakeDatastore(stored);
		const store = await createDatastoreStoreAdapter({ client, allowQueryScanFallback: true });
		const first = await store.query(child, { ...plan, limit: 1 });
		assert.ok(first.cursor);
		const firstParent = first.list[0].parentId;
		stored.reverse();
		const rest = await store.query(child, { ...plan, cursor: first.cursor });
		assert.deepEqual([firstParent, ...rest.list.map((row) => row.parentId)].sort(), [10, 11, 12]);

		// Deleting the boundary row does not move the continuation within its tie.
		stored.splice(stored.findIndex((row) => row.data.parentId === firstParent), 1);
		assert.deepEqual((await store.query(child, { ...plan, cursor: first.cursor })).list, rest.list);

		const before = calls.runQuery;
		const envelope = decodeEnvelope(first.cursor);
		const cursor = encodeEnvelope({ ...envelope, ancestor: 'x'.repeat(43) });
		await assert.rejects(store.query(child, { ...plan, cursor }), invalidCursor);
		const legacy = encodeEnvelope({ ...envelope, ancestor: undefined, seen: 1, v: 1 });
		await assert.rejects(store.query(child, { ...plan, cursor: legacy }), invalidCursor);
		assert.equal(calls.runQuery, before);
	}
});

test('Datastore in-process cursors are bound to the query, the path and the physical scope', async () => {
	const stored = [...baseRows(), ...baseRows(meta.name, 'tenant-a'), ...baseRows(meta.name, 'tenant-b'), ...baseRows('portable_cursor_other')];
	const { client, calls } = fakeDatastore(stored);
	const datastore = await createDatastoreStoreAdapter({ client, allowQueryScanFallback: true });
	const candidatePage = await datastore.query(meta, candidate({ limit: 2 }));
	const scanPage = await datastore.query(meta, scan({ limit: 2 }));
	assert.ok(candidatePage.cursor && scanPage.cursor);
	const before = calls.runQuery;
	const rejected = async (store: StoreAdapter, model: ResolvedModelMeta, plan: QueryPlan, label: string) => {
		await assert.rejects(() => store.query(model, plan), invalidCursor, label);
	};

	// Another plan.
	for (const [label, plan] of Object.entries({
		where: candidate({ where: [{ field: 'group', op: '=', value: 'other' }] }),
		'extra filter': candidate({ where: [{ field: 'group', op: '=', value: 'a' }, { field: 'rank', op: '=', value: 'a' }] }),
		direction: candidate({ sort: [{ field: 'rank', direction: 'desc' }] }),
		'sort field': candidate({ sort: [{ field: 'flag', direction: 'asc' }] }),
		'no sort': candidate({ sort: [] }),
		select: candidate({ select: ['label'] })
	})) await rejected(datastore, meta, { ...plan, limit: 2, cursor: candidatePage.cursor }, label);
	await rejected(datastore, modelMeta('portable_cursor_other'), candidate({ limit: 2, cursor: candidatePage.cursor }), 'model');
	await rejected(datastore, meta, candidate({ limit: 2, meta: datastoreReadOptions({ readTime: 1_700_000_000_000 }).meta,
		cursor: candidatePage.cursor }), 'read time');

	// Another path: candidate, scan and native cursors do not cross over.
	await rejected(datastore, meta, scan({ limit: 2, cursor: candidatePage.cursor }), 'candidate cursor on the scan path');
	await rejected(datastore, meta, candidate({ limit: 2, cursor: scanPage.cursor }), 'scan cursor on the candidate path');
	await rejected(datastore, meta, nativePlan({ limit: 2, cursor: candidatePage.cursor }), 'candidate cursor on the native path');
	const nativeCursor = encodeEnvelope({ v: 2, kind: 'datastore', query: decodeEnvelope(candidatePage.cursor).query, cursor: 'sdk:1' });
	await rejected(datastore, meta, candidate({ limit: 2, cursor: nativeCursor }), 'native envelope on the candidate path');
	await rejected(datastore, meta, scan({ limit: 2, cursor: nativeCursor }), 'native envelope on the scan path');
	// Declaring the filtered field moves the plan to the native path.
	const typedMeta = modelMeta(meta.name, { fieldTypes: new Map([['label', 'string'], ['group', 'string'], ['rank', 'string']]) });
	await rejected(datastore, typedMeta, candidate({ limit: 2, cursor: candidatePage.cursor }), 'retyped model');

	// Another namespace, project, key encoding or number encoding.
	for (const [label, options] of Object.entries({
		namespace: { namespace: 'tenant-a' },
		'key encoding': { keyEncoding: 'native' as const },
		'typed numbers': { typedNumbers: 'double' as const }
	})) {
		const other = await createDatastoreStoreAdapter({ client, allowQueryScanFallback: true, ...options });
		await rejected(other, meta, candidate({ limit: 2, cursor: candidatePage.cursor }), label);
		await rejected(other, meta, scan({ limit: 2, cursor: scanPage.cursor }), label);
	}
	const otherProject = await createDatastoreStoreAdapter({ client: { ...client, options: { projectId: 'other-project' } } });
	await rejected(otherProject, meta, candidate({ limit: 2, cursor: candidatePage.cursor }), 'project');
	const tenantA = await createDatastoreStoreAdapter({ client, namespace: 'tenant-a' });
	const tenantB = await createDatastoreStoreAdapter({ client, namespace: 'tenant-b' });
	assert.equal(calls.runQuery, before, 'every rejection happens before a backend read');
	const tenantPage = await tenantA.query(meta, candidate({ limit: 2 }));
	const afterTenantPage = calls.runQuery;
	await rejected(tenantB, meta, candidate({ limit: 2, cursor: tenantPage.cursor }), 'other namespace');
	await rejected(datastore, meta, candidate({ limit: 2, cursor: tenantPage.cursor }), 'default namespace');

	// A tampered cursor: the fingerprint covers the position as well.
	const envelope = decodeEnvelope(candidatePage.cursor);
	const values = envelope.values as unknown[];
	for (const [label, tampered] of Object.entries({
		'other value': encodeEnvelope({ ...envelope, values: ['zzz', values[1]] }),
		'other id': encodeEnvelope({ ...envelope, values: [values[0], 1] }),
		'other count': encodeEnvelope({ ...envelope, seen: 2 }),
		'zero count': encodeEnvelope({ ...envelope, seen: 0 }),
		'fractional count': encodeEnvelope({ ...envelope, seen: 1.5 }),
		'short values': encodeEnvelope({ ...envelope, values: [values[0]] }),
		'long values': encodeEnvelope({ ...envelope, values: [...values, 1] }),
		'object value': encodeEnvelope({ ...envelope, values: [{}, values[1]] }),
		'missing values': encodeEnvelope({ ...envelope, values: undefined }),
		'non-finite value': Buffer.from(JSON.stringify({ ...envelope, values: ['#', values[1]] }).replace('"#"', '1e999'), 'utf8').toString('base64url'),
		version: encodeEnvelope({ ...envelope, v: 2 }),
		kind: encodeEnvelope({ ...envelope, kind: 'keyset' }),
		fingerprint: encodeEnvelope({ ...envelope, query: decodeEnvelope(scanPage.cursor).query }),
		'extra member': encodeEnvelope({ ...envelope, cursor: 'sdk:1' }),
		'memory cursor': encodeEnvelope({ v: 1, kind: 'keyset', sort: [{ field: 'rank', direction: 'asc' }, { field: 'id', direction: 'asc' }], values }),
		array: encodeEnvelope([envelope]),
		truncated: candidatePage.cursor.slice(0, -8),
		'not base64 JSON': 'not-a-cursor'
	})) await rejected(datastore, meta, candidate({ limit: 2, cursor: tampered }), label);
	assert.equal(calls.runQuery, afterTenantPage, 'every rejection happens before a backend read');

	// The untouched cursor still continues, and native cursors keep their
	// envelope and fingerprint.
	const next = await datastore.query(meta, candidate({ limit: 2, cursor: candidatePage.cursor }));
	assert.deepEqual([...candidatePage.list, ...next.list], (await datastore.query(meta, candidate({ limit: 4 }))).list);
	const pagedNative = await createDatastoreStoreAdapter({ client: { ...fakeDatastore(stored, { pageSize: 1 }).client,
		options: { projectId: 'fingerprint-project' } }, namespace: 'tenant-a' });
	const nativePage = await pagedNative.query(typedMeta, candidate({ limit: 1 }));
	assert.deepEqual(decodeEnvelope(nativePage.cursor!), {
		v: 2, kind: 'datastore', query: 'B3vjH2Up5dKvt6vVT35mNSkHqCbVicJclIhVGCaAjjQ', cursor: 'sdk:1'
	});
});

test('Datastore in-process cursors stay out of transactions and leave long sort keys cursorless', async () => {
	const stored = baseRows();
	const { client, calls } = fakeDatastore(stored);
	const datastore = await createDatastoreStoreAdapter({ client, allowQueryScanFallback: true });
	assert.equal(datastore.capabilities?.cursor, true);
	for (const plan of [candidate({ limit: 2 }), scan({ limit: 2 })]) {
		const page = await datastore.query(meta, plan);
		assert.equal(typeof page.cursor, 'string');
		for (const readOnly of [false, true]) {
			await datastore.transaction!(async (tx) => {
				assert.equal(tx.capabilities?.cursor, false);
				const inside = await tx.query(meta, plan);
				assert.deepEqual(inside.list, page.list);
				assert.equal(inside.more, true);
				assert.equal(inside.cursor, undefined, 'transaction pages do not carry cursors');
				const before = calls.runQuery;
				await assert.rejects(
					() => tx.query(meta, { ...plan, cursor: page.cursor }),
					/does not support active-ts keyset cursor pagination/
				);
				assert.equal(calls.runQuery, before);
			}, { readOnly });
		}
	}

	// The keyset holds the last row's sort values. One that does not fit a
	// cursor leaves the page as it was before cursors: `more` without a cursor.
	const long = 'x'.repeat(4000);
	const longRows: Stored[] = [1, 2, 3].map((id) => ({ kind: meta.name, data: { id, group: 'a', rank: `${long}${id}` } }));
	const longStore = await createDatastoreStoreAdapter({ client: fakeDatastore(longRows).client, allowQueryScanFallback: true });
	for (const plan of [candidate(), scan({ where: [{ field: 'flag', op: 'isNull', value: undefined }] })]) {
		const page = await longStore.query(meta, { ...plan, limit: 2 });
		assert.equal(page.list.length, 2);
		assert.equal(page.more, true);
		assert.equal(page.cursor, undefined);
		const byId = await longStore.query(meta, { ...plan, sort: [{ field: 'id', direction: 'asc' }], limit: 2 });
		assert.equal(typeof byId.cursor, 'string');
		assert.ok(byId.cursor!.length <= 4096);
	}

	// The sort only compares `flag` when two ranks tie, so it orders a row whose
	// `flag` is not a sortable scalar. A page ending on that row has no cursor;
	// one ending on another row does.
	const listRows: Stored[] = [1, 2, 3, 4].map((id) => ({ kind: meta.name, data: { id, group: 'a', rank: id, flag: id === 2 ? ['list'] : id } }));
	const listStore = await createDatastoreStoreAdapter({ client: fakeDatastore(listRows).client });
	const byRankThenFlag = candidate({ sort: [{ field: 'rank', direction: 'asc' }, { field: 'flag', direction: 'asc' }] });
	const endsOnList = await listStore.query(meta, { ...byRankThenFlag, limit: 2 });
	assert.deepEqual(endsOnList.list.map((row) => row.id), [1, 2]);
	assert.equal(endsOnList.more, true);
	assert.equal(endsOnList.cursor, undefined);
	const endsOnScalar = await listStore.query(meta, { ...byRankThenFlag, limit: 3 });
	assert.deepEqual((await listStore.query(meta, { ...byRankThenFlag, cursor: endsOnScalar.cursor })).list.map((row) => row.id), [4]);
});

test('Datastore in-process cursors keep one read time across pages and survive a deleted boundary row', async () => {
	const stored = baseRows();
	const { client, calls } = fakeDatastore(stored);
	const datastore = await createDatastoreStoreAdapter({ client, allowQueryScanFallback: true });
	const readTime = 1_700_000_000_000;
	const snapshot = datastoreReadOptions({ readTime }).meta;
	for (const plan of [candidate({ meta: snapshot }), scan({ meta: snapshot })]) {
		const unpaged = (await datastore.query(meta, plan)).list;
		const before = calls.runQuery;
		assert.deepEqual((await collectPages(datastore, meta, plan, 3, unpaged.length)).rows, unpaged);
		assert.ok(calls.runQuery > before);
		for (const options of calls.readOptions.slice(before)) assert.deepEqual(options, { readTime });

		// A cursor issued at one read time does not continue at another or at none.
		const page = await datastore.query(meta, { ...plan, limit: 3 });
		const rejectedAt = calls.runQuery;
		for (const other of [datastoreReadOptions({ readTime: readTime + 1000 }).meta, undefined]) {
			await assert.rejects(() => datastore.query(meta, { ...plan, meta: other, limit: 3, cursor: page.cursor }), invalidCursor);
		}
		assert.equal(calls.runQuery, rejectedAt);
	}

	// The position is the boundary row's sort key, not its index: deleting that
	// row between pages neither repeats nor skips its neighbours.
	const plan = candidate();
	const unpaged = (await datastore.query(meta, plan)).list;
	const first = await datastore.query(meta, { ...plan, limit: 4 });
	const boundary = first.list[3];
	stored.splice(stored.findIndex((row) => row.kind === meta.name && row.data.id === boundary.id), 1);
	const rest = await datastore.query(meta, { ...plan, cursor: first.cursor });
	assert.deepEqual([...first.list, ...rest.list], unpaged);
});

test('Memory and SDK-backed Datastore keep the page when the encoded cursor exceeds 4096 characters', async () => {
	const memoryPage = async (rank: string) => {
		const memory = await memoryWith(meta, [rank, 'z'].map((value, index) => ({
			kind: meta.name, data: { id: index + 1, group: 'a', rank: value }
		})));
		return memory.query(meta, candidate({ limit: 1 }));
	};
	const sdkPage = async (endCursor: string) => {
		const { client } = fakeDatastore([{ kind: meta.name, data: { id: 1, label: 'row-1' } }]);
		const read = client.runQuery;
		client.runQuery = async (query) => [
			(await read(query))[0], { moreResults: 'NOT_FINISHED', endCursor }
		];
		const datastore = await createDatastoreStoreAdapter({ client });
		return datastore.query(meta, nativePlan({ limit: 1 }));
	};
	for (const page of [memoryPage, sdkPage]) {
		const sample = await page('a');
		assert.ok(sample.cursor);
		// Exactly 3072 bytes of JSON fill a 4096-character base64url envelope.
		const fits = 3072 - Buffer.from(sample.cursor, 'base64url').length + 1;
		const exact = await page('a'.repeat(fits));
		assert.equal(exact.cursor?.length, 4096);
		for (const value of ['a'.repeat(fits + 1), 'a'.repeat(4096), 'é'.repeat(1800).padStart(1801, 'a')]) {
			const oversized = await page(value);
			assert.deepEqual(oversized.list.map(row => row.id), [1]);
			assert.equal(oversized.count, 1);
			assert.equal(oversized.more, true);
			assert.equal(oversized.cursor, undefined);
		}
	}
	// A malformed SDK response is still rejected before wrapping.
	await assert.rejects(sdkPage('a'.repeat(4097)), /endCursor is too long/);
});

test('portable pages match a complete physical key traversal when every backend read changes tie order', async () => {
	const parent = 'portable_cursor_parent';
	const child = modelMeta('portable_cursor_child', {
		datastore: { ancestor: ({ data }) => data ? datastoreKey(parent, (data as { parentId: number }).parentId) : undefined }
	});
	for (const plan of [candidate(), scan()]) {
		const stored: Stored[] = Array.from({ length: 24 }, (_, i) => {
			const parentId = Math.floor(i / 4) + 1;
			return { kind: child.name, parent: [parent, parentId],
				data: { id: i % 4 + 1, parentId, rank: i % 2, group: 'a' } };
		});
		const { client } = fakeDatastore(stored);
		const store = await createDatastoreStoreAdapter({ client, allowQueryScanFallback: true });
		const all = (await store.query(child, plan)).list;
		assert.equal(all.length, stored.length);
		const read = client.runQuery;
		client.runQuery = async (query) => {
			stored.push(stored.shift()!);
			return read(query);
		};
		for (const size of [1, 3, 5, 8, 25]) {
			const { rows } = await collectPages(store, child, plan, size, stored.length);
			assert.deepEqual(rows, all);
			assert.equal(new Set(rows.map((row: any) => `${row.parentId}:${row.id}`)).size, stored.length);
		}
		stored.length = 0;
		assert.deepEqual((await collectPages(store, child, plan, 1, 0)).rows, []);
	}
});
