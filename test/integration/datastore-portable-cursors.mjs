import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { MemoryStoreAdapter, datastoreKey, datastoreReadOptions } from '../../build/src/index.js';

const INVALID_CURSOR = /Invalid Datastore continuation cursor/;

function smokeMeta(name, extra = {}) {
	return { model: class {}, name, store: 'default', idField: 'id', readValidation: 'off', indexes: [], searchIndexes: [],
		relations: new Map(), hooks: {}, views: new Map(), policies: new Map(), scopes: new Map(), fieldCodecs: new Map(),
		fieldTypes: new Map([['label', 'string']]), ...extra };
}

async function collectPages(adapter, meta, plan, limit, bound) {
	const rows = [];
	let cursor;
	for (let page = 0; page <= bound; page++) {
		const current = await adapter.query(meta, { ...plan, limit, ...(cursor ? { cursor } : {}) });
		rows.push(...current.list);
		if (!current.more) return rows;
		assert.equal(typeof current.cursor, 'string', `page ${page} reports more rows without a cursor`);
		assert.notEqual(current.cursor, cursor);
		cursor = current.cursor;
	}
	return assert.fail('Datastore in-process cursor pagination did not terminate.');
}

/**
 * Cursor pagination on the Datastore query paths that filter and sort in
 * process: the portable candidate path (an `=` filter on a field without
 * `fieldType()`) and query scan fallback (`isNull`). The adapter must enable
 * `allowQueryScanFallback`. Uses disposable kinds in the adapter's namespace
 * and deletes the rows it created.
 */
export async function runDatastorePortableCursorSmoke({ adapter, otherNamespaceAdapter, nextReadTime }) {
	const suffix = randomUUID().replace(/-/g, '').slice(0, 12);
	const meta = smokeMeta(`integration_datastore_cursor_${suffix}`);
	const parentKind = `integration_datastore_cursor_parent_${suffix}`;
	const childMeta = smokeMeta(`integration_datastore_cursor_child_${suffix}`, {
		datastore: { ancestor: ({ data }) => (data ? datastoreKey(parentKind, data.parentId) : undefined) }
	});
	// `group`, `rank` and `flag` are untyped. Ranks tie, are null or missing,
	// and mix numbers, booleans and strings whose UTF-16 and code-point orders differ.
	const ranks = ['b', undefined, null, 'a', 'b', 2, 1.5, null, true, undefined, '\uE000', '', false, 2, '\u{10000}', 'b'];
	const rows = ranks.map((rank, index) => ({
		id: index + 1, group: 'page', label: `row-${index + 1}`,
		...(index % 2 === 0 ? {} : { flag: index % 3 }), ...(rank === undefined ? {} : { rank })
	}));
	rows.push({ id: 'text-id', group: 'page', rank: 'b', label: 'row-text' }, { id: 100, group: 'other', rank: 'a', label: 'row-other' });
	// Each parent holds ids 1..4, so a kind-wide page boundary falls between
	// rows that tie on the rank and on the id.
	const children = [10, 11, 12].flatMap((parentId) => [1, 2, 3, 4].map((id) => (
		{ id, parentId, group: 'page', rank: id % 2 ? 'odd' : 'even' }
	)));
	const memory = new MemoryStoreAdapter();
	const created = [];
	let failure;
	try {
		for (const row of rows) {
			await adapter.create(meta, row.id, row);
			created.push([meta, row]);
			await memory.create(meta, row.id, row);
		}
		for (const row of children) {
			await adapter.create(childMeta, row.id, row);
			created.push([childMeta, row]);
		}
		const candidate = (extra = {}) => ({
			where: [{ field: 'group', op: '=', value: 'page' }], or: [], sort: [{ field: 'rank', direction: 'asc' }], include: [], ...extra
		});
		const scan = (extra = {}) => ({
			where: [{ field: 'flag', op: 'isNull', value: undefined }], or: [], sort: [{ field: 'rank', direction: 'desc' }], include: [], ...extra
		});
		const plans = {
			'candidate asc': candidate(),
			'candidate desc': candidate({ sort: [{ field: 'rank', direction: 'desc' }] }),
			'candidate select': candidate({ select: ['label'] }),
			'candidate by id': candidate({ sort: [] }),
			'scan desc': scan(),
			'scan asc select': scan({ sort: [{ field: 'rank', direction: 'asc' }], select: ['rank'] })
		};
		for (const [name, plan] of Object.entries(plans)) {
			const unpaged = await adapter.query(meta, plan);
			assert.equal(unpaged.more, false, name);
			assert.ok(unpaged.list.length > 7, `${name} needs a second page at the largest page size`);
			// Both paths sort in process, so the order is the memory store's.
			assert.deepEqual(unpaged.list, (await memory.query(meta, plan)).list, name);
			for (const limit of [1, 3, 7]) {
				assert.deepEqual(await collectPages(adapter, meta, plan, limit, unpaged.list.length), unpaged.list, `${name} limit=${limit}`);
			}
		}

		// An offset on the first page: its cursor continues after that page.
		const unpaged = (await adapter.query(meta, candidate())).list;
		const offsetPage = await adapter.query(meta, candidate({ offset: 2, limit: 3 }));
		assert.deepEqual(offsetPage.list, unpaged.slice(2, 5));
		assert.deepEqual((await adapter.query(meta, candidate({ limit: 3, cursor: offsetPage.cursor }))).list, unpaged.slice(5, 8));
		await assert.rejects(
			() => adapter.query(meta, candidate({ offset: 1, limit: 3, cursor: offsetPage.cursor })),
			/cannot combine offset\(\) with cursor\(\)/
		);

		// Ancestor-scoped pages, and kind-wide pages over ids shared by ancestors.
		const scoped = candidate({ meta: { datastoreAncestor: datastoreKey(parentKind, 11) } });
		const scopedRows = (await adapter.query(childMeta, scoped)).list;
		assert.deepEqual(scopedRows.map((row) => `${row.parentId}:${row.id}`), ['11:2', '11:4', '11:1', '11:3']);
		const kindWide = (await adapter.query(childMeta, candidate())).list;
		assert.equal(kindWide.length, children.length);
		for (const limit of [1, 2, 3, 7]) {
			assert.deepEqual(await collectPages(adapter, childMeta, scoped, limit, scopedRows.length), scopedRows);
			const paged = await collectPages(adapter, childMeta, candidate(), limit, kindWide.length);
			assert.deepEqual(paged, kindWide, `kind-wide limit=${limit}`);
			assert.equal(new Set(paged.map((row) => `${row.parentId}:${row.id}`)).size, children.length);
		}

		// Pages that share one read time.
		const snapshot = datastoreReadOptions({ readTime: await nextReadTime() }).meta;
		for (const plan of [candidate({ meta: snapshot }), scan({ meta: snapshot })]) {
			const atReadTime = (await adapter.query(meta, plan)).list;
			assert.deepEqual(await collectPages(adapter, meta, plan, 3, atReadTime.length), atReadTime);
		}

		// A cursor continues only the query, path and scope that issued it.
		const candidatePage = await adapter.query(meta, candidate({ limit: 2 }));
		const scanPage = await adapter.query(meta, scan({ limit: 2 }));
		const nativePlan = { where: [], or: [], sort: [], include: [], limit: 2 };
		const nativePage = await adapter.query(meta, nativePlan);
		assert.equal(typeof nativePage.cursor, 'string');
		for (const [name, store, model, plan] of [
			['scan cursor on the candidate path', adapter, meta, candidate({ limit: 2, cursor: scanPage.cursor })],
			['candidate cursor on the scan path', adapter, meta, scan({ limit: 2, cursor: candidatePage.cursor })],
			['native cursor on the candidate path', adapter, meta, candidate({ limit: 2, cursor: nativePage.cursor })],
			['native cursor on the scan path', adapter, meta, scan({ limit: 2, cursor: nativePage.cursor })],
			['candidate cursor on the native path', adapter, meta, { ...nativePlan, cursor: candidatePage.cursor }],
			['another sort', adapter, meta, candidate({ sort: [{ field: 'rank', direction: 'desc' }], limit: 2, cursor: candidatePage.cursor })],
			['another filter', adapter, meta, candidate({ where: [{ field: 'group', op: '=', value: 'other' }], limit: 2, cursor: candidatePage.cursor })],
			['another read time', adapter, meta, candidate({ meta: snapshot, limit: 2, cursor: candidatePage.cursor })],
			['another ancestor', adapter, childMeta, { ...scoped, limit: 2, cursor: (await adapter.query(childMeta, candidate({ limit: 2 }))).cursor }],
			['another namespace', otherNamespaceAdapter, meta, candidate({ limit: 2, cursor: candidatePage.cursor })]
		]) await assert.rejects(() => store.query(model, plan), INVALID_CURSOR, name);
	} catch (error) {
		failure = error;
	}
	const cleanup = await Promise.allSettled(created.map(([model, row]) => adapter.delete(model, row.id, model === childMeta
		? { meta: { datastoreAncestor: datastoreKey(parentKind, row.parentId) } }
		: undefined)));
	const failures = cleanup.filter((entry) => entry.status === 'rejected').map((entry) => entry.reason);
	if (failure !== undefined) failures.unshift(failure);
	if (failures.length === 1) throw failures[0];
	if (failures.length > 1) throw new AggregateError(failures, 'Datastore in-process cursor smoke and cleanup failed.');
	console.log('Datastore in-process cursors passed: candidate and scan paths, ancestors, shared ids, read time, offset and binding.');
}
