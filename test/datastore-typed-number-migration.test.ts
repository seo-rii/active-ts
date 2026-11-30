import test from 'node:test';
import assert from 'node:assert/strict';
import { Datastore } from '@google-cloud/datastore';
import {
	ActiveTsCommittedTransactionError,
	ActiveTsConfigurationError,
	ActiveTsValidationError,
	type ResolvedModelMeta
} from '../src/index.js';
import {
	createDatastoreStoreAdapter,
	migrateDatastoreTypedNumbers,
	type DatastoreTypedNumberMigrationOptions,
	type DatastoreTypedNumberMigrationReport,
	type DatastoreTypedNumberMigrationSkip
} from '../src/adapters/store/datastore.js';

// typedNumbers: 'double' expects every number at a fieldType(path, 'number')
// path to be stored as a double, but a default-encoding adapter stored the
// integer-valued ones as integers. The migration helper rewrites those. The
// fake client below keeps entity protos and runs the SDK's own decoder and
// encoder on every read and write, as the real client does, so the tests
// compare stored value types and not JavaScript numbers.
const sdkEntityModule = '@google-cloud/datastore/build/src/entity.js';
const { entity: sdkEntity } = await import(sdkEntityModule);
const sdk = new Datastore({ projectId: 'active-ts-unit' });

const KIND = 'typed_number_migration';
const meta: ResolvedModelMeta = { model: class {}, name: KIND, store: 'default', idField: 'id',
	readValidation: 'off', indexes: [], searchIndexes: [], relations: new Map(), hooks: {}, views: new Map(),
	policies: new Map(), scopes: new Map(), fieldCodecs: new Map(), datastore: { unindexed: ['body'] },
	fieldTypes: new Map([['price', 'number'], ['metrics.score', 'number'], ['prices', 'number'], ['items.qty', 'number'],
		['label', 'string']]) };

type ValueProto = Record<string, any>;
type Properties = Record<string, ValueProto>;
type Row = { key: any; properties: Properties; version: number };

const VALUE_TYPES = ['nullValue', 'booleanValue', 'integerValue', 'doubleValue', 'timestampValue', 'keyValue',
	'stringValue', 'blobValue', 'geoPointValue', 'entityValue', 'arrayValue'];

// The service returns every value with its oneof name, which the SDK decoder
// reads. It keeps a value's index exclusion but the decoder does not return it.
function storedValue(value: ValueProto): ValueProto {
	const valueType = VALUE_TYPES.find((type) => Object.hasOwn(value, type))!;
	const excluded = value.excludeFromIndexes === true ? { excludeFromIndexes: true } : {};
	if (valueType === 'arrayValue') {
		return { valueType, arrayValue: { values: value.arrayValue.values.map(storedValue) }, ...excluded };
	}
	if (valueType === 'entityValue') {
		return { valueType, entityValue: { properties: storedProperties(value.entityValue.properties) }, ...excluded };
	}
	return { valueType, [valueType]: value[valueType], ...excluded };
}

function storedProperties(properties: Properties): Properties {
	return Object.fromEntries(Object.entries(properties).map(([name, value]) => [name, storedValue(value)]));
}

const integer = (value: number | string): ValueProto => ({ valueType: 'integerValue', integerValue: String(value) });
const double = (value: number): ValueProto => ({ valueType: 'doubleValue', doubleValue: value });
const text = (value: string): ValueProto => ({ valueType: 'stringValue', stringValue: value });
const list = (...values: ValueProto[]): ValueProto => ({ valueType: 'arrayValue', arrayValue: { values } });
const embedded = (properties: Properties): ValueProto => ({ valueType: 'entityValue', entityValue: { properties } });
const aborted = () => Object.assign(new Error('ABORTED: transaction contention'), { code: 10 });
const unavailable = () => Object.assign(new Error('UNAVAILABLE: backend'), { code: 14 });

type Hooks = {
	// Runs before a transaction reads an entity, after the scan returned it.
	beforeTransactionRead?: (attempt: number) => void;
	// Runs before a transaction commits, after it read and buffered its write.
	beforeCommit?: (attempt: number) => void;
	// Runs when a transaction begins.
	run?: (attempt: number) => void;
};

// A key decoded from its proto holds a numeric ID as text, so compare keys by
// their namespace and typed path.
function identity(key: any) {
	const path: string[] = [];
	for (let part = key; part; part = part.parent) {
		path.unshift(`${part.kind}/${part.name === undefined ? `id:${part.id}` : `name:${part.name}`}`);
	}
	return JSON.stringify([key.namespace ?? null, ...path]);
}

// The service returns each key path element with its oneof name.
function storedKey(key: any) {
	const proto = sdkEntity.keyToKeyProto(key);
	for (const part of proto.path) part.idType = part.name === undefined ? 'id' : 'name';
	return proto;
}

// An SDK-shaped client over stored entity protos. Queries page by position
// with the SDK's real Query object, and a transaction buffers its write and
// aborts its commit when the entity changed after the transaction read it.
function storedClient(hooks: Hooks = {}) {
	const rows = new Map<string, Row>();
	const reads: unknown[] = [];
	const queries: Array<{ limit: number; start: string | null }> = [];
	const transactions: Array<{ events: string[]; options: unknown[]; written: any[] }> = [];
	const decode = (row: Row, wrapNumbers: unknown) => sdkEntity.formatArray(
		// The decoder annotates the protos it reads, so decode a copy.
		[{ entity: { key: storedKey(row.key), properties: structuredClone(row.properties) } }],
		wrapNumbers
	)[0];
	const put = ({ key, data, excludeFromIndexes }: any) => {
		const properties = storedProperties(sdkEntity.entityToEntityProto({ data, excludeFromIndexes }).properties);
		rows.set(identity(key), { key, properties, version: (rows.get(identity(key))?.version ?? 0) + 1 });
	};
	const save = async (entity: unknown) => { for (const item of Array.isArray(entity) ? entity : [entity]) put(item); };
	const get = async (key: any, options?: { wrapNumbers?: unknown }) => {
		reads.push(options);
		const row = rows.get(identity(key));
		return [row === undefined ? undefined : decode(row, options?.wrapNumbers)];
	};
	const runQuery = async (query: any, options?: { wrapNumbers?: unknown }) => {
		reads.push(options);
		queries.push({ limit: query.limitVal, start: query.startVal });
		const matching = [...rows.values()].filter((row) =>
			row.key.kind === query.kinds[0] && (row.key.namespace ?? null) === (query.namespace ?? null));
		const start = query.startVal ? Number(String(query.startVal).slice('cursor-'.length)) : 0;
		const page = matching.slice(start, query.limitVal > 0 ? start + query.limitVal : undefined);
		// Like the service, a page that fills its limit reports that more may follow.
		return [page.map((row) => decode(row, options?.wrapNumbers)), {
			moreResults: query.limitVal > 0 && page.length === query.limitVal ? 'MORE_RESULTS_AFTER_LIMIT' : 'NO_MORE_RESULTS',
			endCursor: `cursor-${start + page.length}`
		}];
	};
	let attempt = 0;
	const client = {
		KEY: Datastore.KEY,
		key: (input: any) => sdk.key(input),
		double: (value: number) => Datastore.double(value),
		createQuery: (...args: any[]) => (sdk.createQuery as any)(...args),
		get, runQuery,
		insert: save, update: save, upsert: save, save,
		delete: async (key: any) => { rows.delete(identity(key)); },
		transaction: () => {
			const current = ++attempt;
			const log = { events: [] as string[], options: [] as unknown[], written: [] as any[] };
			const seen = new Map<string, number | undefined>();
			transactions.push(log);
			return {
				run: async (options?: unknown) => { log.events.push('run'); log.options.push(options); hooks.run?.(current); },
				get: async (key: any, options?: { wrapNumbers?: unknown }) => {
					hooks.beforeTransactionRead?.(current);
					log.events.push('get');
					seen.set(identity(key), rows.get(identity(key))?.version);
					return get(key, options);
				},
				update: (entity: any) => { log.events.push('update'); log.written.push(entity); },
				commit: async (options?: unknown) => {
					log.options.push(options);
					hooks.beforeCommit?.(current);
					for (const entity of log.written) {
						if (rows.get(identity(entity.key))?.version !== seen.get(identity(entity.key))) {
							log.events.push('aborted');
							throw aborted();
						}
					}
					for (const entity of log.written) put(entity);
					log.events.push('commit');
				},
				rollback: async (options?: unknown) => { log.events.push('rollback'); log.options.push(options); }
			};
		}
	};
	const stored = () => Object.fromEntries([...rows].map(([id, row]) => [id, row.properties]));
	// Another writer's entity, given as the protos it stores.
	const raw = (key: any, properties: Properties) => {
		rows.set(identity(key), { key, properties: storedProperties(properties),
			version: (rows.get(identity(key))?.version ?? 0) + 1 });
	};
	return { client, rows, reads, queries, transactions, stored, raw };
}

type StoredClient = ReturnType<typeof storedClient>;

const row = (id: number, price: number, extra: Record<string, unknown> = {}) => ({ id, price, label: `row-${id}`,
	body: 'long text', count: 3, ratio: 0.5, big: 1e21, metrics: { score: 7, raw: 7 }, prices: [1, 2.5],
	items: [{ qty: 2, sku: 4 }, { qty: 0.5, sku: 5 }], ...extra });
// Typed numbers that the SDK already stores as doubles.
const fractional = { metrics: { score: 7.5, raw: 7 }, prices: [1.5, 2.5], items: [{ qty: 0.25, sku: 4 }] };
const mixedRows = [
	row(1, 10),
	row(2, 9.99, fractional),
	row(3, 9.5, { ...fractional, metrics: { score: 7, raw: 7 } }),
	row(4, 9.25, { ...fractional, prices: [1, 2.5] }),
	row(5, 11.5, { ...fractional, items: [{ qty: 2, sku: 4 }, { qty: 0.5, sku: 5 }] })
];

// Writes rows through the adapter, so they are stored exactly as it encodes them.
async function seed(target: StoredClient, rows: Array<Record<string, any>>, typedNumbers: 'sdk' | 'double' = 'sdk',
	namespace?: string) {
	const store = await createDatastoreStoreAdapter({ client: target.client, typedNumbers,
		...(namespace === undefined ? {} : { namespace }) });
	for (const data of rows) await store.create(meta, data.id, data);
	target.reads.length = 0;
	target.queries.length = 0;
}

const keyFor = (id: number, namespace?: string) => sdk.key({ path: [KIND, `number:${id}`], ...(namespace ? { namespace } : {}) });
const propertiesOf = (target: StoredClient, id: number, namespace?: string) =>
	target.rows.get(identity(keyFor(id, namespace)))!.properties;

const migrate = (target: StoredClient, options: Partial<DatastoreTypedNumberMigrationOptions> = {}) =>
	migrateDatastoreTypedNumbers({ client: target.client, model: meta, mode: 'apply', ...options });

function counts(report: DatastoreTypedNumberMigrationReport) {
	return { scanned: report.scanned, needsMigration: report.needsMigration, alreadyMigrated: report.alreadyMigrated,
		migrated: report.migrated, skipped: report.skipped, done: report.done };
}
const noSkips = { 'unsafe-integer': 0, conflict: 0, changed: 0 };

test('Datastore typed number migration dry run detects stored integers and changes nothing', async () => {
	const target = storedClient();
	await seed(target, mixedRows);
	const before = structuredClone(target.stored());
	assert.deepEqual(propertiesOf(target, 1).price, integer(10), 'the default encoding stores 10 as an integer');
	// A dry run needs neither transactions nor double().
	const readOnlyClient = { ...target.client, transaction: undefined, double: undefined };
	const report = await migrateDatastoreTypedNumbers({ client: readOnlyClient, model: meta, mode: 'dry-run' });
	assert.deepEqual(report, {
		kind: KIND,
		mode: 'dry-run',
		fields: ['price', 'metrics.score', 'prices', 'items.qty'],
		scanned: 5,
		pages: 1,
		needsMigration: 4,
		alreadyMigrated: 1,
		migrated: 0,
		skipped: noSkips,
		done: true
	});
	assert.ok(Object.isFrozen(report) && Object.isFrozen(report.skipped) && Object.isFrozen(report.fields));
	assert.deepEqual(target.stored(), before);
	assert.equal(target.transactions.length, 0);
	assert.ok(target.reads.length > 0);
	for (const options of target.reads) assert.deepEqual(options, { wrapNumbers: true });
	// The key symbol comes from the option, the client or the SDK.
	for (const options of [{ client: { ...readOnlyClient, KEY: undefined }, keySymbol: Datastore.KEY },
		{ client: { ...readOnlyClient, KEY: undefined } }]) {
		assert.deepEqual(await migrateDatastoreTypedNumbers({ model: meta, mode: 'dry-run', ...options }), report);
	}
	await assert.rejects(migrateDatastoreTypedNumbers({ client: readOnlyClient, model: meta, mode: 'dry-run',
		keySymbol: Symbol('another key') }), /entity\[0\] is missing SDK key metadata/);
});

test('Datastore typed number migration stores what a typedNumbers: "double" adapter writes', async () => {
	const target = storedClient();
	const expected = storedClient();
	await seed(target, mixedRows);
	await seed(expected, mixedRows, 'double');
	assert.notDeepEqual(target.stored(), expected.stored());

	const gax = { gaxOptions: { timeout: 1000 }, commitGaxOptions: { timeout: 2000 }, rollbackGaxOptions: { timeout: 3000 } };
	const report = await migrate(target, { transaction: gax });
	assert.deepEqual(counts(report), { scanned: 5, needsMigration: 4, alreadyMigrated: 1, migrated: 4, skipped: noSkips,
		done: true });
	assert.equal(report.mode, 'apply');
	assert.deepEqual(target.stored(), expected.stored());

	// Dotted paths, arrays on a path and arrays of embedded entities are doubles;
	// untyped siblings and the payload ID keep the SDK encoding.
	const first = propertiesOf(target, 1);
	assert.deepEqual(first.price, double(10));
	assert.deepEqual(first.metrics, embedded({ score: double(7), raw: integer(7) }));
	assert.deepEqual(first.prices, list(double(1), double(2.5)));
	assert.deepEqual(first.items, list(embedded({ qty: double(2), sku: integer(4) }), embedded({ qty: double(0.5), sku: integer(5) })));
	assert.deepEqual([first.id, first.count, first.ratio, first.big, first.label],
		[integer(1), integer(3), double(0.5), double(1e21), text('row-1')]);
	assert.deepEqual(first.body, { ...text('long text'), excludeFromIndexes: true }, 'the model index exclusion is written');
	assert.deepEqual(propertiesOf(target, 3).metrics, embedded({ score: double(7), raw: integer(7) }));
	assert.deepEqual(propertiesOf(target, 4).prices, list(double(1), double(2.5)));
	assert.deepEqual(propertiesOf(target, 5).items.arrayValue.values[0], embedded({ qty: double(2), sku: integer(4) }));

	// One transaction per entity that needed it, each rereading with wrapNumbers.
	assert.equal(target.transactions.length, 4);
	for (const transaction of target.transactions) {
		assert.deepEqual(transaction.events, ['run', 'get', 'update', 'commit']);
		const [runOptions, commitOptions] = transaction.options as any[];
		assert.deepEqual([runOptions.gaxOptions.timeout, commitOptions.timeout], [1000, 2000]);
		assert.deepEqual(transaction.written[0].excludeFromIndexes, ['body']);
	}
	for (const options of target.reads) assert.deepEqual(options, { wrapNumbers: true });

	// A second run, and a dry run, find nothing to do.
	const after = structuredClone(target.stored());
	for (const mode of ['apply', 'dry-run'] as const) {
		assert.deepEqual(counts(await migrate(target, { mode })), { scanned: 5, needsMigration: 0, alreadyMigrated: 5,
			migrated: 0, skipped: noSkips, done: true });
	}
	assert.equal(target.transactions.length, 4);
	assert.deepEqual(target.stored(), after);
});

test('Datastore typed number migration scans a kind in bounded, resumable calls', async () => {
	for (const total of [7, 6]) {
		const target = storedClient();
		const expected = storedClient();
		const rows = Array.from({ length: total }, (_, index) => row(index + 1, index % 3 === 1 ? 9.99 : 10 + index,
			index % 3 === 1 ? fractional : {}));
		await seed(target, rows);
		await seed(expected, rows, 'double');
		const reports: DatastoreTypedNumberMigrationReport[] = [];
		let cursor: string | undefined;
		do {
			const report = await migrate(target, { limit: 3, pageSize: 2, ...(cursor === undefined ? {} : { cursor }) });
			assert.ok(report.scanned <= 3);
			assert.equal(Object.hasOwn(report, 'cursor'), !report.done);
			reports.push(report);
			cursor = report.cursor;
		} while (cursor !== undefined);
		// The service reports that more may follow a page that fills its limit, so
		// a kind that ends on the limit takes one more, empty call.
		assert.deepEqual(reports.map((report) => report.scanned), total === 7 ? [3, 3, 1] : [3, 3, 0], `${total} rows`);
		assert.deepEqual(reports.map((report) => report.pages), [2, 2, 1]);
		assert.deepEqual(reports.map((report) => report.done), [false, false, true]);
		assert.equal(reports.reduce((sum, report) => sum + report.migrated, 0), rows.filter((data) => data.price !== 9.99).length);
		assert.deepEqual(target.queries.slice(0, 2), [{ limit: 2, start: null }, { limit: 1, start: 'cursor-2' }]);
		assert.deepEqual(target.stored(), expected.stored());
	}
});

test('Datastore typed number migration binds a resume cursor to its kind and namespace', async () => {
	const target = storedClient();
	await seed(target, [row(1, 10), row(2, 11), row(3, 12)]);
	await seed(target, [row(1, 10), row(2, 11)], 'sdk', 'tenant');
	const first = await migrate(target, { mode: 'dry-run', limit: 1 });
	assert.equal(first.done, false);
	const tenant = await migrate(target, { mode: 'dry-run', limit: 1, namespace: 'tenant' });
	assert.equal(tenant.namespace, 'tenant');
	assert.equal(Object.hasOwn(first, 'namespace'), false);
	const otherModel = { ...meta, name: 'another_kind' };
	for (const options of [
		{ cursor: first.cursor, namespace: 'tenant' },
		{ cursor: tenant.cursor },
		{ cursor: first.cursor, model: otherModel },
		{ cursor: 'cursor-1' },
		{ cursor: '' },
		{ cursor: Buffer.from('{"format":"other"}').toString('base64url') },
		{ cursor: 7 as unknown as string }
	]) {
		await assert.rejects(migrate(target, { mode: 'dry-run', ...options }), (error: unknown) => {
			assert.ok(error instanceof ActiveTsConfigurationError);
			assert.match(error.message, /options\.cursor must be the cursor of an earlier report/);
			return true;
		});
	}
	// Only the selected namespace is scanned and rewritten.
	const before = structuredClone(propertiesOf(target, 1));
	assert.deepEqual(counts(await migrate(target, { namespace: 'tenant' })),
		{ scanned: 2, needsMigration: 2, alreadyMigrated: 0, migrated: 2, skipped: noSkips, done: true });
	assert.deepEqual(propertiesOf(target, 1, 'tenant').price, double(10));
	assert.deepEqual(propertiesOf(target, 1), before);
	// A client bound to a namespace selects it by default.
	const bound = { ...target.client, namespace: 'tenant' };
	const boundReport = await migrateDatastoreTypedNumbers({ client: bound, model: meta, mode: 'dry-run' });
	assert.deepEqual([boundReport.namespace, boundReport.scanned, boundReport.alreadyMigrated], ['tenant', 2, 2]);
});

test('Datastore typed number migration keeps every other value in its stored type', async () => {
	const target = storedClient();
	// Another writer's entity under an ancestor key: integer-valued doubles,
	// integers outside the safe range and nested values at untyped paths.
	const key = sdk.key({ path: ['legacy_parent', 7, KIND, 41] });
	const untyped: Properties = {
		id: integer(41),
		count: integer(7),
		wide: integer('9223372036854775807'),
		narrow: integer('-9223372036854775808'),
		ratioTen: double(10),
		exponent: double(1e21),
		negativeZero: double(-0),
		infinity: double(Infinity),
		label: text('legacy'),
		nested: embedded({ values: list(integer('9007199254740993'), double(3), embedded({ deep: double(4), deepInteger: integer(4) })) }),
		// An untyped property that only looks like a typed path.
		metricsCopy: embedded({ score: integer(5) })
	};
	target.raw(key, {
		...untyped,
		price: integer(10),
		metrics: embedded({ score: integer(-9007199254740991), raw: integer(7) }),
		// An integer-valued double is already migrated; the integers beside it are not.
		prices: list(integer(1), double(3), integer(9007199254740991)),
		items: list(embedded({ qty: integer(2), sku: integer(4) }), embedded({ sku: integer(5) }))
	});
	assert.deepEqual(counts(await migrate(target)), { scanned: 1, needsMigration: 1, alreadyMigrated: 0, migrated: 1,
		skipped: noSkips, done: true });
	const migrated = target.rows.get(identity(key))!.properties;
	assert.equal(Object.is(migrated.negativeZero.doubleValue, -0), true);
	assert.deepEqual(migrated, {
		...untyped,
		price: double(10),
		metrics: embedded({ score: double(-9007199254740991), raw: integer(7) }),
		prices: list(double(1), double(3), double(9007199254740991)),
		items: list(embedded({ qty: double(2), sku: integer(4) }), embedded({ sku: integer(5) }))
	});
	assert.deepEqual([...target.rows.keys()], [identity(key)], 'the entity is rewritten under its own key');
});

test('Datastore typed number migration skips integers outside the safe-integer range unless told to round', async () => {
	const seedUnsafe = async () => {
		const target = storedClient();
		// 2 ** 53 + 1 has no exact double; 2 ** 60 has one but is outside the safe range.
		target.raw(keyFor(1), { id: integer(1), price: integer('9007199254740993'), label: text('inexact') });
		target.raw(keyFor(2), { id: integer(2), price: integer(5), metrics: embedded({ score: integer('1152921504606846976') }) });
		await seed(target, [row(3, 10)]);
		return target;
	};
	const expectedSkips = [
		{ reason: 'unsafe-integer', key: { path: [{ kind: KIND, storage: 'name', value: 'number:1' }] }, field: 'price',
			value: '9007199254740993' },
		{ reason: 'unsafe-integer', key: { path: [{ kind: KIND, storage: 'name', value: 'number:2' }] },
			field: 'metrics.score', value: '1152921504606846976' }
	];
	for (const mode of ['dry-run', 'apply'] as const) {
		const target = await seedUnsafe();
		const before = structuredClone(target.stored());
		const skips: DatastoreTypedNumberMigrationSkip[] = [];
		const report = await migrate(target, { mode, onSkip: (skip) => { skips.push(skip); } });
		assert.deepEqual(counts(report), { scanned: 3, needsMigration: 1, alreadyMigrated: 0, migrated: mode === 'apply' ? 1 : 0,
			skipped: { ...noSkips, 'unsafe-integer': 2 }, done: true });
		assert.deepEqual(skips, expectedSkips);
		// A skipped entity is left whole: its safe integer price stays an integer.
		assert.deepEqual(propertiesOf(target, 1), before[identity(keyFor(1))]);
		assert.deepEqual(propertiesOf(target, 2), before[identity(keyFor(2))]);
		assert.deepEqual(propertiesOf(target, 3).price, mode === 'apply' ? double(10) : integer(10));
	}

	const rounded = await seedUnsafe();
	const skips: DatastoreTypedNumberMigrationSkip[] = [];
	assert.deepEqual(counts(await migrate(rounded, { unsafeIntegers: 'round', onSkip: (skip) => { skips.push(skip); } })),
		{ scanned: 3, needsMigration: 3, alreadyMigrated: 0, migrated: 3, skipped: noSkips, done: true });
	assert.deepEqual(skips, []);
	assert.deepEqual(propertiesOf(rounded, 1).price, double(9007199254740992), 'rounded to the nearest double');
	assert.deepEqual(propertiesOf(rounded, 2), { id: integer(2), price: double(5),
		metrics: embedded({ score: double(2 ** 60) }) });
});

test('Datastore typed number migration writes the entity its transaction read, not the scanned copy', async () => {
	// Another writer updates the entity after the scan returned it.
	const changed: StoredClient = storedClient({ beforeTransactionRead: () => {
		if (changed.transactions.length === 1 && changed.transactions[0].events.length === 1) {
			changed.raw(keyFor(1), { ...propertiesOf(changed, 1), price: integer(12), label: text('updated') });
		}
	} });
	await seed(changed, [row(1, 10)]);
	assert.deepEqual(counts(await migrate(changed)), { scanned: 1, needsMigration: 1, alreadyMigrated: 0, migrated: 1,
		skipped: noSkips, done: true });
	assert.deepEqual([propertiesOf(changed, 1).price, propertiesOf(changed, 1).label], [double(12), text('updated')]);

	// The entity was converted or deleted in the meantime: nothing is written.
	for (const [name, change] of [
		['converted', (target: StoredClient) => target.raw(keyFor(1), { ...propertiesOf(target, 1), price: double(10),
			metrics: embedded({ score: double(7), raw: integer(7) }), prices: list(double(1), double(2.5)),
			items: list(embedded({ qty: double(2), sku: integer(4) })) })],
		['deleted', (target: StoredClient) => { target.rows.delete(identity(keyFor(1))); }],
		['made unsafe', (target: StoredClient) => target.raw(keyFor(1), { id: integer(1), price: integer('9007199254740993') })]
	] as const) {
		const target: StoredClient = storedClient({ beforeTransactionRead: () => change(target) });
		await seed(target, [row(1, 10), row(2, 11)]);
		const skips: DatastoreTypedNumberMigrationSkip[] = [];
		const report = await migrate(target, { onSkip: (skip) => { skips.push(skip); },
			transaction: { rollbackGaxOptions: { timeout: 3000 } } });
		assert.deepEqual(counts(report), { scanned: 2, needsMigration: 2, alreadyMigrated: 0, migrated: 1,
			skipped: { ...noSkips, changed: 1 }, done: true }, name);
		assert.equal((target.transactions[0].options[1] as { timeout?: number }).timeout, 3000);
		assert.deepEqual(skips, [{ reason: 'changed', key: { path: [{ kind: KIND, storage: 'name', value: 'number:1' }] } }]);
		assert.deepEqual(target.transactions[0].events, ['run', 'get', 'rollback'], name);
		assert.deepEqual(propertiesOf(target, 2).price, double(11), name);
	}
});

test('Datastore typed number migration never overwrites a write that lands during its transaction', async () => {
	// The entity changes after the transactional read: the commit aborts and the
	// next attempt reads the new entity.
	const raced: StoredClient = storedClient({ beforeCommit: (attempt) => {
		if (attempt === 1) raced.raw(keyFor(1), { ...propertiesOf(raced, 1), price: integer(13), label: text('raced') });
	} });
	await seed(raced, [row(1, 10)]);
	assert.deepEqual(counts(await migrate(raced)), { scanned: 1, needsMigration: 1, alreadyMigrated: 0, migrated: 1,
		skipped: noSkips, done: true });
	assert.deepEqual(raced.transactions.map((transaction) => transaction.events),
		[['run', 'get', 'update', 'aborted'], ['run', 'get', 'update', 'commit']]);
	assert.deepEqual([propertiesOf(raced, 1).price, propertiesOf(raced, 1).label], [double(13), text('raced')]);

	// An entity that keeps conflicting is reported and left for the next run.
	const contended = storedClient({ beforeCommit: () => { throw aborted(); } });
	await seed(contended, [row(1, 10)]);
	const before = structuredClone(contended.stored());
	const skips: DatastoreTypedNumberMigrationSkip[] = [];
	assert.deepEqual(counts(await migrate(contended, { onSkip: (skip) => { skips.push(skip); } })),
		{ scanned: 1, needsMigration: 1, alreadyMigrated: 0, migrated: 0, skipped: { ...noSkips, conflict: 1 }, done: true });
	assert.deepEqual(skips.map((skip) => skip.reason), ['conflict']);
	assert.equal(contended.transactions.length, 3);
	assert.deepEqual(contended.stored(), before);

	// A transaction aborted before its commit is rolled back and retried too.
	const lockContention = storedClient({ beforeTransactionRead: (attempt) => { if (attempt === 1) throw aborted(); } });
	await seed(lockContention, [row(1, 10)]);
	assert.equal((await migrate(lockContention)).migrated, 1);
	assert.deepEqual(lockContention.transactions.map((transaction) => transaction.events),
		[['run', 'rollback'], ['run', 'get', 'update', 'commit']]);
});

test('Datastore typed number migration reports its progress when it stops after a rewrite committed', async () => {
	let failing = true;
	const target = storedClient({ beforeCommit: (attempt) => { if (failing && attempt === 2) throw unavailable(); } });
	const expected = storedClient();
	const rows = [row(1, 10), row(2, 11), row(3, 12)];
	await seed(target, rows);
	await seed(expected, rows, 'double');
	let progress: DatastoreTypedNumberMigrationReport | undefined;
	await assert.rejects(migrate(target, { pageSize: 1 }), (error: unknown) => {
		assert.ok(error instanceof ActiveTsCommittedTransactionError);
		assert.match(error.message,
			/stopped at a commit with an indeterminate outcome of entity \{"path":\[\{"kind":"typed_number_migration","storage":"name","value":"number:2"\}\]\} after 1 rewrite\(s\) committed.*UNAVAILABLE/);
		assert.equal((error.cause as { code?: number }).code, 14);
		progress = error.result as DatastoreTypedNumberMigrationReport;
		return true;
	});
	assert.deepEqual(counts(progress!), { scanned: 2, needsMigration: 2, alreadyMigrated: 0, migrated: 1, skipped: noSkips,
		done: false });
	// The failed commit is not rolled back a second time; the SDK does that.
	assert.deepEqual(target.transactions[1].events, ['run', 'get', 'update']);
	// The reported cursor rescans the page that failed.
	failing = false;
	assert.deepEqual(counts(await migrate(target, { pageSize: 1, cursor: progress!.cursor })),
		{ scanned: 2, needsMigration: 2, alreadyMigrated: 0, migrated: 2, skipped: noSkips, done: true });
	assert.deepEqual(target.stored(), expected.stored());

	// Any later failure carries the progress too, not only a failed commit.
	const laterRun = storedClient({ run: (attempt) => { if (attempt === 3) throw unavailable(); } });
	await seed(laterRun, rows);
	await assert.rejects(migrate(laterRun), (error: unknown) => {
		assert.ok(error instanceof ActiveTsCommittedTransactionError);
		assert.match(error.message, /stopped at a rewrite of entity .*"number:3".* after 2 rewrite\(s\) committed.*UNAVAILABLE/);
		const result = error.result as DatastoreTypedNumberMigrationReport;
		assert.deepEqual(counts(result), { scanned: 3, needsMigration: 3, alreadyMigrated: 0, migrated: 2, skipped: noSkips,
			done: false });
		assert.equal(Object.hasOwn(result, 'cursor'), false, 'the first page has no cursor to resume from');
		return true;
	});

	// A failure on one entity names it by its key.
	const malformed = storedClient();
	await seed(malformed, rows);
	const malformedRead = { ...malformed.client, transaction: () => ({ ...malformed.client.transaction(), get: async () => [7] }) };
	await assert.rejects(migrateDatastoreTypedNumbers({ client: malformedRead, model: meta, mode: 'apply' }), (error: unknown) => {
		assert.ok(error instanceof ActiveTsValidationError);
		assert.match(error.message,
			/entity \{"path":\[\{"kind":"typed_number_migration","storage":"name","value":"number:1"\}\]\} transaction read result\[0\] must be an entity object/);
		return true;
	});
	assert.deepEqual(malformed.transactions[0].events, ['run', 'rollback']);

	// A failure before anything committed is the original error.
	const down = storedClient({ run: () => { throw unavailable(); } });
	await seed(down, rows);
	await assert.rejects(migrate(down), (error: unknown) => (error as { code?: number }).code === 14 &&
		!(error instanceof ActiveTsCommittedTransactionError));
	assert.deepEqual(down.transactions[0].events, ['run']);
	const readFails = storedClient({ beforeTransactionRead: () => { throw unavailable(); } });
	await seed(readFails, rows);
	await assert.rejects(migrate(readFails), (error: unknown) => (error as { code?: number }).code === 14);
	assert.deepEqual(readFails.transactions[0].events, ['run', 'rollback']);
});

test('Datastore typed number migration ends on the emulator\'s repeated terminal cursor', async () => {
	const target = storedClient();
	const rows = [row(1, 10), row(2, 11), row(3, 9.99, fractional)];
	await seed(target, rows);
	// The emulators answer a query at the end of a kind with an empty page that
	// still reports more results at the cursor it started from.
	const emulator = { ...target.client, runQuery: async (query: any, options: any) => {
		const [entities, info] = await target.client.runQuery(query, options);
		return [entities, { ...info, moreResults: 'MORE_RESULTS_AFTER_LIMIT' }];
	} };
	const run = (options: Partial<DatastoreTypedNumberMigrationOptions>) =>
		migrateDatastoreTypedNumbers({ client: emulator, model: meta, mode: 'apply', ...options });
	const whole = await run({ pageSize: 2 });
	assert.deepEqual(counts(whole), { scanned: 3, needsMigration: 2, alreadyMigrated: 1, migrated: 2, skipped: noSkips,
		done: true });
	assert.equal(whole.pages, 3);
	const bounded = await run({ limit: 3, mode: 'dry-run' });
	assert.deepEqual([bounded.scanned, bounded.done], [3, false]);
	const end = await run({ limit: 3, mode: 'dry-run', cursor: bounded.cursor });
	assert.deepEqual([end.scanned, end.pages, end.done, Object.hasOwn(end, 'cursor')], [0, 1, true, false]);
});

test('Datastore typed number migration rejects malformed SDK query results', async () => {
	const target = storedClient();
	await seed(target, [row(1, 10), row(2, 11)]);
	const before = structuredClone(target.stored());
	const page = async (query: any): Promise<any[]> => (await target.client.runQuery(query, { wrapNumbers: true }))[0] as any[];
	const more = { moreResults: 'MORE_RESULTS_AFTER_LIMIT', endCursor: 'cursor-0' };
	const cases: Array<[(query: any) => unknown, RegExp]> = [
		[() => undefined, /runQuery result must be an array/],
		[async (query) => [await page(query)], /runQuery result\[1\] is required/],
		[async (query) => [await page(query), undefined], /query info must be an object/],
		[async (query) => [await page(query), {}], /query info\.moreResults must be a string/],
		[async (query) => [await page(query), { moreResults: 'SKIPPED' }], /moreResults "SKIPPED" is not supported/],
		[async (query) => [await page(query), { moreResults: 'NOT_FINISHED' }], /endCursor must be a non-empty string/],
		// A page that makes no progress would otherwise be scanned forever.
		[async (query) => [await page(query), query.startVal ? more : { ...more, endCursor: 'cursor-0' }],
			/repeated non-empty page cursor/],
		[() => [[7], { moreResults: 'NO_MORE_RESULTS' }], /entity\[0\] must be an entity object/],
		[() => [[{ id: 1, price: 10 }], { moreResults: 'NO_MORE_RESULTS' }], /entity\[0\] is missing SDK key metadata/],
		[async (query) => [(await page(query)).map((entity: any) => ({ ...entity, [Datastore.KEY]: sdk.key(['another_kind', 1]) })),
			{ moreResults: 'NO_MORE_RESULTS' }], /SDK key leaf kind must be "typed_number_migration"/]
	];
	for (const [runQuery, message] of cases) {
		await assert.rejects(migrateDatastoreTypedNumbers({ client: { ...target.client, runQuery }, model: meta, mode: 'dry-run',
			pageSize: 1 }), (error: unknown) => {
			assert.ok(error instanceof ActiveTsValidationError, String(message));
			assert.match(error.message, message);
			return true;
		});
	}
	assert.deepEqual(target.stored(), before);
});

test('Datastore typed number migration validates its options and client', async () => {
	const target = storedClient();
	await seed(target, [row(1, 10)]);
	const before = structuredClone(target.stored());
	const base = { client: target.client, model: meta, mode: 'apply' as const };
	const untyped = { ...meta, fieldTypes: new Map([['label', 'string']]) };
	const cases: Array<[unknown, RegExp]> = [
		[undefined, /options must be a plain object/],
		[{ ...base, dryRun: true }, /options contains unknown field "dryRun"/],
		[{ ...base, client: undefined }, /options\.client must be an object/],
		[{ ...base, client: [] }, /options\.client must be an object/],
		[{ ...base, model: undefined }, /options\.model must be a resolved model metadata object/],
		[{ ...base, model: untyped }, /declares no fieldType\(path, 'number'\) field/],
		[{ client: target.client, model: meta }, /options\.mode must be "dry-run" or "apply"/],
		[{ ...base, mode: 'write' }, /options\.mode must be "dry-run" or "apply"/],
		[{ ...base, namespace: '' }, /options\.namespace must be a non-empty string/],
		[{ ...base, client: { ...target.client, namespace: '' } }, /client\.namespace must be a non-empty string/],
		[{ ...base, keySymbol: 'KEY' }, /options\.keySymbol must be a symbol/],
		[{ ...base, client: { ...target.client, KEY: 'KEY' } }, /client\.KEY must be a symbol/],
		[{ ...base, pageSize: 0 }, /options\.pageSize must be a positive safe integer/],
		[{ ...base, pageSize: 1.5 }, /options\.pageSize must be a positive safe integer/],
		[{ ...base, pageSize: 1001 }, /options\.pageSize must not exceed 1000/],
		[{ ...base, limit: 0 }, /options\.limit must be a positive safe integer/],
		[{ ...base, limit: '5' }, /options\.limit must be a positive safe integer/],
		[{ ...base, unsafeIntegers: 'convert' }, /options\.unsafeIntegers must be "skip" or "round"/],
		[{ ...base, onSkip: 'log' }, /options\.onSkip must be a function/],
		[{ ...base, transaction: { maxAttempts: 2 } }, /options\.transaction contains unknown field "maxAttempts"/],
		[{ ...base, transaction: { gaxOptions: 5 } }, /options\.transaction\.gaxOptions must be a plain object/],
		[{ ...base, client: { ...target.client, createQuery: undefined } }, /client\.createQuery must be a function/],
		[{ ...base, client: { ...target.client, transaction: undefined } }, /client\.transaction must be a function/],
		[{ ...base, client: { ...target.client, double: undefined } }, /client\.double must be a function/]
	];
	for (const [options, message] of cases) {
		await assert.rejects(migrateDatastoreTypedNumbers(options as DatastoreTypedNumberMigrationOptions), (error: unknown) => {
			assert.ok(error instanceof ActiveTsConfigurationError, String(message));
			assert.match(error.message, message);
			return true;
		});
	}
	assert.deepEqual(target.stored(), before);
	assert.equal(target.transactions.length, 0, 'an apply the client cannot perform fails before any read');
	assert.equal(target.reads.length, 0);
});
