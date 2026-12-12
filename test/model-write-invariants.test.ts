import test from 'node:test';
import assert from 'node:assert/strict';
import { createActiveTs, defineModel, MemoryStoreAdapter, Model } from '../src/index.js';

type Row = { id: number; n: number; version?: number };

test('read validation cannot remove a numeric lock version', async () => {
	class RowModel extends Model<Row> {}
	defineModel<Row>('validator_versions')
		.validate((input) => { const { id, n } = input as Row; return { id, n }; })
		.readValidation('error')
		.attach(RowModel);
	const store = new MemoryStoreAdapter();
	const context = createActiveTs({ stores: { default: store } });
	const Bound = RowModel.use(context);
	await store.seed('validator_versions', [{ id: 1, n: 1, version: 0 }]);
	await assert.rejects(() => Bound.find(1).load(), /version/);
	await assert.rejects(() => Bound.query().first(), /version/);
	assert.deepEqual(store.dump('validator_versions'), [{ id: 1, n: 1, version: 0 }]);
});

test('afterRead cannot strip or rewrite a lock version in place on batched or fresh reads', async () => {
	for (const version of [undefined, 2]) {
		class RowModel extends Model<Row> {}
		defineModel<Row>('hook_versions').hooks({
			afterRead({ result }) {
				result[0].version = version;
			}
		}).attach(RowModel);
		const store = new MemoryStoreAdapter();
		const context = createActiveTs({ stores: { default: store } });
		await store.seed('hook_versions', [{ id: 1, n: 1, version: 1 }]);
		await assert.rejects(() => RowModel.use(context).find(1).load(), /afterRead.*version/);
		await assert.rejects(() => context.loadByIdFresh(RowModel, 1), /afterRead.*version/);
	}
});

test('a constructor cannot remove the stored version before super', async () => {
	class RowModel extends Model<Row> {
		constructor(data: Row, context?: any, options?: any) {
			delete data.version;
			super(data, context, options);
		}
	}
	defineModel<Row>('constructor_versions').attach(RowModel);
	const store = new MemoryStoreAdapter();
	const context = createActiveTs({ stores: { default: store } });
	await store.seed('constructor_versions', [{ id: 1, n: 1, version: 4 }]);
	await assert.rejects(() => RowModel.use(context).find(1).load(), /constructor.*version/);
});

test('create and bulk create both reject constructor edits before writing or emitting effects', async () => {
	class RowModel extends Model<Row> {
		constructor(data: Row, context?: any, options?: any) {
			super(data, context, options);
			this.data.n = -1;
		}
	}
	let effects = 0;
	defineModel<Row>('create_constructor').validate((input) => {
		const data = input as Row;
		if (data.n < 0) throw new Error('negative');
		return data;
	}).hooks({ afterCreate() { effects++; } }).attach(RowModel);
	const store = new MemoryStoreAdapter();
	const Bound = RowModel.use(createActiveTs({ stores: { default: store } }));
	await assert.rejects(() => Bound.create({ id: 1, n: 2 }), /before the store write/);
	await assert.rejects(() => Bound.createMany([{ id: 2, n: 2 }]), /before the store write/);
	assert.deepEqual(store.dump('create_constructor'), []);
	assert.equal(effects, 0);
});

test('the first version must be usable as an optimistic lock token across all create paths', async () => {
	class RowModel extends Model<Row> {}
	defineModel<Row>('initial_versions').fieldType('version', 'number').attach(RowModel);
	const store = new MemoryStoreAdapter();
	const Bound = RowModel.use(createActiveTs({ stores: { default: store } }));
	for (const version of [-1, 1.5, Number.MAX_SAFE_INTEGER + 1]) {
		const data = { id: 1, n: 1, version };
		await assert.rejects(() => Bound.create(data), /non-negative safe integer/);
		await assert.rejects(() => Bound.createMany([data]), /non-negative safe integer/);
		await assert.rejects(() => Bound.upsertMany([data]), /non-negative safe integer/);
	}
	assert.deepEqual(store.dump('initial_versions'), []);
	const row = await Bound.create({ id: 1, n: 1, version: 0 });
	await row.save();
	assert.equal(row.data.version, 1);
});

test('a validator can reject the next version before writing', async () => {
	class RowModel extends Model<Row> {}
	defineModel<Row>('version_limit').validate((input) => {
		const row = input as Row;
		if (row.version !== undefined && row.version > 1) throw new Error('version limit');
		return row;
	}).attach(RowModel);
	const store = new MemoryStoreAdapter();
	const Bound = RowModel.use(createActiveTs({ stores: { default: store } }));
	const row = await Bound.create({ id: 1, n: 1, version: 1 });
	row.data.n = 2;
	await assert.rejects(() => row.save(), /version limit/);
	assert.deepEqual(store.dump('version_limit'), [{ id: 1, n: 1, version: 1 }]);
});

test('a numeric optimistic version cannot double as the id', async () => {
	class RowModel extends Model<{ version: number }> {}
	defineModel<{ version: number }>('version_identity').id('version').attach(RowModel);
	const store = new MemoryStoreAdapter();
	const Bound = RowModel.use(createActiveTs({ stores: { default: store } }));
	await assert.rejects(() => Bound.create({ version: 1 }), /numeric version cannot also be/);
	assert.deepEqual(store.dump('version_identity'), []);
});
