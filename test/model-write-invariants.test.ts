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
