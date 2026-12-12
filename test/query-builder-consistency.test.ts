import test from 'node:test';
import assert from 'node:assert/strict';
import { createActiveTs, MemoryStoreAdapter, Model, defineModel } from '../src/index.js';

type Row = { id: number; n: number };

test('a rejected whereAny does not leave the first valid branch on the builder', async () => {
	class Record extends Model<Row> {}
	defineModel<Row>('query_branches').attach(Record);
	const store = new MemoryStoreAdapter();
	const Bound = Record.use(createActiveTs({ stores: { default: store } }));
	await store.seed('query_branches', [{ id: 1, n: 5 }]);
	const query = Bound.query().where('n', 5);
	assert.throws(() => query.whereAny({ id: 2 }, {}), /at least one where condition/);
	assert.equal(await query.count(), 1);
});
