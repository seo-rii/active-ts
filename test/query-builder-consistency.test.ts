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

test('changing a plan from OR to a single filter retains global constraints', async () => {
	class Record extends Model<Row> {}
	defineModel<Row>('query_scopes').scope('five', () => ({ n: 5 })).hooks({
		beforeQuery({ plan }) { plan!.where = []; plan!.or = []; },
		beforeAggregate({ plan }) { plan!.where = []; plan!.or = []; }
	}).attach(Record);
	const store = new MemoryStoreAdapter();
	const Bound = Record.use(createActiveTs({ stores: { default: store } }));
	await store.seed('query_scopes', [{ id: 1, n: 5 }, { id: 2, n: 6 }]);
	for (const query of [Bound.query().scope('five'), Bound.query().scope('five').whereAny({ id: 1 }, { id: 2 })]) {
		assert.equal((await query.load()).list.length, 1);
		assert.equal(await query.count(), 1);
	}
});

test('scalar aggregate helpers cannot silently replace a missing alias with zero or undefined', async () => {
	class Record extends Model<Row> {}
	defineModel<Row>('query_aliases').hooks({
		beforeAggregate({ plan }) {
			if (plan && 'aggregates' in plan) plan.aggregates[0].as = 'other';
		}
	}).attach(Record);
	const store = new MemoryStoreAdapter();
	const Bound = Record.use(createActiveTs({ stores: { default: store } }));
	await store.seed('query_aliases', [{ id: 1, n: 5 }]);
	const query = Bound.query();
	for (const run of [() => query.count(), () => query.sum('n'), () => query.avg('n'),
		() => query.min('n'), () => query.max('n')]) {
		await assert.rejects(run, /aggregate alias/);
	}
});

test('rebinding preserves a subclass and resolves its original metadata in the new context', async () => {
	class Record extends Model<Row> {}
	defineModel<Row>('derived_context').attach(Record);
	const store = new MemoryStoreAdapter();
	const first = createActiveTs({ stores: { default: new MemoryStoreAdapter() } });
	const second = createActiveTs({ stores: { default: store } });
	class Derived extends Record.use(first) {
		static banner = 'derived';
		value() { return this.data.n; }
	}
	const Rebound = Derived.use(second).use(second);
	assert.equal(Rebound.banner, 'derived');
	await store.seed('derived_context', [{ id: 1, n: 5 }]);
	const row = await Rebound.find(1).load();
	assert.ok(row instanceof Derived);
	assert.equal(row.value(), 5);
});
