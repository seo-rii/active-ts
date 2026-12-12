import test from 'node:test';
import assert from 'node:assert/strict';
import { createActiveTs, defineModel, MemoryStoreAdapter, Model } from '../src/index.js';

type Data = { id: number; name: string; tenant: number; n: number };
class User extends Model<Data> {
	label() { return this.data.name.toUpperCase(); }
}
defineModel<Data>('projection_users').scope('visible', () => ({ tenant: 1 })).attach(User);

test('select isolates prior aliases, scopes, OR conditions, pagination and subsequent edits', async () => {
	const store = new MemoryStoreAdapter();
	const Bound = User.use(createActiveTs({ stores: { default: store } }));
	await store.seed('projection_users', [
		{ id: 1, name: 'a', tenant: 1, n: 3 },
		{ id: 2, name: 'b', tenant: 1, n: 2 },
		{ id: 3, name: 'c', tenant: 2, n: 1 }
	]);
	const original = Bound.query().scope('visible').whereAny({ n: 1 }, { n: 2 }).orderBy('n').limit(1);
	const names = original.select('name');
	const numbers = names.select('n');
	original.where('id', 1);
	assert.equal(await original.first(), null);
	const byName = await names.first();
	assert.deepEqual(byName?.data, { id: 2, name: 'b' });
	assert.deepEqual((await numbers.first())?.data, { id: 2, n: 2 });
	assert.equal(await numbers.count(), 1);
});

test('select never changes a full builder into a partial builder through an alias', async () => {
	const store = new MemoryStoreAdapter();
	const Bound = User.use(createActiveTs({ stores: { default: store } }));
	await store.seed('projection_users', [{ id: 1, name: 'a', tenant: 1, n: 1 }]);
	const query = Bound.query();
	const ids = query.select('id');
	assert.deepEqual((await ids.first())?.data, { id: 1 });
	const user = await query.first();
	assert.ok(user);
	assert.equal(user.label(), 'A');
	await user.save();
});

async function projectedMethods() {
	const row = await User.query().select('id').first();
	if (!row) return;
	void row.id;
	// @ts-expect-error The method requires data that the projection omitted.
	row.label();
}
void projectedMethods;
