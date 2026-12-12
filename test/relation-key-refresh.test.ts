import test from 'node:test';
import assert from 'node:assert/strict';
import { createActiveTs, MemoryStoreAdapter, Model, defineModel } from '../src/index.js';

type ParentData = { id: number; kidId: number | null };
type ChildData = { id: number; parentId: number };

test('a primed relation follows edits by afterQuery and subsequent changes on the same handle', async () => {
	class Parent extends Model<ParentData> {}
	class Kid extends Model<ChildData> {}
	defineModel<ParentData>('relation_key_parent')
		.ref('kid', () => Kid, { localKey: 'kidId', foreignKey: 'id' })
		.hooks({ afterQuery({ result }) { result.list[0].data.kidId = 3; } })
		.attach(Parent);
	defineModel<ChildData>('relation_key_kid').attach(Kid);
	const store = new MemoryStoreAdapter();
	const context = createActiveTs({ stores: { default: store } });
	await store.seed('relation_key_parent', [{ id: 1, kidId: 2 }]);
	await store.seed('relation_key_kid', [{ id: 2, parentId: 1 }, { id: 3, parentId: 1 }]);
	const parent = await Parent.use(context).query().include('kid').first();
	assert.ok(parent);
	const handle = parent.ref<Kid>('kid');
	const first = await handle;
	assert.ok(first instanceof Kid);
	assert.equal(first.id, 3);
	assert.equal(await handle, first);
	parent.data.kidId = null;
	assert.equal(await handle, null);
	parent.data.kidId = 2;
	await parent.include('kid');
	const second = await handle.load({ full: true });
	assert.ok(second instanceof Kid);
	assert.equal(second.id, 2);
});

test('a transformed foreign key does not attach a child to the wrong lazy parent', async () => {
	class Parent extends Model<ParentData> {}
	class Kid extends Model<ChildData> {}
	defineModel<ParentData>('foreign_key_parent')
		.ref('kid', () => Kid, { localKey: 'id', foreignKey: 'parentId' })
		.attach(Parent);
	defineModel<ChildData>('foreign_key_kid')
		.hooks({ afterQuery({ result }) { result.list[0].data.parentId = 2; } })
		.attach(Kid);
	const store = new MemoryStoreAdapter();
	const context = createActiveTs({ stores: { default: store }, lazyWarnings: false });
	await store.seed('foreign_key_parent', [{ id: 1, kidId: 2 }]);
	await store.seed('foreign_key_kid', [{ id: 2, parentId: 1 }]);
	const parent = await Parent.use(context).find(1).load();
	assert.ok(parent);
	assert.equal(await parent.ref('kid'), null);
});
