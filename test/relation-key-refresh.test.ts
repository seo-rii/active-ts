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

for (const full of [false, true]) {
	test(`a lazy relation retains the join selected by beforeRelationLoad (full=${full})`, async () => {
		class Parent extends Model<ParentData> {}
		class Kid extends Model<ChildData> {}
		let joins = 0;
		defineModel<ParentData>('hook_parent')
			.ref('kid', () => Kid, { localKey: 'kidId', foreignKey: 'id' })
			.hooks({
				beforeRelationLoad({ target }) {
					if (++joins === 1) (target as Parent).data.kidId = 3;
				}
			})
			.attach(Parent);
		defineModel<ChildData>('hook_kid').attach(Kid);
		const store = new MemoryStoreAdapter();
		const context = createActiveTs({ stores: { default: store }, lazyWarnings: false });
		await store.seed('hook_kid', [{ id: 2, parentId: 1 }, { id: 3, parentId: 1 }]);
		for (const restoreOriginalKey of [true, false]) {
			joins = 0;
			const parent = new Parent({ id: 1, kidId: 2 }, context);
			const ref = parent.ref<Kid>('kid');
			const first = await ref.load({ full });
			assert.ok(first instanceof Kid);
			assert.equal(first.id, 3);
			if (restoreOriginalKey) {
				parent.data.kidId = 2;
				const second = await ref.load({ full });
				assert.ok(second instanceof Kid);
				assert.equal(second.id, 2);
				assert.equal(joins, 2);
			} else {
				assert.equal(await ref.load({ full }), first);
				assert.equal(joins, 1);
			}
		}
	});
}

test('an older pending relation hook cannot relabel a newer full load', async () => {
	class Parent extends Model<ParentData> {}
	class Kid extends Model<ChildData> {}
	let entered!: () => void;
	let release!: () => void;
	const started = new Promise<void>(resolve => { entered = resolve; });
	const gate = new Promise<void>(resolve => { release = resolve; });
	let calls = 0;
	defineModel<ParentData>('pending_parent')
		.ref('kid', () => Kid, { localKey: 'kidId', foreignKey: 'id' })
		.hooks({
			async beforeRelationLoad() {
				if (++calls !== 1) return;
				entered();
				await gate;
			}
		})
		.attach(Parent);
	defineModel<ChildData>('pending_kid').attach(Kid);
	const store = new MemoryStoreAdapter();
	const context = createActiveTs({ stores: { default: store }, lazyWarnings: false });
	await store.seed('pending_kid', [{ id: 2, parentId: 1 }, { id: 3, parentId: 1 }]);
	const parent = new Parent({ id: 1, kidId: 2 }, context);
	const ref = parent.ref<Kid>('kid');
	const pending = ref.load();
	await started;
	parent.data.kidId = 3;
	const current = await ref.load({ full: true });
	assert.ok(current instanceof Kid);
	assert.equal(current.id, 3);
	parent.data.kidId = 2;
	release();
	const earlier = await pending;
	assert.ok(earlier instanceof Kid);
	assert.equal(earlier.id, 2);
	const next = await ref.load({ full: true });
	assert.ok(next instanceof Kid);
	assert.equal(next.id, 2);
	assert.equal(calls, 3);
});
