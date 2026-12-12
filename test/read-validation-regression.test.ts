import test from 'node:test';
import assert from 'node:assert/strict';
import { ACTIVE_TS_ENTITY_KEY, MemoryStoreAdapter, Model, createActiveTs, defineModel } from '../src/index.js';

type ReadValidationData = {
	id: number;
	name: string;
};

class WarnReadShapeRecord extends Model<ReadValidationData> {}
class ErrorReadShapeRecord extends Model<ReadValidationData> {}
class WarnReadIdentityRecord extends Model<ReadValidationData> {}
class ErrorReadIdentityRecord extends Model<ReadValidationData> {}
class SharedReadOutputRecord extends Model<ReadValidationData & { nested: { label: string }; tags: string[] }> {}

let sharedReadOutput: ReadValidationData & { nested: { label: string }; tags: string[] } = {
	id: 1,
	name: 'validated',
	nested: { label: 'original' },
	tags: ['one']
};

defineModel<ReadValidationData>('warn_read_shape_record')
	.id('id')
	.validate(() => null as any)
	.readValidation('warn')
	.attach(WarnReadShapeRecord);

defineModel<ReadValidationData>('error_read_shape_record')
	.id('id')
	.validate(() => null as any)
	.readValidation('error')
	.attach(ErrorReadShapeRecord);

defineModel<ReadValidationData>('warn_read_identity_record')
	.id('id')
	.validate((input) => ({ ...(input as ReadValidationData), id: 2 }))
	.readValidation('warn')
	.attach(WarnReadIdentityRecord);

defineModel<ReadValidationData>('error_read_identity_record')
	.id('id')
	.validate((input) => ({ ...(input as ReadValidationData), id: 2 }))
	.readValidation('error')
	.attach(ErrorReadIdentityRecord);

defineModel<ReadValidationData & { nested: { label: string }; tags: string[] }>('shared_read_output_record')
	.id('id')
	.validate(() => sharedReadOutput)
	.readValidation('error')
	.attach(SharedReadOutputRecord);

test('plain reads take one snapshot per boundary and isolate nested aliases', (t) => {
	class Record extends Model<ReadValidationData> {}
	defineModel('plain_read_snapshot').attach(Record);
	const context = createActiveTs({ stores: { default: new MemoryStoreAdapter() } });
	const meta = context.meta(Record);
	const nested = Object.freeze({ label: 'stored', omitted: undefined });
	const row = Object.freeze({ id: 1, name: 'stored', items: Object.freeze([nested, nested]) });
	const decode = t.mock.method(context, 'validateDecodedRead');
	const clone = t.mock.method(globalThis, 'structuredClone');
	const result = context.validateRead(meta, row);
	assert.equal(clone.mock.callCount(), 2);
	const intermediate = decode.mock.calls[0].arguments[1];
	assert.notEqual(intermediate.items[0], nested);
	assert.notEqual(result.items[0], intermediate.items[0]);
	assert.equal(result.items[0], result.items[1]);
	assert.deepEqual(result.items[0], { label: 'stored' });
	result.items[0].label = 'edited';
	assert.equal(intermediate.items[0].label, 'stored');
	assert.equal(nested.label, 'stored');
	assert.throws(() => context.validateRead(meta, { ...row, items: [undefined] }), /items\[0\]/);
});

test('decoded reads preserve and revalidate nested entity key metadata', () => {
	class Record extends Model<ReadValidationData> {}
	defineModel('read_snapshot_keys').attach(Record);
	const context = createActiveTs({ stores: { default: new MemoryStoreAdapter() } });
	const meta = context.meta(Record);
	const withKey = (value: unknown) => ({
		id: 1, name: 'stored', items: [Object.defineProperty({}, ACTIVE_TS_ENTITY_KEY, { value })]
	});
	const key = { path: ['Item', 1] };
	const result = context.validateDecodedRead(meta, withKey(key));
	const descriptor = Object.getOwnPropertyDescriptor(result.items[0], ACTIVE_TS_ENTITY_KEY);
	assert.equal(descriptor?.enumerable, false);
	assert.deepEqual(descriptor?.value, key);
	assert.notEqual(descriptor?.value.path, key.path);

	// The first structured clone turns a custom key into a plain object.
	class CustomKey { id = 1n; }
	assert.throws(() => context.validateDecodedRead(meta, withKey(new CustomKey())), /entity key metadata\.id/);
});

test('read codecs cannot retain aliases to the decoded validation input', (t) => {
	class Record extends Model<{ id: number; profile: { label: string } }> {}
	const profile = { label: 'decoded' };
	defineModel('read_codec_snapshot')
		.fieldCodec('profile', { name: 'profile', encode: (value) => JSON.stringify(value), decode: () => profile })
		.attach(Record);
	const context = createActiveTs({ stores: { default: new MemoryStoreAdapter() } });
	const decode = t.mock.method(context, 'validateDecodedRead');
	const result = context.validateRead(context.meta(Record), { id: 1, profile: 'stored' });
	const intermediate = decode.mock.calls[0].arguments[1];
	assert.notEqual(intermediate.profile, profile);
	profile.label = 'changed';
	assert.equal(intermediate.profile.label, 'decoded');
	assert.equal(result.profile.label, 'decoded');
});

test('warn read validation handles invalid validator return shapes like thrown failures', async () => {
	const store = new MemoryStoreAdapter();
	const context = createActiveTs({ stores: { default: store } });
	const Record = WarnReadShapeRecord.use(context) as unknown as typeof WarnReadShapeRecord;
	await store.seed('warn_read_shape_record', [{ id: 1, name: 'stored' }]);
	const warnings: string[] = [];
	const originalWarn = console.warn;
	console.warn = (message?: unknown) => warnings.push(String(message));
	try {
		const loaded = await Record.find(1).load();
		assert.deepEqual(loaded?.data, { id: 1, name: 'stored' });
		assert.match(warnings[0] ?? '', /Read validation failed for warn_read_shape_record/);
		assert.match(warnings[0] ?? '', /read data must be a plain object/);
	} finally {
		console.warn = originalWarn;
	}
});

test('error read validation wraps invalid validator return shapes', async () => {
	const store = new MemoryStoreAdapter();
	const context = createActiveTs({ stores: { default: store } });
	const Record = ErrorReadShapeRecord.use(context) as unknown as typeof ErrorReadShapeRecord;
	await store.seed('error_read_shape_record', [{ id: 1, name: 'stored' }]);

	await assert.rejects(
		() => Record.find(1).load(),
		/Read validation failed for error_read_shape_record: error_read_shape_record read data must be a plain object/
	);
});

test('warn read validation keeps decoded identity when validator changes ids', async () => {
	const store = new MemoryStoreAdapter();
	const context = createActiveTs({ stores: { default: store } });
	const Record = WarnReadIdentityRecord.use(context) as unknown as typeof WarnReadIdentityRecord;
	await store.seed('warn_read_identity_record', [{ id: 1, name: 'stored' }]);
	const warnings: string[] = [];
	const originalWarn = console.warn;
	console.warn = (message?: unknown) => warnings.push(String(message));
	try {
		const loaded = await Record.find(1).load();
		assert.deepEqual(loaded?.data, { id: 1, name: 'stored' });
		assert.equal(loaded?.id, 1);
		assert.match(warnings[0] ?? '', /read validator cannot change id field "id"/);
	} finally {
		console.warn = originalWarn;
	}
});

test('error read validation rejects validator id changes', async () => {
	const store = new MemoryStoreAdapter();
	const context = createActiveTs({ stores: { default: store } });
	const Record = ErrorReadIdentityRecord.use(context) as unknown as typeof ErrorReadIdentityRecord;
	await store.seed('error_read_identity_record', [{ id: 1, name: 'stored' }]);

	await assert.rejects(
		() => Record.find(1).load(),
		/Read validation failed for error_read_identity_record: error_read_identity_record read validator cannot change id field "id"/
	);
});

test('error read validation snapshots validator output before model instantiation', async () => {
	const store = new MemoryStoreAdapter();
	const context = createActiveTs({ stores: { default: store } });
	const Record = SharedReadOutputRecord.use(context) as unknown as typeof SharedReadOutputRecord;
	await store.seed('shared_read_output_record', [{ id: 1, name: 'stored' }]);
	sharedReadOutput = {
		id: 1,
		name: 'validated',
		nested: { label: 'original' },
		tags: ['one']
	};

	const first = await Record.find(1).load();
	assert.ok(first);
	assert.notEqual(first.data, sharedReadOutput);
	assert.notEqual(first.data.nested, sharedReadOutput.nested);
	assert.notEqual(first.data.tags, sharedReadOutput.tags);

	first.data.name = 'mutated instance';
	first.data.nested.label = 'mutated nested';
	first.data.tags.push('two');

	assert.deepEqual(sharedReadOutput, {
		id: 1,
		name: 'validated',
		nested: { label: 'original' },
		tags: ['one']
	});

	const second = await Record.find(1).load();
	assert.ok(second);
	assert.notEqual(second.data, first.data);
	assert.deepEqual(second.data, {
		id: 1,
		name: 'validated',
		nested: { label: 'original' },
		tags: ['one']
	});
});

test('in-place read validator id changes cannot return a different persisted row', async () => {
	class Record extends Model<ReadValidationData> {}
	defineModel<ReadValidationData>('in_place_read_identity')
		.validate((input) => { const data = input as ReadValidationData; data.id = 2; return data; })
		.readValidation('error').attach(Record);
	const store = new MemoryStoreAdapter();
	const context = createActiveTs({ stores: { default: store } });
	await store.seed('in_place_read_identity', [{ id: 1, name: 'one' }, { id: 2, name: 'two' }]);
	await assert.rejects(() => Record.use(context).find(1).load(), /read validator cannot change id/);
	assert.deepEqual(store.dump('in_place_read_identity'), [{ id: 1, name: 'one' }, { id: 2, name: 'two' }]);
});

test('warn read validation discards partial in-place changes when validation fails', () => {
	class Record extends Model<ReadValidationData & { nested: { label: string } }> {}
	defineModel('in_place_warn_read').validate((input) => {
		(input as any).nested.label = 'partial';
		throw new Error('invalid remaining field');
	}).readValidation('warn').attach(Record);
	const context = createActiveTs({ stores: { default: new MemoryStoreAdapter() } });
	const original = { id: 1, name: 'one', nested: { label: 'original' } };
	const warn = console.warn;
	console.warn = () => {};
	try {
		assert.deepEqual(context.validateRead(context.meta(Record), original), original);
	} finally { console.warn = warn; }
});

test('read validators cannot move a Datastore row to another ancestor', () => {
	class Record extends Model<{ id: number; tenant: string }> {}
	defineModel<{ id: number; tenant: string }>('read_ancestor_identity')
		.datastore({ ancestorFields: ['tenant'], ancestor: ({ data }) => ({ path: [{ kind: 'Tenant', id: data!.tenant }] }) })
		.validate((input) => { const data = input as { id: number; tenant: string }; data.tenant = 'other'; return data; })
		.readValidation('error').attach(Record);
	const context = createActiveTs({ stores: { default: new MemoryStoreAdapter() } });
	assert.throws(() => context.validateRead(context.meta(Record), { id: 1, tenant: 'original' }), /cannot change the Datastore ancestor/);
});
