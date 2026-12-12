// Runs in the strict, packed consumer after its optional-peer-free checks.
import assert from 'node:assert/strict';
import { Datastore } from '@google-cloud/datastore';
import { createClient } from 'redis';
import typia from 'typia';
import { Model, createActiveTs, defineModel, fromTypia, type Validator } from 'active-ts';
import { createDatastoreStoreAdapter } from 'active-ts/adapters/store/datastore';
import { createRedisValkeyCacheAdapter } from 'active-ts/adapters/cache/redis-valkey';

type RowData = { id: number | string };
class Row extends Model<RowData> {}
defineModel<RowData>('records').id('id').validate(input => input as RowData).attach(Row);

// The SDK handles a deferred key in a second RPC. Replace the RPC only, so
// getMany must preserve numeric and named IDs through real key conversion.
const client = new Datastore({ projectId: 'active-ts-peers', databaseId: 'fixture', apiEndpoint: 'localhost:1' });
type Key = { partitionId: { namespaceId: string }; path: [{ kind: string; id?: number; name?: string }] };
type Lookup = { method: string; reqOpts: { keys: Key[] } };
const batches: number[] = [];
Object.assign(client, {
	request_({ method, reqOpts: { keys } }: Lookup, reply: (error: null, result: unknown) => void) {
		assert.equal(method, 'lookup');
		batches.push(keys.length);
		const [key, ...deferred] = keys.map(({ partitionId, path: [part] }) => {
			assert.equal(partitionId.namespaceId, 'tenant');
			return { partitionId, path: [{ ...part, idType: part.id === undefined ? 'name' : 'id' }] };
		});
		const { id, name } = key.path[0];
		const value = id === undefined
			? { valueType: 'stringValue', stringValue: name }
			: { valueType: 'integerValue', integerValue: String(id) };
		reply(null, { found: [{ entity: { key, properties: { id: value } } }], missing: [], deferred });
	}
});
const store = await createDatastoreStoreAdapter({
	client, keySymbol: Datastore.KEY, namespace: 'tenant', keyEncoding: 'native'
});
const context = createActiveTs({ stores: { default: store } });
const rows = await store.getMany(context.meta(Row), [17, '17', 17]);
assert.deepEqual(batches, [2, 1]);
assert.deepEqual(rows.map(row => row?.id), [17, '17', 17]);

const redis = createClient();
const cache = await createRedisValkeyCacheAdapter({ client: redis });
assert.equal(typeof cache.setManyVersioned, 'function');
await cache.close?.();
assert.equal(redis.isOpen, false);

// Typecheck the documented factory without requiring a native compiler in
// the packed consumer. Applications invoke it through the typia transform.
assert.equal(typeof typia.plain.createAssertPrune, 'function');
const validator = (): Validator<RowData> => fromTypia(typia.plain.createAssertPrune<RowData>());
void validator;
