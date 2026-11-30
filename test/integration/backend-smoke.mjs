import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { runPostgresOutcomeContract } from './postgres-outcome.mjs';
import { runPostgresConcurrencyContract } from './postgres-concurrency.mjs';
import { runPostgresSchemaContract } from './postgres-schema.mjs';
import { runMongoNumericFieldOrder } from './mongodb-numeric-fields.mjs';
import { runMongoAggregateParity, runFirestoreAggregateParity } from './aggregate-parity.mjs';
import { runDatastorePortableCursorSmoke } from './datastore-portable-cursors.mjs';
import { runStoreParityGate } from './store-parity-gate.mjs';
import { runSearchAdapterFuzz } from './search-fuzz.mjs';
import {
	StoreOutboxAdapter,
	createActiveTs,
	createOutboxPlugin,
	datastoreKey,
	datastoreReadOptions,
	datastoreSearchDocumentIdentity,
	defineModel,
	MemoryStoreAdapter,
	Model,
	runSearchSyncWorker
} from '../../build/src/index.js';
import {
	runCacheAdapterContract,
	runSearchAdapterContract,
	runStoreAdapterContract
} from '../../build/src/testing/index.js';
import { createRedisValkeyCacheAdapter } from '../../build/src/adapters/cache/redis-valkey.js';
import { createElasticsearchSearchAdapter } from '../../build/src/adapters/search/elasticsearch.js';
import { createMeilisearchSearchAdapter } from '../../build/src/adapters/search/meilisearch.js';
import { createOpenSearchSearchAdapter } from '../../build/src/adapters/search/opensearch.js';
import {
	applyDatastoreIdRepairManifest,
	createDatastoreIdRepairManifest,
	createDatastoreNamespaceStoreFactory,
	createDatastoreStoreAdapter,
	inventoryDatastoreIds,
	migrateDatastoreTypedNumbers
} from '../../build/src/adapters/store/datastore.js';
import { datastoreSearchScopeForStore } from '../../build/src/core/datastore-search-scope.js';
import { withDatastoreSearchNamespace } from '../../build/src/core/search-utils.js';
import { createFirestoreStoreAdapter } from '../../build/src/adapters/store/firestore.js';
import { createMongoStoreAdapter } from '../../build/src/adapters/store/mongodb.js';
import { createPostgresStoreAdapter } from '../../build/src/adapters/store/postgresql.js';
import { createSqliteStoreAdapter } from '../../build/src/adapters/store/sqlite.js';
import {
	markStoreTrustsDatastoreEntityKeyRows,
	storeTrustsDatastoreEntityKeyRows
} from '../../build/src/core/store-options.js';

const KNOWN_TARGETS = ['postgres', 'mongodb', 'redis', 'valkey', 'elasticsearch', 'meilisearch', 'opensearch', 'datastore', 'firestore', 'sqlite'];
const requestedTargets = (process.env.ACTIVE_TS_INTEGRATION_TARGETS ?? 'postgres,mongodb,redis,elasticsearch')
	.split(',')
	.map((item) => item.trim())
	.filter(Boolean);
const unknownTargets = requestedTargets.filter((target) => !KNOWN_TARGETS.includes(target));
assert.deepEqual(unknownTargets, [], `Unknown active-ts integration target(s): ${unknownTargets.join(', ')}`);
const targets = new Set(requestedTargets);

let ran = 0;
const ranTargets = [];
const googleProjectId = process.env.GOOGLE_CLOUD_PROJECT ?? process.env.GCLOUD_PROJECT ?? 'active-ts-emulator';
const allowRealGoogleBackendSmoke = process.env.ACTIVE_TS_ALLOW_REAL_GCP_BACKEND_SMOKE === 'true';
const allowedRealGoogleBackendProjects = new Set(
	(process.env.ACTIVE_TS_REAL_GCP_BACKEND_PROJECTS ?? '')
		.split(',')
		.map((item) => item.trim())
		.filter(Boolean)
);

// The Datastore SDK sends readTime with whole-second precision: it floors epoch
// milliseconds to seconds. A read time taken in the same second as a write can
// therefore select a snapshot from before that write. Wait until the next whole
// second has started and use that boundary, which is at or after every earlier
// write and is never in the future.
async function nextDatastoreReadTime() {
	const boundary = (Math.floor(Date.now() / 1000) + 1) * 1000;
	while (Date.now() <= boundary) {
		await new Promise((resolve) => setTimeout(resolve, boundary - Date.now() + 5));
	}
	return boundary;
}

function assertGoogleBackendSmokeSafety(target, emulatorEnvName) {
	if (process.env[emulatorEnvName]) return;
	if (!allowRealGoogleBackendSmoke) {
		throw new Error(
			`${target} backend smoke requires ${emulatorEnvName}. Set ACTIVE_TS_ALLOW_REAL_GCP_BACKEND_SMOKE=true and include the project in ACTIVE_TS_REAL_GCP_BACKEND_PROJECTS only when intentionally targeting real GCP backends.`
		);
	}
	if (!allowedRealGoogleBackendProjects.has(googleProjectId)) {
		throw new Error(
			`${target} backend smoke real GCP opt-in requires ACTIVE_TS_REAL_GCP_BACKEND_PROJECTS to include "${googleProjectId}".`
		);
	}
}

function isActiveTsExpectedError(error) {
	return typeof error?.constructor?.name === 'string' && error.constructor.name.startsWith('ActiveTs');
}

function formatSmokeValue(value) {
	if (value === undefined) return 'undefined';
	try {
		return JSON.stringify(value);
	} catch {
		return String(value);
	}
}

function summarizeSmokePlan(plan) {
	if (!plan || typeof plan !== 'object') return plan;
	return {
		where: plan.where,
		or: Array.isArray(plan.or) ? plan.or.length : plan.or,
		sort: plan.sort,
		limit: plan.limit,
		select: plan.select,
		aggregates: plan.aggregates,
		native: plan.native !== undefined,
		meta: plan.meta
	};
}

function rethrowWithBackendSmokeContext(error, context) {
	if (isActiveTsExpectedError(error)) throw error;
	const causeMessage = error instanceof Error ? error.message : String(error);
	const details = error && typeof error === 'object' && 'details' in error ? ` details=${formatSmokeValue(error.details)}` : '';
	const code = error && typeof error === 'object' && 'code' in error ? ` code=${formatSmokeValue(error.code)}` : '';
	throw new Error(`${context} failed:${code}${details} ${causeMessage}`, { cause: error });
}

function diagnosticStoreAdapter(adapter, label) {
	const wrap = (operation, fn, describe) => (...args) => {
		const modelName = args[0]?.name ?? 'unknown-model';
		const extra = describe ? ` ${describe(args)}` : '';
		const rethrow = (error) => {
			rethrowWithBackendSmokeContext(error, `${label} ${operation} ${modelName}${extra}`);
		};
		try {
			return fn(...args).catch(rethrow);
		} catch (error) {
			return Promise.reject(error).catch(rethrow);
		}
	};
	const wrapped = {
		...adapter,
		get: wrap('get', adapter.get, ([, id]) => `id=${formatSmokeValue(id)}`),
		getMany: wrap('getMany', adapter.getMany, ([, ids]) => `ids=${formatSmokeValue(ids)}`),
		query: wrap('query', adapter.query, ([, plan]) => `plan=${formatSmokeValue(summarizeSmokePlan(plan))}`),
		create: wrap('create', adapter.create, ([, id]) => `id=${formatSmokeValue(id)}`),
		update: wrap('update', adapter.update, ([, id]) => `id=${formatSmokeValue(id)}`),
		delete: wrap('delete', adapter.delete, ([, id]) => `id=${formatSmokeValue(id)}`)
	};
	if (adapter.aggregate) {
		wrapped.aggregate = wrap('aggregate', adapter.aggregate, ([, plan]) => `plan=${formatSmokeValue(summarizeSmokePlan(plan))}`);
	}
	if (adapter.transaction) {
		wrapped.transaction = (fn, options) =>
			adapter.transaction(
				typeof fn === 'function'
					? (tx) => fn(diagnosticStoreAdapter(tx, `${label} transaction`))
					: fn,
				options
			);
	}
	if (adapter.schema) {
		wrapped.schema = {
			...adapter.schema,
			plan: wrap('schema.plan', adapter.schema.plan, ([models]) => `models=${formatSmokeValue(models?.map?.((model) => model.name) ?? models)}`),
			apply: wrap('schema.apply', adapter.schema.apply, ([models, options]) => `models=${formatSmokeValue(models?.map?.((model) => model.name) ?? models)} options=${formatSmokeValue(options)}`)
		};
	}
	return storeTrustsDatastoreEntityKeyRows(adapter)
		? markStoreTrustsDatastoreEntityKeyRows(wrapped)
		: wrapped;
}

function quotePostgresSmokeIdentifier(value) {
	assert.match(value, /^[a-z][a-z0-9_-]*$/);
	assert.ok(Buffer.byteLength(value, 'utf8') <= 63, `PostgreSQL smoke identifier is too long: ${value}`);
	return `"${value}"`;
}

function assertNativeAlphaProbeResult(list) {
	assert.equal(list.length, 1);
	assert.equal(list[0].id, 1);
	assert.equal(list[0].name, 'alpha');
	assert.ok(list[0].score === 10 || list[0].score === 30, `unexpected native probe score ${list[0].score}`);
}

if (targets.has('sqlite')) {
	const adapter = await createSqliteStoreAdapter();
	try {
		await runStoreAdapterContract(adapter);
		ran++;
		ranTargets.push('sqlite');
	} finally {
		await adapter.close();
	}
}

if (targets.has('postgres')) {
	const { Pool } = await import('pg');
	const pool = new Pool({
		connectionString: process.env.POSTGRES_URL ?? 'postgres://postgres:postgres@127.0.0.1:5432/active_ts'
	});
	const postgresSchemaName = `active_ts_smoke_${randomUUID().replace(/-/g, '').slice(0, 12)}`;
	const postgresSchemaSql = quotePostgresSmokeIdentifier(postgresSchemaName);
	const nativeModelName = `integration_postgres_native_${randomUUID().replace(/-/g, '').slice(0, 12)}`;
	const nativeTableSql = `${postgresSchemaSql}.${quotePostgresSmokeIdentifier(nativeModelName)}`;
	let postgresSmokeError;
	let postgresCleanupError;
	let postgresSchemaCreated = false;
	try {
		await pool.query(`create schema ${postgresSchemaSql}`);
		postgresSchemaCreated = true;
		const adapter = await createPostgresStoreAdapter({ pool, schema: postgresSchemaName });
		await runStoreAdapterContract(adapter, {
			nativeProbe: async ({ adapter, model }) => {
				const tableSql = `${postgresSchemaSql}.${quotePostgresSmokeIdentifier(model.name)}`;
				const result = await adapter.query(model, {
					where: [],
					or: [],
					sort: [],
					include: [],
					native: {
						payload: {
							text: `select data from ${tableSql} where data->>'name' = $1`,
							values: ['alpha']
						}
					}
				});
				assertNativeAlphaProbeResult(result.list);
			}
		});
		class IntegrationPostgresNativeRecord extends Model {}
		defineModel({ name: nativeModelName })
			.id('id')
			.validate((input) => input)
			.attach(IntegrationPostgresNativeRecord);
		const context = createActiveTs({ stores: { default: adapter } });
		const meta = context.meta(IntegrationPostgresNativeRecord);
		await adapter.schema.apply([meta], { mode: 'safe' });
		const postgresOutboxModelName = `integration_postgres_outbox_${randomUUID().replace(/-/g, '').slice(0, 12)}`;
		const postgresRevisionModelName = `integration_postgres_revision_${randomUUID().replace(/-/g, '').slice(0, 12)}`;
		const postgresOutbox = new StoreOutboxAdapter({
			context,
			modelName: postgresOutboxModelName,
			revisionModelName: postgresRevisionModelName
		});
		const postgresOutboxPlan = await postgresOutbox.schemaPlan();
		assert.deepEqual(
			postgresOutboxPlan.changes
				.filter((change) => change.type === 'create-collection')
				.map((change) => change.target),
			[postgresOutboxModelName, postgresRevisionModelName]
		);
		await postgresOutbox.schemaApply({ mode: 'safe' });
		const provisionedOutboxTables = await pool.query(
			'select table_name from information_schema.tables where table_schema = $1 and table_name = any($2::text[])',
			[postgresSchemaName, [postgresOutboxModelName, postgresRevisionModelName]]
		);
		assert.equal(provisionedOutboxTables.rows.length, 2);
		assert.ok(provisionedOutboxTables.rows.some((row) => row.table_name === postgresOutboxModelName));
		assert.ok(provisionedOutboxTables.rows.some((row) => row.table_name === postgresRevisionModelName));
		await adapter.create(meta, 1, { id: 1, handle: 'native-one', score: 11 });
		const native = await adapter.query(meta, {
			where: [],
			or: [],
			sort: [],
			include: [],
			native: {
				payload: {
					text: `select data from ${nativeTableSql} where data->>'handle' = $1`,
					values: ['native-one']
				}
			}
		});
		assert.deepEqual(native.list, [{ id: 1, handle: 'native-one', score: 11 }]);
		await assert.rejects(
			() =>
				adapter.query(meta, {
					where: [{ field: 'handle', op: '=', value: 'native-one' }],
					or: [],
					sort: [],
					include: [],
					native: { payload: { text: `select data from ${nativeTableSql}` } }
				}),
			/PostgreSQL native SQL query payload cannot be combined with portable query clauses/
		);
		ran++;
		await runPostgresOutcomeContract({ pool, schema: postgresSchemaName });
		await runPostgresConcurrencyContract({ pool, schema: postgresSchemaName });
		await runPostgresSchemaContract({ pool, schema: postgresSchemaName });
		ranTargets.push('postgres');
	} catch (error) {
		postgresSmokeError = error;
	} finally {
		if (postgresSchemaCreated) {
			try {
				await pool.query(`drop schema if exists ${postgresSchemaSql} cascade`);
			} catch (error) {
				postgresCleanupError = error;
			}
		}
		try {
			await pool.end();
		} catch (error) {
			postgresCleanupError = postgresCleanupError === undefined
				? error
				: new AggregateError([postgresCleanupError, error], 'PostgreSQL backend smoke cleanup and pool shutdown failed.');
		}
	}
	if (postgresSmokeError && postgresCleanupError) {
		throw new AggregateError(
			[postgresSmokeError, postgresCleanupError],
			'PostgreSQL backend smoke failed and cleanup failed.'
		);
	}
	if (postgresSmokeError) throw postgresSmokeError;
	if (postgresCleanupError) throw postgresCleanupError;
}

if (targets.has('mongodb')) {
	const { MongoClient } = await import('mongodb');
	const client = new MongoClient(process.env.MONGODB_URL ?? 'mongodb://127.0.0.1:27017');
	const dbName = `active_ts_${randomUUID().replace(/-/g, '')}`;
	try {
		await client.connect();
		const cacheScope = `mongodb|db=${dbName}`;
		const adapter = await createMongoStoreAdapter({
			client,
			dbName,
			cacheScope,
			allowAggregateScanFallback: true
		});
		assert.equal(adapter.cacheScope, cacheScope);
		await runStoreAdapterContract(adapter, {
			nativeProbe: async ({ adapter, model }) => {
				const result = await adapter.query(model, {
					where: [],
					or: [],
					sort: [],
					include: [],
					native: {
						payload: async ({ collection }) => ({
							list: await collection
								.find({ name: 'alpha' }, { projection: { _id: 0, id: 1, name: 1, score: 1 } })
								.toArray()
						})
					}
				});
				assertNativeAlphaProbeResult(result.list);
			}
		});
		const nativeModelName = `integration_mongodb_native_${randomUUID().replace(/-/g, '').slice(0, 12)}`;
		class IntegrationMongoNativeRecord extends Model {}
		defineModel({ name: nativeModelName })
			.id('id')
			.validate((input) => input)
			.attach(IntegrationMongoNativeRecord);
		const context = createActiveTs({ stores: { default: adapter } });
		const meta = context.meta(IntegrationMongoNativeRecord);
		await runMongoAggregateParity({ adapter, meta });
		await runMongoNumericFieldOrder({ adapter, meta });
		try {
			await adapter.create(meta, 1, { id: 1, handle: 'native-one', score: 11 });
			const native = await adapter.query(meta, {
				where: [],
				or: [],
				sort: [],
				include: [],
				native: {
					payload: async ({ collection }) => ({
						list: await collection
							.find({ handle: 'native-one' }, { projection: { _id: 0, id: 1, handle: 1, score: 1 } })
							.toArray()
					})
				}
			});
			assert.deepEqual(native.list, [{ id: 1, handle: 'native-one', score: 11 }]);
		} finally {
			await adapter.delete(meta, 1).catch(() => undefined);
		}

		const bulkModelName = `integration_mongodb_bulk_${randomUUID().replace(/-/g, '').slice(0, 12)}`;
		let rejectDeleteHooks = false;
		class IntegrationMongoBulkRecord extends Model {}
		defineModel({ name: bulkModelName })
			.id('id')
			.validate((input) => input)
			.index('handle', { name: 'handle_unique', unique: true })
			.hooks({
				afterDelete: ({ id }) => {
					if (rejectDeleteHooks && id === 301) throw new Error('MongoDB deleteMany rollback probe');
				}
			})
			.attach(IntegrationMongoBulkRecord);
		const bulkContext = createActiveTs({ stores: { default: adapter } });
		const BulkRecord = IntegrationMongoBulkRecord.use(bulkContext);
		const bulkMeta = bulkContext.meta(IntegrationMongoBulkRecord);
		await adapter.schema.apply([bulkMeta], { mode: 'safe' });

		await BulkRecord.create({ id: 102, handle: 'create-blocker' });
		await assert.rejects(
			() => BulkRecord.createMany([
				{ id: 101, handle: 'create-first' },
				{ id: 102, handle: 'create-conflict' }
			]),
			/already exists/
		);
		assert.equal(await adapter.get(bulkMeta, 101), null);
		assert.equal((await adapter.get(bulkMeta, 102)).handle, 'create-blocker');

		await BulkRecord.create({ id: 201, handle: 'upsert-original' });
		await BulkRecord.create({ id: 202, handle: 'upsert-conflict' });
		await assert.rejects(
			() => BulkRecord.upsertMany([
				{ id: 201, handle: 'upsert-mutated' },
				{ id: 203, handle: 'upsert-conflict' }
			]),
			/already exists/
		);
		assert.equal((await adapter.get(bulkMeta, 201)).handle, 'upsert-original');
		assert.equal(await adapter.get(bulkMeta, 203), null);

		await BulkRecord.create({ id: 301, handle: 'delete-first' });
		await BulkRecord.create({ id: 302, handle: 'delete-second' });
		rejectDeleteHooks = true;
		await assert.rejects(
			() => BulkRecord.deleteMany([301, 302]),
			/MongoDB deleteMany rollback probe/
		);
		rejectDeleteHooks = false;
		assert.deepEqual(
			(await adapter.getMany(bulkMeta, [301, 302])).map((row) => row?.handle),
			['delete-first', 'delete-second']
		);
		ran++;
		ranTargets.push('mongodb');
	} finally {
		await client.db(dbName).dropDatabase().catch(() => undefined);
		await client.close();
	}
}

if (targets.has('redis')) {
	const { createClient } = await import('redis');
	const client = createClient({ url: process.env.REDIS_URL ?? 'redis://127.0.0.1:6379' });
	const prefix = `active-ts:${randomUUID()}:`;
	try {
		await client.connect();
		const cache = await createRedisValkeyCacheAdapter({ client, prefix });
		await runCacheAdapterContract(cache);
		ran++;
		ranTargets.push('redis');
	} finally {
		await client.quit().catch(() => undefined);
	}
}

if (targets.has('valkey')) {
	const { createClient } = await import('redis');
	const client = createClient({
		url: process.env.VALKEY_URL ?? 'redis://127.0.0.1:6380',
		socket: { reconnectStrategy: false, connectTimeout: 5_000 }
	});
	const prefix = `active-ts:valkey:${randomUUID()}:`;
	try {
		await client.connect();
		const serverInfo = await client.sendCommand(['INFO', 'server']);
		assert.equal(typeof serverInfo, 'string', 'Valkey INFO server must return text.');
		const serverName = /^server_name:([^\r\n]+)\r?$/m.exec(serverInfo)?.[1];
		assert.equal(serverName, 'valkey', 'The valkey integration target requires an actual Valkey server.');
		const serverVersion = /^valkey_version:([^\r\n]+)\r?$/m.exec(serverInfo)?.[1];
		assert.ok(serverVersion, 'The valkey integration target requires Valkey version information.');
		const cache = await createRedisValkeyCacheAdapter({ client, prefix });
		await runCacheAdapterContract(cache);
		const peerClient = client.duplicate();
		const probeKeys = ['version-invalidated', 'version-unconditional', 'version-ttl'];
		const [invalidatedKey, unconditionalKey, ttlKey] = probeKeys;
		try {
			await peerClient.connect();
			const peer = await createRedisValkeyCacheAdapter({ client: peerClient, prefix });
			for (const adapter of [cache, peer]) {
				for (const operation of ['getManyVersioned', 'setManyVersioned', 'invalidateMany']) {
					assert.equal(typeof adapter[operation], 'function', `Valkey cache must support ${operation}.`);
				}
			}
			await cache.setMany([[invalidatedKey, 'before invalidation'], [unconditionalKey, 'before replacement']]);
			const [beforeInvalidation, beforeReplacement] = await cache.getManyVersioned([invalidatedKey, unconditionalKey]);
			assert.deepEqual([beforeInvalidation.value, beforeReplacement.value], ['before invalidation', 'before replacement']);

			await peer.invalidateMany([invalidatedKey]);
			assert.deepEqual(await cache.setManyVersioned([[invalidatedKey, 'stale refill', beforeInvalidation.version]]), [false]);
			assert.deepEqual(await peer.getMany([invalidatedKey]), [undefined]);
			const [afterInvalidation] = await peer.getManyVersioned([invalidatedKey]);
			assert.notEqual(afterInvalidation.version, beforeInvalidation.version);
			assert.deepEqual(await cache.setManyVersioned([[invalidatedKey, 'fresh refill', afterInvalidation.version]]), [true]);
			assert.deepEqual(await peer.getMany([invalidatedKey]), ['fresh refill']);

			await peer.setMany([[unconditionalKey, 'unconditional replacement']]);
			const [afterReplacement] = await cache.getManyVersioned([unconditionalKey]);
			assert.notEqual(afterReplacement.version, beforeReplacement.version);
			assert.deepEqual(await cache.setManyVersioned([[unconditionalKey, 'stale overwrite', beforeReplacement.version]]), [false]);
			assert.deepEqual(await peer.getMany([unconditionalKey]), ['unconditional replacement']);

			const [emptyTtl] = await cache.getManyVersioned([ttlKey]);
			assert.equal(emptyTtl.value, undefined);
			assert.deepEqual(await cache.setManyVersioned([[ttlKey, 'temporary value', emptyTtl.version]], { ttl: 1 }), [true]);
			const [beforeExpiry] = await peer.getManyVersioned([ttlKey]);
			assert.equal(beforeExpiry.value, 'temporary value');
			await new Promise((resolve) => setTimeout(resolve, 1_100));
			assert.deepEqual(await cache.getMany([ttlKey]), [undefined]);
			// Do not read a new version first: the stale CAS must reject even when
			// the previous value and its version key have both expired in Valkey.
			assert.deepEqual(await peer.setManyVersioned([[ttlKey, 'expired refill', beforeExpiry.version]]), [false]);
			assert.deepEqual(await cache.getMany([ttlKey]), [undefined]);
			const [afterExpiry] = await cache.getManyVersioned([ttlKey]);
			assert.notEqual(afterExpiry.version, beforeExpiry.version);
			assert.deepEqual(await peer.setManyVersioned([[ttlKey, 'fresh after expiry', afterExpiry.version]]), [true]);
			assert.deepEqual(await cache.getMany([ttlKey]), ['fresh after expiry']);
		} finally {
			try {
				await cache.deleteMany(probeKeys);
			} finally {
				await peerClient.quit().catch(() => undefined);
			}
		}
		console.log(`Valkey ${serverVersion} cache contract passed: shared cache operations, cross-connection invalidation, versioned writes and TTL expiry.`);
		ran++;
		ranTargets.push('valkey');
	} finally {
		await client.quit().catch(() => undefined);
	}
}

if (targets.has('datastore')) {
	assertGoogleBackendSmokeSafety('Datastore', 'DATASTORE_EMULATOR_HOST');
	const { Datastore } = await import('@google-cloud/datastore');
	const namespace = `active_ts_${randomUUID().replace(/-/g, '')}`;
	const client = new Datastore({ projectId: googleProjectId });
	const namespaceStoreFactory = await createDatastoreNamespaceStoreFactory({
		datastoreOptions: { projectId: googleProjectId },
		cacheScopePrefix: `datastore|project=${googleProjectId}|database=-`,
		allowAggregateScanFallback: true,
		allowQueryScanFallback: true
	});
	const emptyNamespaceRejection = /namespace must be a non-empty string/;
	await assert.rejects(() => namespaceStoreFactory.forNamespace(''), emptyNamespaceRejection);
	await assert.rejects(
		() => createDatastoreStoreAdapter({ client, namespace: '' }),
		emptyNamespaceRejection
	);
	await assert.rejects(
		() => inventoryDatastoreIds({ client, kind: 'active_ts_empty_namespace_probe', namespace: '' }),
		emptyNamespaceRejection
	);
	assert.throws(
		() => datastoreKey('active_ts_empty_namespace_probe', 1, { namespace: '' }),
		emptyNamespaceRejection
	);
	const implicitDefaultStore = await namespaceStoreFactory.forNamespace();
	const explicitDefaultStore = await namespaceStoreFactory.forNamespace(undefined);
	assert.equal(implicitDefaultStore.datastoreNamespace, undefined);
	assert.equal(explicitDefaultStore.datastoreNamespace, undefined);
	assert.equal(implicitDefaultStore.datastoreProjectId, googleProjectId);
	assert.equal(explicitDefaultStore.datastoreProjectId, googleProjectId);
	assert.equal(implicitDefaultStore.cacheScope, explicitDefaultStore.cacheScope);
	const defaultAliasKind = `active_ts_default_alias_${randomUUID().replace(/-/g, '').slice(0, 12)}`;
	const defaultNamespaceKey = client.key({ path: [defaultAliasKind, 1] });
	const emptyNamespaceKey = client.key({ path: [defaultAliasKind, 1], namespace: '' });
	const defaultAliasRepairTarget =
		`datastore:${googleProjectId}/(default)@${process.env.DATASTORE_EMULATOR_HOST ?? 'googleapis.com'}`;
	try {
		await client.save({ key: defaultNamespaceKey, data: { id: '1', marker: 'default-namespace' } });
		const [emptyNamespaceAlias] = await client.get(emptyNamespaceKey);
		assert.equal(emptyNamespaceAlias.marker, 'default-namespace');
		assert.equal(emptyNamespaceAlias.id, '1');
		const defaultIssues = [];
		const defaultInventory = await inventoryDatastoreIds({
			client,
			kind: defaultAliasKind,
			onIssue: (issue) => defaultIssues.push(issue)
		});
		assert.equal(defaultInventory.namespace, undefined);
		assert.equal(defaultInventory.counts['type-mismatch'], 1);
		assert.equal(defaultIssues.length, 1);
		assert.equal(Object.hasOwn(defaultIssues[0].key, 'namespace'), false);
		const defaultManifest = createDatastoreIdRepairManifest({
			report: defaultInventory,
			issues: defaultIssues,
			target: defaultAliasRepairTarget,
			policy: 'key-wins',
			excludeFromIndexes: []
		});
		assert.equal(Object.hasOwn(defaultManifest, 'namespace'), false);
		assert.equal(Object.hasOwn(defaultManifest.operations[0].source, 'namespace'), false);
		assert.equal(Object.hasOwn(defaultManifest.operations[0].target, 'namespace'), false);
		assert.deepEqual(await applyDatastoreIdRepairManifest({
			client,
			manifest: defaultManifest,
			target: defaultAliasRepairTarget,
			confirm: defaultManifest.digest
		}), { total: 1, processed: 1, repaired: 1, alreadyRepaired: 0, indeterminate: 0 });
		const [repairedDefault] = await client.get(defaultNamespaceKey);
		const [repairedAlias] = await client.get(emptyNamespaceKey);
		assert.equal(repairedDefault.id, 1);
		assert.equal(repairedAlias.id, 1);
		const finalDefaultInventory = await inventoryDatastoreIds({ client, kind: defaultAliasKind });
		assert.equal(finalDefaultInventory.counts.match, 1);
		assert.equal(finalDefaultInventory.counts['type-mismatch'], 0);
	} finally {
		await client.delete(defaultNamespaceKey).catch(() => undefined);
		await client.delete(emptyNamespaceKey).catch(() => undefined);
	}
	const adapter = await namespaceStoreFactory.forNamespace(namespace);
	const diagnosticAdapter = diagnosticStoreAdapter(adapter, 'datastore');
	const directAggregate = diagnosticAdapter.aggregate;
	if (directAggregate) {
		diagnosticAdapter.aggregate = (model, plan) => {
			const specsDescriptor = plan && typeof plan === 'object'
				? Object.getOwnPropertyDescriptor(plan, 'aggregates')
				: undefined;
			const specs = specsDescriptor && 'value' in specsDescriptor ? specsDescriptor.value : undefined;
			if (!Array.isArray(specs) || specs.length <= 1) return directAggregate(model, plan);
			const metaDescriptor = Object.getOwnPropertyDescriptor(plan, 'meta');
			if (metaDescriptor && !('value' in metaDescriptor)) return directAggregate(model, plan);
			return nextDatastoreReadTime().then((readTime) => directAggregate(model, {
				...plan,
				meta: {
					...(metaDescriptor?.value ?? {}),
					...datastoreReadOptions({ readTime }).meta
				}
			}));
		};
	}
	await runStoreAdapterContract(diagnosticAdapter, {
		nativeProbe: async ({ adapter, model }) => {
			if (adapter.capabilities?.transaction === false) return;
			const result = await adapter.query(model, {
				where: [],
				or: [],
				sort: [],
				include: [],
				native: {
					payload: async ({ client, model: nativeModel, plan }) => {
						assert.equal(nativeModel.name, model.name);
						assert.equal(plan.native !== undefined, true);
						const query = client.createQuery(namespace, model.name).filter('name', '=', 'alpha');
						const [entities] = await client.runQuery(query);
						return {
							list: entities.map(({ id, name, score }) => ({ id, name, score }))
						};
					}
				}
			});
			assertNativeAlphaProbeResult(result.list);
		}
	});
	await runDatastorePortableCursorSmoke({
		adapter,
		otherNamespaceAdapter: await namespaceStoreFactory.forNamespace(`active_ts_${randomUUID().replace(/-/g, '')}`),
		nextReadTime: nextDatastoreReadTime
	});
	// The gate's queries combine an equality with a range or a sort on a
	// disposable kind, which a real backend only serves with composite indexes,
	// so the opt-in real GCP smoke leaves it out.
	if (process.env.DATASTORE_EMULATOR_HOST) {
		// The fixture's average cases aggregate two specs, which this adapter scans
		// at one read time. It is taken after the fixture rows are written.
		await runStoreParityGate({
			target: 'datastore',
			adapter,
			candidateAggregateMeta: async () => datastoreReadOptions({ readTime: await nextDatastoreReadTime() }).meta
		});
	} else console.log('Datastore differential contract gate skipped: it runs against the emulator only.');
	const nativeModelName = `integration_datastore_native_${randomUUID().replace(/-/g, '').slice(0, 12)}`;
	const nativeKeyModelName = `integration_datastore_native_key_${randomUUID().replace(/-/g, '').slice(0, 12)}`;
	const aggregateModelName = `integration_datastore_aggregate_${randomUUID().replace(/-/g, '').slice(0, 12)}`;
	const nestedModelName = `integration_datastore_nested_${randomUUID().replace(/-/g, '').slice(0, 12)}`;
	const bulkModelName = `integration_datastore_bulk_${randomUUID().replace(/-/g, '').slice(0, 12)}`;
	const nestedParentKind = `integration_datastore_nested_parent_${randomUUID().replace(/-/g, '').slice(0, 8)}`;
	class IntegrationDatastoreNativeRecord extends Model {}
	class IntegrationDatastoreNativeKeyRecord extends Model {}
	class IntegrationDatastoreAggregateRecord extends Model {}
	class IntegrationDatastoreNestedRecord extends Model {}
	class IntegrationDatastoreBulkRecord extends Model {}
	defineModel({ name: nativeModelName })
		.id('id')
		.validate((input) => input)
		.attach(IntegrationDatastoreNativeRecord);
	defineModel({ name: nativeKeyModelName })
		.id('id')
		.validate((input) => input)
		.attach(IntegrationDatastoreNativeKeyRecord);
	defineModel({ name: aggregateModelName })
		.id('id')
		.fieldType('score', 'number')
		.validate((input) => input)
		.attach(IntegrationDatastoreAggregateRecord);
	defineModel({ name: nestedModelName })
		.id('id')
		.fieldType('metadata.createdAt', 'number')
		.fieldCodec('metadata.category', {
			name: 'integration-stored-category',
			encode: (value) => `stored:${String(value)}`,
			decode: (value) => String(value).slice('stored:'.length),
			encodeQuery: (value) => `stored:${String(value)}`
		})
		.index('metadata.createdAt', { name: 'by_metadata_created_at', directions: ['desc'] })
		.validate((input) => input)
		.datastore({
			ancestor: ({ data }) => data ? datastoreKey(nestedParentKind, data.parentId) : undefined,
			ancestorFields: ['parentId']
		})
		.attach(IntegrationDatastoreNestedRecord);
	defineModel({ name: bulkModelName })
		.id('id')
		.validate((input) => input)
		.fieldCodec('secret', {
			name: 'integration-bulk-secret',
			encode: (value) => `stored:${String(value)}`,
			decode: (value) => String(value).slice('stored:'.length)
		})
		.hooks({
			afterCreate({ data }) {
				if (data.handle === 'rollback') throw new Error('integration bulk rollback');
			}
		})
		.attach(IntegrationDatastoreBulkRecord);
	const context = createActiveTs({ stores: { default: adapter } });
	const nativeMeta = context.meta(IntegrationDatastoreNativeRecord);
	const nativeKeyMeta = context.meta(IntegrationDatastoreNativeKeyRecord);
	const aggregateMeta = context.meta(IntegrationDatastoreAggregateRecord);
	const NestedRecord = IntegrationDatastoreNestedRecord.use(context);
	const BulkRecord = IntegrationDatastoreBulkRecord.use(context);
	const bulkMeta = context.meta(IntegrationDatastoreBulkRecord);
	const nestedParent = datastoreKey(nestedParentKind, 7);
	const nestedBulkLeftParent = datastoreKey(nestedParentKind, 8);
	const nestedBulkRightParent = datastoreKey(nestedParentKind, 9);
	const alternateNamespace = `active_ts_${randomUUID().replace(/-/g, '')}`;
	const alternateNamespaceAdapter = await namespaceStoreFactory.forNamespace(alternateNamespace);
	assert.notEqual(adapter.cacheScope, alternateNamespaceAdapter.cacheScope);
	try {
		await adapter.create(nativeMeta, 9001, { id: 9001, handle: 'primary-namespace' });
		await alternateNamespaceAdapter.create(nativeMeta, 9001, { id: 9001, handle: 'alternate-namespace' });
		assert.equal((await adapter.get(nativeMeta, 9001))?.handle, 'primary-namespace');
		assert.equal((await alternateNamespaceAdapter.get(nativeMeta, 9001))?.handle, 'alternate-namespace');
		assert.ok(alternateNamespaceAdapter.transaction);
		await alternateNamespaceAdapter.transaction(async (transaction) => {
			await transaction.update(nativeMeta, 9001, { id: 9001, handle: 'alternate-transaction' });
		});
		assert.equal((await alternateNamespaceAdapter.get(nativeMeta, 9001))?.handle, 'alternate-transaction');
		assert.equal((await adapter.get(nativeMeta, 9001))?.handle, 'primary-namespace');
	} finally {
		await adapter.delete(nativeMeta, 9001).catch(() => undefined);
		await alternateNamespaceAdapter.delete(nativeMeta, 9001).catch(() => undefined);
	}
	// The SDK sends integer-valued numbers as 64-bit integers from their decimal
	// string: 1e21 would be stored as 1 and 2 ** 60 would not read back.
	try {
		const unsafeIntegerValues = { id: 9002, exponent: 1e21, power: 2 ** 60, maximum: Number.MAX_VALUE, nested: { values: [2 ** 53, 7] } };
		await adapter.create(nativeMeta, 9002, unsafeIntegerValues);
		assert.deepEqual(await adapter.get(nativeMeta, 9002), unsafeIntegerValues);
	} finally {
		await adapter.delete(nativeMeta, 9002).catch(() => undefined);
	}
	// Datastore orders every integer below every double, and the SDK writes 10 as
	// an integer and 9.99 as a double. typedNumbers: 'double' stores and queries
	// every typed number value as a double; the default keeps the SDK encoding.
	{
		const typedNumberKind = `integration_datastore_typed_numbers_${randomUUID().replace(/-/g, '').slice(0, 12)}`;
		class IntegrationDatastoreTypedNumberRecord extends Model {}
		defineModel({ name: typedNumberKind })
			.id('id')
			.fieldType('price', 'number')
			.fieldType('metrics.score', 'number')
			.validate((input) => input)
			.attach(IntegrationDatastoreTypedNumberRecord);
		const typedNumberMeta = createActiveTs({ stores: { default: adapter } }).meta(IntegrationDatastoreTypedNumberRecord);
		const typedNumberRows = [
			{ id: 1, price: 10, metrics: { score: 10 } },
			{ id: 2, price: 11.5, metrics: { score: 11.5 } },
			{ id: 3, price: 9.99, metrics: { score: 9.99 } }
		];
		const priceAbove = (field, extra = {}) => ({
			where: [{ field, op: '>', value: 9.5 }], or: [], sort: [{ field, direction: 'asc' }], include: [], ...extra
		});
		const rawPriceIds = async (value) => {
			const [entities] = await client.runQuery(client.createQuery(namespace, typedNumberKind).filter('price', '=', value));
			return entities.map((entity) => entity.id).sort();
		};
		// Neither adapter enables aggregate scan fallback, so min/max are native lookups.
		const sdkAdapter = await createDatastoreStoreAdapter({ datastoreOptions: { projectId: googleProjectId }, namespace });
		const doubleFactory = await createDatastoreNamespaceStoreFactory({
			datastoreOptions: { projectId: googleProjectId },
			typedNumbers: 'double'
		});
		const doubleAdapter = await doubleFactory.forNamespace(namespace);
		try {
			// Default encoding: the integer row still matches an integer operand and
			// sorts below every double, as documented.
			for (const row of typedNumberRows) await sdkAdapter.create(typedNumberMeta, row.id, row);
			assert.deepEqual(await rawPriceIds(10), [1]);
			assert.deepEqual((await sdkAdapter.query(typedNumberMeta, {
				where: [{ field: 'price', op: '=', value: 10 }], or: [], sort: [], include: []
			})).list.map((row) => row.id), [1]);
			assert.deepEqual((await sdkAdapter.query(typedNumberMeta, priceAbove('price'))).list.map((row) => row.price), [9.99, 11.5]);
			assert.equal((await sdkAdapter.aggregate(typedNumberMeta, {
				where: [{ field: 'price', op: '>', value: 9 }], or: [], aggregates: [{ op: 'min', field: 'price', as: 'minimum' }]
			})).minimum, 10);
			await sdkAdapter.bulk.deleteMany(typedNumberMeta, typedNumberRows.map((row) => row.id));

			for (const row of typedNumberRows) await doubleAdapter.create(typedNumberMeta, row.id, row);
			assert.deepEqual(await rawPriceIds(10), [], 'the integer-valued price is stored as a double');
			assert.deepEqual(await rawPriceIds(client.double(10)), [1]);
			const stored = await doubleAdapter.get(typedNumberMeta, 1);
			assert.deepEqual(stored, typedNumberRows[0]);
			assert.equal(typeof stored.price, 'number');
			for (const field of ['price', 'metrics.score']) {
				const sorted = await doubleAdapter.query(typedNumberMeta, priceAbove(field));
				assert.deepEqual(sorted.list.map((row) => row.price), [9.99, 10, 11.5], field);
			}
			assert.deepEqual((await doubleAdapter.query(typedNumberMeta, {
				...priceAbove('price'), sort: [{ field: 'price', direction: 'desc' }]
			})).list.map((row) => row.price), [11.5, 10, 9.99]);
			// The legacy emulator rejects native != and IN filters and aggregation
			// queries; unit tests cover those operands.
			for (const [where, ids] of [
				[{ field: 'price', op: '=', value: 10 }, [1]],
				[{ field: 'price', op: '<', value: 10 }, [3]],
				[{ field: 'price', op: '<=', value: 10 }, [1, 3]],
				[{ field: 'price', op: '>=', value: 10 }, [1, 2]],
				[{ field: 'price', op: 'between', value: 9.9, value2: 10 }, [1, 3]]
			]) {
				const result = await doubleAdapter.query(typedNumberMeta, { where: [where], or: [], sort: [], include: [] });
				assert.deepEqual(result.list.map((row) => row.id).sort(), ids, JSON.stringify(where));
			}
			for (const [op, expected] of [['min', 9.99], ['max', 11.5]]) {
				const result = await doubleAdapter.aggregate(typedNumberMeta, {
					where: [{ field: 'price', op: '>', value: 9.5 }], or: [], aggregates: [{ op, field: 'price', as: 'value' }]
				});
				assert.equal(result.value, expected, op);
			}
			const paged = [];
			let cursor;
			for (let page = 0; page < 5; page++) {
				const result = await doubleAdapter.query(typedNumberMeta, priceAbove('price', { limit: 1, ...(cursor ? { cursor } : {}) }));
				paged.push(...result.list.map((row) => row.price));
				if (!result.more) break;
				assert.ok(result.cursor);
				cursor = result.cursor;
			}
			assert.deepEqual(paged, [9.99, 10, 11.5]);
			const firstPage = await doubleAdapter.query(typedNumberMeta, priceAbove('price', { limit: 1 }));
			await assert.rejects(() => sdkAdapter.query(typedNumberMeta, priceAbove('price', { limit: 1, cursor: firstPage.cursor })));
			await doubleAdapter.transaction(async (tx) => {
				await tx.update(typedNumberMeta, 2, { id: 2, price: 12, metrics: { score: 12 } });
			});
			assert.deepEqual(await rawPriceIds(client.double(12)), [2]);
		} finally {
			await doubleAdapter.bulk.deleteMany(typedNumberMeta, typedNumberRows.map((row) => row.id)).catch(() => undefined);
			await doubleFactory.close();
			await sdkAdapter.close();
		}
	}
	// The ID repair helpers read SDK entities and write them back. The SDK would
	// write an integer-valued double as an integer: 10 would leave the double
	// range, 1e21 would be stored as 1 and 2 ** 60 would not read back.
	{
		const repairKind = `integration_datastore_repair_numbers_${randomUUID().replace(/-/g, '').slice(0, 12)}`;
		class IntegrationDatastoreRepairNumberRecord extends Model {}
		defineModel({ name: repairKind })
			.id('id')
			.fieldType('price', 'number')
			.validate((input) => input)
			.attach(IntegrationDatastoreRepairNumberRecord);
		const repairAdapter = await createDatastoreStoreAdapter({ client, namespace, keyEncoding: 'native', typedNumbers: 'double' });
		const repairMeta = createActiveTs({ stores: { default: repairAdapter } }).meta(IntegrationDatastoreRepairNumberRecord);
		const repairTarget = `datastore:${googleProjectId}/(default)@${process.env.DATASTORE_EMULATOR_HOST ?? 'googleapis.com'}`;
		const repairKey = (id) => client.key({ namespace, path: [repairKind, id] });
		const values = { price: 10, exponent: 1e21, power: 2 ** 60, maximum: Number.MAX_VALUE, nested: { values: [2 ** 53, 7, 1e21] }, count: 7 };
		// Another writer's rows with the adapter's number encoding but a string payload ID.
		const saveDrifted = (id) => client.save({ key: repairKey(id), data: {
			id: String(id), price: client.double(10), exponent: client.double(1e21), power: client.double(2 ** 60),
			maximum: client.double(Number.MAX_VALUE), nested: { values: [client.double(2 ** 53), 7, client.double(1e21)] }, count: 7
		} });
		// With wrapNumbers the SDK returns a stored integer as an Int and a stored double as a number.
		const storedTypes = async (id) => {
			const [entity] = await client.get(repairKey(id), { wrapNumbers: true });
			const type = (value) => client.isInt(value) ? `integer:${value.value}` : `${typeof value}:${value}`;
			return [entity.price, entity.exponent, entity.power, entity.maximum, ...entity.nested.values, entity.count].map(type);
		};
		const adapterTypes = ['number:10', 'number:1e+21', 'number:1152921504606847000', 'number:1.7976931348623157e+308',
			'number:9007199254740992', 'integer:7', 'number:1e+21', 'integer:7'];
		const rawIds = async (field, value) => {
			const [entities] = await client.runQuery(client.createQuery(namespace, repairKind).filter(field, '=', value));
			return entities.map((entity) => entity.id).sort();
		};
		const inventoryAndRepair = async (policyOptions) => {
			const issues = [];
			const report = await inventoryDatastoreIds({ client, kind: repairKind, namespace, onIssue: (issue) => issues.push(issue) });
			assert.equal(report.counts['type-mismatch'], 1);
			const manifest = createDatastoreIdRepairManifest({ report, issues, target: repairTarget, excludeFromIndexes: [], ...policyOptions });
			assert.deepEqual(await applyDatastoreIdRepairManifest({ client, manifest, target: repairTarget, confirm: manifest.digest }),
				{ total: 1, processed: 1, repaired: 1, alreadyRepaired: 0, indeterminate: 0 });
		};
		try {
			await repairAdapter.create(repairMeta, 1, { id: 1, ...values });
			await repairAdapter.create(repairMeta, 2, { id: 2, price: 9.99 });
			assert.deepEqual(await storedTypes(1), adapterTypes);
			await saveDrifted(3);
			assert.deepEqual(await storedTypes(3), adapterTypes);
			await inventoryAndRepair({ policy: 'key-wins' });
			assert.deepEqual(await storedTypes(3), adapterTypes, 'key-wins keeps stored doubles');
			assert.deepEqual(await repairAdapter.get(repairMeta, 3), { id: 3, ...values });

			await saveDrifted(4);
			await inventoryAndRepair({ policy: 'payload-wins', allowKeyMoves: true, descendantPolicy: 'verified-none' });
			assert.equal((await client.get(repairKey(4)))[0], undefined);
			assert.deepEqual(await storedTypes('4'), adapterTypes, 'payload-wins keeps stored doubles');
			assert.deepEqual(await repairAdapter.get(repairMeta, '4'), { id: '4', ...values });

			assert.deepEqual(await rawIds('price', client.double(10)), [1, 3, '4']);
			assert.deepEqual(await rawIds('price', 10), []);
			assert.deepEqual(await rawIds('exponent', client.double(1e21)), [1, 3, '4']);
			assert.deepEqual(await rawIds('power', client.double(2 ** 60)), [1, 3, '4']);
			const above = await repairAdapter.query(repairMeta, {
				where: [{ field: 'price', op: '>', value: 9.5 }], or: [], sort: [{ field: 'price', direction: 'asc' }], include: []
			});
			assert.deepEqual(above.list.map((row) => row.price), [9.99, 10, 10, 10]);
			const final = await inventoryDatastoreIds({ client, kind: repairKind, namespace });
			assert.deepEqual([final.scanned, final.counts.match], [4, 4]);
		} finally {
			await client.delete([1, 2, 3, 4, '4'].map(repairKey)).catch(() => undefined);
		}
	}
	// A kind populated with the default encoding holds integer-valued typed
	// numbers as integers, below every double. The migration helper rewrites
	// them as doubles so a typedNumbers: 'double' adapter compares the whole
	// kind numerically.
	{
		const migrationKind = `integration_datastore_number_migration_${randomUUID().replace(/-/g, '').slice(0, 12)}`;
		class IntegrationDatastoreNumberMigrationRecord extends Model {}
		defineModel({ name: migrationKind })
			.id('id')
			.fieldType('price', 'number')
			.fieldType('metrics.score', 'number')
			.fieldType('prices', 'number')
			.validate((input) => input)
			.datastore({ unindexed: ['note'] })
			.attach(IntegrationDatastoreNumberMigrationRecord);
		const sdkAdapter = await createDatastoreStoreAdapter({ client, namespace });
		const doubleAdapter = await createDatastoreStoreAdapter({ client, namespace, typedNumbers: 'double' });
		const migrationMeta = createActiveTs({ stores: { default: sdkAdapter } }).meta(IntegrationDatastoreNumberMigrationRecord);
		const migrationRow = (id, price, prices) => ({ id, price, metrics: { score: price, raw: id }, prices, count: id, note: `note-${id}` });
		const migrationRows = [
			migrationRow(1, 10, [1, 2.5]),
			migrationRow(2, 9.99, [0.5]),
			migrationRow(3, 11.5, [3]),
			migrationRow(4, 12, [1.5]),
			migrationRow(5, 8, [0.25]),
			migrationRow(6, 10.5, [0.75])
		];
		const migrate = (options) => migrateDatastoreTypedNumbers({ client, model: migrationMeta, namespace, ...options });
		const migrationCounts = (report) => [report.scanned, report.needsMigration, report.alreadyMigrated, report.migrated];
		const noSkips = { 'unsafe-integer': 0, conflict: 0, changed: 0 };
		// With wrapNumbers the SDK returns a stored integer as an Int and a stored double as a number.
		const storedNumberTypes = async () => {
			const [entities] = await client.runQuery(client.createQuery(namespace, migrationKind), { wrapNumbers: true });
			const type = (value) => client.isInt(value) ? 'integer' : typeof value === 'number' ? 'double' : typeof value;
			return Object.fromEntries(entities.map((entity) => [Number(entity.id), {
				price: type(entity.price), score: type(entity.metrics.score), prices: entity.prices.map(type),
				raw: type(entity.metrics.raw), count: type(entity.count)
			}]));
		};
		const untypedIntegers = { raw: 'integer', count: 'integer' };
		const pricesAbove = async (adapter, field, direction = 'asc') => (await adapter.query(migrationMeta, {
			where: [{ field, op: '>', value: 9.5 }], or: [], sort: [{ field, direction }], include: []
		})).list.map((row) => row.price);
		try {
			for (const row of migrationRows) await sdkAdapter.create(migrationMeta, row.id, row);
			const seededTypes = await storedNumberTypes();
			assert.deepEqual(seededTypes[1], { price: 'integer', score: 'integer', prices: ['integer', 'double'], ...untypedIntegers });
			assert.deepEqual(seededTypes[2], { price: 'double', score: 'double', prices: ['double'], ...untypedIntegers });
			// Before the migration a double operand compares only the fractions.
			assert.deepEqual(await pricesAbove(doubleAdapter, 'price'), [9.99, 10.5, 11.5]);

			const dryRun = await migrate({ mode: 'dry-run' });
			assert.deepEqual(dryRun, {
				kind: migrationKind, namespace, mode: 'dry-run', fields: ['price', 'metrics.score', 'prices'],
				scanned: 6, pages: dryRun.pages, needsMigration: 4, alreadyMigrated: 2, migrated: 0, skipped: noSkips, done: true
			});
			assert.deepEqual(await storedNumberTypes(), seededTypes, 'a dry run changes nothing');

			// Apply in bounded calls, resuming from each report's cursor.
			const applied = [];
			let resumeCursor;
			for (let call = 0; call < 10; call++) {
				const report = await migrate({ mode: 'apply', limit: 4, pageSize: 3, ...(resumeCursor ? { cursor: resumeCursor } : {}) });
				assert.deepEqual(report.skipped, noSkips);
				applied.push(report);
				if (report.done) break;
				assert.ok(report.cursor);
				resumeCursor = report.cursor;
			}
			assert.equal(applied.at(-1).done, true);
			assert.ok(applied.length > 1, 'the kind takes more than one bounded call');
			assert.ok(applied.every((report) => report.scanned <= 4));
			const total = (name) => applied.reduce((sum, report) => sum + report[name], 0);
			assert.deepEqual(['scanned', 'needsMigration', 'alreadyMigrated', 'migrated'].map(total), [6, 4, 2, 4]);
			const migratedTypes = await storedNumberTypes();
			for (const row of migrationRows) {
				assert.deepEqual(migratedTypes[row.id], {
					price: 'double', score: 'double', prices: row.prices.map(() => 'double'), ...untypedIntegers
				}, `row ${row.id}`);
				assert.deepEqual(await doubleAdapter.get(migrationMeta, row.id), row);
			}
			const [byNote] = await client.runQuery(client.createQuery(namespace, migrationKind).filter('note', '=', 'note-1'));
			assert.deepEqual(byNote, [], 'the rewrite keeps the model index exclusion');

			// The typedNumbers: 'double' adapter now compares the whole kind numerically.
			for (const field of ['price', 'metrics.score']) {
				assert.deepEqual(await pricesAbove(doubleAdapter, field), [9.99, 10, 10.5, 11.5, 12], field);
			}
			assert.deepEqual(await pricesAbove(doubleAdapter, 'price', 'desc'), [12, 11.5, 10.5, 10, 9.99]);
			for (const [where, ids] of [
				[{ field: 'price', op: '=', value: 10 }, [1]],
				[{ field: 'price', op: '<', value: 10 }, [2, 5]],
				[{ field: 'price', op: '>=', value: 10 }, [1, 3, 4, 6]],
				[{ field: 'price', op: 'between', value: 9.5, value2: 11 }, [1, 2, 6]],
				[{ field: 'prices', op: '=', value: 1 }, [1]],
				[{ field: 'prices', op: '<', value: 1 }, [2, 5, 6]]
			]) {
				const result = await doubleAdapter.query(migrationMeta, { where: [where], or: [], sort: [], include: [] });
				assert.deepEqual(result.list.map((row) => row.id).sort(), ids, JSON.stringify(where));
			}
			// The legacy emulator rejects the != filter of an unfiltered typed min/max.
			for (const [op, where, expected] of [
				['min', { field: 'price', op: '>', value: 9.5 }, 9.99], ['max', { field: 'price', op: '>', value: 9.5 }, 12],
				['min', { field: 'price', op: '<', value: 10.5 }, 8], ['max', { field: 'price', op: '<', value: 10.5 }, 10]
			]) {
				const result = await doubleAdapter.aggregate(migrationMeta, { where: [where], or: [], aggregates: [{ op, field: 'price', as: 'value' }] });
				assert.equal(result.value, expected, `${op} ${JSON.stringify(where)}`);
			}
			const paged = [];
			let pageCursor;
			for (let page = 0; page < 10; page++) {
				const result = await doubleAdapter.query(migrationMeta, {
					where: [], or: [], sort: [{ field: 'price', direction: 'asc' }], include: [], limit: 2, ...(pageCursor ? { cursor: pageCursor } : {})
				});
				paged.push(...result.list.map((row) => row.price));
				if (!result.more) break;
				assert.ok(result.cursor);
				pageCursor = result.cursor;
			}
			assert.deepEqual(paged, [8, 9.99, 10, 10.5, 11.5, 12]);

			// A second run has nothing to do.
			for (const mode of ['apply', 'dry-run']) {
				const again = await migrate({ mode });
				assert.deepEqual([...migrationCounts(again), again.skipped, again.done], [6, 0, 6, 0, noSkips, true], mode);
			}
			assert.deepEqual(await storedNumberTypes(), migratedTypes);

			// A writer still on the default encoding stores an integer again, and
			// the next run converts it.
			await sdkAdapter.update(migrationMeta, 5, { ...migrationRows[4], price: 13 });
			assert.equal((await storedNumberTypes())[5].price, 'integer');
			assert.deepEqual(migrationCounts(await migrate({ mode: 'dry-run' })), [6, 1, 5, 0]);
			assert.deepEqual(migrationCounts(await migrate({ mode: 'apply' })), [6, 1, 5, 1]);
			assert.deepEqual(await pricesAbove(doubleAdapter, 'price'), [9.99, 10, 10.5, 11.5, 12, 13]);
		} finally {
			await doubleAdapter.bulk.deleteMany(migrationMeta, migrationRows.map((row) => row.id)).catch(() => undefined);
		}
	}
	// Untyped filters are applied in process over every candidate page. A native
	// order on an untyped sort field would drop entities that lack it.
	try {
		await adapter.create(nativeMeta, 9101, { id: 9101, group: 'sorted', rank: 'b' });
		await adapter.create(nativeMeta, 9102, { id: 9102, group: 'sorted' });
		await adapter.create(nativeMeta, 9103, { id: 9103, group: 'sorted', rank: 'a' });
		const ranked = await adapter.query(nativeMeta, {
			where: [{ field: 'group', op: '=', value: 'sorted' }],
			or: [],
			sort: [{ field: 'rank', direction: 'asc' }],
			include: []
		});
		assert.deepEqual(ranked.list.map((row) => row.id), [9102, 9103, 9101]);
	} finally {
		await adapter.bulk.deleteMany(nativeMeta, [9101, 9102, 9103]).catch(() => undefined);
	}
	// Datastore orders every integer below every double. Untyped numeric range
	// filters only select candidates, so their native bounds must keep both.
	try {
		for (const [index, amount] of [1, 1.5, 2, 2.5].entries()) {
			await adapter.create(nativeMeta, 9201 + index, { id: 9201 + index, amount });
		}
		const amounts = async (where) => (await adapter.query(nativeMeta, { where, or: [], sort: [], include: [] }))
			.list.map((row) => row.amount).sort((left, right) => left - right);
		assert.deepEqual(await amounts([{ field: 'amount', op: '>', value: 1.2 }]), [1.5, 2, 2.5]);
		assert.deepEqual(await amounts([{ field: 'amount', op: '<', value: 2 }]), [1, 1.5]);
		assert.deepEqual(await amounts([{ field: 'amount', op: 'between', value: 1.2, value2: 2 }]), [1.5, 2]);
	} finally {
		await adapter.bulk.deleteMany(nativeMeta, [9201, 9202, 9203, 9204]).catch(() => undefined);
	}
	try {
		await diagnosticAdapter.create(nativeMeta, 1, { id: 1, handle: 'native-one', score: 11 });
		const native = await diagnosticAdapter.query(nativeMeta, {
			where: [],
			or: [],
			sort: [],
			include: [],
			native: {
				payload: async ({ client, model }) => {
					const query = client.createQuery(namespace, model.name).filter('handle', '=', 'native-one');
					const [entities] = await client.runQuery(query);
					return {
						list: entities.map(({ id, handle, score }) => ({ id, handle, score }))
					};
				}
			}
		});
		assert.deepEqual(native.list, [{ id: 1, handle: 'native-one', score: 11 }]);
	} finally {
		await diagnosticAdapter.delete(nativeMeta, 1).catch(() => undefined);
	}
	const nativeKeyAdapter = await createDatastoreStoreAdapter({
		client,
		namespace,
		keyEncoding: 'native',
		allowAggregateScanFallback: true,
		allowQueryScanFallback: true
	});
	assert.equal(nativeKeyAdapter.datastoreProjectId, googleProjectId);
	const driftKey = client.key({
		path: ['active_ts_inventory_parent', 'parent', nativeKeyModelName, 23],
		namespace
	});
	const movedDriftSourceKey = client.key({
		path: ['active_ts_inventory_parent', 'parent', nativeKeyModelName, 24],
		namespace
	});
	const movedDriftTargetKey = client.key({
		path: ['active_ts_inventory_parent', 'parent', nativeKeyModelName, '24'],
		namespace
	});
	const idRepairTarget = `datastore:${googleProjectId}/(default)@${process.env.DATASTORE_EMULATOR_HOST ?? 'googleapis.com'}`;
	try {
		await assert.rejects(
			() => nativeKeyAdapter.create(nativeKeyMeta, 0, { id: 0, handle: 'incomplete' }),
			/cannot be zero for native Datastore key encoding/
		);
		await nativeKeyAdapter.create(nativeKeyMeta, 17, { id: 17, handle: 'numeric' });
		await nativeKeyAdapter.create(nativeKeyMeta, '17', { id: '17', handle: 'string' });
		assert.deepEqual(await nativeKeyAdapter.getMany(nativeKeyMeta, [17, '17']), [
			{ id: 17, handle: 'numeric' },
			{ id: '17', handle: 'string' }
		]);
		assert.ok(nativeKeyAdapter.transaction);
		await nativeKeyAdapter.transaction(async (tx) => {
			assert.equal(tx.datastoreProjectId, googleProjectId);
		}, { readOnly: true });
		await nativeKeyAdapter.transaction(async (tx) => {
			assert.equal(tx.datastoreProjectId, googleProjectId);
			assert.deepEqual(await tx.get(nativeKeyMeta, 17), { id: 17, handle: 'numeric' });
			await tx.update(nativeKeyMeta, 17, { id: 17, handle: 'numeric-updated' });
			await tx.create(nativeKeyMeta, 'number:17', { id: 'number:17', handle: 'literal-prefix' });
		});
		assert.deepEqual(await nativeKeyAdapter.getMany(nativeKeyMeta, [17, '17', 'number:17']), [
			{ id: 17, handle: 'numeric-updated' },
			{ id: '17', handle: 'string' },
			{ id: 'number:17', handle: 'literal-prefix' }
		]);
		await nativeKeyAdapter.bulk.upsertMany(nativeKeyMeta, [
			{ id: 31, data: { id: 31, handle: 'bulk-numeric' } },
			{ id: '31', data: { id: '31', handle: 'bulk-string' } }
		]);
		await nativeKeyAdapter.bulk.upsertMany(nativeKeyMeta, [
			{ id: 32, data: { id: 32, handle: 'bulk-atomic-a' } },
			{ id: 33, data: { id: 33, handle: 'bulk-atomic-b' } }
		], { atomic: true });
		assert.deepEqual(await nativeKeyAdapter.getMany(nativeKeyMeta, [31, '31', 32, 33]), [
			{ id: 31, handle: 'bulk-numeric' },
			{ id: '31', handle: 'bulk-string' },
			{ id: 32, handle: 'bulk-atomic-a' },
			{ id: 33, handle: 'bulk-atomic-b' }
		]);
		await nativeKeyAdapter.bulk.deleteMany(nativeKeyMeta, [31, '31']);
		await nativeKeyAdapter.bulk.deleteMany(nativeKeyMeta, [32, 33], { atomic: true });
		assert.deepEqual(await nativeKeyAdapter.getMany(nativeKeyMeta, [31, '31', 32, 33]), [null, null, null, null]);
		const [numericEntity] = await client.get(client.key({ path: [nativeKeyModelName, 17], namespace }));
		const [stringEntity] = await client.get(client.key({ path: [nativeKeyModelName, '17'], namespace }));
		assert.equal(numericEntity[Datastore.KEY].name, undefined);
		assert.equal(Number(numericEntity[Datastore.KEY].id), 17);
		assert.equal(stringEntity[Datastore.KEY].name, '17');
		assert.equal(stringEntity[Datastore.KEY].id, undefined);
		const nativeKeyRows = await nativeKeyAdapter.query(nativeKeyMeta, {
			where: [],
			or: [],
			sort: [],
			include: []
		});
		assert.equal(nativeKeyRows.list.length, 3);
		assert.equal(nativeKeyRows.list.some((row) => row.id === 17), true);
		assert.equal(nativeKeyRows.list.some((row) => row.id === '17'), true);
		assert.equal(nativeKeyRows.list.some((row) => row.id === 'number:17'), true);
		const nativeKeyOnlyRows = await nativeKeyAdapter.query(nativeKeyMeta, {
			where: [],
			or: [],
			sort: [],
			include: [],
			select: ['id']
		});
		assert.deepEqual(
			nativeKeyOnlyRows.list.map((row) => `${typeof row.id}:${String(row.id)}`).sort(),
			['number:17', 'string:17', 'string:number:17']
		);
		const pagedRows = [];
		let cursor;
		let more = true;
		let pageCount = 0;
		while (more && pageCount < 5) {
			const page = await nativeKeyAdapter.query(nativeKeyMeta, {
				where: [],
				or: [],
				sort: [],
				include: [],
				limit: 2,
				cursor
			});
			pagedRows.push(...page.list);
			more = page.more === true;
			cursor = page.cursor;
			if (more) assert.equal(typeof cursor, 'string');
			pageCount++;
		}
		assert.equal(more, false);
		assert.equal(pageCount >= 2, true);
		assert.equal(pagedRows.length, 3);
		assert.equal(new Set(pagedRows.map((row) => `${typeof row.id}:${String(row.id)}`)).size, 3);
		await client.save({
			key: driftKey,
			data: { id: '23', handle: 'type-drift' }
		});
		const inventoryIssues = [];
		const inventory = await inventoryDatastoreIds({
			client,
			kind: nativeKeyModelName,
			namespace,
			onIssue: (issue) => {
				inventoryIssues.push(issue);
			}
		});
		assert.equal(inventory.scanned, 4);
		assert.equal(inventory.counts.match, 3);
		assert.equal(inventory.counts['type-mismatch'], 1);
		assert.equal(inventoryIssues.length, 1);
		assert.deepEqual(inventoryIssues[0].key.path, [
			{ kind: 'active_ts_inventory_parent', storage: 'name', value: 'parent' },
			{ kind: nativeKeyModelName, storage: 'id', value: '23' }
		]);
		const keyWinsManifest = createDatastoreIdRepairManifest({
			report: inventory,
			issues: inventoryIssues,
			target: idRepairTarget,
			policy: 'key-wins',
			excludeFromIndexes: ['handle']
		});
		assert.deepEqual(await applyDatastoreIdRepairManifest({
			client,
			manifest: keyWinsManifest,
			target: idRepairTarget,
			confirm: keyWinsManifest.digest
		}), { total: 1, processed: 1, repaired: 1, alreadyRepaired: 0, indeterminate: 0 });
		const [repairedDrift] = await client.get(driftKey);
		assert.equal(repairedDrift.id, 23);
		const [excludedKeyWinsRows] = await client.runQuery(
			client.createQuery(namespace, nativeKeyModelName).filter('handle', '=', 'type-drift')
		);
		assert.equal(excludedKeyWinsRows.length, 0);
		const keyWinsInventory = await inventoryDatastoreIds({
			client,
			kind: nativeKeyModelName,
			namespace
		});
		assert.equal(keyWinsInventory.counts.match, 4);
		assert.equal(keyWinsInventory.counts['type-mismatch'], 0);

		await client.save({
			key: movedDriftSourceKey,
			data: { id: '24', handle: 'move-type-drift' }
		});
		const movedIssues = [];
		const movedInventory = await inventoryDatastoreIds({
			client,
			kind: nativeKeyModelName,
			namespace,
			onIssue: (issue) => {
				movedIssues.push(issue);
			}
		});
		const payloadWinsManifest = createDatastoreIdRepairManifest({
			report: movedInventory,
			issues: movedIssues,
			target: idRepairTarget,
			policy: 'payload-wins',
			allowKeyMoves: true,
			descendantPolicy: 'verified-none',
			excludeFromIndexes: ['handle']
		});
		assert.deepEqual(await applyDatastoreIdRepairManifest({
			client,
			manifest: payloadWinsManifest,
			target: idRepairTarget,
			confirm: payloadWinsManifest.digest
		}), { total: 1, processed: 1, repaired: 1, alreadyRepaired: 0, indeterminate: 0 });
		const [missingMovedSource] = await client.get(movedDriftSourceKey);
		const [movedTarget] = await client.get(movedDriftTargetKey);
		assert.equal(missingMovedSource, undefined);
		assert.equal(movedTarget.id, '24');
		const [excludedPayloadWinsRows] = await client.runQuery(
			client.createQuery(namespace, nativeKeyModelName).filter('handle', '=', 'move-type-drift')
		);
		assert.equal(excludedPayloadWinsRows.length, 0);
		const finalInventory = await inventoryDatastoreIds({
			client,
			kind: nativeKeyModelName,
			namespace
		});
		assert.equal(finalInventory.scanned, 5);
		assert.equal(finalInventory.counts.match, 5);
	} finally {
		await nativeKeyAdapter.delete(nativeKeyMeta, 17).catch(() => undefined);
		await nativeKeyAdapter.delete(nativeKeyMeta, '17').catch(() => undefined);
		await nativeKeyAdapter.delete(nativeKeyMeta, 'number:17').catch(() => undefined);
		await nativeKeyAdapter.bulk.deleteMany(nativeKeyMeta, [31, '31', 32, 33]).catch(() => undefined);
		await client.delete(driftKey).catch(() => undefined);
		await client.delete(movedDriftSourceKey).catch(() => undefined);
		await client.delete(movedDriftTargetKey).catch(() => undefined);
	}
	try {
		await diagnosticAdapter.create(aggregateMeta, 1, { id: 1, score: 10 });
		await diagnosticAdapter.create(aggregateMeta, 2, { id: 2, score: 30 });
		assert.deepEqual(
			await diagnosticAdapter.aggregate(aggregateMeta, {
				where: [],
				or: [],
				aggregates: [
					{ op: 'count', as: 'count' },
					{ op: 'sum', field: 'score', as: 'totalScore' },
					{ op: 'avg', field: 'score', as: 'averageScore' },
					{ op: 'min', field: 'score', as: 'minScore' },
					{ op: 'max', field: 'score', as: 'maxScore' }
				]
			}),
			{ count: 2, totalScore: 40, averageScore: 20, minScore: 10, maxScore: 30 }
		);
	} finally {
		await diagnosticAdapter.delete(aggregateMeta, 1).catch(() => undefined);
		await diagnosticAdapter.delete(aggregateMeta, 2).catch(() => undefined);
	}
	// Datastore orders null below every value, so a native upper bound on a
	// typed field also matches null unless the adapter bounds it from below.
	try {
		await diagnosticAdapter.create(aggregateMeta, 1, { id: 1, score: 10 });
		await diagnosticAdapter.create(aggregateMeta, 2, { id: 2, score: 30 });
		await diagnosticAdapter.create(aggregateMeta, 3, { id: 3, score: null });
		for (const op of ['<', '<=']) {
			const below = await diagnosticAdapter.query(aggregateMeta, {
				where: [{ field: 'score', op, value: 20 }],
				or: [],
				sort: [{ field: 'score', direction: 'asc' }],
				include: []
			});
			assert.deepEqual(below.list.map((row) => row.id), [1], `score ${op} 20 must not match null`);
		}
	} finally {
		await adapter.bulk.deleteMany(aggregateMeta, [1, 2, 3]).catch(() => undefined);
	}
	// Typed min/max use ordered lookups without the scan fallback. A projection
	// returns an embedded property as one flat "a.b" property, so nested fields
	// must read the full entity.
	const nestedMinMaxStore = await createDatastoreStoreAdapter({ client, namespace });
	class IntegrationDatastoreNestedMinMaxRecord extends Model {}
	defineModel({ name: `integration_datastore_nested_minmax_${randomUUID().replace(/-/g, '').slice(0, 12)}` })
		.id('id')
		.fieldType('metrics.score', 'number')
		.validate((input) => input)
		.attach(IntegrationDatastoreNestedMinMaxRecord);
	const nestedMinMaxMeta = createActiveTs({ stores: { default: nestedMinMaxStore } })
		.meta(IntegrationDatastoreNestedMinMaxRecord);
	try {
		await nestedMinMaxStore.create(nestedMinMaxMeta, 1, { id: 1, metrics: { score: 5 } });
		await nestedMinMaxStore.create(nestedMinMaxMeta, 2, { id: 2, metrics: { score: 7 } });
		await nestedMinMaxStore.create(nestedMinMaxMeta, 3, { id: 3, metrics: { score: 6 } });
		const positiveScores = [{ field: 'metrics.score', op: '>', value: 0 }];
		assert.deepEqual(
			await nestedMinMaxStore.aggregate(nestedMinMaxMeta, {
				where: positiveScores,
				or: [],
				aggregates: [{ op: 'min', field: 'metrics.score', as: 'minScore' }]
			}),
			{ minScore: 5 }
		);
		assert.deepEqual(
			await nestedMinMaxStore.aggregate(nestedMinMaxMeta, {
				where: positiveScores,
				or: [],
				aggregates: [{ op: 'max', field: 'metrics.score', as: 'maxScore' }]
			}),
			{ maxScore: 7 }
		);
	} finally {
		await nestedMinMaxStore.bulk.deleteMany(nestedMinMaxMeta, [1, 2, 3]).catch(() => undefined);
	}
	// Datastore breaks ties by key, and the key for id 10 sorts before id 2.
	try {
		await diagnosticAdapter.create(aggregateMeta, 2, { id: 2, score: 5 });
		await diagnosticAdapter.create(aggregateMeta, 10, { id: 10, score: 5 });
		const offsetPage = await diagnosticAdapter.query(aggregateMeta, {
			where: [], or: [], sort: [{ field: 'score', direction: 'asc' }], include: [], offset: 1
		});
		assert.deepEqual(offsetPage.list.map((row) => row.id), [10]);
	} finally {
		await adapter.bulk.deleteMany(aggregateMeta, [2, 10]).catch(() => undefined);
	}
	try {
		const created = await BulkRecord.createMany([
			{ id: 71, handle: 'created-a', secret: 'alpha' },
			{ id: 72, handle: 'created-b', secret: 'beta' }
		]);
		assert.deepEqual(created.map((record) => record.data.secret), ['alpha', 'beta']);
		const upserted = await BulkRecord.upsertMany([
			{ id: 71, handle: 'updated-a', secret: 'next-alpha' },
			{ id: 73, handle: 'upsert-created', secret: 'gamma' }
		]);
		assert.deepEqual(upserted.map((result) => result.operation), ['update', 'create']);
		assert.equal((await adapter.get(bulkMeta, 71)).secret, 'stored:next-alpha');
		await BulkRecord.deleteMany([72, 999, 73]);
		assert.deepEqual(await adapter.getMany(bulkMeta, [72, 73]), [null, null]);
		await assert.rejects(
			() => BulkRecord.createMany([
				{ id: 74, handle: 'before-rollback', secret: 'delta' },
				{ id: 75, handle: 'rollback', secret: 'epsilon' }
			]),
			/integration bulk rollback/
		);
		assert.deepEqual(await adapter.getMany(bulkMeta, [74, 75]), [null, null]);
	} finally {
		await adapter.delete(bulkMeta, 71).catch(() => undefined);
		await adapter.delete(bulkMeta, 72).catch(() => undefined);
		await adapter.delete(bulkMeta, 73).catch(() => undefined);
		await adapter.delete(bulkMeta, 74).catch(() => undefined);
		await adapter.delete(bulkMeta, 75).catch(() => undefined);
	}
	try {
		const ancestorCreated = await NestedRecord.createMany([
			{ id: 4, parentId: 8, metadata: { category: 'bulk-left', createdAt: 80 } },
			{ id: 4, parentId: 9, metadata: { category: 'bulk-right', createdAt: 90 } }
		]);
		assert.deepEqual(ancestorCreated.map((record) => record.data.parentId), [8, 9]);
		assert.equal(
			(await NestedRecord.ancestor(nestedBulkLeftParent).find(4).load())?.data.metadata.category,
			'bulk-left'
		);
		assert.equal(
			(await NestedRecord.ancestor(nestedBulkRightParent).find(4).load())?.data.metadata.category,
			'bulk-right'
		);
		const storedBulkLeftKey = client.key({
			path: [nestedParentKind, 'number:8', nestedModelName, 'number:4'],
			namespace
		});
		const storedBulkRightKey = client.key({
			path: [nestedParentKind, 'number:9', nestedModelName, 'number:4'],
			namespace
		});
		const [storedBulkLeft] = await client.get(storedBulkLeftKey);
		const [storedBulkRight] = await client.get(storedBulkRightKey);
		assert.equal(storedBulkLeft.metadata.category, 'stored:bulk-left');
		assert.equal(storedBulkRight.metadata.category, 'stored:bulk-right');
		await NestedRecord.create({
			id: 1,
			parentId: 7,
			metadata: { category: 'group-a', createdAt: 10 }
		});
		await NestedRecord.create({
			id: 2,
			parentId: 7,
			metadata: { category: 'group-b', createdAt: 30 }
		});
		await NestedRecord.create({
			id: 3,
			parentId: 7,
			metadata: { category: 'group-c', createdAt: 20 }
		});
		const keyOnlyRecords = await NestedRecord.ancestor(nestedParent).select('id').load();
		assert.deepEqual(
			keyOnlyRecords.list.map((record) => record.data.id).sort((left, right) => left - right),
			[1, 2, 3]
		);
		assert.equal(keyOnlyRecords.list.every((record) => Object.keys(record.data).length === 1), true);
		const storedNestedKey = client.key({
			path: [nestedParentKind, 'number:7', nestedModelName, 'number:1'],
			namespace
		});
		const [storedNested] = await client.get(storedNestedKey);
		assert.equal(storedNested.metadata.category, 'stored:group-a');
		const selected = await NestedRecord
			.ancestor(nestedParent)
			.where('metadata.category', '=', 'group-a')
			.select('metadata.category')
			.load();
		assert.deepEqual(selected.list.map((record) => record.data), [{
			id: 1,
			metadata: { category: 'group-a' }
		}]);
		const offsetPage = await NestedRecord
			.ancestor(nestedParent)
			.where('metadata.createdAt', '>', 0)
			.orderBy('-metadata.createdAt')
			.select('metadata.createdAt')
			.offset(1)
			.limit(1)
			.load();
		assert.deepEqual(offsetPage.list.map((record) => record.data.metadata.createdAt), [20]);
		assert.equal(offsetPage.more, true);
		const createdAtValues = [];
		let nestedCursor;
		let nestedMore = true;
		let nestedPageCount = 0;
		while (nestedMore && nestedPageCount < 5) {
			const nestedQuery = NestedRecord
				.ancestor(nestedParent)
				.where('metadata.createdAt', '>', 0)
				.orderBy('-metadata.createdAt')
				.select('metadata.createdAt')
				.limit(2);
			if (nestedCursor) nestedQuery.cursor(nestedCursor);
			const page = await nestedQuery.load();
			createdAtValues.push(...page.list.map((record) => record.data.metadata.createdAt));
			nestedMore = page.more === true;
			nestedCursor = page.cursor;
			if (nestedMore) assert.equal(typeof nestedCursor, 'string');
			nestedPageCount++;
		}
		assert.deepEqual(createdAtValues, [30, 20, 10]);
		assert.equal(nestedMore, false);
		assert.equal(nestedPageCount >= 2, true);
		assert.equal(await NestedRecord.ancestor(nestedParent).sum('metadata.createdAt'), 60);
		assert.equal(
			(await NestedRecord.ancestor(nestedParent).readConsistency('strong').find(1).load())?.data.id,
			1
		);
		const historicalReadTime = await nextDatastoreReadTime();
		await NestedRecord.ancestor(nestedParent).find(3).update({
			metadata: { category: 'group-c', createdAt: 40 }
		});
		assert.equal(
			(await NestedRecord.ancestor(nestedParent).find(3).load())?.data.metadata.createdAt,
			40
		);
		const emulatorReadTime = await nextDatastoreReadTime();
		const pointInTime = process.env.DATASTORE_EMULATOR_HOST ? emulatorReadTime : historicalReadTime;
		assert.equal(
			(await NestedRecord.ancestor(nestedParent).readAt(pointInTime).find(3).load())?.data.metadata.createdAt,
			process.env.DATASTORE_EMULATOR_HOST ? 40 : 20
		);
		assert.equal(
			await NestedRecord.ancestor(nestedParent).readAt(pointInTime).sum('metadata.createdAt'),
			process.env.DATASTORE_EMULATOR_HOST ? 80 : 60
		);
	} finally {
		await NestedRecord.ancestor(nestedBulkLeftParent).find(4).delete().catch(() => undefined);
		await NestedRecord.ancestor(nestedBulkRightParent).find(4).delete().catch(() => undefined);
		await NestedRecord.ancestor(nestedParent).find(1).delete().catch(() => undefined);
		await NestedRecord.ancestor(nestedParent).find(2).delete().catch(() => undefined);
		await NestedRecord.ancestor(nestedParent).find(3).delete().catch(() => undefined);
	}
	// Adapters and namespace factories that construct their own SDK client
	// close its gRPC channels; later calls then fail instead of reconnecting.
	const ownedStore = await createDatastoreStoreAdapter({
		datastoreOptions: { projectId: googleProjectId },
		namespace,
		allowQueryScanFallback: true
	});
	assert.equal(await ownedStore.get(nativeMeta, 987_654_321), null);
	await Promise.all([ownedStore.close(), ownedStore.close()]);
	await assert.rejects(() => ownedStore.get(nativeMeta, 987_654_321), /closed/);
	await ownedStore.close();
	assert.equal(await adapter.get(nativeMeta, 987_654_321), null, 'the factory client is still open');
	await namespaceStoreFactory.close();
	await assert.rejects(() => adapter.get(nativeMeta, 987_654_321), /closed/);
	ran++;
	ranTargets.push('datastore');
}

if (targets.has('datastore') && targets.has('elasticsearch')) {
	assertGoogleBackendSmokeSafety('Datastore', 'DATASTORE_EMULATOR_HOST');
	const { Datastore } = await import('@google-cloud/datastore');
	const { Client } = await import('@elastic/elasticsearch');
	const namespace = `active_ts_outbox_search_${randomUUID().replace(/-/g, '')}`;
	const indexPrefix = `active-ts-outbox-search-${randomUUID()}-`.toLowerCase();
	const client = new Datastore({ projectId: googleProjectId });
	const elasticsearchClient = new Client({ node: process.env.ELASTICSEARCH_URL ?? 'http://127.0.0.1:9200' });
	const parentKind = 'integration_datastore_outbox_search_parent';
	const modelName = `integration_datastore_outbox_search_${randomUUID().replace(/-/g, '').slice(0, 12)}`;
	const outboxModelName = `integration_datastore_outbox_event_${randomUUID().replace(/-/g, '').slice(0, 12)}`;
	const revisionModelName = `integration_datastore_search_revision_${randomUUID().replace(/-/g, '').slice(0, 12)}`;
	class IntegrationDatastoreOutboxSearchRecord extends Model {}
	defineModel({ name: modelName, search: 'elasticsearch' })
		.id('id')
		.validate((input) => input)
		.datastore({
			ancestor: ({ data }) => data ? datastoreKey(parentKind, data.parentId) : undefined,
			ancestorFields: ['parentId']
		})
		.search('elasticsearch', ['title', 'parentId'])
		.attach(IntegrationDatastoreOutboxSearchRecord);
	try {
		const datastore = await createDatastoreStoreAdapter({
			client,
			namespace,
			allowQueryScanFallback: true
		});
		const search = await createElasticsearchSearchAdapter({ client: elasticsearchClient, indexPrefix });
		let eventId = 0;
		const outbox = new StoreOutboxAdapter({
			store: 'default',
			modelName: outboxModelName,
			revisionModelName
		});
		const context = createActiveTs({
			stores: { default: datastore },
			search: { elasticsearch: search },
			defaultSearch: 'elasticsearch',
			plugins: [createOutboxPlugin({ outbox, id: () => `datastore-outbox-search-${++eventId}` })]
		});
		const Record = IntegrationDatastoreOutboxSearchRecord.use(context);
		const meta = context.meta(IntegrationDatastoreOutboxSearchRecord);
		const store = context.store(meta.store);
		const searchMeta = withDatastoreSearchNamespace(meta, store.datastoreNamespace, datastoreSearchScopeForStore(store));
		const leftAncestor = datastoreKey(parentKind, 10, { namespace });
		const rightAncestor = datastoreKey(parentKind, 20, { namespace });
		await Record.create({ id: 1, parentId: 10, title: 'backend left needle' });
		await Record.create({ id: 1, parentId: 20, title: 'backend right needle' });
		const createEvents = await outbox.list();
		assert.deepEqual(
			createEvents.map((event) => ({
				id: event.id,
				operation: event.operation,
				modelIdentity: event.modelIdentity,
				modelDatastoreScope: event.modelDatastoreScope,
				modelDatastoreAncestor: event.modelDatastoreAncestor,
				hasData: event.data !== undefined
			})),
			[
				{
					id: 'datastore-outbox-search-1',
					operation: 'create',
					modelIdentity: datastoreSearchDocumentIdentity(searchMeta, 1, leftAncestor),
					modelDatastoreScope: searchMeta.datastoreSearchScope,
					modelDatastoreAncestor: leftAncestor,
					hasData: false
				},
				{
					id: 'datastore-outbox-search-2',
					operation: 'create',
					modelIdentity: datastoreSearchDocumentIdentity(searchMeta, 1, rightAncestor),
					modelDatastoreScope: searchMeta.datastoreSearchScope,
					modelDatastoreAncestor: rightAncestor,
					hasData: false
				}
			]
		);
		assert.equal(await runSearchSyncWorker({
			outbox,
			search,
			models: [IntegrationDatastoreOutboxSearchRecord],
			context,
			allowUnsafeDrainFallback: true
		}), 2);
		const [createdRevisionRows] = await client.runQuery(client.createQuery(namespace, revisionModelName));
		assert.equal(createdRevisionRows.length, 2);
		const createdRevisionTotal = createdRevisionRows.reduce((total, row) => total + row.revision, 0);
		assert.ok(Number.isSafeInteger(createdRevisionTotal) && createdRevisionTotal > 0);
		const indexName = `${indexPrefix}${meta.name}`.toLowerCase();
		await elasticsearchClient.indices.refresh({ index: indexName });
		const indexed = await context.searchAdapter('elasticsearch').search(meta, 'needle', { limit: 10 });
		assert.deepEqual(
			indexed.list.map((item) => `${item.id}:${item.parentId}`).sort(),
			['1:10', '1:20']
		);
		const publicIndexed = await Record.search('needle').limit(10).load();
		assert.deepEqual(
			publicIndexed.list.map((item) => `${item.data.id}:${item.data.parentId}`).sort(),
			['1:10', '1:20']
		);

		await Record.ancestor(datastoreKey(parentKind, 10)).find(1).delete();
		const deleteEvents = await outbox.list();
		assert.deepEqual(
			deleteEvents.map((event) => ({
				id: event.id,
				operation: event.operation,
				modelIdentity: event.modelIdentity,
				modelDatastoreScope: event.modelDatastoreScope,
				modelDatastoreAncestor: event.modelDatastoreAncestor,
				hasData: event.data !== undefined
			})),
			[
				{
					id: 'datastore-outbox-search-3',
					operation: 'delete',
					modelIdentity: datastoreSearchDocumentIdentity(searchMeta, 1, leftAncestor),
					modelDatastoreScope: searchMeta.datastoreSearchScope,
					modelDatastoreAncestor: leftAncestor,
					hasData: false
				}
			]
		);
		assert.equal(await runSearchSyncWorker({
			outbox,
			search,
			models: [IntegrationDatastoreOutboxSearchRecord],
			context,
			allowUnsafeDrainFallback: true
		}), 1);
		const [deletedRevisionRows] = await client.runQuery(client.createQuery(namespace, revisionModelName));
		assert.equal(deletedRevisionRows.length, 2);
		assert.equal(
			deletedRevisionRows.reduce((total, row) => total + row.revision, 0),
			createdRevisionTotal + 1
		);
		await elasticsearchClient.indices.refresh({ index: indexName });
		const afterDelete = await context.searchAdapter('elasticsearch').search(meta, 'needle', { limit: 10 });
		assert.deepEqual(
			afterDelete.list.map((item) => `${item.id}:${item.parentId}`).sort(),
			['1:20']
		);
		const publicAfterDelete = await Record.search('needle').limit(10).load();
		assert.deepEqual(
			publicAfterDelete.list.map((item) => `${item.data.id}:${item.data.parentId}`).sort(),
			['1:20']
		);
	} finally {
		const cleanupDatastore = await createDatastoreStoreAdapter({
			client,
			namespace,
			allowQueryScanFallback: true
		});
		const cleanupContext = createActiveTs({ stores: { default: cleanupDatastore } });
		const cleanupMeta = cleanupContext.meta(IntegrationDatastoreOutboxSearchRecord);
		await cleanupDatastore.delete(cleanupMeta, 1, { meta: { datastoreAncestor: datastoreKey(parentKind, 10) } }).catch(() => undefined);
		await cleanupDatastore.delete(cleanupMeta, 1, { meta: { datastoreAncestor: datastoreKey(parentKind, 20) } }).catch(() => undefined);
		await elasticsearchClient.indices.delete({ index: `${indexPrefix}*` }).catch(() => undefined);
		await elasticsearchClient.close();
	}
}

if (targets.has('firestore')) {
	assertGoogleBackendSmokeSafety('Firestore', 'FIRESTORE_EMULATOR_HOST');
	const { Firestore, AggregateField } = await import('@google-cloud/firestore');
	const client = new Firestore({ projectId: googleProjectId });
	try {
		const adapter = await createFirestoreStoreAdapter({
			client,
			aggregateField: AggregateField,
			allowAggregateScanFallback: true
		});
		await runStoreAdapterContract(adapter, {
			nativeProbe: async ({ adapter, model }) => {
				const result = await adapter.query(model, {
					where: [],
					or: [],
					sort: [],
					include: [],
					native: {
						payload: async ({ client, model: nativeModel, plan }) => {
							assert.equal(nativeModel.name, model.name);
							assert.equal(plan.native !== undefined, true);
							const snap = await client.collection(model.name).where('name', '==', 'alpha').get();
							return {
								list: snap.docs.map((doc) => {
									const { id, name, score } = doc.data();
									return { id, name, score };
								})
							};
						}
					}
				});
				assertNativeAlphaProbeResult(result.list);
			}
		});
		// Emulator only, for the same reason as the Datastore gate.
		if (process.env.FIRESTORE_EMULATOR_HOST) await runStoreParityGate({ target: 'firestore', adapter });
		else console.log('Firestore differential contract gate skipped: it runs against the emulator only.');
		const nativeModelName = `integration_firestore_native_${randomUUID().replace(/-/g, '').slice(0, 12)}`;
		const aggregateModelName = `integration_firestore_aggregate_${randomUUID().replace(/-/g, '').slice(0, 12)}`;
		const bulkModelName = `integration_firestore_bulk_${randomUUID().replace(/-/g, '').slice(0, 12)}`;
		class IntegrationFirestoreNativeRecord extends Model {}
		class IntegrationFirestoreAggregateRecord extends Model {}
		class IntegrationFirestoreBulkRecord extends Model {}
		defineModel({ name: nativeModelName })
			.id('id')
			.validate((input) => input)
			.attach(IntegrationFirestoreNativeRecord);
		defineModel({ name: aggregateModelName })
			.id('id')
			.fieldType('score', 'number')
			.validate((input) => input)
			.attach(IntegrationFirestoreAggregateRecord);
		defineModel({ name: bulkModelName })
			.id('id')
			.validate((input) => input)
			.fieldCodec('secret', {
				name: 'integration-firestore-bulk-secret',
				encode: (value) => `stored:${String(value)}`,
				decode: (value) => String(value).slice('stored:'.length)
			})
			.hooks({
				afterCreate({ data }) {
					if (data.handle === 'rollback') throw new Error('integration Firestore bulk rollback');
				}
			})
			.attach(IntegrationFirestoreBulkRecord);
		const context = createActiveTs({ stores: { default: adapter } });
		const nativeMeta = context.meta(IntegrationFirestoreNativeRecord);
		const aggregateMeta = context.meta(IntegrationFirestoreAggregateRecord);
		const bulkMeta = context.meta(IntegrationFirestoreBulkRecord);
		const BulkRecord = IntegrationFirestoreBulkRecord.use(context);
		await runFirestoreAggregateParity({ adapter, client, aggregateField: AggregateField, meta: aggregateMeta });
		try {
			await adapter.create(nativeMeta, 1, { id: 1, handle: 'native-one', score: 11 });
			const native = await adapter.query(nativeMeta, {
				where: [],
				or: [],
				sort: [],
				include: [],
				native: {
					payload: async ({ client, model }) => {
						const snap = await client.collection(model.name).where('handle', '==', 'native-one').get();
						return {
							list: snap.docs.map((doc) => {
								const { id, handle, score } = doc.data();
								return { id, handle, score };
							})
						};
					}
				}
			});
			assert.deepEqual(native.list, [{ id: 1, handle: 'native-one', score: 11 }]);
		} finally {
			await adapter.delete(nativeMeta, 1).catch(() => undefined);
		}
		try {
			await adapter.create(aggregateMeta, 1, { id: 1, score: 10 });
			await adapter.create(aggregateMeta, 2, { id: 2, score: 30 });
			assert.deepEqual(
				await adapter.aggregate(aggregateMeta, { where: [], or: [], aggregates: [{ op: 'count', as: 'count' }] }),
				{ count: 2 }
			);
			assert.deepEqual(
				await adapter.aggregate(aggregateMeta, { where: [], or: [], aggregates: [{ op: 'min', field: 'score', as: 'minScore' }] }),
				{ minScore: 10 }
			);
			assert.deepEqual(
				await adapter.aggregate(aggregateMeta, { where: [], or: [], aggregates: [{ op: 'max', field: 'score', as: 'maxScore' }] }),
				{ maxScore: 30 }
			);
		} finally {
			await adapter.delete(aggregateMeta, 1).catch(() => undefined);
			await adapter.delete(aggregateMeta, 2).catch(() => undefined);
		}
		// Firestore `!=` and `in` never match null, while the portable operators
		// do; the adapter adds an OR with `== null`.
		try {
			await adapter.create(nativeMeta, 1, { id: 1, status: 'open' });
			await adapter.create(nativeMeta, 2, { id: 2, status: null });
			await adapter.create(nativeMeta, 3, { id: 3, status: 'closed' });
			await adapter.create(nativeMeta, 4, { id: 4 });
			const statusIds = async (where) => (await adapter.query(nativeMeta, { where, or: [], sort: [], include: [] }))
				.list.map((row) => row.id).sort((left, right) => left - right);
			assert.deepEqual(await statusIds([{ field: 'status', op: '!=', value: 'open' }]), [2, 3]);
			assert.deepEqual(await statusIds([{ field: 'status', op: 'in', value: ['open', null] }]), [1, 2]);
			assert.deepEqual(
				await adapter.aggregate(nativeMeta, {
					where: [{ field: 'status', op: '!=', value: 'open' }],
					or: [],
					aggregates: [{ op: 'count', as: 'count' }]
				}),
				{ count: 2 }
			);
		} finally {
			for (const id of [1, 2, 3, 4]) await adapter.delete(nativeMeta, id).catch(() => undefined);
		}
		// Firestore breaks ties by document name, and "number:10" sorts before "number:2".
		try {
			await adapter.create(aggregateMeta, 2, { id: 2, score: 5 });
			await adapter.create(aggregateMeta, 10, { id: 10, score: 5 });
			const offsetPage = await adapter.query(aggregateMeta, {
				where: [], or: [], sort: [{ field: 'score', direction: 'asc' }], include: [], offset: 1
			});
			assert.deepEqual(offsetPage.list.map((row) => row.id), [10]);
		} finally {
			await adapter.delete(aggregateMeta, 2).catch(() => undefined);
			await adapter.delete(aggregateMeta, 10).catch(() => undefined);
		}
		try {
			await BulkRecord.createMany([
				{ id: 71, handle: 'created-a', secret: 'alpha' },
				{ id: 72, handle: 'created-b', secret: 'beta' }
			]);
			const upserted = await BulkRecord.upsertMany([
				{ id: 71, handle: 'updated-a', secret: 'next-alpha' },
				{ id: 72, handle: 'updated-b', secret: 'next-beta' },
				{ id: 73, handle: 'upsert-created', secret: 'gamma' }
			]);
			assert.deepEqual(upserted.map((result) => result.operation), ['update', 'update', 'create']);
			assert.equal((await adapter.get(bulkMeta, 71)).secret, 'stored:next-alpha');
			await BulkRecord.deleteMany([72, 999, 73]);
			assert.deepEqual(await adapter.getMany(bulkMeta, [72, 73]), [null, null]);
			await assert.rejects(
				() => BulkRecord.createMany([
					{ id: 74, handle: 'before-rollback', secret: 'delta' },
					{ id: 75, handle: 'rollback', secret: 'epsilon' }
				]),
				/integration Firestore bulk rollback/
			);
			assert.deepEqual(await adapter.getMany(bulkMeta, [74, 75]), [null, null]);
		} finally {
			await adapter.delete(bulkMeta, 71).catch(() => undefined);
			await adapter.delete(bulkMeta, 72).catch(() => undefined);
			await adapter.delete(bulkMeta, 73).catch(() => undefined);
			await adapter.delete(bulkMeta, 74).catch(() => undefined);
			await adapter.delete(bulkMeta, 75).catch(() => undefined);
		}
		// Firestore transactions reject reads after writes, so a management drain
		// must read every candidate before it deletes any of them.
		const firestoreOutboxModelName = `integration_firestore_outbox_${randomUUID().replace(/-/g, '').slice(0, 12)}`;
		const firestoreOutbox = new StoreOutboxAdapter({
			context: createActiveTs({ stores: { default: adapter } }),
			modelName: firestoreOutboxModelName,
			revisionModelName: `${firestoreOutboxModelName}_revision`
		});
		for (let index = 0; index < 3; index++) {
			await firestoreOutbox.append({
				id: `firestore-drain-${index}`,
				model: 'integration_firestore_outbox_entity',
				modelId: index + 1,
				operation: 'update',
				createdAt: new Date(Date.UTC(2026, 10, 27, 0, 0, index)).toISOString()
			});
		}
		assert.deepEqual(
			(await firestoreOutbox.drain()).map(event => event.id).sort(),
			['firestore-drain-0', 'firestore-drain-1', 'firestore-drain-2']
		);
		assert.deepEqual(await firestoreOutbox.list(), []);
		ran++;
		ranTargets.push('firestore');
	} finally {
		await client.terminate().catch(() => undefined);
	}
}

if (targets.has('meilisearch')) {
	const { Meilisearch } = await import('meilisearch');
	const host = process.env.MEILISEARCH_URL ?? 'http://127.0.0.1:7700';
	const apiKey = process.env.MEILISEARCH_API_KEY;
	if (process.env.CI === 'true' || process.env.ACTIVE_TS_MEILISEARCH_REQUIRE_AUTH === 'true') {
		assert.ok(apiKey, 'Meilisearch auth integration requires MEILISEARCH_API_KEY for its admin fixture.');
	}
	const client = new Meilisearch({ host, ...(apiKey ? { apiKey } : {}), timeout: 5_000 });
	const prefix = `active_ts_meili_${randomUUID().replace(/-/g, '')}_`;
	const indexes = new Set();
	const keyUids = new Set();
	const waitTask = async (pending) => {
		const task = await pending.waitTask({ timeout: 10_000, interval: 20 });
		assert.equal(task.status, 'succeeded', `Meilisearch fixture task failed: ${task.error?.code ?? task.status}`);
		return task;
	};
	const prepareModel = async (model) => {
		const name = `${prefix}${model.name}`;
		if (indexes.has(name)) return;
		await waitTask(client.createIndex(name, { primaryKey: 'active_ts_id' }));
		indexes.add(name);
		await waitTask(client.index(name).updateSettings({
			searchableAttributes: [...new Set(model.searchIndexes.flatMap((index) => index.fields))],
			displayedAttributes: ['*'],
			filterableAttributes: ['score', 'parentId'],
			typoTolerance: { enabled: false },
			prefixSearch: 'disabled',
			pagination: { maxTotalHits: 1_000 }
		}));
	};
	let meiliError;
	try {
		const version = await client.getVersion();
		assert.equal(version.pkgVersion, '1.55.0', 'Meilisearch smoke must run the pinned server version.');
		const adapter = await createMeilisearchSearchAdapter({ client, indexPrefix: prefix, taskIntervalMs: 20 });
		// Only this fixture provisions indexes. Product schema hooks remain manual.
		const contractAdapter = { ...adapter, schema: { ...adapter.schema, apply: async (models, options) => {
			const plan = await adapter.schema.apply(models, options);
			for (const model of models) await prepareModel(model);
			return plan;
		} } };
		await runSearchAdapterContract(contractAdapter, {
			settleMs: 1_000,
			pollIntervalMs: 20,
			nativeProbe: async ({ adapter, model }) => {
				try {
					await adapter.index(model, 900, { id: 900, title: 'nativefilterneedle', score: 90 });
					await adapter.index(model, 901, { id: 901, title: 'nativefilterneedle', score: 10 });
					const result = await adapter.search(model, 'nativefilterneedle', { native: { filter: 'score >= 80' } });
					assert.deepEqual(result.list.map((row) => row.id), [900]);
				} finally {
					await adapter.delete(model, 900);
					await adapter.delete(model, 901);
				}
			}
		});
		class IntegrationMeiliFuzzRecord extends Model {}
		defineModel({ name: 'integration_meili_fuzz', search: 'meilisearch' })
			.id('slug')
			.validate((input) => input)
			.search('meilisearch', ['title', 'subtitle', 'score'])
			.attach(IntegrationMeiliFuzzRecord);
		const context = createActiveTs({ stores: { default: new MemoryStoreAdapter() },
			search: { meilisearch: adapter }, defaultSearch: 'meilisearch' });
		if (apiKey) {
			const model = { ...context.meta(IntegrationMeiliFuzzRecord), name: 'integration_meili_auth' };
			await prepareModel(model);
			const row = { slug: 'search-only', title: 'authorizedneedle', score: 7 };
			await adapter.index(model, row.slug, row);
			const name = `${prefix}${model.name}`;
			const key = await client.createKey({ actions: ['search'], indexes: [name],
				expiresAt: new Date(Date.now() + 300_000).toISOString() });
			keyUids.add(key.uid);
			const searchClient = new Meilisearch({ host, apiKey: key.key, timeout: 5_000 });
			const searchAdapter = await createMeilisearchSearchAdapter({ client: searchClient, indexPrefix: prefix });
			const forbidden = (error) => error?.response?.status === 403;
			await assert.rejects(() => searchClient.getRawIndex(name), forbidden,
				'The search-only key must not permit index metadata reads.');
			assert.deepEqual((await searchAdapter.search(model, 'authorizedneedle')).list, [row],
				'Search must work with only the search permission.');
			await assert.rejects(() => searchAdapter.index(model, row.slug, { ...row, title: 'forbiddenwrite' }), forbidden);
			await assert.rejects(() => searchAdapter.delete(model, row.slug), forbidden);
			assert.deepEqual((await adapter.search(model, 'authorizedneedle')).list, [row],
				'Rejected restricted-key writes must leave the indexed document unchanged.');
			console.log('Meilisearch auth: an index-scoped search-only key can search; metadata and writes return 403.');
		}
		await runSearchAdapterFuzz({ adapter, backend: 'meilisearch', meta: context.meta(IntegrationMeiliFuzzRecord),
			prepareModel, settleMs: 0 });
		console.log(`Meilisearch ${version.pkgVersion}: real SDK shared search contract, native filter and seeded differential fuzz passed.`);
		ran++;
		ranTargets.push('meilisearch');
	} catch (error) {
		meiliError = error;
	}
	const cleanup = await Promise.allSettled([
		...[...keyUids].map((uid) => client.deleteKey(uid)),
		...[...indexes].map((name) => waitTask(client.deleteIndex(name)))
	]);
	const errors = cleanup.filter((result) => result.status === 'rejected').map((result) => result.reason);
	if (meiliError) errors.unshift(meiliError);
	if (errors.length === 1) throw errors[0];
	if (errors.length > 1) throw new AggregateError(errors, 'Meilisearch smoke or index cleanup failed.');
}

if (targets.has('opensearch')) {
	const { Client } = await import('@opensearch-project/opensearch');
	const client = new Client({ node: process.env.OPENSEARCH_URL ?? 'http://127.0.0.1:9201',
		requestTimeout: 5_000, maxRetries: 0 });
	const prefix = `active_ts_os_${randomUUID().replace(/-/g, '')}_`;
	const indexes = new Set();
	const prepareModel = async (model) => {
		const name = `${prefix}${model.name}`;
		if (indexes.has(name)) return;
		await client.indices.create({ index: name, body: {
			settings: { number_of_shards: 1, number_of_replicas: 0 },
			// Keyword indexing accepts both logical ID types; _source retains the
			// original number/string value. Dynamic numeric mappings would reject
			// later nonnumeric custom string IDs.
			mappings: { properties: { [model.idField]: { type: 'keyword' }, score: { type: 'integer' } } }
		} });
		indexes.add(name);
	};
	let openSearchError;
	try {
		const info = (await client.info()).body;
		assert.equal(info.version.distribution, 'opensearch', 'OpenSearch target requires an actual OpenSearch server.');
		assert.equal(info.version.number, '3.9.0', 'OpenSearch smoke must run the pinned server version.');
		// Immediate refresh is a test fixture choice, avoiding a refresh-interval
		// sleep after each mutation. Every request still uses the real SDK/server.
		const adapter = await createOpenSearchSearchAdapter({ indexPrefix: prefix, client: {
			search: (request) => client.search(request),
			index: (request) => client.index({ ...request, refresh: true }),
			delete: (request) => client.delete({ ...request, refresh: true })
		} });
		const contractAdapter = { ...adapter, schema: { ...adapter.schema, apply: async (models, options) => {
			const plan = await adapter.schema.apply(models, options);
			for (const model of models) await prepareModel(model);
			return plan;
		} } };
		await runSearchAdapterContract(contractAdapter, {
			settleMs: 1_000,
			pollIntervalMs: 20,
			nativeProbe: async ({ adapter, model }) => {
				try {
					await adapter.index(model, 900, { id: 900, title: 'nativefilterneedle', score: 90 });
					await adapter.index(model, 901, { id: 901, title: 'nativefilterneedle', score: 10 });
					const nativeOnlyModel = { ...model, searchIndexes: [] };
					const result = await adapter.search(nativeOnlyModel, 'ignored', {
						native: { query: { range: { score: { gte: 80 } } } }
					});
					assert.deepEqual(result.list.map((row) => row.id), [900]);
				} finally {
					await adapter.delete(model, 900);
					await adapter.delete(model, 901);
				}
			}
		});
		class IntegrationOpenSearchFuzzRecord extends Model {}
		defineModel({ name: 'integration_opensearch_fuzz', search: 'opensearch' })
			.id('slug')
			.validate((input) => input)
			.search('opensearch', ['title', 'subtitle', 'score'])
			.attach(IntegrationOpenSearchFuzzRecord);
		const context = createActiveTs({ stores: { default: new MemoryStoreAdapter() },
			search: { opensearch: adapter }, defaultSearch: 'opensearch' });
		await runSearchAdapterFuzz({ adapter, backend: 'opensearch', meta: context.meta(IntegrationOpenSearchFuzzRecord),
			prepareModel, settleMs: 0,
			nativePageOptions: ({ offset, limit }) => ({ native: {
				query: { match_all: {} }, from: offset, size: limit, sort: ['_doc']
			} }) });
		console.log(`OpenSearch ${info.version.number}: real SDK shared search/native contract and seeded revision/tombstone fuzz passed.`);
		ran++;
		ranTargets.push('opensearch');
	} catch (error) {
		openSearchError = error;
	}
	const cleanup = await Promise.allSettled([...indexes].map((name) => client.indices.delete({ index: name })));
	const errors = cleanup.filter((result) => result.status === 'rejected').map((result) => result.reason);
	try { await client.close(); } catch (error) { errors.push(error); }
	if (openSearchError) errors.unshift(openSearchError);
	if (errors.length === 1) throw errors[0];
	if (errors.length > 1) throw new AggregateError(errors, 'OpenSearch smoke or index cleanup failed.');
}

if (targets.has('elasticsearch')) {
	const { Client } = await import('@elastic/elasticsearch');
	const client = new Client({ node: process.env.ELASTICSEARCH_URL ?? 'http://127.0.0.1:9200' });
	const prefix = `active-ts-${randomUUID()}-`.toLowerCase();
	class IntegrationSearchRecord extends Model {}
	class IntegrationAncestorSearchRecord extends Model {}
	defineModel({ name: 'integration_search_record', search: 'elasticsearch' })
		.id('id')
		.validate((input) => input)
		.search('elasticsearch', ['title'])
		.attach(IntegrationSearchRecord);
	defineModel({ name: 'integration_ancestor_search_record', search: 'elasticsearch' })
		.id('id')
		.validate((input) => input)
		.datastore({
			ancestor: ({ data }) => datastoreKey('integration_ancestor_search_parent', data.parentId),
			ancestorFields: ['parentId']
		})
		.search('elasticsearch', ['title'])
		.attach(IntegrationAncestorSearchRecord);
	try {
		const search = await createElasticsearchSearchAdapter({ client, indexPrefix: prefix });
		await runSearchAdapterContract(search, {
			settleMs: 10000,
			pollIntervalMs: 500,
			nativeProbe: async ({ adapter, model }) => {
				const nativeProbeIndex = `${prefix}${model.name}`.toLowerCase();
				try {
					await adapter.index(model, 900, {
						id: 900,
						title: 'native probe needle',
						score: 90,
						tags: ['native'],
						profile: { city: 'Seoul' }
					});
					await client.indices.refresh({ index: nativeProbeIndex });
					const nativeOnlyModel = { ...model, searchIndexes: [] };
					const result = await adapter.search(nativeOnlyModel, 'ignored', {
						native: { query: { match: { title: 'native probe needle' } } }
					});
					assert.deepEqual(result.list.map((item) => item.id), [900]);
				} finally {
					await adapter.delete(model, 900).catch(() => undefined);
					await client.indices.refresh({ index: nativeProbeIndex }).catch(() => undefined);
				}
			}
		});
		const context = createActiveTs({
			stores: { default: new MemoryStoreAdapter() },
			search: { elasticsearch: search },
			defaultSearch: 'elasticsearch'
		});
		const meta = context.meta(IntegrationSearchRecord);
		const ancestorMeta = context.meta(IntegrationAncestorSearchRecord);
		await search.index(meta, 1, { id: 1, title: 'needle title' });
		await client.indices.refresh({ index: `${prefix}${meta.name}`.toLowerCase() });
		const result = await search.search(meta, 'needle', { limit: 10 });
		assert.deepEqual(result.list.map((item) => item.id), [1]);
		await search.index(ancestorMeta, 1, { id: 1, parentId: 10, title: 'left ancestor needle' });
		await search.index(ancestorMeta, 1, { id: 1, parentId: 20, title: 'right ancestor needle' });
		await client.indices.refresh({ index: `${prefix}${ancestorMeta.name}`.toLowerCase() });
		const ancestorResult = await search.search(ancestorMeta, 'needle', { limit: 10 });
		assert.deepEqual(
			ancestorResult.list.map((item) => `${item.id}:${item.parentId}`).sort(),
			['1:10', '1:20']
		);
		ran++;
		ranTargets.push('elasticsearch');
	} finally {
		await client.indices.delete({ index: `${prefix}*` }).catch(() => undefined);
		await client.close();
	}
}

assert.ok(ran > 0, 'No integration targets were selected.');
assert.deepEqual(
	[...ranTargets].sort(),
	[...targets].sort(),
	'Every requested active-ts integration target must run.'
);
console.log(`active-ts integration smoke passed for ${ran} target(s): ${ranTargets.join(', ')}.`);
