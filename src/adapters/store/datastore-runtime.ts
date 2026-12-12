import { datastoreMember, datastoreOptionalMethod, ownFactoryOptionValue } from './datastore-client-properties.js';
import { datastorePhysicalCacheScope, resolveDatastorePhysicalIdentity } from './datastore-identity.js';
import { closeOwnedDatastoreClient } from './datastore-lifecycle.js';
import { createAdapterCloser } from '../../core/adapter-lifecycle.js';
import { createHash, randomInt, randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import {
	ActiveTsConfigurationError,
	ActiveTsConflictError,
	ActiveTsNotFoundError,
	ActiveTsUnknownTransactionOutcomeError,
	ActiveTsValidationError,
	safeErrorMessage
} from '../../core/errors.js';
import { confirmTransactionRollback, markTransactionRollbackSkipped, ownErrorValue } from '../../core/error-classification.js';
import {
	ACTIVE_TS_ENTITY_KEY,
	MAX_SAFE_CURSOR_LENGTH,
	assertSafeCursor,
	assertSafeEntityId,
	assertSafeEntityIdArray,
	assertSafeFieldPath,
	assertSafeLimit,
	assertSafeOffset,
	assertSafePhysicalIdentifierLength,
	assertSafeSchemaIdentifier,
	assertSafeTopLevelField,
	attachEntityKey,
	clonePortableDataObject,
	cloneSafeDataObject,
	cloneSafeDataObjectWithoutActiveEntityKey,
	defineDataProperty
} from '../../core/safe-keys.js';
import { snapshotArrayInput } from '../../core/array-input.js';
import { aggregateRows, assertAggregateSpecsCompatibleWithModel, normalizeAggregateRow } from '../../core/aggregate.js';
import { compareRowToCursor, compareRowsBySort, cursorValues, sortWithStableId, type CursorSort } from '../../core/cursor.js';
import { stableSortedCopy } from './datastore-row-sort.js';
import { entityIdFromCanonicalKey, entityIdFromKey, entityIdKey, filterRows, pickFields, valueFor } from '../../core/query-utils.js';
import { snapshotAdapterModel } from '../../core/adapter-model.js';
import {
	assertStoreDataMatchesId,
	assertStorePlanSupported,
	createCloseGuardedStoreAdapter,
	datastorePayloadCanResolveAncestor,
	datastorePayloadHasAncestorFields,
	datastorePayloadResolvedAncestor,
	datastoreWritePayloadAncestorCandidates,
	inheritAdapterTransactionOperationCarrier,
	markStoreTrustsDatastoreEntityKeyRows,
	normalizeStoreAggregatePlan,
	normalizeStoreAggregateResult,
	normalizeStoreQueryResultForModel,
	normalizeStoreQueryPlan,
	normalizeStoreReadOptions,
	normalizeStoreTransactionOptions,
	normalizeStoreWriteOptions,
	trackAdapterTransactionOperation,
	validateStoreQueryReadOptions
} from '../../core/store-options.js';
import {
	assertNativeDatastoreEntityId,
	datastoreAncestorFromEntityKey,
	datastoreEntityIdFromNativeNumeric,
	datastoreEntityKeyNamespace,
	datastoreKeyIdentity,
	datastoreKeyPathValues,
	datastoreKeyWithNamespace,
	normalizeDatastoreKey,
	normalizeDatastoreReadPolicy,
	type DatastoreReadPolicy,
	type DatastoreKeyEncoding
} from '../../core/datastore-key.js';
import { datastoreInt64IdValue, isDatastoreInt64Id } from '../../core/datastore-int64-id.js';
export {
	datastoreInt64Id,
	datastoreInt64IdValue,
	isDatastoreInt64Id,
	type DatastoreInt64Id
} from '../../core/datastore-int64-id.js';
import { datastoreSchemaAncestorModes, normalizeSchemaModels } from '../../core/schema-utils.js';
import { normalizeStoreSchemaApplyOptions } from '../../core/schema-options.js';
import { normalizeAggregatePlanFieldTypes, normalizeQueryPlanFieldTypes } from '../../core/field-types.js';
import {
	assertNoAggregateFieldCodecSpecs,
	copyFieldCodecQueryOperandMarker,
	encodeAggregatePlanFieldCodecs,
	encodeQueryPlanFieldCodecs,
	stripFieldCodecQueryOperandMarker
} from '../../core/field-codecs.js';
import { JSON_PARSE, JSON_STRINGIFY } from '../../core/json-intrinsics.js';
import { validateDatastoreUnindexedMetadata } from '../../core/model-metadata-invariants.js';
import { DatastoreBulkMutationError } from './datastore-bulk-error.js';
export { DatastoreBulkMutationError, type DatastoreBulkMutationRange } from './datastore-bulk-error.js';
import {
	runDatastoreTypedNumberMigration,
	type DatastoreTypedNumberMigrationOptions,
	type DatastoreTypedNumberMigrationReport
} from './datastore-typed-number-migration.js';
import {
	assertDatastoreQueryLimits,
	assertGoogleMinMaxInequalityOrder,
	assertGoogleInequalitySortOrder,
	assertGoogleSortableFieldsDeclared
} from './google-query-constraints.js';
import {
	iterableToArray,
	MAP_DELETE,
	MAP_ENTRIES,
	MAP_GET,
	MAP_HAS,
	MAP_SET,
	MAP_VALUES,
	SET_ADD,
	SET_HAS,
	WEAKMAP_GET,
	WEAKMAP_SET,
	WEAKSET_ADD,
	WEAKSET_DELETE,
	WEAKSET_HAS
} from '../../core/collection-intrinsics.js';
import type {
	AggregatePlan,
	EntityId,
	DatastoreKey,
	FieldType,
	QueryPlan,
	QueryResult,
	ResolvedModelMeta,
	SchemaPlan,
	SortDirection,
	TransactionOptions,
	ModelTransactionOptions,
	StoreAdapter,
	StoreReadOptions,
	StoreTransactionOptions,
	StoreWriteOptions
} from '../../core/types.js';

type DatastoreSdkLoader = () => Promise<{ Datastore: any }>;

/** The Datastore RPC an adapter call is about to start. */
export type DatastoreRpcOperation =
	| 'lookup'
	| 'runQuery'
	| 'runAggregationQuery'
	| 'beginTransaction'
	| 'commit'
	| 'rollback';
/**
 * Returns SDK `gaxOptions` for one Datastore call, such as `{ timeout }` or a
 * transport's cancellation options. It runs in the caller's async context
 * immediately before the SDK call; the returned object is passed unchanged.
 */
export type DatastoreGaxOptionsProvider = (
	call: Readonly<{ operation: DatastoreRpcOperation }>
) => object | undefined;

/**
 * How values of `fieldType(path, 'number')` fields are stored. `'sdk'` (the
 * default) keeps the SDK encoding: integer-valued numbers are integers and
 * other numbers are doubles, and Datastore orders every integer below every
 * double. `'double'` stores and queries every such value as a double, so
 * native filters, sorts, min/max and cursors compare them numerically; rewrite
 * existing entities with `migrateDatastoreTypedNumbers()` before enabling it on
 * a populated kind.
 */
export type DatastoreTypedNumberEncoding = 'sdk' | 'double';

export type DatastoreStoreOptions = {
	client?: any;
	datastoreOptions?: Record<string, any>;
	gaxOptions?: DatastoreGaxOptionsProvider;
	namespace?: string;
	cacheScope?: string;
	keyEncoding?: DatastoreKeyEncoding;
	keySymbol?: symbol;
	typedNumbers?: DatastoreTypedNumberEncoding;
	allowAggregateScanFallback?: boolean;
	allowQueryScanFallback?: boolean;
	requireAncestorTransactionQueries?: boolean;
};
export type DatastoreNamespaceStoreFactoryOptions = {
	client?: any;
	datastoreOptions?: Record<string, any>;
	gaxOptions?: DatastoreGaxOptionsProvider;
	cacheScopePrefix?: string;
	keyEncoding?: DatastoreKeyEncoding;
	keySymbol?: symbol;
	typedNumbers?: DatastoreTypedNumberEncoding;
	allowAggregateScanFallback?: boolean;
	allowQueryScanFallback?: boolean;
	requireAncestorTransactionQueries?: boolean;
	namespace?: never;
	cacheScope?: never;
};
export type DatastoreNamespaceStoreFactory = {
	readonly forNamespace: (namespace?: string) => Promise<DatastoreStoreAdapter>;
	/**
	 * Closes the SDK client this factory created. Adapters from forNamespace()
	 * share that client and do not own it, so their close() is a no-op. An
	 * injected client stays caller-owned and this is a no-op as well.
	 */
	readonly close: () => Promise<void>;
};
export type DatastoreBulkMutationOptions = {
	atomic?: boolean;
	chunkSize?: number;
};
export type DatastoreBulkUpsertEntry = {
	readonly id: EntityId;
	readonly data: Record<string, unknown>;
	readonly options?: StoreWriteOptions;
};
export type DatastoreBulkDeleteEntry = EntityId | {
	readonly id: EntityId;
	readonly options?: StoreWriteOptions;
};
export type DatastoreBulkOperations = {
	readonly upsertMany: (
		model: ResolvedModelMeta,
		entries: readonly DatastoreBulkUpsertEntry[],
		options?: DatastoreBulkMutationOptions
	) => Promise<void>;
	readonly deleteMany: (
		model: ResolvedModelMeta,
		entries: readonly DatastoreBulkDeleteEntry[],
		options?: DatastoreBulkMutationOptions
	) => Promise<void>;
};
export type DatastoreStoreAdapter = StoreAdapter & {
	readonly bulk: DatastoreBulkOperations;
};
export type { DatastoreKeyEncoding } from '../../core/datastore-key.js';
export type DatastoreIdInventoryClassification =
	| 'match'
	| 'type-mismatch'
	| 'value-mismatch'
	| 'missing-payload-id'
	| 'invalid-payload-id'
	| 'unsupported-key';
export type DatastoreIdInventoryKeyPart = {
	readonly kind: string;
	readonly storage: 'id' | 'name';
	readonly value: string;
};
export type DatastoreIdInventoryKey = {
	readonly path: readonly DatastoreIdInventoryKeyPart[];
	readonly namespace?: string;
};
export type DatastoreIdInventoryPayload =
	| { readonly type: 'missing' }
	| { readonly type: 'invalid'; readonly actualType: string }
	| { readonly type: 'string'; readonly value: string }
	| { readonly type: 'number'; readonly value: number }
	| { readonly type: 'int64'; readonly value: string };
export type DatastoreIdInventoryIssue = {
	readonly inventoryId: string;
	readonly issueIndex: number;
	readonly classification: Exclude<DatastoreIdInventoryClassification, 'match'>;
	readonly key: DatastoreIdInventoryKey;
	readonly payload: DatastoreIdInventoryPayload;
	readonly reason: string;
};
export type DatastoreIdInventoryOptions = {
	client: unknown;
	kind: string;
	idField?: string;
	namespace?: string;
	keySymbol?: symbol;
	pageSize?: number;
	onIssue?: (issue: DatastoreIdInventoryIssue) => void | Promise<void>;
};
export type DatastoreIdInventoryReport = {
	readonly inventoryId: string;
	readonly issueDigest: string;
	readonly kind: string;
	readonly idField: string;
	readonly namespace?: string;
	readonly scanned: number;
	readonly pages: number;
	readonly counts: Readonly<Record<DatastoreIdInventoryClassification, number>>;
};
export {
	applyDatastoreIdRepairManifest,
	createDatastoreIdRepairManifest
} from './datastore-id-repair.js';
export type {
	DatastoreIdRepairApplyOptions,
	DatastoreIdRepairApplyReport,
	DatastoreIdRepairDescendantPolicy,
	DatastoreIdRepairInventorySummary,
	DatastoreIdRepairManifest,
	DatastoreIdRepairOperation,
	DatastoreIdRepairPayload,
	DatastoreIdRepairPlanOptions,
	DatastoreIdRepairPolicy
} from './datastore-id-repair.js';
export type {
	DatastoreTypedNumberMigrationMode,
	DatastoreTypedNumberMigrationOptions,
	DatastoreTypedNumberMigrationReport,
	DatastoreTypedNumberMigrationSkip,
	DatastoreTypedNumberMigrationSkipReason
} from './datastore-typed-number-migration.js';
export type DatastoreTransactionNativeOptions = {
	gaxOptions?: Record<string, unknown>;
	commitGaxOptions?: Record<string, unknown>;
	rollbackGaxOptions?: Record<string, unknown>;
	maxAttempts?: number;
	retryInitialDelayMs?: number;
	retryMaxDelayMs?: number;
	retryJitter?: boolean;
};
export type DatastoreStoreTransactionOptions = Omit<StoreTransactionOptions, 'native'> & {
	native?: DatastoreTransactionNativeOptions;
};
export type DatastoreTransactionOptions = Omit<TransactionOptions, 'native'> & {
	native?: DatastoreTransactionNativeOptions;
};
export type DatastoreModelTransactionOptions = Omit<ModelTransactionOptions, 'native'> & {
	native?: DatastoreTransactionNativeOptions;
};

export function datastoreStoreTransactionOptions(
	options: DatastoreStoreTransactionOptions
): DatastoreStoreTransactionOptions {
	return options;
}

export function datastoreTransactionOptions(options: DatastoreTransactionOptions): DatastoreTransactionOptions {
	return options;
}

export function datastoreModelTransactionOptions(
	options: DatastoreModelTransactionOptions
): DatastoreModelTransactionOptions {
	return options;
}

export async function inventoryDatastoreIds(
	options: DatastoreIdInventoryOptions,
	loadSdk?: DatastoreSdkLoader
): Promise<DatastoreIdInventoryReport> {
	const safeOptions = normalizeDatastoreIdInventoryOptions(options);
	const inventoryId = randomUUID();
	const issueHash = createHash('sha256');
	const createQuery = datastoreMethod(
		safeOptions.client,
		'createQuery',
		'Datastore ID inventory client.createQuery'
	);
	const runQuery = datastoreMethod(
		safeOptions.client,
		'runQuery',
		'Datastore ID inventory client.runQuery'
	);
	let keySymbol = safeOptions.keySymbol;
	if (keySymbol === undefined) {
		const clientKeySymbol = datastoreMember(
			safeOptions.client,
			'KEY',
			'Datastore ID inventory client.KEY'
		);
		if (clientKeySymbol !== undefined && typeof clientKeySymbol !== 'symbol') {
			throw new ActiveTsConfigurationError('Datastore ID inventory client.KEY must be a symbol.');
		}
		keySymbol = typeof clientKeySymbol === 'symbol' ? clientKeySymbol : await resolveDatastoreKeySymbol(loadSdk);
	}
	let query = normalizeDatastoreQuery(
		safeOptions.namespace === undefined
			? createQuery(safeOptions.kind)
			: createQuery(safeOptions.namespace, safeOptions.kind),
		'Datastore ID inventory query'
	);
	query = normalizeDatastoreQuery(
		datastoreMethod(query, 'limit', 'Datastore ID inventory query.limit')(safeOptions.pageSize),
		'Datastore ID inventory query'
	);
	const counts: Record<DatastoreIdInventoryClassification, number> = {
		match: 0,
		'type-mismatch': 0,
		'value-mismatch': 0,
		'missing-payload-id': 0,
		'invalid-payload-id': 0,
		'unsupported-key': 0
	};
	const seenCursors = new Set<string>();
	let scanned = 0;
	let pages = 0;
	let issueIndex = 0;
	while (true) {
		const result = datastoreResultTuple(
			await runQuery(query),
			'Datastore ID inventory runQuery'
		);
		if (!Object.prototype.hasOwnProperty.call(result, 0)) {
			throw new ActiveTsValidationError('Datastore ID inventory runQuery result[0] is required.');
		}
		if (!Object.prototype.hasOwnProperty.call(result, 1)) {
			throw new ActiveTsValidationError('Datastore ID inventory runQuery result[1] is required.');
		}
		const entities = datastoreQueryEntities(result[0]);
		const pageInfo = datastoreIdInventoryPageInfo(result[1]);
		pages++;
		if (pageInfo.more && SET_HAS.call(seenCursors, pageInfo.cursor!)) {
			// The emulator repeats its terminal cursor with an empty page.
			if (entities.length === 0) break;
			throw new ActiveTsValidationError('Datastore ID inventory query returned a repeated non-empty page cursor.');
		}
		for (let index = 0; index < entities.length; index++) {
			const parsedKey = datastoreIdInventoryKey(
				entities[index],
				keySymbol,
				safeOptions.kind,
				safeOptions.namespace,
				`Datastore ID inventory entity[${index}]`
			);
			const payload = datastoreIdInventoryPayload(
				entities[index],
				safeOptions.idField,
				`Datastore ID inventory entity[${index}]`
			);
			const classified = classifyDatastoreIdInventory(parsedKey, payload, safeOptions.idField);
			counts[classified.classification]++;
			scanned++;
			if (classified.classification !== 'match') {
				const issue = Object.freeze({
					inventoryId,
					issueIndex,
					classification: classified.classification,
					key: parsedKey.key,
					payload,
					reason: classified.reason
				});
				issueHash.update(JSON_STRINGIFY(issue));
				issueHash.update('\n');
				if (safeOptions.onIssue !== undefined) await safeOptions.onIssue(issue);
				issueIndex++;
			}
		}
		if (!pageInfo.more) break;
		const cursor = pageInfo.cursor!;
		SET_ADD.call(seenCursors, cursor);
		query = normalizeDatastoreQuery(
			datastoreMethod(query, 'start', 'Datastore ID inventory query.start')(cursor),
			'Datastore ID inventory query'
		);
	}
	return Object.freeze({
		inventoryId,
		issueDigest: `sha256:${issueHash.digest('hex')}`,
		kind: safeOptions.kind,
		idField: safeOptions.idField,
		namespace: safeOptions.namespace,
		scanned,
		pages,
		counts: Object.freeze({ ...counts })
	});
}

/**
 * Rewrites the entities of a model's kind so every number at a
 * `fieldType(path, 'number')` path is stored as a double, which makes a
 * populated kind ready for `typedNumbers: 'double'`. `mode: 'dry-run'` only
 * reports; `mode: 'apply'` rewrites each entity in its own transaction.
 */
export function migrateDatastoreTypedNumbers(
	options: DatastoreTypedNumberMigrationOptions,
	loadSdk?: DatastoreSdkLoader
): Promise<DatastoreTypedNumberMigrationReport> {
	// A migrated entity must be what this adapter writes with typedNumbers:
	// 'double', so the helper takes the kind, the index exclusions and the typed
	// number traversal from the adapter.
	return runDatastoreTypedNumberMigration(options, {
		kindName: datastoreKindName,
		excludeFromIndexes: datastoreExcludeFromIndexes,
		mapTypedNumberFields: mapDatastoreTypedNumberFields,
		entityKey: (entity, keySymbol, kind, namespace, context) => ({
			key: datastoreIdInventoryKey(entity, keySymbol, kind, namespace, context).key,
			sdkKey: datastoreEntityKey(entity, keySymbol)
		}),
		resolveKeySymbol: () => resolveDatastoreKeySymbol(loadSdk),
		isAbortedError: isDatastoreAbortedError
	});
}

type NormalizedDatastoreClient = ReturnType<typeof normalizeDatastoreClient>;
type DatastoreTransactionFactory = (options?: { readOnly?: boolean }) => unknown;
type DatastoreTransactionMutation =
	| { operation: 'create' | 'update'; model: ResolvedModelMeta; id: EntityId; data: any; options: StoreWriteOptions }
	| { operation: 'delete'; model: ResolvedModelMeta; id: EntityId; options: StoreWriteOptions; existed: boolean };

/** Attempts for a version-checked write outside a transaction; ABORTED commits retry. */
const OPTIMISTIC_WRITE_ATTEMPTS = 3;

function datastoreVersionMatches(row: unknown, expectedVersion: number) {
	return (
		!!row &&
		typeof row === 'object' &&
		Object.prototype.hasOwnProperty.call(row, 'version') &&
		(row as { version?: unknown }).version === expectedVersion
	);
}

function datastoreOptimisticLockConflict(model: ResolvedModelMeta, id: EntityId, expectedVersion: number) {
	return new ActiveTsConflictError(
		`Optimistic lock failed for ${model.name}:${String(id)}. Expected version ${expectedVersion}.`
	);
}

// The buffered transaction has already compared the version against its own
// read. Replaying the mutation into the SDK transaction must not repeat it.
function withoutExpectedVersion(options: StoreWriteOptions): StoreWriteOptions {
	if (options.expectedVersion === undefined) return options;
	const { expectedVersion: _checked, ...rest } = options;
	return rest;
}
const DATASTORE_OPTION_KEYS = [
	'client',
	'datastoreOptions',
	'gaxOptions',
	'namespace',
	'cacheScope',
	'keyEncoding',
	'keySymbol',
	'typedNumbers',
	'allowAggregateScanFallback',
	'allowQueryScanFallback',
	'requireAncestorTransactionQueries'
] as const;
const DATASTORE_NAMESPACE_FACTORY_OPTION_KEYS = [
	'client',
	'datastoreOptions',
	'gaxOptions',
	'cacheScopePrefix',
	'keyEncoding',
	'keySymbol',
	'typedNumbers',
	'allowAggregateScanFallback',
	'allowQueryScanFallback',
	'requireAncestorTransactionQueries'
] as const;
const DATASTORE_TRANSACTION_NATIVE_OPTION_KEYS = [
	'gaxOptions',
	'commitGaxOptions',
	'rollbackGaxOptions',
	'maxAttempts',
	'retryInitialDelayMs',
	'retryMaxDelayMs',
	'retryJitter'
] as const;
const DATASTORE_BULK_MUTATION_OPTION_KEYS = ['atomic', 'chunkSize'] as const;
const DATASTORE_BULK_UPSERT_ENTRY_KEYS = ['id', 'data', 'options'] as const;
const DATASTORE_BULK_DELETE_ENTRY_KEYS = ['id', 'options'] as const;
const DATASTORE_ID_INVENTORY_OPTION_KEYS = [
	'client',
	'kind',
	'idField',
	'namespace',
	'keySymbol',
	'pageSize',
	'onIssue'
] as const;
const DATASTORE_SCAN_FALLBACK_PAGE_SIZE = 500;
const DATASTORE_LOOKUP_MAX_KEYS = 1000;
const DATASTORE_AGGREGATE_MAX_SPECS = 5;
const DATASTORE_MAX_ENTITY_BYTES = 1_048_572;
const DATASTORE_SAFE_BULK_REQUEST_BYTES = 8 * 1024 * 1024;
const DATASTORE_BULK_REQUEST_OVERHEAD_BYTES = 4 * 1024;
const DATASTORE_BULK_MUTATION_OVERHEAD_BYTES = 64;
const DATASTORE_RETRY_INITIAL_DELAY_MS = 25;
const DATASTORE_RETRY_MAX_DELAY_MS = 1000;
const DATASTORE_RETRY_DELAY_LIMIT_MS = 60_000;
const DATASTORE_SCAN_FALLBACK_INCOMPLETE_RESULTS = new WeakSet<object>();

export function createDatastoreIndexYaml(models: ResolvedModelMeta | ResolvedModelMeta[]): string {
	const modelList = Array.isArray(models) ? models : [models];
	const safeModels = normalizeSchemaModels(modelList, 'Datastore index.yaml models');
	assertDatastoreSchemaModelsSupported(safeModels);
	const entries: Array<{ kind: string; ancestor: boolean; fields: string[]; directions: SortDirection[] }> = [];
	const seen = new Set<string>();
	for (let modelIndex = 0; modelIndex < safeModels.length; modelIndex++) {
		const model = safeModels[modelIndex];
		const kind = kindForIndexYaml(model);
		const ancestorModes = datastoreSchemaAncestorModes(
			datastoreSchemaHasAncestor(model, 'Datastore index.yaml model')
		);
		for (let modeIndex = 0; modeIndex < ancestorModes.length; modeIndex++) {
			const ancestor = ancestorModes[modeIndex];
			for (let indexIndex = 0; indexIndex < model.indexes.length; indexIndex++) {
				const index = model.indexes[indexIndex];
				const { fields, directions } = datastoreRuntimeIndex(
					model,
					index.fields,
					index.directions,
					'Datastore index.yaml field'
				);
				const identity = datastoreIndexDedupeIdentity(kind, ancestor, fields, directions);
				if (SET_HAS.call(seen, identity)) continue;
				SET_ADD.call(seen, identity);
				entries[entries.length] = { kind, ancestor, fields, directions };
			}
		}
	}
	if (!entries.length) return 'indexes: []\n';
	const lines = ['indexes:'];
	for (let entryIndex = 0; entryIndex < entries.length; entryIndex++) {
		const entry = entries[entryIndex];
		lines[lines.length] = `- kind: ${datastoreYamlString(entry.kind)}`;
		lines[lines.length] = `  ancestor: ${entry.ancestor ? 'yes' : 'no'}`;
		lines[lines.length] = '  properties:';
		for (let fieldIndex = 0; fieldIndex < entry.fields.length; fieldIndex++) {
			lines[lines.length] = `  - name: ${datastoreYamlString(entry.fields[fieldIndex])}`;
			lines[lines.length] = `    direction: ${entry.directions[fieldIndex]}`;
		}
	}
	return `${lines.join('\n')}\n`;
}

function indexDirections(directions: readonly SortDirection[] | undefined, fieldCount: number) {
	const safeDirections: SortDirection[] = [];
	for (let index = 0; index < fieldCount; index++) safeDirections[index] = directions?.[index] ?? 'asc';
	return safeDirections;
}

function datastoreRuntimeIndex(
	model: ResolvedModelMeta,
	rawFields: readonly string[],
	rawDirections: readonly SortDirection[] | undefined,
	context: string
) {
	const fields = datastoreFieldList(rawFields, context);
	const directions = indexDirections(rawDirections, fields.length);
	let hasIdField = false;
	for (let index = 0; index < fields.length; index++) {
		if (fields[index] !== model.idField) continue;
		hasIdField = true;
		break;
	}
	if (!hasIdField) {
		fields[fields.length] = assertSafeDatastoreField(model.idField, context);
		directions[directions.length] = 'asc';
	}
	return { fields, directions };
}

function datastoreYamlString(value: string) {
	return JSON_STRINGIFY(value);
}

function uniqueStrings(values: readonly string[]) {
	const seen = new Set<string>();
	const result: string[] = [];
	for (const value of values) {
		if (SET_HAS.call(seen, value)) continue;
		SET_ADD.call(seen, value);
		result.push(value);
	}
	return result;
}

function keyId(entity: any, keySymbol: symbol, keyEncoding: DatastoreKeyEncoding) {
	const key = datastoreEntityKey(entity, keySymbol);
	if (key === undefined) return undefined;
	const name = datastoreKeyProperty(key, 'name');
	const id = datastoreKeyProperty(key, 'id');
	if (name !== undefined && id !== undefined) {
		throw new ActiveTsValidationError('Datastore entity key cannot contain both name and id.');
	}
	if (name !== undefined) {
		if (typeof name !== 'string') {
			throw new ActiveTsValidationError('Datastore entity key name must be a string.');
		}
		if (keyEncoding === 'native') {
			assertSafeEntityId(name, 'Datastore entity key name');
			return name;
		}
		return entityIdFromCanonicalKey(name, 'Datastore entity key name');
	}
	if (id === undefined) return undefined;
	if (typeof id === 'number') {
		if (keyEncoding === 'native') return datastoreEntityIdFromNativeNumeric(id, 'Datastore entity key id');
		assertSafeEntityId(id, 'Datastore entity key id');
		return id;
	}
	if (typeof id === 'string') {
		if (keyEncoding === 'native') return datastoreEntityIdFromNativeNumeric(id, 'Datastore entity key id');
		if (!/^-?(0|[1-9]\d*)$/.test(id)) {
			throw new ActiveTsValidationError('Datastore entity key id must be a canonical integer string.');
		}
		const parsed = Number(id);
		assertSafeEntityId(parsed, 'Datastore entity key id');
		if (String(parsed) !== id) throw new ActiveTsValidationError('Datastore entity key id must be canonical.');
		return parsed;
	}
	throw new ActiveTsValidationError('Datastore entity key id must be a number or numeric string.');
}

function assertSafeDatastoreField(field: unknown, context = 'Datastore field') {
	const safeField = assertSafeFieldPath(field, context);
	if (safeField.includes('/')) throw new ActiveTsValidationError(`${context} "${safeField}" cannot contain "/".`);
	return safeField;
}

function datastoreFieldList(fields: readonly string[], context: string) {
	const safeFields: string[] = [];
	for (let index = 0; index < fields.length; index++) {
		safeFields[index] = assertSafeDatastoreField(fields[index], context);
	}
	return safeFields;
}

function datastoreProjectionFields(
	fields: readonly string[],
	where: QueryPlan['where'],
	context: string
) {
	const safeFields = datastoreFieldList(uniqueStrings(fields), context);
	for (let fieldIndex = 0; fieldIndex < safeFields.length; fieldIndex++) {
		const field = safeFields[fieldIndex];
		// A projection returns an embedded property as one flat "a.b" property
		// instead of a nested value, so dotted paths read the full entity.
		if (field.includes('.')) return undefined;
		for (let whereIndex = 0; whereIndex < where.length; whereIndex++) {
			const condition = where[whereIndex];
			if (condition.field !== field) continue;
			if (condition.op === '=' || condition.op === 'in' || condition.op === 'isNull') return undefined;
		}
	}
	return safeFields;
}

function kindForIndexYaml(model: ResolvedModelMeta) {
	return assertSafePhysicalIdentifierLength(
		assertSafeSchemaIdentifier(model.name, 'Datastore index.yaml kind name'),
		'Datastore index.yaml kind name'
	);
}

function datastoreKindName(model: ResolvedModelMeta) {
	return assertSafePhysicalIdentifierLength(
		assertSafeSchemaIdentifier(model.name, 'Datastore kind name'),
		'Datastore kind name'
	);
}

const DATASTORE_ENCODED_PROPERTY = { enumerable: true, configurable: true, writable: true } as const;

function isPlainDatastoreRecord(value: object) {
	const prototype = Object.getPrototypeOf(value);
	return prototype === Object.prototype || prototype === null;
}

function encodeDatastoreUnsafeIntegerNumbers(
	value: unknown,
	double: ((value: number) => unknown) | undefined,
	context: string
): unknown {
	if (typeof value === 'number') {
		if (!Number.isInteger(value) || Number.isSafeInteger(value)) return value;
		if (!double) {
			throw new ActiveTsValidationError(
				`${context} contains ${value}, an integer-valued number outside the safe-integer range, which Datastore cannot store exactly without client.double().`
			);
		}
		return double(value);
	}
	if (!value || typeof value !== 'object') return value;
	if (Array.isArray(value)) {
		let copy: unknown[] | undefined;
		for (let index = 0; index < value.length; index++) {
			const item = value[index];
			const encoded = encodeDatastoreUnsafeIntegerNumbers(item, double, context);
			if (encoded === item && copy === undefined) continue;
			if (copy === undefined) {
				copy = [];
				for (let previous = 0; previous < index; previous++) copy[previous] = value[previous];
			}
			copy[index] = encoded;
		}
		return copy ?? value;
	}
	if (!isPlainDatastoreRecord(value)) return value;
	let copy: Record<string, unknown> | undefined;
	const record = value as Record<string, unknown>;
	const keys = Object.keys(record);
	for (let index = 0; index < keys.length; index++) {
		const key = keys[index];
		const item = record[key];
		const encoded = encodeDatastoreUnsafeIntegerNumbers(item, double, context);
		if (encoded === item) continue;
		if (copy === undefined) {
			copy = {};
			for (let previous = 0; previous < keys.length; previous++) {
				defineDataProperty(copy, keys[previous], record[keys[previous]], DATASTORE_ENCODED_PROPERTY);
			}
		}
		defineDataProperty(copy, key, encoded, DATASTORE_ENCODED_PROPERTY);
	}
	return copy ?? value;
}

// Datastore orders every integer below every double, and the SDK sends
// integer-valued numbers as integers. With typedNumbers: 'double', every number
// Datastore indexes under a fieldType(path, 'number') property is a double:
// the value at that path and, because Datastore indexes each array element
// under the property name, the numbers inside arrays on the path.
function encodeDatastoreTypedNumberFields(
	model: ResolvedModelMeta,
	data: unknown,
	double: (value: number) => unknown
): unknown {
	return mapDatastoreTypedNumberFields(model, data, (value) => typeof value === 'number' ? double(value) : value);
}

// Maps the value at every fieldType(path, 'number') path and each array
// element along it. The typed number migration walks stored entities with the
// same traversal, so it converts exactly the values the adapter would encode.
function mapDatastoreTypedNumberFields(
	model: ResolvedModelMeta,
	data: unknown,
	map: (value: unknown, field: string) => unknown
): unknown {
	let mapped = data;
	for (const [field, type] of MAP_ENTRIES.call(model.fieldTypes) as Iterable<[string, FieldType]>) {
		if (type !== 'number') continue;
		mapped = mapDatastoreValuesAtPath(mapped, field.split('.'), 0, (value) => map(value, field));
	}
	return mapped;
}

function mapDatastoreValuesAtPath(
	value: unknown,
	path: string[],
	depth: number,
	map: (value: unknown) => unknown
): unknown {
	if (Array.isArray(value)) {
		let copy: unknown[] | undefined;
		for (let index = 0; index < value.length; index++) {
			const item = value[index];
			const encoded = mapDatastoreValuesAtPath(item, path, depth, map);
			if (encoded === item && copy === undefined) continue;
			if (copy === undefined) {
				copy = [];
				for (let previous = 0; previous < index; previous++) copy[previous] = value[previous];
			}
			copy[index] = encoded;
		}
		return copy ?? value;
	}
	if (depth === path.length) return map(value);
	if (!value || typeof value !== 'object' || !isPlainDatastoreRecord(value)) return value;
	const record = value as Record<string, unknown>;
	const key = path[depth];
	if (!Object.prototype.hasOwnProperty.call(record, key)) return value;
	const item = record[key];
	const encoded = mapDatastoreValuesAtPath(item, path, depth + 1, map);
	if (encoded === item) return value;
	const copy: Record<string, unknown> = {};
	const keys = Object.keys(record);
	for (let index = 0; index < keys.length; index++) {
		const property = keys[index];
		defineDataProperty(copy, property, property === key ? encoded : record[property], DATASTORE_ENCODED_PROPERTY);
	}
	return copy;
}

// Query operands on a double-encoded typed number field must be doubles too,
// or Datastore compares them as integers below every stored double.
function encodeDatastoreTypedNumberOperands(
	model: ResolvedModelMeta,
	where: QueryPlan['where'][number],
	double: (value: number) => unknown
): QueryPlan['where'][number] {
	if (MAP_GET.call(model.fieldTypes, where.field) !== 'number') return where;
	const encode = (value: unknown) => typeof value === 'number' ? double(value) : value;
	if (where.op === 'in' && Array.isArray(where.value)) {
		const values: unknown[] = [];
		for (let index = 0; index < where.value.length; index++) values[index] = encode(where.value[index]);
		return { ...where, value: values };
	}
	const encoded = { ...where, value: encode(where.value) };
	if (Object.prototype.hasOwnProperty.call(where, 'value2')) encoded.value2 = encode(where.value2);
	return encoded;
}

function applyDatastoreWhere(query: any, where: QueryPlan['where'][number]) {
	const field = assertSafeDatastoreField(where.field, 'Datastore query field');
	if (where.op === 'in') return datastoreMethod(query, 'filter', 'Datastore query.filter')(field, 'IN', where.value);
	if (where.op === 'between')
		return datastoreMethod(
			normalizeDatastoreQuery(
				datastoreMethod(query, 'filter', 'Datastore query.filter')(field, '>=', where.value),
				'Datastore query'
			),
			'filter',
			'Datastore query.filter'
		)(field, '<=', where.value2);
	if (where.op === 'isNull') return datastoreMethod(query, 'filter', 'Datastore query.filter')(field, '=', null);
	if (where.op === 'isNotNull') return datastoreMethod(query, 'filter', 'Datastore query.filter')(field, '!=', null);
	if (where.op === 'contains')
		throw new ActiveTsConfigurationError('Datastore adapter does not support contains queries.');
	if (where.op === 'arrayContains' || where.op === 'textContains' || where.op === 'jsonContains')
		throw new ActiveTsConfigurationError(`Datastore adapter does not support ${where.op} queries.`);
	if (where.op === 'startsWith')
		throw new ActiveTsConfigurationError('Datastore adapter does not support safe startsWith queries.');
	if (where.op === '<' || where.op === '<=') {
		// Datastore orders null below every other value and does not restrict an
		// upper bound to the operand's type, so `< value` also matches null.
		// Portable range filters never match null; bound the range from below.
		return datastoreMethod(
			normalizeDatastoreQuery(
				datastoreMethod(query, 'filter', 'Datastore query.filter')(field, '>', null),
				'Datastore query'
			),
			'filter',
			'Datastore query.filter'
		)(field, where.op, where.value);
	}
	return datastoreMethod(query, 'filter', 'Datastore query.filter')(field, where.op, where.value);
}

// A portable candidate query filters every page in process, so its native
// filters must only select candidates and never omit a portable match.
// Datastore orders every integer below every double: a fractional lower bound
// skips larger integers, and an integer upper bound skips smaller doubles.
// Widen such bounds to the other representation; the in-process filter
// applies the exact bound.
function datastoreCandidateWhere(where: QueryPlan['where'][number]): QueryPlan['where'] {
	const lower = (value: unknown): QueryPlan['where'][number] | undefined =>
		typeof value === 'number' && !Number.isInteger(value)
			? { field: where.field, op: '>=', value: Math.floor(value) }
			: undefined;
	// A fractional operand is sent as a double; past 2 ** 52 none is left, so
	// such an integer upper bound is dropped from the native query.
	const upper = (value: unknown): QueryPlan['where'] | undefined => {
		if (typeof value !== 'number' || !Number.isInteger(value)) return undefined;
		const fractional = value + 0.5;
		return Number.isInteger(fractional) ? [] : [{ field: where.field, op: '<', value: fractional }];
	};
	if (where.op === '>' || where.op === '>=') {
		const widened = lower(where.value);
		return widened ? [widened] : [where];
	}
	if (where.op === '<' || where.op === '<=') return upper(where.value) ?? [where];
	if (where.op === 'between') {
		return [
			lower(where.value) ?? { field: where.field, op: '>=', value: where.value },
			...(upper(where.value2) ?? [{ field: where.field, op: '<=', value: where.value2 }])
		];
	}
	return [where];
}

function datastorePlanNeedsPortableScalarFilter(model: ResolvedModelMeta, plan: Pick<QueryPlan, 'where'>) {
	for (let index = 0; index < plan.where.length; index++) {
		const condition = plan.where[index];
		if (condition.field === model.idField) continue;
		const op = condition.op;
		if (op !== 'isNull' && MAP_HAS.call(model.fieldTypes, condition.field)) continue;
		if (
			op === '=' || op === '!=' || op === 'in' || op === 'between' ||
			op === '>' || op === '>=' || op === '<' || op === '<=' ||
			op === 'isNull' || op === 'isNotNull'
		) return true;
	}
	return false;
}

function datastorePlanRequiresPortableFullScan(model: ResolvedModelMeta, plan: Pick<QueryPlan, 'where'>) {
	for (let index = 0; index < plan.where.length; index++) {
		const condition = plan.where[index];
		if (condition.field === model.idField) continue;
		if (condition.op === 'isNull') return true;
		if (MAP_HAS.call(model.fieldTypes, condition.field)) continue;
		if (condition.op === '!=' || condition.op === 'isNotNull') return true;
	}
	return false;
}

function datastoreNativeAggregateFiltersAreSafe(model: ResolvedModelMeta, plan: Pick<AggregatePlan, 'where'>) {
	for (let index = 0; index < plan.where.length; index++) {
		const condition = plan.where[index];
		if (condition.field === model.idField) continue;
		if (datastorePlanNeedsPortableScalarFilter(model, { where: [condition] })) return false;
	}
	return true;
}

function normalizeDatastoreEntity(entity: any, keySymbol: symbol) {
	if (!entity) return null;
	if (typeof entity !== 'object' || Array.isArray(entity)) {
		throw new ActiveTsValidationError('Datastore entity must be a plain object.');
	}
	const sourceData = datastoreEntityData(entity, keySymbol);
	return cloneSafeDataObject(sourceData, 'Datastore entity data');
}

function cloneDatastoreEntityKeyMetadata(key: unknown) {
	try {
		return structuredClone(key);
	} catch {
		throw new ActiveTsValidationError('Datastore entity key must be structured-cloneable.');
	}
}

function datastoreEntityKeyMetadata(
	key: unknown,
	keyEncoding: DatastoreKeyEncoding,
	model: ResolvedModelMeta,
	id: EntityId,
	ancestor: DatastoreKey | undefined,
	context: string
) {
	if (keyEncoding === 'active-ts') return cloneDatastoreEntityKeyMetadata(key);
	const path: DatastoreKey['path'] = [];
	if (ancestor !== undefined) {
		for (let index = 0; index < ancestor.path.length; index++) {
			path[index] = ancestor.path[index];
		}
	}
	path[path.length] = { kind: datastoreKindName(model), id };
	return normalizeDatastoreKey({
		path,
		namespace: ancestor?.namespace ?? datastoreEntityKeyNamespace(key, context)
	}, `${context} logical key`);
}

function normalizeDatastoreEntityForExpectedId(
	entity: any,
	model: ResolvedModelMeta,
	expectedId: EntityId,
	keySymbol: symbol,
	context: string,
	expectedAncestor?: DatastoreKey,
	expectedNamespace?: string,
	validatePayloadAncestor = false,
	keyEncoding: DatastoreKeyEncoding = 'active-ts'
) {
	const data = normalizeDatastoreEntity(entity, keySymbol);
	if (data === null) return null;
	const sourceKey = datastoreEntityKey(entity, keySymbol);
	let actualAncestor: DatastoreKey | undefined;
	if (sourceKey !== undefined) {
		actualAncestor = datastoreAncestorFromEntityKey(
			sourceKey,
			datastoreKindName(model),
			expectedId,
			'Datastore entity key',
			keyEncoding
		);
		const ancestorMismatch =
			expectedAncestor !== undefined &&
			(actualAncestor === undefined || datastoreKeyIdentity(actualAncestor) !== datastoreKeyIdentity(expectedAncestor));
		if (ancestorMismatch) {
			const actualIdentity = actualAncestor === undefined ? 'undefined' : datastoreKeyIdentity(actualAncestor);
			throw new ActiveTsValidationError(
				`${context} entity key must match the requested Datastore ancestor (${actualIdentity} !== ${datastoreKeyIdentity(expectedAncestor)}).`
			);
		}
		assertDatastoreReturnedEntityKeyScope(
			model,
			sourceKey,
			actualAncestor,
			expectedAncestor,
			expectedNamespace,
			context
		);
	}
	const storageId = keyId(entity, keySymbol, keyEncoding);
	if (storageId !== undefined) {
		assertSafeEntityId(storageId, `${context} entity key id`);
		if (entityIdKey(storageId) !== entityIdKey(expectedId)) {
			throw new ActiveTsValidationError(`${context} entity key must match the requested id.`);
		}
	}
	assertStoreDataMatchesId(model, expectedId, data, context);
	if (validatePayloadAncestor) {
		assertDatastorePayloadWithinScopedAncestor(
			model,
			expectedId,
			data,
			expectedAncestor,
			context,
			expectedNamespace
		);
	}
	if (sourceKey !== undefined) {
		attachEntityKey(
			data,
			datastoreEntityKeyMetadata(
				sourceKey,
				keyEncoding,
				model,
				expectedId,
				actualAncestor,
				`${context} entity key`
			)
		);
	}
	return data;
}

function normalizeDatastoreEntityForResult(
	entity: any,
	model: ResolvedModelMeta,
	keySymbol: symbol,
	context: string,
	expectedAncestor?: DatastoreKey,
	allowDescendantAncestor = false,
	expectedNamespace?: string,
	validatePayloadAncestor = false,
	keyEncoding: DatastoreKeyEncoding = 'active-ts',
	deriveMissingIdFromEntityKey = false
) {
	const data = normalizeDatastoreEntity(entity, keySymbol);
	if (data === null) {
		throw new ActiveTsValidationError(`${context} must be an entity object.`);
	}
	const storageId = keyId(entity, keySymbol, keyEncoding);
	let rowId = valueFor(data, model.idField);
	if (deriveMissingIdFromEntityKey && storageId !== undefined && (rowId === undefined || rowId === null)) {
		assertSafeEntityId(storageId, `${context} entity key id`);
		defineDataProperty(data, model.idField, storageId, {
			enumerable: true,
			configurable: true,
			writable: true
		});
		rowId = storageId;
	}
	const sourceKey = datastoreEntityKey(entity, keySymbol);
	let actualAncestor: DatastoreKey | undefined;
	if (sourceKey !== undefined && rowId !== undefined && rowId !== null) {
		actualAncestor = datastoreAncestorFromEntityKey(
			sourceKey,
			datastoreKindName(model),
			rowId as EntityId,
			'Datastore entity key',
			keyEncoding
		);
		const ancestorMismatch =
			expectedAncestor !== undefined &&
			(actualAncestor === undefined ||
				(allowDescendantAncestor
					? !datastoreTransactionOverlayAncestorMatches(actualAncestor, expectedAncestor, undefined)
					: datastoreKeyIdentity(actualAncestor) !== datastoreKeyIdentity(expectedAncestor)));
		if (ancestorMismatch) {
			const actualIdentity = actualAncestor === undefined ? 'undefined' : datastoreKeyIdentity(actualAncestor);
			throw new ActiveTsValidationError(
				`${context} entity key must match the requested Datastore ancestor (${actualIdentity} !== ${datastoreKeyIdentity(expectedAncestor)}).`
			);
		}
		assertDatastoreReturnedEntityKeyScope(
			model,
			sourceKey,
			actualAncestor,
			expectedAncestor,
			expectedNamespace,
			context
		);
	}
	if (storageId !== undefined) {
		assertSafeEntityId(storageId, `${context} entity key id`);
		assertStoreDataMatchesId(model, storageId, data, context);
		if (validatePayloadAncestor) {
			assertDatastorePayloadWithinScopedAncestor(
				model,
				storageId,
				data,
				expectedAncestor,
				context,
				expectedNamespace
			);
		}
		if (sourceKey !== undefined) {
			attachEntityKey(
				data,
				datastoreEntityKeyMetadata(
					sourceKey,
					keyEncoding,
					model,
					storageId,
					actualAncestor,
					`${context} entity key`
				)
			);
		}
		return { id: storageId, data };
	}
	if (rowId === undefined || rowId === null) {
		throw new ActiveTsValidationError(`${context} is missing id field "${model.idField}".`);
	}
	assertSafeEntityId(rowId, `${context}.${model.idField}`);
	if (validatePayloadAncestor) {
		assertDatastorePayloadWithinScopedAncestor(
			model,
			rowId,
			data,
			expectedAncestor,
			context,
			expectedNamespace
		);
	}
	if (sourceKey !== undefined) {
		attachEntityKey(
			data,
			datastoreEntityKeyMetadata(
				sourceKey,
				keyEncoding,
				model,
				rowId,
				actualAncestor,
				`${context} entity key`
			)
		);
	}
	return { id: rowId, data };
}

function assertDatastoreReturnedEntityKeyScope(
	model: ResolvedModelMeta,
	sourceKey: unknown,
	actualAncestor: DatastoreKey | undefined,
	expectedAncestor: DatastoreKey | undefined,
	expectedNamespace: string | undefined,
	context: string
) {
	if (expectedAncestor === undefined && actualAncestor !== undefined && model.datastore?.ancestor === undefined) {
		throw new ActiveTsValidationError(`${context} entity key must not contain a Datastore ancestor.`);
	}
	const actualNamespace = datastoreEntityKeyNamespace(sourceKey, 'Datastore entity key');
	const requestedNamespace = expectedAncestor?.namespace ?? expectedNamespace;
	if (actualNamespace !== undefined && actualNamespace !== requestedNamespace) {
		throw new ActiveTsValidationError(
			`${context} entity key namespace must match the requested Datastore namespace.`
		);
	}
}

function datastoreEntityKey(entity: unknown, keySymbol: symbol) {
	if (!entity || typeof entity !== 'object') return undefined;
	if (!Object.prototype.hasOwnProperty.call(entity, keySymbol)) return undefined;
	const descriptor = Object.getOwnPropertyDescriptor(entity, keySymbol);
	if (!descriptor || !('value' in descriptor)) {
		throw new ActiveTsValidationError('Datastore entity key must be a data property.');
	}
	return descriptor.value;
}

function datastoreKeyProperty(key: unknown, property: 'name' | 'id') {
	if (!key || typeof key !== 'object' || Array.isArray(key)) {
		throw new ActiveTsValidationError('Datastore entity key must be an object.');
	}
	if (!Object.prototype.hasOwnProperty.call(key, property)) return undefined;
	const descriptor = Object.getOwnPropertyDescriptor(key, property);
	if (!descriptor || !('value' in descriptor)) {
		throw new ActiveTsValidationError(`Datastore entity key ${property} must be a data property.`);
	}
	if (!descriptor.enumerable) {
		throw new ActiveTsValidationError(`Datastore entity key ${property} must be enumerable.`);
	}
	return descriptor.value;
}

function datastoreEntityData(entity: object, keySymbol: symbol) {
	const data: Record<string, unknown> = {};
	for (const key of Object.getOwnPropertyNames(entity)) {
		const descriptor = Object.getOwnPropertyDescriptor(entity, key);
		if (!descriptor || !('value' in descriptor)) {
			throw new ActiveTsValidationError(`Datastore entity data "${key}" must be a data property.`);
		}
		if (!descriptor.enumerable) {
			throw new ActiveTsValidationError(`Datastore entity data "${key}" must be enumerable.`);
		}
		data[key] = descriptor.value;
	}
	for (const symbol of Object.getOwnPropertySymbols(entity)) {
		if (symbol === keySymbol || !Object.prototype.propertyIsEnumerable.call(entity, symbol)) continue;
		throw new ActiveTsValidationError('Datastore entity data cannot contain symbol fields.');
	}
	return data;
}

function assertDatastoreNativeFunction(plan: QueryPlan | AggregatePlan) {
	if (plan.native === undefined) return undefined;
	if (typeof plan.native.payload === 'function') return plan.native.payload;
	throw new ActiveTsConfigurationError('Datastore native payload must be a function.');
}

function datastoreAncestorFromPlan(plan: QueryPlan | AggregatePlan): DatastoreKey | undefined {
	const ancestor = plan.meta?.datastoreAncestor;
	return ancestor === undefined
		? undefined
		: normalizeDatastoreKey(ancestor, 'Datastore query meta.datastoreAncestor');
}

function requireDatastoreTransactionAncestor(plan: QueryPlan | AggregatePlan, context: string) {
	const ancestor = datastoreAncestorFromPlan(plan);
	if (ancestor !== undefined) return ancestor;
	throw new ActiveTsConfigurationError(
		`${context} requires meta.datastoreAncestor because Datastore queries inside transactions must be ancestor queries.`
	);
}

type DatastoreAncestorOverride = {
	provided: boolean;
	ancestor?: DatastoreKey;
};

function datastoreAncestorForWrite(
	model: ResolvedModelMeta,
	id: EntityId,
	data: any | undefined,
	ancestorOverride?: DatastoreAncestorOverride
): DatastoreKey | undefined {
	if (ancestorOverride?.provided) return ancestorOverride.ancestor;
	const resolver = model.datastore?.ancestor;
	if (!resolver) return undefined;
	if (data === undefined) {
		throw new ActiveTsConfigurationError(
			`Datastore model "${model.name}" declares an ancestor resolver, so direct id reads require an ancestor-aware query.`
		);
	}
	const ancestor = resolver({ model, id, data });
	return ancestor === undefined
		? undefined
		: normalizeDatastoreKey(ancestor, `Datastore model "${model.name}" ancestor`);
}

function datastoreAncestorForReadPayload(
	model: ResolvedModelMeta,
	id: EntityId,
	data: any | undefined
): DatastoreKey | undefined {
	const resolver = model.datastore?.ancestor;
	if (!resolver) return undefined;
	if (data === undefined) {
		throw new ActiveTsConfigurationError(
			`Datastore model "${model.name}" declares an ancestor resolver, so direct id reads require an ancestor-aware query.`
		);
	}
	return datastorePayloadResolvedAncestor(model, id, data, `Datastore model "${model.name}" ancestor`);
}

function datastoreAncestorFromWriteOptions(options: StoreWriteOptions): DatastoreAncestorOverride {
	const meta = options.meta;
	if (!meta) return { provided: false };
	assertDatastoreDirectMetadataKeys(meta, 'Datastore write options.meta');
	if (!Object.prototype.hasOwnProperty.call(meta, 'datastoreAncestor')) return { provided: false };
	const ancestor = meta.datastoreAncestor;
	return ancestor === undefined
		? { provided: true }
		: {
				provided: true,
				ancestor: normalizeDatastoreKey(ancestor, 'Datastore write options.meta.datastoreAncestor')
			};
}

function normalizeDatastoreBulkMutationOptions(
	options: DatastoreBulkMutationOptions | undefined,
	context: string
) {
	if (options === undefined) return Object.freeze({ atomic: false, chunkSize: undefined });
	if (!options || typeof options !== 'object' || Array.isArray(options)) {
		throw new ActiveTsConfigurationError(`${context} must be an object.`);
	}
	assertPlainFactoryOptions(options, context);
	const record = options as Record<string, unknown>;
	assertNoSymbolOptions(record, context);
	assertKnownOptions(record, DATASTORE_BULK_MUTATION_OPTION_KEYS, context);
	const atomic = ownFactoryOptionValue(record, 'atomic', context);
	if (atomic !== undefined && typeof atomic !== 'boolean') {
		throw new ActiveTsConfigurationError(`${context}.atomic must be a boolean.`);
	}
	const chunkSize = ownFactoryOptionValue(record, 'chunkSize', context);
	if (chunkSize !== undefined && (typeof chunkSize !== 'number' || !Number.isSafeInteger(chunkSize) || chunkSize <= 0)) {
		throw new ActiveTsConfigurationError(`${context}.chunkSize must be a positive safe integer.`);
	}
	if (atomic === true && chunkSize !== undefined) {
		throw new ActiveTsConfigurationError(`${context} cannot combine atomic with chunkSize.`);
	}
	return Object.freeze({
		atomic: atomic === true,
		chunkSize: chunkSize as number | undefined
	});
}

function normalizeDatastoreReadOptions(options: unknown, context: string): StoreReadOptions {
	const normalized = normalizeStoreReadOptions(options, context);
	if (normalized.select !== undefined) {
		throw new ActiveTsConfigurationError(`${context} does not support select read options.`);
	}
	if (normalized.native !== undefined) {
		throw new ActiveTsConfigurationError(`${context} does not support native read options.`);
	}
	return normalized;
}

type DatastoreSdkReadOptions = {
	consistency?: 'strong' | 'eventual';
	readTime?: number;
};

function datastoreReadPolicyFromMeta(
	meta: Record<string, unknown> | undefined,
	context: string
): DatastoreReadPolicy | undefined {
	if (!meta || !Object.prototype.hasOwnProperty.call(meta, 'datastoreRead')) return undefined;
	return normalizeDatastoreReadPolicy(meta.datastoreRead, context);
}

function datastoreSdkReadOptions(
	meta: Record<string, unknown> | undefined,
	context: string
): DatastoreSdkReadOptions | undefined {
	const policy = datastoreReadPolicyFromMeta(meta, context);
	if (policy === undefined) return undefined;
	return policy.readTime === undefined
		? { consistency: policy.consistency }
		: { readTime: policy.readTime };
}

function rejectDatastoreTransactionReadPolicy(options: StoreReadOptions, context: string) {
	if (datastoreReadPolicyFromMeta(options.meta, `${context}.meta.datastoreRead`) === undefined) return;
	throw new ActiveTsConfigurationError(`${context} cannot use Datastore readTime or consistency inside a transaction.`);
}

function runDatastoreRead(
	method: (input: any, options?: any) => any,
	input: any,
	options: DatastoreSdkReadOptions | undefined,
	gaxOptions?: Record<string, unknown>
) {
	if (gaxOptions !== undefined) return method(input, { ...options, gaxOptions });
	return options === undefined ? method(input) : method(input, options);
}

// Shallow merge: explicit per-transaction native options win over provided ones.
function mergeDatastoreGaxOptions(
	provided: Record<string, unknown> | undefined,
	explicit: Record<string, unknown> | undefined
) {
	if (provided === undefined) return explicit;
	return explicit === undefined ? provided : { ...provided, ...explicit };
}

function datastoreAncestorFromReadOptions(options: StoreReadOptions): DatastoreAncestorOverride {
	const meta = options.meta;
	if (!meta) return { provided: false };
	assertDatastoreDirectMetadataKeys(meta, 'Datastore read options.meta', true);
	if (!Object.prototype.hasOwnProperty.call(meta, 'datastoreAncestor')) return { provided: false };
	const ancestor = meta.datastoreAncestor;
	return ancestor === undefined
		? { provided: true }
		: {
				provided: true,
				ancestor: normalizeDatastoreKey(ancestor, 'Datastore read options.meta.datastoreAncestor')
			};
}

function assertDatastoreDirectIdReadAllowed(model: ResolvedModelMeta, ancestorOverride: DatastoreAncestorOverride) {
	if (!model.datastore?.ancestor) return;
	if (ancestorOverride.provided && ancestorOverride.ancestor !== undefined) return;
	throw new ActiveTsConfigurationError(
		`Datastore model "${model.name}" declares an ancestor resolver, so direct id reads require an ancestor-aware query.`
	);
}

function assertDatastoreWriteAncestorOverrideAllowed(
	model: ResolvedModelMeta,
	ancestorOverride: DatastoreAncestorOverride
) {
	if (!model.datastore?.ancestor) return;
	if (!ancestorOverride.provided || ancestorOverride.ancestor !== undefined) return;
	throw new ActiveTsConfigurationError(
		`Datastore model "${model.name}" declares an ancestor resolver, so write metadata cannot set datastoreAncestor to undefined.`
	);
}

function assertDatastoreWriteAncestorMatchesPayload(
	model: ResolvedModelMeta,
	id: EntityId,
	data: any,
	ancestorOverride: DatastoreAncestorOverride,
	adapterNamespace: string | undefined,
	context: string
) {
	if (!model.datastore?.ancestor || !ancestorOverride.provided || ancestorOverride.ancestor === undefined) return;
	const metadataAncestor = datastoreKeyWithNamespace(
		ancestorOverride.ancestor,
		adapterNamespace,
		`${context} metadata datastoreAncestor`
	);
	const payloadAncestors = datastoreWritePayloadAncestorCandidates(model, id, data);
	for (let index = 0; index < payloadAncestors.length; index++) {
		if (datastoreWriteAncestorMatchesMetadata(
			metadataAncestor,
			payloadAncestors[index],
			adapterNamespace,
			`${context} payload Datastore ancestor`
		)) return;
	}
	const expectedPayloadAncestor = payloadAncestors[payloadAncestors.length - 1];
	const expectedAncestor = expectedPayloadAncestor === undefined
		? undefined
		: datastoreKeyWithNamespace(expectedPayloadAncestor, adapterNamespace, `${context} payload Datastore ancestor`);
	const expectedIdentity = expectedAncestor === undefined ? 'undefined' : datastoreKeyIdentity(expectedAncestor);
	const metadataIdentity = datastoreKeyIdentity(metadataAncestor);
	throw new ActiveTsConfigurationError(
		`${context} write metadata datastoreAncestor must match payload Datastore ancestor (${metadataIdentity} !== ${expectedIdentity}).`
	);
}

function datastoreWriteAncestorMatchesMetadata(
	metadataAncestor: DatastoreKey,
	payloadAncestor: DatastoreKey | undefined,
	adapterNamespace: string | undefined,
	context: string
) {
	if (payloadAncestor === undefined) return false;
	const expectedAncestor = datastoreKeyWithNamespace(payloadAncestor, adapterNamespace, context);
	return (
		datastoreAncestorPathsEqual(metadataAncestor, expectedAncestor) &&
		datastoreWriteAncestorNamespacesCompatible(metadataAncestor, payloadAncestor, adapterNamespace)
	);
}

function datastoreAncestorPathsEqual(actual: DatastoreKey, expected: DatastoreKey) {
	if (actual.path.length !== expected.path.length) return false;
	for (let index = 0; index < actual.path.length; index++) {
		const actualPart = actual.path[index];
		const expectedPart = expected.path[index];
		if (actualPart.kind !== expectedPart.kind) return false;
		if (entityIdKey(actualPart.id) !== entityIdKey(expectedPart.id)) return false;
	}
	return true;
}

function datastoreWriteAncestorNamespacesCompatible(
	actual: DatastoreKey,
	expectedFromPayload: DatastoreKey,
	adapterNamespace: string | undefined
) {
	if (expectedFromPayload.namespace === undefined && adapterNamespace === undefined) return true;
	const actualNamespace = actual.namespace ?? adapterNamespace;
	const expectedNamespace = expectedFromPayload.namespace ?? adapterNamespace;
	return actualNamespace === expectedNamespace;
}

function assertDatastoreDirectMetadataKeys(
	meta: Record<string, unknown>,
	context: string,
	allowReadPolicy = false
) {
	for (const key of Object.keys(meta)) {
		if (key === 'datastoreAncestor') continue;
		if (allowReadPolicy && key === 'datastoreRead') continue;
		throw new ActiveTsConfigurationError(`${context} contains unsupported metadata "${key}".`);
	}
}

function datastoreExcludeFromIndexes(model: ResolvedModelMeta): string[] | undefined {
	validateDatastoreUnindexedMetadata(model.name, model.idField, model.indexes, model.datastore);
	const fields = model.datastore?.unindexed;
	if (!fields?.length) return undefined;
	const safeFields: string[] = [];
	for (let index = 0; index < fields.length; index++) {
		safeFields[index] = assertSafeDatastoreField(fields[index], 'Datastore unindexed field');
	}
	return safeFields;
}

export async function createDatastoreStoreAdapter(
	options: DatastoreStoreOptions = {},
	loadSdk?: DatastoreSdkLoader
): Promise<DatastoreStoreAdapter> {
	options = validateDatastoreOptions(options);
	const keyEncoding = options.keyEncoding ?? 'active-ts';
	options = { ...options, keyEncoding };
	const injectedClient = options.client !== undefined;
	let rawClient = options.client;
	let keySymbol = options.keySymbol;
	if (!rawClient) {
		if (!loadSdk) throw new ActiveTsConfigurationError('Datastore injected entry requires client.');
		const mod = await loadSdk();
		const Datastore = mod.Datastore;
		rawClient = new Datastore(options.datastoreOptions ?? {});
		keySymbol ??= Datastore.KEY;
	}
	const clientNamespace = normalizeOptionalDatastoreNamespaceOption(
		injectedClient
			? datastoreMember(rawClient, 'namespace', 'Datastore adapter client.namespace')
			: options.datastoreOptions
				? ownFactoryOptionValue(options.datastoreOptions, 'namespace', 'Datastore adapter datastoreOptions')
				: undefined,
		injectedClient ? 'Datastore adapter client namespace' : 'Datastore adapter datastoreOptions namespace'
	);
	if (options.namespace === undefined && clientNamespace !== undefined) {
		options = { ...options, namespace: clientNamespace };
	}
	const clientKeySymbol = datastoreMember(rawClient, 'KEY', 'Datastore adapter client.KEY');
	const client = normalizeDatastoreClient(rawClient);
	assertDatastoreTypedNumberClient(options.typedNumbers, client);
	const configuredKeySymbol = keySymbol ?? (typeof clientKeySymbol === 'symbol' ? clientKeySymbol : undefined);
	const datastoreKeySymbol = configuredKeySymbol ?? await resolveDatastoreKeySymbol(loadSdk);
	const supportsKeyOnlyProjection = configuredKeySymbol !== undefined;
	const transactionFactory = datastoreOptionalMethod(rawClient, 'transaction', 'Datastore adapter client.transaction');
	const identity = await resolveDatastorePhysicalIdentity(rawClient, injectedClient);
	const datastoreProjectId = identity.projectId;
	const datastoreDatabaseId = identity.databaseId;
	const datastoreCacheScopeStability = options.cacheScope !== undefined || (
		datastoreProjectId !== undefined && datastoreDatabaseId !== undefined && identity.endpoint !== undefined
	) ? 'stable' : 'client';
	if (options.cacheScope === undefined) {
		options = { ...options, cacheScope: datastorePhysicalCacheScope(rawClient, identity, options.namespace, keyEncoding) };
	}

	const adapter = createDatastoreAdapter(
		client,
		client,
		options,
		datastoreProjectId,
		datastoreDatabaseId,
		datastoreCacheScopeStability,
		datastoreKeySymbol,
		supportsKeyOnlyProjection,
		transactionFactory
	) as DatastoreStoreAdapter;
	// Only the adapter that constructed the SDK client owns it; transaction
	// handles are built by createDatastoreAdapter() and never get close().
	const ownedClient = injectedClient ? undefined : rawClient;
	defineDataProperty(adapter, 'close', createAdapterCloser(
		ownedClient === undefined ? undefined : () => closeOwnedDatastoreClient(ownedClient)
	), { enumerable: true, configurable: false, writable: false });
	return adapter;
}

export async function createDatastoreNamespaceStoreFactory(
	factoryOptions: DatastoreNamespaceStoreFactoryOptions = {},
	loadSdk?: DatastoreSdkLoader
): Promise<DatastoreNamespaceStoreFactory> {
	if (!factoryOptions || typeof factoryOptions !== 'object' || Array.isArray(factoryOptions)) {
		throw new ActiveTsConfigurationError('Datastore namespace store factory options must be an object.');
	}
	assertPlainFactoryOptions(factoryOptions, 'Datastore namespace store factory options');
	const record = factoryOptions as Record<string, unknown>;
	assertNoSymbolOptions(record, 'Datastore namespace store factory options');
	assertKnownOptions(record, DATASTORE_NAMESPACE_FACTORY_OPTION_KEYS, 'Datastore namespace store factory options');
	const rawClientOption = ownFactoryOptionValue(record, 'client', 'Datastore namespace store factory option');
	const rawDatastoreOptions = ownFactoryOptionValue(
		record,
		'datastoreOptions',
		'Datastore namespace store factory option'
	);
	if (rawClientOption !== undefined && rawDatastoreOptions !== undefined) {
		throw new ActiveTsConfigurationError(
			'Datastore namespace store factory options cannot combine client with datastoreOptions.'
		);
	}
	const cacheScopePrefix = ownFactoryOptionValue(
		record,
		'cacheScopePrefix',
		'Datastore namespace store factory option'
	);
	if (
		cacheScopePrefix !== undefined &&
		(typeof cacheScopePrefix !== 'string' || !cacheScopePrefix || cacheScopePrefix.includes('\0'))
	) {
		throw new ActiveTsConfigurationError(
			'Datastore namespace store factory cacheScopePrefix must be a non-empty string without null bytes.'
		);
	}
	const options = validateDatastoreOptions({
		client: rawClientOption,
		datastoreOptions: rawDatastoreOptions as Record<string, any> | undefined,
		keyEncoding: ownFactoryOptionValue(record, 'keyEncoding', 'Datastore namespace store factory option') as
			| DatastoreKeyEncoding
			| undefined,
		keySymbol: ownFactoryOptionValue(record, 'keySymbol', 'Datastore namespace store factory option') as symbol | undefined,
		typedNumbers: ownFactoryOptionValue(record, 'typedNumbers', 'Datastore namespace store factory option') as
			| DatastoreTypedNumberEncoding
			| undefined,
		allowAggregateScanFallback: ownFactoryOptionValue(
			record,
			'allowAggregateScanFallback',
			'Datastore namespace store factory option'
		) as boolean | undefined,
		allowQueryScanFallback: ownFactoryOptionValue(
			record,
			'allowQueryScanFallback',
			'Datastore namespace store factory option'
		) as boolean | undefined,
		requireAncestorTransactionQueries: ownFactoryOptionValue(
			record,
			'requireAncestorTransactionQueries',
			'Datastore namespace store factory option'
		) as boolean | undefined,
		gaxOptions: ownFactoryOptionValue(record, 'gaxOptions', 'Datastore namespace store factory option') as
			| DatastoreGaxOptionsProvider
			| undefined
	});
	if (
		options.datastoreOptions !== undefined &&
		Object.prototype.hasOwnProperty.call(options.datastoreOptions, 'namespace') &&
		ownFactoryOptionValue(
			options.datastoreOptions,
			'namespace',
			'Datastore namespace store factory datastoreOptions'
		) !== undefined
	) {
		throw new ActiveTsConfigurationError(
			'Datastore namespace store factory datastoreOptions cannot set namespace; use forNamespace() instead.'
		);
	}
	let rawClient = options.client;
	const ownsClient = rawClient === undefined;
	let keySymbol = options.keySymbol;
	if (rawClient === undefined) {
		if (!loadSdk) throw new ActiveTsConfigurationError('Datastore injected namespace factory requires client.');
		const mod = await loadSdk();
		const Datastore = mod.Datastore;
		rawClient = new Datastore(options.datastoreOptions ?? {});
		keySymbol ??= Datastore.KEY;
	}
	const clientNamespace = datastoreMember(
		rawClient,
		'namespace',
		'Datastore namespace store factory client.namespace'
	);
	if (clientNamespace !== undefined) {
		if (typeof clientNamespace !== 'string' || !clientNamespace || clientNamespace.includes('\0')) {
			throw new ActiveTsConfigurationError(
				'Datastore namespace store factory client.namespace must be a non-empty string without null bytes, or undefined for the default namespace.'
			);
		}
		throw new ActiveTsConfigurationError(
			'Datastore namespace store factory requires a namespace-neutral client; use forNamespace() instead of a client namespace.'
		);
	}
	const baseOptions: DatastoreStoreOptions = {
		client: rawClient,
		keyEncoding: options.keyEncoding ?? 'active-ts',
		keySymbol,
		typedNumbers: options.typedNumbers,
		allowAggregateScanFallback: options.allowAggregateScanFallback,
		allowQueryScanFallback: options.allowQueryScanFallback,
		requireAncestorTransactionQueries: options.requireAncestorTransactionQueries,
		gaxOptions: options.gaxOptions
	};
	const factory: DatastoreNamespaceStoreFactory = {
		forNamespace: async (namespace?: string) => {
			if (namespace !== undefined && (typeof namespace !== 'string' || !namespace || namespace.includes('\0'))) {
				throw new ActiveTsConfigurationError(
					'Datastore namespace store factory namespace must be a non-empty string without null bytes, or undefined for the default namespace.'
				);
			}
			const keyEncoding = baseOptions.keyEncoding ?? 'active-ts';
			const cacheScope = cacheScopePrefix === undefined
				? undefined
				: `datastore|scope=${cacheScopePrefix.length}:${cacheScopePrefix}|keyEncoding=${
						keyEncoding.length
					}:${keyEncoding}|namespace=${
						namespace === undefined ? '-' : `${namespace.length}:${namespace}`
					}`;
			return createDatastoreStoreAdapter({ ...baseOptions, namespace, cacheScope }, loadSdk);
		},
		close: createAdapterCloser(ownsClient ? () => closeOwnedDatastoreClient(rawClient) : undefined)
	};
	return Object.freeze(factory);
}

function createDatastoreAdapter(
	client: NormalizedDatastoreClient,
	rootClient: NormalizedDatastoreClient,
	options: DatastoreStoreOptions,
	datastoreProjectId: string | undefined,
	datastoreDatabaseId: string | null | undefined,
	datastoreCacheScopeStability: 'stable' | 'client',
	datastoreKeySymbol: symbol,
	supportsKeyOnlyProjection: boolean,
	transactionFactory?: DatastoreTransactionFactory,
	scopedTransaction = false,
	deferScopedQueryPayloadValidation = false
): StoreAdapter {
	const kindName = datastoreKindName;
	const keyEncoding = options.keyEncoding ?? 'active-ts';
	const gaxOptionsProvider = options.gaxOptions;
	const callGaxOptions = (operation: DatastoreRpcOperation): Record<string, unknown> | undefined => {
		if (gaxOptionsProvider === undefined) return undefined;
		const value: unknown = gaxOptionsProvider(Object.freeze({ operation }));
		if (value === undefined) return undefined;
		if (value === null || typeof value !== 'object' || Array.isArray(value)) {
			throw new ActiveTsConfigurationError(
				`Datastore adapter gaxOptions must return an object or undefined for ${operation}.`
			);
		}
		return value as Record<string, unknown>;
	};
	const namespacedKey = (path: Array<string | number>, namespace: string | undefined) => {
		if (namespace !== undefined && options.namespace !== undefined && namespace !== options.namespace) {
			throw new ActiveTsConfigurationError('Datastore key namespace must match adapter namespace.');
		}
		const sdkPath: unknown[] = [];
		for (let index = 0; index < path.length; index++) {
			const part = path[index];
			if (!isDatastoreInt64Id(part)) {
				sdkPath[index] = part;
				continue;
			}
			if (!rootClient.int) {
				throw new ActiveTsConfigurationError(
					'Datastore native int64 ids require client.int() support from @google-cloud/datastore.'
				);
			}
			sdkPath[index] = rootClient.int(datastoreInt64IdValue(part));
		}
		return rootClient.key({ path: sdkPath, namespace: namespace ?? options.namespace });
	};
	const assertAncestorNamespace = (ancestor: DatastoreKey | undefined) => {
		if (ancestor?.namespace !== undefined && options.namespace !== undefined && ancestor.namespace !== options.namespace) {
			throw new ActiveTsConfigurationError('Datastore key namespace must match adapter namespace.');
		}
	};
	const entityKeyPath = (model: ResolvedModelMeta, id: EntityId, ancestor: DatastoreKey | undefined) => {
		if (isDatastoreInt64Id(id) && keyEncoding !== 'native') {
			throw new ActiveTsConfigurationError(
				'Datastore int64 ids require keyEncoding: "native".'
			);
		}
		const path: Array<string | number> = ancestor ? datastoreKeyPathValues(ancestor, keyEncoding) : [];
		path[path.length] = kindName(model);
		path[path.length] = keyEncoding === 'native'
			? assertNativeDatastoreEntityId(id, `${model.name} store id`)
			: entityIdKey(id);
		return path;
	};
	const makeEntityKeyFromAncestor = (
		model: ResolvedModelMeta,
		id: EntityId,
		ancestor: DatastoreKey | undefined
	) => {
		assertSafeEntityId(id, `${model.name} store id`);
		return namespacedKey(entityKeyPath(model, id, ancestor), ancestor?.namespace);
	};
	const logicalEntityKeyFromAncestor = (
		model: ResolvedModelMeta,
		id: EntityId,
		ancestor: DatastoreKey | undefined,
		context: string
	) => {
		assertSafeEntityId(id, `${model.name} store id`);
		assertAncestorNamespace(ancestor);
		const path: DatastoreKey['path'] = [];
		if (ancestor) {
			for (let index = 0; index < ancestor.path.length; index++) path[index] = ancestor.path[index];
		}
		path[path.length] = { kind: kindName(model), id };
		return normalizeDatastoreKey({ path, namespace: ancestor?.namespace ?? options.namespace }, context);
	};
	const makeEntityKey = (
		model: ResolvedModelMeta,
		id: EntityId,
		data?: any,
		ancestorOverride?: DatastoreAncestorOverride
	) => {
		const ancestor = datastoreAncestorForWrite(model, id, data, ancestorOverride);
		return makeEntityKeyFromAncestor(model, id, ancestor);
	};
	const typedNumberDouble = options.typedNumbers === 'double' ? rootClient.double : undefined;
	// The SDK encodes every integer-valued number as a 64-bit integer from its
	// decimal string, so 1e21 is stored as 1 and 2 ** 60 as a different integer.
	// Store those numbers as doubles, the exact JavaScript value.
	const encodeDatastoreValue = (model: ResolvedModelMeta, value: unknown, context: string) =>
		encodeDatastoreUnsafeIntegerNumbers(
			typedNumberDouble ? encodeDatastoreTypedNumberFields(model, value, typedNumberDouble) : value,
			rootClient.double,
			context
		);
	const nativeWhere = (model: ResolvedModelMeta, where: QueryPlan['where'][number]) =>
		typedNumberDouble ? encodeDatastoreTypedNumberOperands(model, where, typedNumberDouble) : where;
	// Every stored value of a double-encoded typed number field is a double, so
	// an exact native bound selects candidates without omitting a match.
	const candidateWhere = (model: ResolvedModelMeta, where: QueryPlan['where'][number]) =>
		typedNumberDouble && MAP_GET.call(model.fieldTypes, where.field) === 'number'
			? [where]
			: datastoreCandidateWhere(where);
	const entityPayloadFromAncestor = (
		model: ResolvedModelMeta,
		id: EntityId,
		data: any,
		ancestor: DatastoreKey | undefined
	) => {
		const excludeFromIndexes = datastoreExcludeFromIndexes(model);
		const entity: { key: unknown; data: any; excludeFromIndexes?: string[] } = {
			key: makeEntityKeyFromAncestor(model, id, ancestor),
			data: encodeDatastoreValue(model, data, `${model.name} Datastore entity`)
		};
		if (excludeFromIndexes) entity.excludeFromIndexes = excludeFromIndexes;
		return entity;
	};
	const entityPayload = (
		model: ResolvedModelMeta,
		id: EntityId,
		data: any,
		ancestorOverride?: DatastoreAncestorOverride
	) => entityPayloadFromAncestor(model, id, data, datastoreAncestorForWrite(model, id, data, ancestorOverride));
	const allowAggregateScanFallback = options.allowAggregateScanFallback === true;
	const allowQueryScanFallback = options.allowQueryScanFallback === true;
	const requireAncestorTransactionQueries = options.requireAncestorTransactionQueries === true;
	const supportsAggregate =
		allowAggregateScanFallback || (client.createAggregationQuery !== undefined && client.runAggregationQuery !== undefined);
	const pickDatastoreResultFields = (row: any, fields: string[] | undefined, idField: string, context: string) => {
		if (!fields?.length) return row;
		const picked = pickFields(row, fields, idField);
		const descriptor = Object.getOwnPropertyDescriptor(row, ACTIVE_TS_ENTITY_KEY);
		if (descriptor !== undefined) {
			if (!('value' in descriptor)) {
				throw new ActiveTsValidationError(`${context} active-ts entity key must be a data property.`);
			}
			if (descriptor.enumerable) {
				throw new ActiveTsValidationError(`${context} active-ts entity key must be non-enumerable.`);
			}
			attachEntityKey(picked, descriptor.value);
		}
		return picked;
	};
	const offsetDatastoreRows = (rows: any[], offset: number | undefined) => {
		if (offset === undefined) return rows;
		const safeOffset = assertSafeOffset(offset, 'Datastore offset') as number;
		const result: any[] = [];
		for (let index = safeOffset; index < rows.length; index++) result[result.length] = rows[index];
		return result;
	};
	const scanDatastoreRows = async (
		model: ResolvedModelMeta,
		ancestor: DatastoreKey | undefined,
		kind: string,
		queryNamespace: string | undefined,
		context: string,
		readOptions?: DatastoreSdkReadOptions
	) => {
		assertAncestorNamespace(ancestor);
		let scanQuery = normalizeDatastoreQuery(
			queryNamespace
				? datastoreMethod(rootClient, 'createQuery', 'Datastore client.createQuery')(queryNamespace, kind)
				: datastoreMethod(rootClient, 'createQuery', 'Datastore client.createQuery')(kind),
			context
		);
		if (ancestor) {
			scanQuery = normalizeDatastoreQuery(
				datastoreMethod(scanQuery, 'hasAncestor', 'Datastore query.hasAncestor')(
					namespacedKey(datastoreKeyPathValues(ancestor, keyEncoding), ancestor.namespace)
				),
				context
			);
		}
		scanQuery = normalizeDatastoreQuery(
			datastoreMethod(scanQuery, 'limit', 'Datastore query.limit')(DATASTORE_SCAN_FALLBACK_PAGE_SIZE),
			context
		);
		const scannedRows: any[] = [];
		const seenCursors = new Set<string>();
		let incomplete = false;
		const expectedAncestor = ancestor === undefined
			? undefined
			: datastoreKeyWithNamespace(ancestor, adapterNamespace, `${context} meta.datastoreAncestor`);
		while (true) {
			const scanResult = datastoreResultTuple(
				await runDatastoreRead(
					datastoreMethod(client, 'runQuery', 'Datastore client.runQuery'),
					scanQuery,
					readOptions,
					callGaxOptions('runQuery')
				),
				context
			);
			const scanList = datastoreRequiredResultSlot(scanResult, context, 0);
			const scanEntities = datastoreQueryEntities(scanList);
			const info = scanResult[1];
			const hasMore = datastoreQueryHasMore(info);
			let endCursor = '';
			if (hasMore) {
				if (!info || typeof info !== 'object' || Array.isArray(info)) {
					throw new ActiveTsValidationError('Datastore query info must be an object.');
				}
				const rawEndCursor = ownOptionValue(info as Record<string, unknown>, 'endCursor');
				if (typeof rawEndCursor !== 'string' || !rawEndCursor) {
					throw new ActiveTsValidationError(
						'Datastore query info.endCursor must be a non-empty string when more results are available.'
					);
				}
				if (SET_HAS.call(seenCursors, rawEndCursor)) {
					// The emulator can repeat a cursor while still reporting more results.
					if (scanEntities.length === 0) break;
					incomplete = true;
					break;
				}
				endCursor = rawEndCursor;
			}
			for (let entityIndex = 0; entityIndex < scanEntities.length; entityIndex++) {
				scannedRows[scannedRows.length] = normalizeDatastoreEntityForResult(
					scanEntities[entityIndex],
					model,
					datastoreKeySymbol,
					`${context} entity[${entityIndex}]`,
					expectedAncestor,
					true,
					adapterNamespace,
					true,
					keyEncoding
				).data;
			}
			if (!hasMore) break;
			SET_ADD.call(seenCursors, endCursor);
			scanQuery = normalizeDatastoreQuery(
				datastoreMethod(scanQuery, 'start', 'Datastore query.start')(endCursor),
				context
			);
		}
		return { rows: scannedRows, incomplete };
	};

	const adapterNamespace = options.namespace;
	// insert() and update() accept no SDK call options, so a write that carries
	// gaxOptions uses the equivalent save() method. Transaction-scoped writes only
	// buffer mutations; their Commit receives the options instead.
	const commitGaxOptions = () => (scopedTransaction ? undefined : callGaxOptions('commit'));
	const saveWithGaxOptions = async (
		entity: Record<string, unknown> | Record<string, unknown>[],
		method: 'insert' | 'update' | undefined,
		gaxOptions: Record<string, unknown>,
		context: string
	) => {
		const withMethod = (item: Record<string, unknown>) => (method === undefined ? item : { ...item, method });
		await client.save(Array.isArray(entity) ? entity.map(withMethod) : withMethod(entity), gaxOptions);
	};
	// A version-checked write outside a transaction runs in its own read-write
	// transaction. The version read and the write commit together; a concurrent
	// change aborts the commit, which the transaction reports as a conflict.
	const runOptimisticDatastoreWrite = async (
		operation: 'write' | 'delete',
		write: (tx: StoreAdapter) => Promise<unknown>
	): Promise<void> => {
		if (scopedTransaction || !adapter.transaction) {
			throw new ActiveTsConfigurationError(
				`Datastore store ${operation} options does not support expectedVersion without client.transaction().`
			);
		}
		// The callback only reads, compares and buffers one write, so retrying a
		// definitive ABORTED (contention without a version change) is safe; a retry
		// that reads a changed version still reports a conflict.
		await adapter.transaction(async (tx) => {
			await write(tx);
		}, { native: { maxAttempts: OPTIMISTIC_WRITE_ATTEMPTS } });
	};
	const adapter: StoreAdapter = {
		kind: 'datastore',
		cacheScope: options.cacheScope,
		datastoreNamespace: adapterNamespace,
		datastoreProjectId,
		datastoreDatabaseId,
		datastoreKeyEncoding: keyEncoding,
		datastoreCacheScopeStability,
		capabilities: {
			or: false,
			contains: false,
			arrayContains: false,
			textContains: false,
			jsonContains: false,
			startsWith: false,
			cursor: !scopedTransaction,
			offset: true,
			select: true,
			nestedFields: true,
			numericComparisons: true,
			aggregate: supportsAggregate,
			transaction: transactionFactory !== undefined,
			transactionConflictDetection: transactionFactory !== undefined,
			savepoint: false,
			uniqueIndex: false,
			// Version-checked writes run in a read-write transaction, so they need one.
			optimisticLock: transactionFactory !== undefined && !scopedTransaction,
			nullOperators: true,
			missingFieldNulls: true,
			// Native string comparisons use UTF-8 byte (code point) order.
			utf16StringOrder: false,
			native: true,
			datastoreAncestor: true,
			datastoreReadPolicy: !scopedTransaction
		},
		transaction: transactionFactory
			? async (fn, transactionOptions?: StoreTransactionOptions) => {
					if (typeof fn !== 'function') {
						throw new ActiveTsConfigurationError('Datastore transaction callback must be a function.');
					}
					const txOptions = normalizeStoreTransactionOptions(transactionOptions, 'Datastore transaction options');
					if (txOptions.isolation !== undefined) {
						throw new ActiveTsConfigurationError('Datastore transaction options.isolation is not supported.');
					}
					if (txOptions.timeoutMs !== undefined) {
						throw new ActiveTsConfigurationError('Datastore transaction options.timeoutMs is not supported.');
					}
					let nativeGaxOptions: Record<string, unknown> | undefined;
					let nativeCommitGaxOptions: Record<string, unknown> | undefined;
					let nativeRollbackGaxOptions: Record<string, unknown> | undefined;
					let maxAttempts = 1;
					let retryInitialDelayMs = DATASTORE_RETRY_INITIAL_DELAY_MS;
					let retryMaxDelayMs = DATASTORE_RETRY_MAX_DELAY_MS;
					let retryJitter = true;
					if (txOptions.native !== undefined) {
						if (!txOptions.native || typeof txOptions.native !== 'object' || Array.isArray(txOptions.native)) {
							throw new ActiveTsConfigurationError('Datastore transaction options.native must be a plain object.');
						}
						assertPlainFactoryOptions(txOptions.native, 'Datastore transaction options.native');
						const nativeRecord = txOptions.native as Record<string, unknown>;
						assertNoSymbolOptions(nativeRecord, 'Datastore transaction options.native');
						assertKnownOptions(
							nativeRecord,
							DATASTORE_TRANSACTION_NATIVE_OPTION_KEYS,
							'Datastore transaction options.native'
						);
						const gaxOptions = ownFactoryOptionValue(nativeRecord, 'gaxOptions', 'Datastore transaction native option');
						const commitGaxOptions = ownFactoryOptionValue(
							nativeRecord,
							'commitGaxOptions',
							'Datastore transaction native option'
						);
						const rollbackGaxOptions = ownFactoryOptionValue(
							nativeRecord,
							'rollbackGaxOptions',
							'Datastore transaction native option'
						);
						const nativeMaxAttempts = ownFactoryOptionValue(
							nativeRecord,
							'maxAttempts',
							'Datastore transaction native option'
						);
						if (
							nativeMaxAttempts !== undefined &&
							(typeof nativeMaxAttempts !== 'number' || !Number.isSafeInteger(nativeMaxAttempts) || nativeMaxAttempts < 1)
						) {
							throw new ActiveTsConfigurationError(
								'Datastore transaction options.native.maxAttempts must be a positive safe integer.'
							);
						}
						if (nativeMaxAttempts !== undefined) maxAttempts = nativeMaxAttempts;
						const nativeRetryInitialDelayMs = ownFactoryOptionValue(
							nativeRecord,
							'retryInitialDelayMs',
							'Datastore transaction native option'
						);
						const nativeRetryMaxDelayMs = ownFactoryOptionValue(
							nativeRecord,
							'retryMaxDelayMs',
							'Datastore transaction native option'
						);
						const nativeRetryJitter = ownFactoryOptionValue(
							nativeRecord,
							'retryJitter',
							'Datastore transaction native option'
						);
						retryInitialDelayMs = normalizeDatastoreRetryDelay(
							nativeRetryInitialDelayMs,
							DATASTORE_RETRY_INITIAL_DELAY_MS,
							'Datastore transaction options.native.retryInitialDelayMs'
						);
						retryMaxDelayMs = normalizeDatastoreRetryDelay(
							nativeRetryMaxDelayMs,
							DATASTORE_RETRY_MAX_DELAY_MS,
							'Datastore transaction options.native.retryMaxDelayMs'
						);
						if (retryMaxDelayMs < retryInitialDelayMs) {
							throw new ActiveTsConfigurationError(
								'Datastore transaction options.native.retryMaxDelayMs must be greater than or equal to retryInitialDelayMs.'
							);
						}
						if (nativeRetryJitter !== undefined && typeof nativeRetryJitter !== 'boolean') {
							throw new ActiveTsConfigurationError(
								'Datastore transaction options.native.retryJitter must be a boolean.'
							);
						}
						if (nativeRetryJitter !== undefined) retryJitter = nativeRetryJitter;
						nativeGaxOptions = gaxOptions === undefined
							? undefined
							: snapshotSdkOptions(gaxOptions, 'Datastore transaction options.native.gaxOptions');
						nativeCommitGaxOptions = commitGaxOptions === undefined
							? undefined
							: snapshotSdkOptions(commitGaxOptions, 'Datastore transaction options.native.commitGaxOptions');
						nativeRollbackGaxOptions = rollbackGaxOptions === undefined
							? undefined
							: snapshotSdkOptions(rollbackGaxOptions, 'Datastore transaction options.native.rollbackGaxOptions');
					}
					const readOnlyOptions = txOptions.readOnly === true ? { readOnly: true } : undefined;
					let runOptions: { readOnly?: boolean; gaxOptions?: Record<string, unknown> } | undefined;
					if (readOnlyOptions !== undefined || nativeGaxOptions !== undefined) {
						runOptions = {};
						if (readOnlyOptions !== undefined) runOptions.readOnly = true;
						if (nativeGaxOptions !== undefined) runOptions.gaxOptions = nativeGaxOptions;
					}
					for (let attempt = 1; attempt <= maxAttempts; attempt++) {
						const rawTransaction = transactionFactory(readOnlyOptions);
						const transaction = normalizeDatastoreTransaction(rawTransaction, rootClient);
						let started = false;
						let committing = false;
						let result: Awaited<ReturnType<typeof fn>>;
						try {
						const beginGaxOptions = mergeDatastoreGaxOptions(callGaxOptions('beginTransaction'), nativeGaxOptions);
						await transaction.run(beginGaxOptions === nativeGaxOptions
							? runOptions
							: { ...runOptions, gaxOptions: beginGaxOptions });
						started = true;
						let closed: string | undefined;
						const txStore = createDatastoreAdapter(
							transaction.client,
							rootClient,
							options,
							datastoreProjectId,
							datastoreDatabaseId,
							datastoreCacheScopeStability,
							datastoreKeySymbol,
							supportsKeyOnlyProjection,
							undefined,
							true
						);
						const txNativeReadClient = createDatastoreTransactionNativeReadClient(transaction.client);
						const txNativeReadStore = createDatastoreAdapter(
							txNativeReadClient,
							rootClient,
							options,
							datastoreProjectId,
							datastoreDatabaseId,
							datastoreCacheScopeStability,
							datastoreKeySymbol,
							supportsKeyOnlyProjection,
							undefined,
							true
						);
						const txOverlayReadStore = createDatastoreAdapter(
							transaction.client,
							rootClient,
							options,
							datastoreProjectId,
							datastoreDatabaseId,
							datastoreCacheScopeStability,
							datastoreKeySymbol,
							supportsKeyOnlyProjection,
							undefined,
							true,
							true
						);
						const bufferedMutations = new Map<string, DatastoreTransactionMutation>();
						const bufferedMutationTails = new Map<string, Promise<void>>();
						const serializeBufferedMutation = async (
							key: string,
							operation: () => Promise<void>
						): Promise<void> => {
							const previous = MAP_GET.call(bufferedMutationTails, key) as Promise<void> | undefined;
							let release!: () => void;
							const tail = new Promise<void>((resolve) => {
								release = resolve;
							});
							MAP_SET.call(bufferedMutationTails, key, tail);
							if (previous !== undefined) await previous;
							try {
								await operation();
							} finally {
								release();
								if (MAP_GET.call(bufferedMutationTails, key) === tail) {
									MAP_DELETE.call(bufferedMutationTails, key);
								}
							}
						};
						const waitForBufferedMutations = async (keys?: readonly string[]): Promise<void> => {
							const pending: Promise<void>[] = [];
							if (keys === undefined) {
								for (const tail of MAP_VALUES.call(bufferedMutationTails) as Iterable<Promise<void>>) {
									pending[pending.length] = tail;
								}
							} else {
								for (let index = 0; index < keys.length; index++) {
									const tail = MAP_GET.call(bufferedMutationTails, keys[index]) as Promise<void> | undefined;
									if (tail !== undefined) pending[pending.length] = tail;
								}
							}
							for (let index = 0; index < pending.length; index++) await pending[index];
						};
						const rejectDirtyNativeRead = () => {
							if (bufferedMutations.size === 0) return;
							throw new ActiveTsConfigurationError(
								'Datastore transaction native store reads cannot run after buffered writes.'
							);
						};
						const transactionMutationKey = (
							model: ResolvedModelMeta,
							id: EntityId,
							data: any,
							ancestorOverride: DatastoreAncestorOverride
						) => {
							assertSafeEntityId(id, `${model.name} store id`);
							const ancestor = datastoreAncestorForWrite(model, id, data, ancestorOverride);
							if (ancestor?.namespace !== undefined && options.namespace !== undefined && ancestor.namespace !== options.namespace) {
								throw new ActiveTsConfigurationError('Datastore key namespace must match adapter namespace.');
							}
							const path: DatastoreKey['path'] = [];
							if (ancestor) {
								for (let index = 0; index < ancestor.path.length; index++) path[index] = ancestor.path[index];
							}
							path[path.length] = { kind: kindName(model), id };
							return datastoreKeyIdentity({ path, namespace: ancestor?.namespace ?? options.namespace });
						};
						const transactionEntityRow = async (
							model: ResolvedModelMeta,
							id: EntityId,
							data: any,
							ancestorOverride: DatastoreAncestorOverride,
							context: string
						) => {
							const resolvedAncestor = datastoreAncestorForWrite(model, id, data, ancestorOverride);
							const expectedAncestor = resolvedAncestor === undefined
								? undefined
								: datastoreKeyWithNamespace(
										resolvedAncestor,
										adapterNamespace,
										'Datastore transaction existence read ancestor'
									);
							const entityKeyAncestorOverride =
								resolvedAncestor === undefined && !ancestorOverride.provided
									? ancestorOverride
									: { provided: true, ancestor: resolvedAncestor };
							const entityKey = makeEntityKey(model, id, data, entityKeyAncestorOverride);
							const lookupGaxOptions = callGaxOptions('lookup');
							const entity = datastoreRequiredResultSlot(
								await (lookupGaxOptions === undefined
									? transaction.client.get(entityKey)
									: transaction.client.get(entityKey, { gaxOptions: lookupGaxOptions })),
								context,
								0
							);
							return normalizeDatastoreEntityForExpectedId(
								entity,
								model,
								id,
								datastoreKeySymbol,
								context,
								expectedAncestor,
								adapterNamespace,
								data !== undefined,
								keyEncoding
							);
						};
						const transactionEntityExists = async (
							model: ResolvedModelMeta,
							id: EntityId,
							data: any,
							ancestorOverride: DatastoreAncestorOverride,
							context: string
						) => (await transactionEntityRow(model, id, data, ancestorOverride, context)) !== null;
						const transactionBufferedRow = (
							mutation: DatastoreTransactionMutation | undefined,
							context: string
						) => {
							if (!mutation) return undefined;
							if (mutation.operation === 'delete') return null;
							return transactionMutationReadRow(mutation, context);
						};
						const transactionMutationReadRow = (
							mutation: Exclude<DatastoreTransactionMutation, { operation: 'delete' }>,
							context: string
						) => {
							const row = cloneSafeDataObjectWithoutActiveEntityKey(mutation.data, context);
							if (mutation.model.datastore?.ancestor !== undefined) {
								const ancestor = datastoreAncestorForWrite(
									mutation.model,
									mutation.id,
									mutation.data,
									datastoreAncestorFromWriteOptions(mutation.options)
								);
								attachEntityKey(
									row,
									keyEncoding === 'native'
										? logicalEntityKeyFromAncestor(
												mutation.model,
												mutation.id,
												ancestor,
												`${context} active-ts entity key`
											)
										: makeEntityKeyFromAncestor(mutation.model, mutation.id, ancestor)
								);
							}
							return row;
						};
						const transactionRowEntityIdentity = (
							model: ResolvedModelMeta,
							id: EntityId,
							data: any | undefined,
							ancestorOverride: DatastoreAncestorOverride | undefined,
							scopedAncestor: DatastoreKey | undefined,
							allowFieldCodecResolverFallback: boolean,
							context: string,
							validatePayloadScope = true,
							validateEntityKeyPayload = true
						) => {
							let ancestor: DatastoreKey | undefined;
							let resolvedPhysicalAncestor = false;
							if (ancestorOverride?.provided) {
								ancestor = datastoreAncestorForWrite(model, id, data, ancestorOverride);
								resolvedPhysicalAncestor = true;
							}
							if (data && typeof data === 'object') {
								const descriptor = Object.getOwnPropertyDescriptor(data, ACTIVE_TS_ENTITY_KEY);
								if (!resolvedPhysicalAncestor && descriptor) {
									if (!('value' in descriptor)) {
										throw new ActiveTsValidationError(`${context} active-ts entity key must be a data property.`);
									}
									if (descriptor.enumerable) {
										throw new ActiveTsValidationError(`${context} active-ts entity key must be non-enumerable.`);
									}
									ancestor = datastoreAncestorFromEntityKey(
										descriptor.value,
										kindName(model),
										id,
										`${context} active-ts entity key`
									);
									if (
										model.datastore?.ancestor !== undefined &&
										validateEntityKeyPayload &&
										(
											allowFieldCodecResolverFallback ||
											model.fieldCodecs.size === 0 ||
											datastorePayloadCanResolveAncestor(model, id, data, context)
										)
									) {
										if (validatePayloadScope && scopedAncestor !== undefined) {
											assertDatastorePayloadWithinScopedAncestor(
												model,
												id,
												cloneSafeDataObjectWithoutActiveEntityKey(data, `${context} payload data`),
												scopedAncestor,
												context,
												options.namespace
											);
										}
										const entityKeyIdentity = ancestor === undefined
											? 'undefined'
											: datastoreKeyIdentity(
												datastoreKeyWithNamespace(
													ancestor,
													options.namespace,
													`${context} active-ts entity key`
												)
											);
										let payloadIdentity = 'undefined';
										let matchedPayloadAncestor = false;
										const payloadAncestors = allowFieldCodecResolverFallback
											? [datastoreAncestorForWrite(model, id, data)]
											: datastoreWritePayloadAncestorCandidates(model, id, data);
										for (let candidateIndex = 0; candidateIndex < payloadAncestors.length; candidateIndex++) {
											const payloadAncestor = payloadAncestors[candidateIndex];
											payloadIdentity = payloadAncestor === undefined
												? 'undefined'
												: datastoreKeyIdentity(
													datastoreKeyWithNamespace(
														payloadAncestor,
														options.namespace,
														`${context} payload Datastore ancestor`
													)
												);
											if (payloadIdentity === entityKeyIdentity) {
												matchedPayloadAncestor = true;
												break;
											}
										}
										if (!matchedPayloadAncestor) {
											throw new ActiveTsValidationError(
												`${context} payload Datastore ancestor does not match active-ts entity key (${payloadIdentity} !== ${entityKeyIdentity}).`
											);
										}
									}
									resolvedPhysicalAncestor = true;
								}
							}
							if (!resolvedPhysicalAncestor && model.datastore?.ancestor !== undefined) {
								if (
									!allowFieldCodecResolverFallback &&
									model.fieldCodecs.size > 0 &&
									!datastorePayloadHasAncestorFields(model, data)
								) {
									throw new ActiveTsValidationError(
										`Datastore transaction query row for model "${model.name}" requires Datastore entity key metadata because the model combines an ancestor resolver with field codecs.`
									);
								}
								const resolvedAncestor = allowFieldCodecResolverFallback
									? datastoreAncestorForWrite(model, id, data)
									: datastoreAncestorForReadPayload(model, id, data);
								if (
									!allowFieldCodecResolverFallback &&
									resolvedAncestor === undefined &&
									model.datastore.ancestorFields !== undefined &&
									!datastorePayloadHasAncestorFields(model, data)
								) {
									let missing: string | undefined;
									const ancestorFields = model.datastore.ancestorFields;
									for (let index = 0; index < ancestorFields.length; index++) {
										const field = ancestorFields[index];
										if (data && typeof data === 'object' && valueFor(data, field) !== undefined) continue;
										missing = field;
										break;
									}
									throw new ActiveTsValidationError(
										missing === undefined
											? `${context} is missing Datastore ancestor metadata.`
											: `${context} is missing Datastore ancestor metadata field "${missing}".`
									);
								}
								if (
									!allowFieldCodecResolverFallback &&
									scopedAncestor === undefined &&
									resolvedAncestor === undefined
								) {
									throw new ActiveTsValidationError(`${context} is missing Datastore ancestor metadata.`);
								}
								const resolvedAncestorMatchesScope =
									scopedAncestor === undefined ||
									datastoreTransactionOverlayAncestorMatches(resolvedAncestor, scopedAncestor, options.namespace);
								if (
									resolvedAncestor !== undefined &&
									scopedAncestor !== undefined &&
									validatePayloadScope &&
									!resolvedAncestorMatchesScope &&
									(
										datastoreTransactionOverlayAncestorsShareShape(resolvedAncestor, scopedAncestor) ||
										datastorePayloadCanResolveAncestor(model, id, data, context)
									)
								) {
									const actual = datastoreKeyWithNamespace(
										resolvedAncestor,
										options.namespace,
										`${context} payload Datastore ancestor`
									);
									const expected = datastoreKeyWithNamespace(
										scopedAncestor,
										options.namespace,
										`${context} scoped Datastore ancestor`
									);
									throw new ActiveTsValidationError(
										`${context} payload Datastore ancestor resolved outside the scoped Datastore ancestor (${datastoreKeyIdentity(actual)} !== ${datastoreKeyIdentity(expected)}).`
									);
								}
								ancestor = resolvedAncestorMatchesScope ? resolvedAncestor ?? scopedAncestor : scopedAncestor;
								resolvedPhysicalAncestor = resolvedAncestor !== undefined && resolvedAncestorMatchesScope;
							}
							if (!resolvedPhysicalAncestor) ancestor = scopedAncestor;
							const path: DatastoreKey['path'] = [];
							if (ancestor) {
								for (let index = 0; index < ancestor.path.length; index++) path[index] = ancestor.path[index];
							}
							path[path.length] = { kind: kindName(model), id };
							return datastoreKeyIdentity({ path, namespace: ancestor?.namespace ?? options.namespace });
						};
						const txBufferedStore: StoreAdapter = {
							kind: txStore.kind,
							cacheScope: txStore.cacheScope ?? adapter.cacheScope,
							datastoreNamespace: txStore.datastoreNamespace ?? adapter.datastoreNamespace,
							datastoreProjectId: txStore.datastoreProjectId ?? adapter.datastoreProjectId,
							datastoreDatabaseId: txStore.datastoreDatabaseId === undefined
								? adapter.datastoreDatabaseId
								: txStore.datastoreDatabaseId,
							datastoreKeyEncoding: txStore.datastoreKeyEncoding ?? adapter.datastoreKeyEncoding,
							datastoreCacheScopeStability: txStore.datastoreCacheScopeStability ?? adapter.datastoreCacheScopeStability,
							capabilities: { ...txStore.capabilities, transaction: false, optimisticLock: true },
							get: async (model, id, readOptions) => {
								model = snapshotAdapterModel(model, 'Datastore model metadata');
								const safeReadOptions = normalizeDatastoreReadOptions(readOptions, 'Datastore store read options');
								const ancestorOverride = datastoreAncestorFromReadOptions(safeReadOptions);
								rejectDatastoreTransactionReadPolicy(safeReadOptions, 'Datastore transaction read options');
								assertDatastoreDirectIdReadAllowed(model, ancestorOverride);
								const key = transactionMutationKey(model, id, undefined, ancestorOverride);
								await waitForBufferedMutations([key]);
								const buffered = transactionBufferedRow(
									MAP_GET.call(bufferedMutations, key) as DatastoreTransactionMutation | undefined,
									`${model.name} datastore transaction row`
								);
								return buffered === undefined ? txStore.get(model, id, safeReadOptions) : buffered;
							},
							getMany: async (model, ids, readOptions) => {
								model = snapshotAdapterModel(model, 'Datastore model metadata');
								const safeReadOptions = normalizeDatastoreReadOptions(readOptions, 'Datastore store read options');
								const ancestorOverride = datastoreAncestorFromReadOptions(safeReadOptions);
								rejectDatastoreTransactionReadPolicy(safeReadOptions, 'Datastore transaction read options');
								assertDatastoreDirectIdReadAllowed(model, ancestorOverride);
								ids = assertSafeEntityIdArray(ids, 'Datastore store ids');
								const keys: string[] = [];
								for (let index = 0; index < ids.length; index++) {
									keys[index] = transactionMutationKey(model, ids[index], undefined, ancestorOverride);
								}
								await waitForBufferedMutations(keys);
								const rows = new Array(ids.length) as Array<Record<string, unknown> | null>;
								const backendIds: EntityId[] = [];
								const backendIndexes: number[] = [];
								for (let index = 0; index < ids.length; index++) {
									const buffered = transactionBufferedRow(
										MAP_GET.call(bufferedMutations, keys[index]) as DatastoreTransactionMutation | undefined,
										`${model.name} datastore transaction row`
									);
									if (buffered !== undefined) {
										rows[index] = buffered;
									} else {
										backendIds[backendIds.length] = ids[index];
										backendIndexes[backendIndexes.length] = index;
									}
								}
								if (backendIds.length) {
									const backendRows = await txStore.getMany(model, backendIds, safeReadOptions);
									for (let index = 0; index < backendRows.length; index++) {
										rows[backendIndexes[index]] = backendRows[index];
									}
								}
								return rows;
							},
							query: async (model, plan, readOptions) => {
								model = snapshotAdapterModel(model, 'Datastore model metadata');
								const safePlan = normalizeStoreQueryPlan(plan, model.idField, 'Datastore transaction query plan', {
									limit: 'Datastore limit',
									offset: 'Datastore offset',
									whereField: 'Datastore query field',
									selectField: 'Datastore select field',
									sortField: 'Datastore sort field'
								});
								const typedPlan = normalizeQueryPlanFieldTypes(model, safePlan);
								const encodedPlan = encodeQueryPlanFieldCodecs(model, typedPlan);
								assertStorePlanSupported(txStore.kind, txStore.capabilities, encodedPlan);
								const safeReadOptions = validateStoreQueryReadOptions(
									readOptions,
									encodedPlan,
									'Datastore transaction query read options'
								);
								await waitForBufferedMutations();
								if (encodedPlan.native !== undefined) {
									if (requireAncestorTransactionQueries) {
										requireDatastoreTransactionAncestor(encodedPlan, 'Datastore transaction query');
									}
									rejectDirtyNativeRead();
									return txNativeReadStore.query(model, typedPlan, safeReadOptions);
								}
								assertDatastoreQueryLimits(encodedPlan);
					const needsScanFallback = datastorePlanRequiresPortableFullScan(model, encodedPlan);
					const portableScalarFilter = datastorePlanNeedsPortableScalarFilter(model, encodedPlan);
					if (!portableScalarFilter || !allowQueryScanFallback) {
						assertGoogleInequalitySortOrder('Datastore', encodedPlan, 'order');
					}
					if (needsScanFallback && !allowQueryScanFallback) {
						assertGoogleSortableFieldsDeclared('Datastore', model, encodedPlan, 'order');
						throw new ActiveTsConfigurationError(
							'Datastore portable filter semantics require allowQueryScanFallback: true because the native query can omit matching rows.'
						);
									}
					if (!portableScalarFilter) {
									assertGoogleSortableFieldsDeclared('Datastore', model, encodedPlan, 'order');
								}
								const planAncestor = requireAncestorTransactionQueries
									? requireDatastoreTransactionAncestor(typedPlan, 'Datastore transaction query')
									: datastoreAncestorFromPlan(typedPlan);
								const scanPlan = copyFieldCodecQueryOperandMarker(typedPlan, {
									...typedPlan,
									limit: undefined,
									offset: undefined,
									cursor: undefined,
									select: undefined
								});
								const base = await txOverlayReadStore.query(model, scanPlan);
								const rowsByIdentity = new Map<string, any>();
								const deletedIdentities = new Set<string>();
								for (const mutation of MAP_VALUES.call(bufferedMutations) as Iterable<DatastoreTransactionMutation>) {
									if (mutation.model.name !== model.name || mutation.operation !== 'delete') continue;
									const ancestorOverride = datastoreAncestorFromWriteOptions(mutation.options);
									const mutationAncestor = datastoreAncestorForWrite(
										mutation.model,
										mutation.id,
										undefined,
										ancestorOverride
									);
									if (planAncestor !== undefined) {
										if (!datastoreTransactionOverlayAncestorMatches(mutationAncestor, planAncestor, options.namespace)) {
											continue;
										}
									} else if (mutationAncestor !== undefined && mutation.model.datastore?.ancestor === undefined) {
										continue;
									}
									SET_ADD.call(deletedIdentities, transactionRowEntityIdentity(
										mutation.model,
										mutation.id,
										undefined,
										ancestorOverride,
										planAncestor,
										true,
										`${mutation.model.name} datastore transaction delete row`,
										false
									));
								}
								for (let index = 0; index < base.list.length; index++) {
									const row = cloneSafeDataObject(base.list[index], `${model.name} datastore transaction query row`);
									const id = valueFor(row, model.idField);
									if (id === undefined || id === null) {
										throw new ActiveTsValidationError(`Datastore transaction query row is missing id field "${model.idField}".`);
									}
									assertSafeEntityId(id, `Datastore transaction query row.${model.idField}`);
									if (deletedIdentities.size) {
										const deleteIdentity = transactionRowEntityIdentity(
											model,
											id,
											row,
											undefined,
											planAncestor,
											false,
											`${model.name} datastore transaction query row`,
											false,
											false
										);
										if (SET_HAS.call(deletedIdentities, deleteIdentity)) continue;
									}
									const identity = transactionRowEntityIdentity(
										model,
										id,
										row,
										undefined,
										planAncestor,
										false,
										`${model.name} datastore transaction query row`
									);
									if (MAP_HAS.call(rowsByIdentity, identity)) {
										throw new ActiveTsValidationError(
											`Datastore transaction query row contains duplicate Datastore identity "${String(id)}".`
										);
									}
									MAP_SET.call(rowsByIdentity, identity, row);
								}
								for (const mutation of MAP_VALUES.call(bufferedMutations) as Iterable<DatastoreTransactionMutation>) {
									if (mutation.model.name !== model.name) continue;
									const mutationData = mutation.operation === 'delete' ? undefined : mutation.data;
									const ancestorOverride = datastoreAncestorFromWriteOptions(mutation.options);
									const mutationAncestor = datastoreAncestorForWrite(
										mutation.model,
										mutation.id,
										mutationData,
										ancestorOverride
									);
									if (planAncestor !== undefined) {
										if (!datastoreTransactionOverlayAncestorMatches(mutationAncestor, planAncestor, options.namespace)) {
											continue;
										}
									} else if (mutationAncestor !== undefined && mutation.model.datastore?.ancestor === undefined) {
										continue;
									}
									const key = transactionRowEntityIdentity(
										mutation.model,
										mutation.id,
										mutationData,
										ancestorOverride,
										planAncestor,
										true,
										`${mutation.model.name} datastore transaction mutation row`
									);
									if (mutation.operation === 'delete') {
										MAP_DELETE.call(rowsByIdentity, key);
									} else {
										const mutationRowContext = `${model.name} datastore transaction mutation row`;
										MAP_SET.call(
											rowsByIdentity,
											key,
											transactionMutationReadRow(mutation, mutationRowContext)
										);
									}
								}
								let filteredRows = filterRows(
									iterableToArray(MAP_VALUES.call(rowsByIdentity) as Iterable<any>),
									stripFieldCodecQueryOperandMarker(encodedPlan),
									model.idField
								);
								const sort = sortWithStableId(encodedPlan, model.idField);
								const sortedRows = stableSortedCopy(filteredRows, (left, right) => compareRowsBySort(left, right, sort));
								filteredRows = sortedRows;
								filteredRows = offsetDatastoreRows(filteredRows, encodedPlan.offset);
								let more =
									base.more === true ||
									WEAKSET_HAS.call(DATASTORE_SCAN_FALLBACK_INCOMPLETE_RESULTS, base);
								if (encodedPlan.limit !== undefined) {
									const safeLimit = assertSafeLimit(encodedPlan.limit, 'Datastore limit') as number;
									more = more || filteredRows.length > safeLimit;
									const limitedRows: any[] = [];
									const length = filteredRows.length > safeLimit ? safeLimit : filteredRows.length;
									for (let index = 0; index < length; index++) limitedRows[index] = filteredRows[index];
									filteredRows = limitedRows;
								}
								const rows: any[] = [];
								for (let index = 0; index < filteredRows.length; index++) {
									const row = filteredRows[index];
									rows[index] = pickDatastoreResultFields(
										row,
										encodedPlan.select,
										model.idField,
										`${model.name} datastore transaction query row`
									);
								}
								const result: QueryResult = { list: rows, count: rows.length, more };
								if (WEAKSET_HAS.call(DATASTORE_SCAN_FALLBACK_INCOMPLETE_RESULTS, base)) {
									WEAKSET_ADD.call(DATASTORE_SCAN_FALLBACK_INCOMPLETE_RESULTS, result);
								}
								return result;
							},
							aggregate: txStore.aggregate
								? async (model, plan) => {
										model = snapshotAdapterModel(model, 'Datastore model metadata');
										const safePlan = normalizeStoreAggregatePlan(plan, 'Datastore transaction aggregate plan');
										const typedPlan = normalizeAggregatePlanFieldTypes(model, safePlan);
										const encodedPlan = encodeAggregatePlanFieldCodecs(model, typedPlan);
										assertStorePlanSupported(txStore.kind, txStore.capabilities, encodedPlan);
										const specs = assertAggregateSpecsCompatibleWithModel(
											model,
											encodedPlan.aggregates,
											'Datastore transaction aggregate'
										);
										if (specs.length > DATASTORE_AGGREGATE_MAX_SPECS) {
											throw new ActiveTsConfigurationError(
												`Datastore transaction aggregate supports at most ${DATASTORE_AGGREGATE_MAX_SPECS} aggregate fields per operation.`
											);
										}
										assertNoAggregateFieldCodecSpecs(model, specs, 'Datastore transaction aggregate');
										await waitForBufferedMutations();
										if (encodedPlan.native !== undefined) {
											if (requireAncestorTransactionQueries) {
												requireDatastoreTransactionAncestor(encodedPlan, 'Datastore transaction aggregate');
											}
											rejectDirtyNativeRead();
											return txNativeReadStore.aggregate!(model, typedPlan);
										}
										if (encodedPlan.or.length) {
											throw new ActiveTsConfigurationError('Datastore adapter does not support orWhere().');
										}
										if (requireAncestorTransactionQueries) {
											requireDatastoreTransactionAncestor(encodedPlan, 'Datastore transaction aggregate');
										}
										assertDatastoreQueryLimits(encodedPlan);
										if (!allowAggregateScanFallback) {
											for (let index = 0; index < specs.length; index++) {
												const spec = specs[index];
												if (spec.op !== 'min' && spec.op !== 'max') continue;
												const type = MAP_GET.call(model.fieldTypes, spec.field!) as FieldType | undefined;
												if (type !== 'number' && type !== 'string' && type !== 'date') {
													throw new ActiveTsConfigurationError(
														`Datastore aggregate "${spec.as}" requires fieldType metadata for ${spec.op}("${spec.field}").`
													);
												}
												assertGoogleMinMaxInequalityOrder('Datastore', encodedPlan, spec);
												for (let whereIndex = 0; whereIndex < encodedPlan.where.length; whereIndex++) {
													const where = encodedPlan.where[whereIndex];
													if (where.field !== spec.field || where.op !== 'in' || !Array.isArray(where.value)) continue;
													let hasNull = false;
													let hasNonNull = false;
													for (let valueIndex = 0; valueIndex < where.value.length; valueIndex++) {
														if (where.value[valueIndex] === null) hasNull = true;
														else hasNonNull = true;
													}
													if (hasNull && hasNonNull) {
														throw new ActiveTsConfigurationError(
															`Datastore aggregate "${spec.as}" cannot optimize mixed null and non-null filters on "${spec.field}".`
														);
													}
												}
											}
										}
										const queryPlan = copyFieldCodecQueryOperandMarker(typedPlan, {
											where: typedPlan.where,
											or: [],
											sort: [],
											include: [],
											limit: undefined,
											offset: undefined,
											cursor: undefined,
											select: undefined,
											native: undefined,
											meta: typedPlan.meta
										});
										const result = await txBufferedStore.query(model, queryPlan);
										if (
											result.more === true ||
											WEAKSET_HAS.call(DATASTORE_SCAN_FALLBACK_INCOMPLETE_RESULTS, result)
										) {
											throw new ActiveTsConfigurationError(
												'Datastore transaction aggregate cannot aggregate a paginated query result.'
											);
										}
										return aggregateRows(result.list, specs);
									}
								: undefined,
							create: async (model, id, data, writeOptions = {}) => {
								model = snapshotAdapterModel(model, 'Datastore model metadata');
								const safeOptions = normalizeStoreWriteOptions(writeOptions, 'Datastore store create options');
								if (safeOptions.expectedVersion !== undefined) {
									throw new ActiveTsConfigurationError('Datastore store create options does not support expectedVersion.');
								}
								const clean = clonePortableDataObject(data, `${model.name} stored data`);
								assertStoreDataMatchesId(model, id, clean);
								const ancestor = datastoreAncestorFromWriteOptions(safeOptions);
								assertDatastoreWriteAncestorOverrideAllowed(model, ancestor);
								assertDatastoreWriteAncestorMatchesPayload(
									model,
									id,
									clean,
									ancestor,
									adapterNamespace,
									'Datastore transaction create options'
								);
								const key = transactionMutationKey(model, id, clean, ancestor);
								return serializeBufferedMutation(key, async () => {
									const current = MAP_GET.call(bufferedMutations, key) as DatastoreTransactionMutation | undefined;
									if (current?.operation === 'create' || current?.operation === 'update') {
										throw new ActiveTsConflictError(`Cannot create ${model.name}:${String(id)} because it already exists.`);
									}
									if (!current) {
										const existing = await transactionEntityExists(
											model,
											id,
											clean,
											ancestor,
											`Datastore transaction create ${model.name}:${String(id)}`
										);
										if (existing) {
											throw new ActiveTsConflictError(`Cannot create ${model.name}:${String(id)} because it already exists.`);
										}
									}
									const bufferedData = cloneSafeDataObjectWithoutActiveEntityKey(clean, `${model.name} stored data`);
									MAP_SET.call(bufferedMutations, key, {
										operation: current?.operation === 'delete' && current.existed ? 'update' : 'create',
										model,
										id,
										data: bufferedData,
										options: safeOptions
									});
								});
							},
							update: async (model, id, data, writeOptions = {}) => {
								model = snapshotAdapterModel(model, 'Datastore model metadata');
								const safeOptions = normalizeStoreWriteOptions(writeOptions, 'Datastore store write options');
								const expectedVersion = safeOptions.expectedVersion;
								const clean = clonePortableDataObject(data, `${model.name} stored data`);
								assertStoreDataMatchesId(model, id, clean);
								const ancestor = datastoreAncestorFromWriteOptions(safeOptions);
								assertDatastoreWriteAncestorOverrideAllowed(model, ancestor);
								assertDatastoreWriteAncestorMatchesPayload(
									model,
									id,
									clean,
									ancestor,
									adapterNamespace,
									'Datastore transaction write options'
								);
								const key = transactionMutationKey(model, id, clean, ancestor);
								return serializeBufferedMutation(key, async () => {
									const current = MAP_GET.call(bufferedMutations, key) as DatastoreTransactionMutation | undefined;
									if (current?.operation === 'delete') {
										throw new ActiveTsNotFoundError(`Cannot update ${model.name}:${String(id)} because it does not exist.`);
									}
									if (!current) {
										const existing = await transactionEntityRow(
											model,
											id,
											clean,
											ancestor,
											`Datastore transaction update ${model.name}:${String(id)}`
										);
										if (existing === null) {
											throw new ActiveTsNotFoundError(`Cannot update ${model.name}:${String(id)} because it does not exist.`);
										}
										// The transaction read is part of the commit's conflict set, so a
										// concurrent write after this check aborts the commit.
										if (expectedVersion !== undefined && !datastoreVersionMatches(existing, expectedVersion)) {
											throw datastoreOptimisticLockConflict(model, id, expectedVersion);
										}
									} else if (expectedVersion !== undefined && !datastoreVersionMatches(current.data, expectedVersion)) {
										throw datastoreOptimisticLockConflict(model, id, expectedVersion);
									}
									const bufferedData = cloneSafeDataObjectWithoutActiveEntityKey(clean, `${model.name} stored data`);
									MAP_SET.call(bufferedMutations, key, {
										operation: current?.operation === 'create' ? 'create' : 'update',
										model,
										id,
										data: bufferedData,
										options: withoutExpectedVersion(safeOptions)
									});
								});
							},
							delete: async (model, id, writeOptions = {}) => {
								model = snapshotAdapterModel(model, 'Datastore model metadata');
								const safeOptions = normalizeStoreWriteOptions(writeOptions, 'Datastore store delete options');
								const expectedVersion = safeOptions.expectedVersion;
								const ancestor = datastoreAncestorFromWriteOptions(safeOptions);
								assertDatastoreDirectIdReadAllowed(model, ancestor);
								const key = transactionMutationKey(model, id, undefined, ancestor);
								const missing = () =>
									new ActiveTsNotFoundError(`Cannot delete ${model.name}:${String(id)} because it does not exist.`);
								return serializeBufferedMutation(key, async () => {
									const current = MAP_GET.call(bufferedMutations, key) as DatastoreTransactionMutation | undefined;
									if (current?.operation === 'delete') {
										if (expectedVersion !== undefined) throw missing();
										return;
									}
									if (current && expectedVersion !== undefined && !datastoreVersionMatches(current.data, expectedVersion)) {
										throw datastoreOptimisticLockConflict(model, id, expectedVersion);
									}
									if (current?.operation === 'create') {
										MAP_DELETE.call(bufferedMutations, key);
										return;
									}
									let existed = true;
									if (!current) {
										const existing = await transactionEntityRow(
											model,
											id,
											undefined,
											ancestor,
											`Datastore transaction delete ${model.name}:${String(id)}`
										);
										existed = existing !== null;
										if (expectedVersion !== undefined) {
											if (!existed) throw missing();
											if (!datastoreVersionMatches(existing, expectedVersion)) {
												throw datastoreOptimisticLockConflict(model, id, expectedVersion);
											}
										}
									}
									if (!current && !existed) return;
									MAP_SET.call(bufferedMutations, key, {
										operation: 'delete',
										model,
										id,
										options: withoutExpectedVersion(safeOptions),
										existed
									});
								});
							}
						};
						markStoreTrustsDatastoreEntityKeyRows(txBufferedStore);
						const scopedTx = txOptions.readOnly === true
							? createReadOnlyDatastoreTransactionStore(txStore, requireAncestorTransactionQueries)
							: txBufferedStore;
						const guardedTx = createCloseGuardedStoreAdapter(scopedTx, () => closed, 'Datastore store');
						inheritAdapterTransactionOperationCarrier(txNativeReadClient, guardedTx.adapter);
						try {
							result = await fn(guardedTx.adapter);
						} catch (error) {
							closed = 'rollback';
							try {
								await guardedTx.waitForPendingOperations();
							} catch {
								// Preserve the callback error that triggered rollback.
							}
							throw error;
						}
						closed = 'callback finished';
						try {
							await guardedTx.waitForPendingOperations();
						} catch (error) {
							closed = 'rollback';
							throw error;
						}
						if (txOptions.readOnly !== true) {
							for (const mutation of MAP_VALUES.call(bufferedMutations) as Iterable<DatastoreTransactionMutation>) {
								if (mutation.operation === 'create') {
									await txStore.create(mutation.model, mutation.id, mutation.data, mutation.options);
								} else if (mutation.operation === 'update') {
									await txStore.update(mutation.model, mutation.id, mutation.data, mutation.options);
								} else {
									await txStore.delete(mutation.model, mutation.id, mutation.options);
								}
							}
						}
						// Ask the provider before marking the commit started: a provider
						// failure (an aborted request, an invalid result) is not a commit.
						const commitOptions = mergeDatastoreGaxOptions(callGaxOptions('commit'), nativeCommitGaxOptions);
						committing = true;
						await transaction.commit(commitOptions);
						return result;
					} catch (error) {
						if (!started) throw error;
						if (committing) {
							await transaction.rollbackAfterFailedCommit(() =>
								mergeDatastoreGaxOptions(callGaxOptions('rollback'), nativeRollbackGaxOptions));
							if (isDatastoreAbortedError(error)) {
								if (attempt < maxAttempts) {
									await waitForDatastoreTransactionRetry(
										attempt,
										retryInitialDelayMs,
										retryMaxDelayMs,
										retryJitter
									);
									continue;
								}
								confirmTransactionRollback(fn);
								throw datastoreTransactionConflict(error);
							}
							if (isDatastoreDefiniteCommitFailure(error)) {
								confirmTransactionRollback(fn);
								throw error;
							}
							// The Commit RPC may have been applied (for example, a lost response).
							throw markTransactionRollbackSkipped(new ActiveTsUnknownTransactionOutcomeError(
								`Datastore transaction commit outcome is unknown: ${safeErrorMessage(error)}`,
								'commit',
								error
							));
						}
						try {
							await transaction.rollback(mergeDatastoreGaxOptions(callGaxOptions('rollback'), nativeRollbackGaxOptions));
						} catch (rollbackError) {
							throw markTransactionRollbackSkipped(new AggregateError(
								[error, rollbackError],
								`Datastore transaction failed and rollback failed: ${safeErrorMessage(error)}`
							));
						}
						confirmTransactionRollback(fn);
						throw error;
					}
				}
					throw new ActiveTsConfigurationError('Datastore transaction exhausted attempts without an outcome.');
				}
			: undefined,
		async get(model, id, options) {
			model = snapshotAdapterModel(model, 'Datastore model metadata');
			const safeOptions = normalizeDatastoreReadOptions(options, 'Datastore store read options');
			const ancestorOverride = datastoreAncestorFromReadOptions(safeOptions);
			if (scopedTransaction) {
				rejectDatastoreTransactionReadPolicy(safeOptions, 'Datastore transaction read options');
			}
			const sdkReadOptions = datastoreSdkReadOptions(
				safeOptions.meta,
				'Datastore store read options.meta.datastoreRead'
			);
			assertDatastoreDirectIdReadAllowed(model, ancestorOverride);
			const expectedAncestor = ancestorOverride.ancestor === undefined
				? undefined
				: datastoreKeyWithNamespace(
						ancestorOverride.ancestor,
						adapterNamespace,
						'Datastore read options.meta.datastoreAncestor'
					);
			const key = makeEntityKey(model, id, undefined, ancestorOverride);
			const entity = datastoreRequiredResultSlot(
				await runDatastoreRead(
					datastoreMethod(client, 'get', 'Datastore client.get'),
					key,
					sdkReadOptions,
					callGaxOptions('lookup')
				),
				'Datastore get',
				0
			);
			return normalizeDatastoreEntityForExpectedId(
				entity,
				model,
				id,
				datastoreKeySymbol,
				'Datastore get entity',
				expectedAncestor,
				adapterNamespace,
				true,
				keyEncoding
			);
		},
		async getMany(model, ids, options) {
			model = snapshotAdapterModel(model, 'Datastore model metadata');
			const safeOptions = normalizeDatastoreReadOptions(options, 'Datastore store read options');
			const ancestorOverride = datastoreAncestorFromReadOptions(safeOptions);
			if (scopedTransaction) {
				rejectDatastoreTransactionReadPolicy(safeOptions, 'Datastore transaction read options');
			}
			const sdkReadOptions = datastoreSdkReadOptions(
				safeOptions.meta,
				'Datastore store read options.meta.datastoreRead'
			);
			assertDatastoreDirectIdReadAllowed(model, ancestorOverride);
			const expectedAncestor = ancestorOverride.ancestor === undefined
				? undefined
				: datastoreKeyWithNamespace(
						ancestorOverride.ancestor,
						adapterNamespace,
						'Datastore read options.meta.datastoreAncestor'
					);
			ids = assertSafeEntityIdArray(ids, 'Datastore store ids');
			if (!ids.length) return [];
			const uniqueIds: EntityId[] = [];
			const requested = new Set<string>();
			for (const id of ids) {
				const encoded = entityIdKey(id);
				if (SET_HAS.call(requested, encoded)) continue;
				SET_ADD.call(requested, encoded);
				uniqueIds.push(id);
			}
			if (
				uniqueIds.length > DATASTORE_LOOKUP_MAX_KEYS &&
				!scopedTransaction &&
				sdkReadOptions?.readTime === undefined
			) {
				throw new ActiveTsConfigurationError(
					'Datastore getMany() with more than 1000 unique ids requires readAt() or a Datastore transaction to preserve one snapshot.'
				);
			}
			const entityKeys: any[] = [];
			for (let index = 0; index < uniqueIds.length; index++) {
				entityKeys[index] = makeEntityKey(model, uniqueIds[index], undefined, ancestorOverride);
			}
				const safeEntities: any[] = [];
				const get = datastoreMethod(client, 'get', 'Datastore client.get');
				for (let offset = 0; offset < entityKeys.length; offset += DATASTORE_LOOKUP_MAX_KEYS) {
					const keys: any[] = [];
					const end = Math.min(offset + DATASTORE_LOOKUP_MAX_KEYS, entityKeys.length);
					for (let index = offset; index < end; index++) keys[keys.length] = entityKeys[index];
					const entities = datastoreRequiredResultSlot(
						await runDatastoreRead(get, keys, sdkReadOptions, callGaxOptions('lookup')),
						'Datastore getMany',
						0
					);
					if (!Array.isArray(entities)) throw new ActiveTsValidationError('Datastore getMany result must be an array.');
					const chunkEntities = snapshotArrayInput<any>(entities, 'Datastore getMany result');
					for (let index = 0; index < chunkEntities.length; index++) {
						safeEntities[safeEntities.length] = chunkEntities[index];
					}
				}
			const byId = new Map<string, any>();
			for (const entity of safeEntities) {
				const { id, data } = normalizeDatastoreEntityForResult(
					entity,
					model,
					datastoreKeySymbol,
					'Datastore getMany entity',
					expectedAncestor,
					false,
					adapterNamespace,
					true,
					keyEncoding
				);
				const key = entityIdKey(id);
				if (!SET_HAS.call(requested, key)) {
					throw new ActiveTsValidationError('Datastore getMany entity id was not requested.');
				}
				if (MAP_HAS.call(byId, key)) {
					throw new ActiveTsValidationError('Datastore getMany returned duplicate entity ids.');
				}
				MAP_SET.call(byId, key, data);
			}
			const result: Array<any | null> = [];
			for (let index = 0; index < ids.length; index++) {
				const id = ids[index];
				const row = MAP_GET.call(byId, entityIdKey(id));
				result[index] = row === undefined ? null : cloneSafeDataObject(row, 'Datastore getMany entity');
			}
			return result;
		},
		async query(model, plan, readOptions): Promise<QueryResult> {
			model = snapshotAdapterModel(model, 'Datastore model metadata');
			plan = normalizeStoreQueryPlan(plan, model.idField, 'Datastore query plan', {
				limit: 'Datastore limit',
				offset: 'Datastore offset',
				whereField: 'Datastore query field',
				selectField: 'Datastore select field',
				sortField: 'Datastore sort field'
			});
			plan = normalizeQueryPlanFieldTypes(model, plan);
			plan = encodeQueryPlanFieldCodecs(model, plan);
			assertStorePlanSupported(adapter.kind, adapter.capabilities, plan);
			validateStoreQueryReadOptions(readOptions, plan, 'Datastore store read options');
			const sdkReadOptions = datastoreSdkReadOptions(
				plan.meta,
				'Datastore query plan.meta.datastoreRead'
			);
			const ancestor = datastoreAncestorFromPlan(plan);
			assertAncestorNamespace(ancestor);
			const native = assertDatastoreNativeFunction(plan);
			if (native && sdkReadOptions !== undefined) {
				throw new ActiveTsConfigurationError(
					'Datastore native function queries cannot be combined with readAt() or readConsistency(); apply SDK read options inside the native callback instead.'
				);
			}
			if (native) return normalizeStoreQueryResultForModel(
					model,
					await native({ client, model, plan }),
					'Datastore native function query',
					{
						cursor: adapter.capabilities?.cursor,
						adapterKind: adapter.kind,
						datastoreAncestor: plan.meta?.datastoreAncestor,
						datastoreNamespace: adapterNamespace,
						trustedDatastoreEntityKeys: false
					}
				);
			if (plan.or.length) throw new ActiveTsConfigurationError('Datastore adapter does not support orWhere().');
			assertDatastoreQueryLimits(plan);
				const needsScanFallback = datastorePlanRequiresPortableFullScan(model, plan);
				const portableScalarFilter = datastorePlanNeedsPortableScalarFilter(model, plan);
				if (!portableScalarFilter || !allowQueryScanFallback) {
					assertGoogleInequalitySortOrder('Datastore', plan, 'order');
				}
				if (needsScanFallback && !allowQueryScanFallback) {
					assertGoogleSortableFieldsDeclared('Datastore', model, plan, 'order');
					throw new ActiveTsConfigurationError(
						'Datastore portable filter semantics require allowQueryScanFallback: true because the native query can omit matching rows.'
					);
				}
				const kind = kindName(model);
				const queryNamespace = ancestor?.namespace ?? options.namespace;
			const cursorPhysical = {
				projectId: datastoreProjectId,
				databaseId: datastoreDatabaseId,
				namespace: queryNamespace,
				ancestor: ancestor === undefined
					? undefined
					: datastoreKeyWithNamespace(ancestor, adapterNamespace, 'Datastore continuation cursor ancestor'),
				keyEncoding,
				typedNumbers: options.typedNumbers,
				readOptions: sdkReadOptions
			};
			// Both in-process paths order rows by the plan's sort plus the id
			// tie-breaker, so a page boundary is a keyset position in that order.
			// The cursor's fingerprint also covers the path and the position, and
			// an incoming cursor is checked here, before any backend read.
			const portablePaging = (path: DatastorePortableCursorPath) => {
				const sort = sortWithStableId(plan, model.idField);
				const ancestorOrder = model.datastore?.ancestor || ancestor
					? datastorePortableAncestorOrder(model, kind, queryNamespace)
					: undefined;
				const query = (position: DatastorePortableCursorPosition) => datastoreContinuationQueryFingerprint(
					model,
					{ where: plan.where, sort, select: plan.select },
					{ ...cursorPhysical, keyOnlyProjection: false },
					{ path, ...position }
				);
				const after = plan.cursor === undefined
					? undefined
					: decodeDatastorePortableCursor(plan.cursor, sort.length, ancestorOrder !== undefined, query);
				return {
					page: (rows: any[]) => pageDatastorePortableRows(rows, sort, plan, after, ancestorOrder),
					// Transaction handles do not advertise cursors.
					cursorFor: (position: DatastorePortableCursorPosition | undefined) =>
						scopedTransaction || position === undefined
							? undefined
							: encodeDatastorePortableCursor(position, query(position))
				};
			};
			if (allowQueryScanFallback && needsScanFallback) {
				const paging = portablePaging('scan');
				const scanResult = await scanDatastoreRows(
					model,
					ancestor,
					kind,
					queryNamespace,
					'Datastore query scan fallback',
					sdkReadOptions
				);
				const filteredRows = filterRows(scanResult.rows, stripFieldCodecQueryOperandMarker(plan), model.idField);
				const page = paging.page(filteredRows);
				const rows: any[] = [];
				for (let index = 0; index < page.rows.length; index++) {
					rows[index] = pickDatastoreResultFields(
						page.rows[index],
						plan.select,
						model.idField,
						'Datastore query scan fallback row'
					);
				}
				// An incomplete scan has not seen every row, so its order cannot
				// anchor a continuation.
				const cursor = scanResult.incomplete ? undefined : paging.cursorFor(page.position);
				const result: QueryResult = {
					list: rows,
					count: rows.length,
					...(cursor !== undefined ? { cursor } : {}),
					more: scanResult.incomplete || page.more
				};
				if (scanResult.incomplete) {
					WEAKSET_ADD.call(DATASTORE_SCAN_FALLBACK_INCOMPLETE_RESULTS, result);
				}
				return result;
			}
					if (!portableScalarFilter) {
						assertGoogleSortableFieldsDeclared('Datastore', model, plan, 'order');
					}
						const keyOnlyProjection =
							!portableScalarFilter && supportsKeyOnlyProjection && plan.select?.length === 1 && plan.select[0] === model.idField;
				const cursorQuery = datastoreContinuationQueryFingerprint(model, plan, { ...cursorPhysical, keyOnlyProjection });
				// A cursor belongs to the path that issued it: the native path
				// continues from an SDK cursor, the candidate path from a keyset
				// position.
				const paging = portableScalarFilter ? portablePaging('candidate') : undefined;
				const startCursor = paging !== undefined || plan.cursor === undefined
					? undefined
					: decodeDatastoreContinuationCursor(plan.cursor, cursorQuery);
			let query = normalizeDatastoreQuery(
				queryNamespace
					? datastoreMethod(rootClient, 'createQuery', 'Datastore client.createQuery')(queryNamespace, kind)
					: datastoreMethod(rootClient, 'createQuery', 'Datastore client.createQuery')(kind),
				'Datastore query'
			);
			if (ancestor) {
				query = normalizeDatastoreQuery(
					datastoreMethod(query, 'hasAncestor', 'Datastore query.hasAncestor')(
						namespacedKey(datastoreKeyPathValues(ancestor, keyEncoding), ancestor.namespace)
					),
					'Datastore query'
				);
			}
			for (const where of plan.where) {
				const nativeWheres = portableScalarFilter ? candidateWhere(model, where) : [where];
				for (const candidate of nativeWheres)
					query = normalizeDatastoreQuery(applyDatastoreWhere(query, nativeWhere(model, candidate)), 'Datastore query');
			}
			// Portable filtering reads every candidate page and sorts in process. A
			// native order would also drop entities missing an untyped sort field.
			if (!portableScalarFilter) {
				for (const sort of plan.sort)
					query = normalizeDatastoreQuery(
						datastoreMethod(query, 'order', 'Datastore query.order')(
							assertSafeDatastoreField(sort.field, 'Datastore sort field'),
							{ descending: sort.direction === 'desc' }
						),
						'Datastore query'
					);
			}
			if (keyOnlyProjection)
				query = normalizeDatastoreQuery(
					datastoreMethod(query, 'select', 'Datastore query.select')('__key__'),
					'Datastore query'
				);
				if (!portableScalarFilter && plan.offset !== undefined)
				query = normalizeDatastoreQuery(
					datastoreMethod(query, 'offset', 'Datastore query.offset')(
						assertSafeOffset(plan.offset, 'Datastore offset')
					),
					'Datastore query'
				);
				if (!portableScalarFilter && plan.limit !== undefined)
				query = normalizeDatastoreQuery(
					datastoreMethod(query, 'limit', 'Datastore query.limit')(assertSafeLimit(plan.limit, 'Datastore limit')),
					'Datastore query'
				);
				if (startCursor !== undefined)
				query = normalizeDatastoreQuery(
					datastoreMethod(query, 'start', 'Datastore query.start')(startCursor),
					'Datastore query'
				);
				if (paging !== undefined) {
					const candidateRows: any[] = [];
					const seenPageCursors = new Set<string>();
					const portablePlan = stripFieldCodecQueryOperandMarker(plan);
					const expectedAncestor = ancestor === undefined
						? undefined
						: datastoreKeyWithNamespace(ancestor, adapterNamespace, 'Datastore query meta.datastoreAncestor');
					let pageIndex = 0;
					while (true) {
						const result = datastoreResultTuple(
							await runDatastoreRead(
								datastoreMethod(client, 'runQuery', 'Datastore client.runQuery'),
								query,
								sdkReadOptions,
								callGaxOptions('runQuery')
							),
							'Datastore runQuery'
						);
						const list = datastoreRequiredResultSlot(result, 'Datastore runQuery', 0);
						const entities = datastoreQueryEntities(list);
						for (let index = 0; index < entities.length; index++) {
							const normalized = normalizeDatastoreEntityForResult(
								entities[index],
								model,
								datastoreKeySymbol,
								`Datastore query page[${pageIndex}] entity[${index}]`,
								expectedAncestor,
								true,
								adapterNamespace,
								!deferScopedQueryPayloadValidation,
								keyEncoding
							);
							if (filterRows([normalized.data], portablePlan, model.idField).length) {
								candidateRows[candidateRows.length] = normalized.data;
							}
						}
						if (!datastoreQueryHasMore(result[1])) break;
						const info = result[1];
						if (!info || typeof info !== 'object' || Array.isArray(info)) {
							throw new ActiveTsValidationError('Datastore query info must be an object.');
						}
						const rawEndCursor = ownOptionValue(info as Record<string, unknown>, 'endCursor');
						if (typeof rawEndCursor !== 'string' || !rawEndCursor) {
							throw new ActiveTsValidationError(
								'Datastore query info.endCursor must be a non-empty string when more results are available.'
							);
						}
						if (SET_HAS.call(seenPageCursors, rawEndCursor)) {
							if (!entities.length) break;
							throw new ActiveTsValidationError('Datastore query returned a repeated non-empty page cursor.');
						}
						SET_ADD.call(seenPageCursors, rawEndCursor);
						query = normalizeDatastoreQuery(
							datastoreMethod(query, 'start', 'Datastore query.start')(rawEndCursor),
							'Datastore query'
						);
						pageIndex++;
					}
					const page = paging.page(candidateRows);
					const rows: any[] = [];
					for (let index = 0; index < page.rows.length; index++) {
						rows[index] = pickDatastoreResultFields(
							page.rows[index],
							plan.select,
							model.idField,
							`Datastore query result[${index}]`
						);
					}
					const cursor = paging.cursorFor(page.position);
					return {
						list: rows,
						count: rows.length,
						...(cursor !== undefined ? { cursor } : {}),
						more: page.more
					};
				}
				const result = datastoreResultTuple(
				await runDatastoreRead(
					datastoreMethod(client, 'runQuery', 'Datastore client.runQuery'),
					query,
					sdkReadOptions,
					callGaxOptions('runQuery')
				),
				'Datastore runQuery'
			);
			const list = datastoreRequiredResultSlot(result, 'Datastore runQuery', 0);
			const info = result[1];
			const entities = datastoreQueryEntities(list);
				const page = scopedTransaction
					? { more: datastoreQueryHasMore(info) }
					: datastoreDirectQueryPageInfo(info, startCursor, entities.length, cursorQuery);
			const rows: any[] = [];
			const expectedAncestor = ancestor === undefined
				? undefined
				: datastoreKeyWithNamespace(ancestor, adapterNamespace, 'Datastore query meta.datastoreAncestor');
			for (let index = 0; index < entities.length; index++) {
				const normalized = normalizeDatastoreEntityForResult(
					entities[index],
					model,
					datastoreKeySymbol,
					`Datastore query entity[${index}]`,
					expectedAncestor,
					true,
					adapterNamespace,
					!deferScopedQueryPayloadValidation && !plan.select?.length,
					keyEncoding,
					keyOnlyProjection
				);
				const row = normalized.data;
				if (
					!deferScopedQueryPayloadValidation &&
					plan.select?.length &&
					datastorePayloadCanResolveAncestor(
						model,
						normalized.id,
						row,
						`Datastore query entity[${index}]`
					)
				) {
					assertDatastorePayloadWithinScopedAncestor(
						model,
						normalized.id,
						row,
						expectedAncestor,
						`Datastore query entity[${index}]`,
						adapterNamespace
					);
				}
					if (
						portableScalarFilter &&
						filterRows([row], stripFieldCodecQueryOperandMarker(plan), model.idField).length === 0
					) continue;
					rows[rows.length] = pickDatastoreResultFields(
						row,
						plan.select,
						model.idField,
						`Datastore query entity[${index}]`
					);
			}
			return {
				list: rows,
				count: rows.length,
				...('cursor' in page && page.cursor !== undefined ? { cursor: page.cursor } : {}),
				more: page.more
			};
			},
		aggregate: supportsAggregate
			? async (model, plan: AggregatePlan) => {
					model = snapshotAdapterModel(model, 'Datastore model metadata');
					plan = normalizeStoreAggregatePlan(plan, 'Datastore aggregate plan');
					plan = normalizeAggregatePlanFieldTypes(model, plan);
					plan = encodeAggregatePlanFieldCodecs(model, plan);
					assertStorePlanSupported(adapter.kind, adapter.capabilities, plan);
					const sdkReadOptions = datastoreSdkReadOptions(
						plan.meta,
						'Datastore aggregate plan.meta.datastoreRead'
					);
					const specs = assertAggregateSpecsCompatibleWithModel(model, plan.aggregates, 'Datastore aggregate');
					assertNoAggregateFieldCodecSpecs(model, specs, 'Datastore aggregate');
					const ancestor = datastoreAncestorFromPlan(plan);
					assertAncestorNamespace(ancestor);
					const native = assertDatastoreNativeFunction(plan);
					if (native && sdkReadOptions !== undefined) {
						throw new ActiveTsConfigurationError(
							'Datastore native function aggregates cannot be combined with readAt() or readConsistency(); apply SDK read options inside the native callback instead.'
						);
					}
					if (native) return normalizeStoreAggregateResult(
						await native({ client, model, plan }),
						specs,
						'Datastore native function aggregate'
					);
					if (plan.or.length) throw new ActiveTsConfigurationError('Datastore adapter does not support orWhere().');
					assertDatastoreQueryLimits(plan);
					if (specs.length > DATASTORE_AGGREGATE_MAX_SPECS) {
						throw new ActiveTsConfigurationError(
							`Datastore aggregate supports at most ${DATASTORE_AGGREGATE_MAX_SPECS} aggregate fields per operation.`
						);
					}
					if (allowAggregateScanFallback) {
						if (specs.length > 1 && !scopedTransaction && sdkReadOptions?.readTime === undefined) {
							throw new ActiveTsConfigurationError(
								'Datastore multi-aggregate scan fallback requires readAt() or a Datastore transaction to preserve one snapshot.'
							);
						}
						const kind = kindName(model);
						const queryNamespace = ancestor?.namespace ?? options.namespace;
						const scanResult = await scanDatastoreRows(
							model,
							ancestor,
							kind,
							queryNamespace,
							'Datastore aggregate scan fallback',
							sdkReadOptions
						);
						if (scanResult.incomplete) {
							throw new ActiveTsConfigurationError(
								'Datastore aggregate scan fallback cannot aggregate a paginated query result.'
							);
						}
							return aggregateRows(
								filterRows(scanResult.rows, stripFieldCodecQueryOperandMarker(plan), model.idField),
								specs
							);
						}
						if (!datastoreNativeAggregateFiltersAreSafe(model, plan)) {
							throw new ActiveTsConfigurationError(
								'Datastore native aggregates with portable scalar filters require fieldType metadata or allowAggregateScanFallback: true.'
							);
						}

						const aggregateResult: Record<string, unknown> = {};
					const minMaxQueryOptions = new Map<
						string,
						{ field: string; onlyNull: boolean; alreadyExcludesNull: boolean }
					>();
							for (let index = 0; index < specs.length; index++) {
						const spec = specs[index];
						if (spec.op !== 'min' && spec.op !== 'max') continue;
						const type = MAP_GET.call(model.fieldTypes, spec.field!) as FieldType | undefined;
						if (type !== 'number' && type !== 'string' && type !== 'date') {
							throw new ActiveTsConfigurationError(
								`Datastore aggregate "${spec.as}" requires fieldType metadata for ${spec.op}("${spec.field}").`
							);
						}
						assertGoogleMinMaxInequalityOrder('Datastore', plan, spec);
						const field = assertSafeDatastoreField(spec.field, `Datastore ${spec.op} aggregate field`);
						let onlyNull = false;
						let alreadyExcludesNull = false;
						for (let whereIndex = 0; whereIndex < plan.where.length; whereIndex++) {
							const where = plan.where[whereIndex];
							if (where.field !== spec.field) continue;
							if (where.op === 'isNull' || (where.op === '=' && where.value === null)) onlyNull = true;
							if (where.op === 'in' && Array.isArray(where.value)) {
								let hasNull = false;
								let hasNonNull = false;
								for (let valueIndex = 0; valueIndex < where.value.length; valueIndex++) {
									if (where.value[valueIndex] === null) hasNull = true;
									else hasNonNull = true;
								}
								if (hasNull && hasNonNull) {
									throw new ActiveTsConfigurationError(
										`Datastore aggregate "${spec.as}" cannot optimize mixed null and non-null filters on "${spec.field}".`
									);
								}
								if (hasNull) onlyNull = true;
								if (hasNonNull) alreadyExcludesNull = true;
							}
							if (
								where.op === 'isNotNull' ||
								(where.op === '!=' && where.value === null) ||
								(where.op === '=' && where.value !== null) ||
								where.op === '>' ||
								where.op === '>=' ||
								where.op === '<' ||
								where.op === '<=' ||
								where.op === 'between'
							) alreadyExcludesNull = true;
						}
						if (!onlyNull && !alreadyExcludesNull) {
							for (const where of plan.where) {
								if (where.op !== '!=' && where.op !== 'isNotNull') continue;
								throw new ActiveTsConfigurationError(
									`Datastore ${spec.op} with an existing negative filter requires allowAggregateScanFallback: true to exclude null values without a second negative filter.`
								);
							}
						}
						MAP_SET.call(minMaxQueryOptions, spec.as, { field, onlyNull, alreadyExcludesNull });
					}
						const sdkSpecs: AggregatePlan['aggregates'] = [];
						for (let index = 0; index < specs.length; index++) {
							const spec = specs[index];
							if (spec.op !== 'count' && spec.op !== 'sum' && spec.op !== 'avg') continue;
							if (spec.op !== 'count') {
								const type = MAP_GET.call(model.fieldTypes, spec.field!) as FieldType | undefined;
								if (type !== 'number') {
									throw new ActiveTsConfigurationError(
										`Datastore aggregate "${spec.as}" requires number fieldType metadata or allowAggregateScanFallback: true.`
									);
								}
								assertSafeDatastoreField(spec.field, `Datastore ${spec.op} aggregate field`);
							}
							sdkSpecs[sdkSpecs.length] = spec;
							}
							let nativeAggregateRequests = sdkSpecs.length ? 1 : 0;
							for (let index = 0; index < specs.length; index++) {
								const spec = specs[index];
								if (spec.op !== 'min' && spec.op !== 'max') continue;
								const minMaxOptions = MAP_GET.call(minMaxQueryOptions, spec.as) as
									| { onlyNull: boolean }
									| undefined;
								if (minMaxOptions !== undefined && !minMaxOptions.onlyNull) nativeAggregateRequests++;
							}
							if (nativeAggregateRequests > 1) {
								throw new ActiveTsConfigurationError(
									'Datastore aggregate would require multiple backend queries with different snapshots; use allowAggregateScanFallback with readAt(), or run it in a Datastore transaction.'
								);
							}
							let numericField: string | undefined;
							let includesCount = false;
							let differentFields = false;
							for (const spec of sdkSpecs) {
								if (spec.op === 'count') includesCount = true;
								else if (numericField === undefined) numericField = spec.field;
								else if (numericField !== spec.field) differentFields = true;
							}
							if (differentFields || (includesCount && numericField !== undefined)) {
								throw new ActiveTsConfigurationError(
									'Datastore aggregates combining count and numeric fields or different numeric fields require allowAggregateScanFallback: true and either readAt() or a Datastore transaction to preserve each aggregate input set.'
								);
							}
							if (sdkSpecs.length) {
							const kind = kindName(model);
						const queryNamespace = ancestor?.namespace ?? options.namespace;
						let query = normalizeDatastoreQuery(
							queryNamespace
								? datastoreMethod(rootClient, 'createQuery', 'Datastore client.createQuery')(queryNamespace, kind)
								: datastoreMethod(rootClient, 'createQuery', 'Datastore client.createQuery')(kind),
							'Datastore aggregate query'
						);
						if (ancestor) {
							query = normalizeDatastoreQuery(
								datastoreMethod(query, 'hasAncestor', 'Datastore query.hasAncestor')(
									namespacedKey(datastoreKeyPathValues(ancestor, keyEncoding), ancestor.namespace)
								),
								'Datastore aggregate query'
							);
						}
						for (const where of plan.where)
							query = normalizeDatastoreQuery(
								applyDatastoreWhere(query, nativeWhere(model, where)),
								'Datastore aggregate query'
							);
						let aggregateQuery = normalizeDatastoreQuery(
							client.createAggregationQuery!(query),
							'Datastore aggregate query'
						);
						for (let index = 0; index < sdkSpecs.length; index++) {
							const spec = sdkSpecs[index];
							if (spec.op === 'count') {
								aggregateQuery = normalizeDatastoreQuery(
									datastoreMethod(aggregateQuery, 'count', 'Datastore aggregate query.count')(spec.as),
									'Datastore aggregate query'
								);
								continue;
							}
							const field = assertSafeDatastoreField(spec.field, `Datastore ${spec.op} aggregate field`);
							if (spec.op === 'sum') {
								aggregateQuery = normalizeDatastoreQuery(
									datastoreMethod(aggregateQuery, 'sum', 'Datastore aggregate query.sum')(field, spec.as),
									'Datastore aggregate query'
								);
							} else {
								aggregateQuery = normalizeDatastoreQuery(
									datastoreMethod(aggregateQuery, 'average', 'Datastore aggregate query.average')(field, spec.as),
									'Datastore aggregate query'
								);
							}
						}
						const result = datastoreResultTuple(
							await runDatastoreRead(
								datastoreMethod(
									client,
									'runAggregationQuery',
									'Datastore client.runAggregationQuery'
								),
								aggregateQuery,
								sdkReadOptions,
								callGaxOptions('runAggregationQuery')
							),
							'Datastore runAggregationQuery'
						);
						const list = datastoreRequiredResultSlot(result, 'Datastore runAggregationQuery', 0);
						if (!Array.isArray(list)) {
							throw new ActiveTsValidationError('Datastore aggregate result list must be an array.');
						}
						const rows = snapshotArrayInput<Record<string, unknown>>(list, 'Datastore aggregate result list');
						if (rows.length > 1) {
							throw new ActiveTsValidationError('Datastore aggregate result list must contain at most one row.');
						}
						const row = normalizeAggregateRow(rows[0], sdkSpecs, 'Datastore aggregate');
						for (let index = 0; index < sdkSpecs.length; index++) {
							const spec = sdkSpecs[index];
							aggregateResult[spec.as] = row[spec.as];
						}
					}

					for (let index = 0; index < specs.length; index++) {
						const spec = specs[index];
						if (spec.op !== 'min' && spec.op !== 'max') continue;
						const minMaxOptions = MAP_GET.call(minMaxQueryOptions, spec.as) as
							| { field: string; onlyNull: boolean; alreadyExcludesNull: boolean }
							| undefined;
						if (minMaxOptions === undefined) {
							throw new ActiveTsValidationError('Datastore aggregate min/max validation state is missing.');
						}
						if (minMaxOptions.onlyNull) {
							aggregateResult[spec.as] = null;
							continue;
						}
						const kind = kindName(model);
						const queryNamespace = ancestor?.namespace ?? options.namespace;
						const expectedAncestor = ancestor === undefined
							? undefined
							: datastoreKeyWithNamespace(ancestor, adapterNamespace, 'Datastore aggregate meta.datastoreAncestor');
						let query = normalizeDatastoreQuery(
							queryNamespace
								? datastoreMethod(rootClient, 'createQuery', 'Datastore client.createQuery')(queryNamespace, kind)
								: datastoreMethod(rootClient, 'createQuery', 'Datastore client.createQuery')(kind),
							'Datastore aggregate min/max query'
						);
						if (ancestor) {
							query = normalizeDatastoreQuery(
								datastoreMethod(query, 'hasAncestor', 'Datastore query.hasAncestor')(
									namespacedKey(datastoreKeyPathValues(ancestor, keyEncoding), ancestor.namespace)
								),
								'Datastore aggregate min/max query'
							);
						}
						for (const where of plan.where)
							query = normalizeDatastoreQuery(
								applyDatastoreWhere(query, nativeWhere(model, where)),
								'Datastore aggregate min/max query'
							);
						const field = minMaxOptions.field;
						if (!minMaxOptions.alreadyExcludesNull) {
							query = normalizeDatastoreQuery(
								datastoreMethod(query, 'filter', 'Datastore query.filter')(field, '!=', null),
								'Datastore aggregate min/max query'
							);
						}
						query = normalizeDatastoreQuery(
							datastoreMethod(query, 'order', 'Datastore query.order')(field, { descending: spec.op === 'max' }),
							'Datastore aggregate min/max query'
						);
						query = normalizeDatastoreQuery(
							datastoreMethod(query, 'limit', 'Datastore query.limit')(1),
							'Datastore aggregate min/max query'
						);
						const projection = datastoreProjectionFields(
							[model.idField, field],
							plan.where,
							'Datastore aggregate field'
						);
						if (projection)
							query = normalizeDatastoreQuery(
								datastoreMethod(query, 'select', 'Datastore query.select')(projection),
								'Datastore aggregate min/max query'
							);
						const result = datastoreResultTuple(
							await runDatastoreRead(
								datastoreMethod(client, 'runQuery', 'Datastore client.runQuery'),
								query,
								sdkReadOptions,
								callGaxOptions('runQuery')
							),
							'Datastore aggregate min/max runQuery'
						);
						const list = datastoreRequiredResultSlot(result, 'Datastore aggregate min/max runQuery', 0);
						const entities = datastoreQueryEntities(list);
						if (entities.length > 1) {
							throw new ActiveTsValidationError('Datastore aggregate min/max query returned more than one row.');
						}
						if (!entities.length) {
							aggregateResult[spec.as] = null;
							continue;
						}
						const normalized = normalizeDatastoreEntityForResult(
							entities[0],
							model,
							datastoreKeySymbol,
							'Datastore aggregate min/max entity',
							expectedAncestor,
							true,
							adapterNamespace,
							false,
							keyEncoding
						);
						const row = normalized.data;
						if (
							datastoreEntityKey(entities[0], datastoreKeySymbol) === undefined ||
							datastorePayloadCanResolveAncestor(
								model,
								normalized.id,
								row,
								'Datastore aggregate min/max entity'
							)
						) {
							assertDatastorePayloadWithinScopedAncestor(
								model,
								normalized.id,
								row,
								expectedAncestor,
								'Datastore aggregate min/max entity',
								adapterNamespace
							);
						}
						aggregateResult[spec.as] = valueFor(row, spec.field!) ?? null;
					}
					return normalizeAggregateRow(aggregateResult, specs, 'Datastore aggregate');
				}
			: undefined,
		async create(model, id, data, options = {}) {
			model = snapshotAdapterModel(model, 'Datastore model metadata');
			const safeOptions = normalizeStoreWriteOptions(options, 'Datastore store create options');
			if (safeOptions.expectedVersion !== undefined) {
				throw new ActiveTsConfigurationError('Datastore store create options does not support expectedVersion.');
			}
			assertSafeEntityId(id, `${model.name} store id`);
			const clean = clonePortableDataObject(data, `${model.name} stored data`);
			assertStoreDataMatchesId(model, id, clean);
			const ancestor = datastoreAncestorFromWriteOptions(safeOptions);
			assertDatastoreWriteAncestorOverrideAllowed(model, ancestor);
			assertDatastoreWriteAncestorMatchesPayload(
				model,
				id,
				clean,
				ancestor,
				adapterNamespace,
				'Datastore store create options'
			);
			const entity = entityPayload(model, id, clean, ancestor);
			const gaxOptions = commitGaxOptions();
			if (!client.insert && gaxOptions === undefined) {
				throw new ActiveTsConfigurationError('Datastore adapter client.insert is required for atomic create().');
			}
			try {
				if (gaxOptions !== undefined) await saveWithGaxOptions(entity, 'insert', gaxOptions, 'Datastore create()');
				else await client.insert!(entity);
			} catch (error) {
				if (isDatastoreAlreadyExistsError(error)) {
					throw new ActiveTsConflictError(`Cannot create ${model.name}:${String(id)} because it already exists.`);
				}
				throw error;
			}
		},
		async update(model, id, data, options = {}) {
			model = snapshotAdapterModel(model, 'Datastore model metadata');
			const safeOptions = normalizeStoreWriteOptions(options, 'Datastore store write options');
			if (safeOptions.expectedVersion !== undefined) {
				return runOptimisticDatastoreWrite('write', (tx) => tx.update(model, id, data, safeOptions));
			}
			assertSafeEntityId(id, `${model.name} store id`);
			const clean = clonePortableDataObject(data, `${model.name} stored data`);
			assertStoreDataMatchesId(model, id, clean);
			const ancestor = datastoreAncestorFromWriteOptions(safeOptions);
			assertDatastoreWriteAncestorOverrideAllowed(model, ancestor);
			assertDatastoreWriteAncestorMatchesPayload(
				model,
				id,
				clean,
				ancestor,
				adapterNamespace,
				'Datastore store write options'
			);
			const entity = entityPayload(model, id, clean, ancestor);
			const gaxOptions = commitGaxOptions();
			if (!client.update && gaxOptions === undefined) {
				throw new ActiveTsConfigurationError('Datastore adapter client.update is required for update().');
			}
			try {
				if (gaxOptions !== undefined) await saveWithGaxOptions(entity, 'update', gaxOptions, 'Datastore update()');
				else await client.update(entity);
			} catch (error) {
				if (isDatastoreNotFoundError(error)) {
					throw new ActiveTsNotFoundError(`Cannot update ${model.name}:${String(id)} because it does not exist.`);
				}
				throw error;
			}
		},
		async delete(model, id, options = {}) {
			model = snapshotAdapterModel(model, 'Datastore model metadata');
			const safeOptions = normalizeStoreWriteOptions(options, 'Datastore store delete options');
			if (safeOptions.expectedVersion !== undefined) {
				return runOptimisticDatastoreWrite('delete', (tx) => tx.delete(model, id, safeOptions));
			}
			const ancestor = datastoreAncestorFromWriteOptions(safeOptions);
			assertDatastoreDirectIdReadAllowed(model, ancestor);
			const key = makeEntityKey(model, id, undefined, ancestor);
			const gaxOptions = commitGaxOptions();
			const deleteEntity = datastoreMethod(client, 'delete', 'Datastore client.delete');
			if (gaxOptions === undefined) await deleteEntity(key);
			else await deleteEntity(key, gaxOptions);
		},
		schema: scopedTransaction
			? undefined
			: {
					async plan(models): Promise<SchemaPlan> {
						models = normalizeSchemaModels(models, 'Datastore schema models');
						assertDatastoreSchemaModelsSupported(models);
						return {
							adapter: 'datastore',
							status: 'manual',
							note: 'Datastore index plans are declarative intent; compare and deploy the generated Google Cloud index configuration outside the adapter.',
							changes: datastoreSchemaChanges(models)
						};
					},
					async apply(models, applyOptions): Promise<SchemaPlan> {
						normalizeStoreSchemaApplyOptions(applyOptions, 'Datastore schema apply options');
						const safeModels = normalizeSchemaModels(models, 'Datastore schema models');
						const plan = await adapter.schema!.plan(safeModels);
						return {
							...plan,
							status: 'manual',
							note: 'Datastore composite indexes are reported as deployment intent and must be applied with the Google Cloud index configuration workflow.'
						};
					}
				}
	};
	if (!scopedTransaction) {
		const runBulkMutation = async <T>(
			items: T[],
			itemBytes: number[],
			mutationOptions: ReturnType<typeof normalizeDatastoreBulkMutationOptions>,
			mutate: (target: NormalizedDatastoreClient, batch: T[]) => Promise<void>,
			context: string,
			operation: 'upsertMany' | 'deleteMany'
		) => {
			if (!items.length) return;
			if (items.length !== itemBytes.length) {
				throw new ActiveTsValidationError(`${context} size validation state is inconsistent.`);
			}
			if (mutationOptions.atomic) {
				let requestBytes = DATASTORE_BULK_REQUEST_OVERHEAD_BYTES;
				for (let index = 0; index < itemBytes.length; index++) {
					requestBytes += itemBytes[index];
					if (requestBytes > DATASTORE_SAFE_BULK_REQUEST_BYTES) {
						throw new ActiveTsValidationError(
							`${context} atomic batch exceeds the defensive 8 MiB protobuf request budget.`
						);
					}
				}
				if (!transactionFactory) {
					throw new ActiveTsConfigurationError(
						`${context} atomic mode requires Datastore transaction support.`
					);
				}
				const transaction = normalizeDatastoreTransaction(
					transactionFactory({ readOnly: false }),
					rootClient
				);
				let started = false;
				let committing = false;
				try {
					const beginOptions = callGaxOptions('beginTransaction');
					await (beginOptions === undefined ? transaction.run() : transaction.run({ gaxOptions: beginOptions }));
					started = true;
					await mutate(transaction.client, items);
					const commitOptions = callGaxOptions('commit');
					committing = true;
					await (commitOptions === undefined ? transaction.commit() : transaction.commit(commitOptions));
				} catch (error) {
					if (!started) throw error;
					if (committing) {
						await transaction.rollbackAfterFailedCommit(() => callGaxOptions('rollback'));
						if (isDatastoreAbortedError(error)) throw datastoreTransactionConflict(error);
						if (isDatastoreDefiniteCommitFailure(error)) throw error;
						throw markTransactionRollbackSkipped(error);
					}
					try {
						const rollbackOptions = callGaxOptions('rollback');
						await (rollbackOptions === undefined ? transaction.rollback() : transaction.rollback(rollbackOptions));
					} catch (rollbackError) {
						throw markTransactionRollbackSkipped(
							new AggregateError(
								[error, rollbackError],
								`${context} failed and rollback failed: ${safeErrorMessage(error)}`
							)
						);
					}
					throw error;
				}
				return;
			}
			for (let index = 0; index < itemBytes.length; index++) {
				if (DATASTORE_BULK_REQUEST_OVERHEAD_BYTES + itemBytes[index] > DATASTORE_SAFE_BULK_REQUEST_BYTES) {
					throw new ActiveTsValidationError(`${context} item[${index}] exceeds the safe request budget.`);
				}
			}
			const chunkSize = mutationOptions.chunkSize ?? Number.MAX_SAFE_INTEGER;
			let offset = 0;
			while (offset < items.length) {
				const batchStartIndex = offset;
				const batch: T[] = [];
				let batchBytes = DATASTORE_BULK_REQUEST_OVERHEAD_BYTES;
				while (offset < items.length && batch.length < chunkSize) {
					const nextBytes = itemBytes[offset];
					if (batch.length && batchBytes + nextBytes > DATASTORE_SAFE_BULK_REQUEST_BYTES) break;
					batch[batch.length] = items[offset];
					batchBytes += nextBytes;
					offset++;
				}
				try {
					await mutate(client, batch);
				} catch (error) {
					throw new DatastoreBulkMutationError(operation, items.length, batchStartIndex, offset, error);
				}
			}
		};
		const bulk: DatastoreBulkOperations = {
			upsertMany: async (model, entries, mutationOptions) => {
				model = snapshotAdapterModel(model, 'Datastore bulk upsert model metadata');
				const rawEntries = snapshotArrayInput<unknown>(entries, 'Datastore bulk upsert entries');
				const safeMutationOptions = normalizeDatastoreBulkMutationOptions(
					mutationOptions,
					'Datastore bulk upsert options'
					);
					const entities: Array<{ key: unknown; data: any; excludeFromIndexes?: string[] }> = [];
					const entityBytes: number[] = [];
					const seenKeys = new Map<string, number>();
				for (let index = 0; index < rawEntries.length; index++) {
					const rawEntry = rawEntries[index];
					const entryContext = `Datastore bulk upsert entries[${index}]`;
					if (!rawEntry || typeof rawEntry !== 'object' || Array.isArray(rawEntry)) {
						throw new ActiveTsValidationError(`${entryContext} must be an object.`);
					}
					assertPlainFactoryOptions(rawEntry, entryContext);
					const entry = rawEntry as Record<string, unknown>;
					assertNoSymbolOptions(entry, entryContext);
					assertKnownOptions(entry, DATASTORE_BULK_UPSERT_ENTRY_KEYS, entryContext);
					const id = ownFactoryOptionValue(entry, 'id', entryContext) as EntityId;
					assertSafeEntityId(id, `${entryContext}.id`);
					const clean = clonePortableDataObject(
						ownFactoryOptionValue(entry, 'data', entryContext),
						`${entryContext}.data`
					);
					assertStoreDataMatchesId(model, id, clean, `${entryContext}.data`);
					const writeOptions = normalizeStoreWriteOptions(
						ownFactoryOptionValue(entry, 'options', entryContext),
						`${entryContext}.options`
					);
					if (writeOptions.expectedVersion !== undefined) {
						throw new ActiveTsConfigurationError(`${entryContext}.options does not support expectedVersion.`);
					}
					const ancestorOverride = datastoreAncestorFromWriteOptions(writeOptions);
					assertDatastoreWriteAncestorOverrideAllowed(model, ancestorOverride);
					assertDatastoreWriteAncestorMatchesPayload(
						model,
						id,
						clean,
						ancestorOverride,
						adapterNamespace,
						`${entryContext}.options`
					);
					const ancestor = datastoreAncestorForWrite(model, id, clean, ancestorOverride);
					const identity = datastoreKeyIdentity(
						logicalEntityKeyFromAncestor(model, id, ancestor, `${entryContext}.id`)
					);
					const duplicateIndex = MAP_GET.call(seenKeys, identity) as number | undefined;
					if (duplicateIndex !== undefined) {
						throw new ActiveTsValidationError(
							`${entryContext} resolves to the same Datastore key as entries[${duplicateIndex}].`
						);
						}
						MAP_SET.call(seenKeys, identity, index);
						const storedData = cloneSafeDataObjectWithoutActiveEntityKey(clean, `${entryContext}.data`);
						const estimatedEntityBytes = datastoreBulkValueBytes(
							{
								key: identity,
								data: storedData,
								excludeFromIndexes: model.datastore?.unindexed
							},
							entryContext
						);
						if (estimatedEntityBytes > DATASTORE_MAX_ENTITY_BYTES) {
							throw new ActiveTsValidationError(`${entryContext} exceeds the Datastore entity size limit.`);
						}
						entities[entities.length] = entityPayloadFromAncestor(model, id, storedData, ancestor);
						entityBytes[entityBytes.length] = estimatedEntityBytes + DATASTORE_BULK_MUTATION_OVERHEAD_BYTES;
					}
					if (entities.length && !safeMutationOptions.atomic && !client.upsert) {
						throw new ActiveTsConfigurationError('Datastore bulk upsert requires client.upsert() or client.save().');
					}
					await runBulkMutation(
						entities,
						entityBytes,
						safeMutationOptions,
					async (target, batch) => {
						const gaxOptions = target === client ? commitGaxOptions() : undefined;
						if (gaxOptions !== undefined) {
							await saveWithGaxOptions(batch, undefined, gaxOptions, 'Datastore bulk upsert');
							return;
						}
						if (!target.upsert) {
							throw new ActiveTsConfigurationError(
								'Datastore bulk upsert requires client.upsert() or client.save().'
							);
						}
						await target.upsert(batch);
					},
					'Datastore bulk upsert',
					'upsertMany'
				);
			},
			deleteMany: async (model, entries, mutationOptions) => {
				model = snapshotAdapterModel(model, 'Datastore bulk delete model metadata');
				const rawEntries = snapshotArrayInput<unknown>(entries, 'Datastore bulk delete entries');
				const safeMutationOptions = normalizeDatastoreBulkMutationOptions(
					mutationOptions,
					'Datastore bulk delete options'
					);
					const keys: unknown[] = [];
					const keyBytes: number[] = [];
					const seenKeys = new Map<string, number>();
				for (let index = 0; index < rawEntries.length; index++) {
					const rawEntry = rawEntries[index];
					const entryContext = `Datastore bulk delete entries[${index}]`;
					let id: EntityId;
					let rawWriteOptions: unknown;
					if (typeof rawEntry === 'string' || typeof rawEntry === 'number') {
						id = rawEntry;
					} else {
						if (!rawEntry || typeof rawEntry !== 'object' || Array.isArray(rawEntry)) {
							throw new ActiveTsValidationError(`${entryContext} must be an entity id or object.`);
						}
						assertPlainFactoryOptions(rawEntry, entryContext);
						const entry = rawEntry as Record<string, unknown>;
						assertNoSymbolOptions(entry, entryContext);
						assertKnownOptions(entry, DATASTORE_BULK_DELETE_ENTRY_KEYS, entryContext);
						id = ownFactoryOptionValue(entry, 'id', entryContext) as EntityId;
						rawWriteOptions = ownFactoryOptionValue(entry, 'options', entryContext);
					}
					assertSafeEntityId(id, `${entryContext}.id`);
					const writeOptions = normalizeStoreWriteOptions(rawWriteOptions, `${entryContext}.options`);
					if (writeOptions.expectedVersion !== undefined) {
						throw new ActiveTsConfigurationError(`${entryContext}.options does not support expectedVersion.`);
					}
					const ancestorOverride = datastoreAncestorFromWriteOptions(writeOptions);
					assertDatastoreDirectIdReadAllowed(model, ancestorOverride);
					const ancestor = datastoreAncestorForWrite(model, id, undefined, ancestorOverride);
					const identity = datastoreKeyIdentity(
						logicalEntityKeyFromAncestor(model, id, ancestor, `${entryContext}.id`)
					);
					const duplicateIndex = MAP_GET.call(seenKeys, identity) as number | undefined;
					if (duplicateIndex !== undefined) {
						throw new ActiveTsValidationError(
							`${entryContext} resolves to the same Datastore key as entries[${duplicateIndex}].`
						);
						}
						MAP_SET.call(seenKeys, identity, index);
						keys[keys.length] = makeEntityKeyFromAncestor(model, id, ancestor);
						keyBytes[keyBytes.length] = datastoreBulkValueBytes(identity, entryContext)
							+ DATASTORE_BULK_MUTATION_OVERHEAD_BYTES;
					}
					await runBulkMutation(
						keys,
						keyBytes,
						safeMutationOptions,
					async (target, batch) => {
						const gaxOptions = target === client ? commitGaxOptions() : undefined;
						if (gaxOptions === undefined) await target.delete(batch);
						else await target.delete(batch, gaxOptions);
					},
					'Datastore bulk delete',
					'deleteMany'
				);
			}
		};
		defineDataProperty(adapter, 'bulk', Object.freeze(bulk), {
			enumerable: true,
			configurable: false,
			writable: false
		});
	}
	return markStoreTrustsDatastoreEntityKeyRows(adapter);
}

function createReadOnlyDatastoreTransactionStore(
	txStore: StoreAdapter,
	requireAncestorTransactionQueries: boolean
): StoreAdapter {
	const rejectReadOnlyWrite = async () => {
		throw new ActiveTsConfigurationError('Datastore transaction is read-only.');
	};
	const normalizeReadOnlyReadOptions = (options: unknown, context: string) => {
		const safeOptions = normalizeStoreReadOptions(options, context);
		if (safeOptions.native !== undefined) {
			throw new ActiveTsConfigurationError('Datastore transaction is read-only and cannot run native store reads.');
		}
		return safeOptions;
	};
	return markStoreTrustsDatastoreEntityKeyRows({
		kind: txStore.kind,
		cacheScope: txStore.cacheScope,
		datastoreNamespace: txStore.datastoreNamespace,
		datastoreProjectId: txStore.datastoreProjectId,
		datastoreDatabaseId: txStore.datastoreDatabaseId,
		datastoreKeyEncoding: txStore.datastoreKeyEncoding,
		datastoreCacheScopeStability: txStore.datastoreCacheScopeStability,
		capabilities: Object.freeze({ ...(txStore.capabilities ?? {}), transaction: false, native: false }),
		get: (model, id, options) =>
			txStore.get(model, id, normalizeReadOnlyReadOptions(options, 'Datastore read-only transaction get options')),
		getMany: (model, ids, options) =>
			txStore.getMany(model, ids, normalizeReadOnlyReadOptions(options, 'Datastore read-only transaction getMany options')),
		query: (model, plan, options) => {
			const safeModel = snapshotAdapterModel(model, 'Datastore read-only transaction model metadata');
			const safePlan = normalizeStoreQueryPlan(plan, safeModel.idField, 'Datastore read-only transaction query plan', {
				limit: 'Datastore limit',
				offset: 'Datastore offset',
				whereField: 'Datastore query field',
				selectField: 'Datastore select field',
				sortField: 'Datastore sort field'
			});
			const safeOptions = validateStoreQueryReadOptions(
				options,
				safePlan,
				'Datastore read-only transaction query options'
			);
			if (safePlan.native !== undefined || safeOptions.native !== undefined) {
				throw new ActiveTsConfigurationError('Datastore transaction is read-only and cannot run native store reads.');
			}
			if (requireAncestorTransactionQueries) requireDatastoreTransactionAncestor(safePlan, 'Datastore read-only transaction query');
			return txStore.query(safeModel, safePlan, safeOptions);
		},
		aggregate: txStore.aggregate
			? (model, plan) => {
					const safeModel = snapshotAdapterModel(model, 'Datastore read-only transaction model metadata');
					const safePlan = normalizeStoreAggregatePlan(plan, 'Datastore read-only transaction aggregate plan');
					if (safePlan.native !== undefined) {
						throw new ActiveTsConfigurationError(
							'Datastore transaction is read-only and cannot run native store reads.'
						);
					}
					if (requireAncestorTransactionQueries) {
						requireDatastoreTransactionAncestor(safePlan, 'Datastore read-only transaction aggregate');
					}
					return txStore.aggregate!(safeModel, safePlan);
				}
			: undefined,
		create: rejectReadOnlyWrite,
		update: rejectReadOnlyWrite,
		delete: rejectReadOnlyWrite
	});
}

function datastoreSchemaChanges(models: ResolvedModelMeta[]) {
	const changes: SchemaPlan['changes'] = [];
	const seen = new Set<string>();
	for (let modelIndex = 0; modelIndex < models.length; modelIndex++) {
		const model = models[modelIndex];
		const ancestorModes = datastoreSchemaAncestorModes(
			datastoreSchemaHasAncestor(model, 'Datastore schema model')
		);
		for (let modeIndex = 0; modeIndex < ancestorModes.length; modeIndex++) {
			const ancestor = ancestorModes[modeIndex];
			for (let indexIndex = 0; indexIndex < model.indexes.length; indexIndex++) {
				const index = model.indexes[indexIndex];
				const { fields, directions } = datastoreRuntimeIndex(
					model,
					index.fields,
					index.directions,
					'Datastore schema index field'
				);
				const identity = datastoreIndexDedupeIdentity(model.name, ancestor, fields, directions);
				if (SET_HAS.call(seen, identity)) continue;
				SET_ADD.call(seen, identity);
				changes[changes.length] = {
					type: 'create-index' as const,
					target: model.name,
					name: index.name,
					fields,
					directions,
					unique: index.unique,
					ancestor
				};
			}
		}
	}
	return changes;
}

function datastoreIndexDedupeIdentity(
	kind: string,
	ancestor: boolean,
	fields: readonly string[],
	directions: readonly SortDirection[]
) {
	return [
		datastoreIndexDedupePart(kind),
		ancestor ? 'ancestor:1' : 'ancestor:0',
		datastoreIndexDedupeList(fields),
		datastoreIndexDedupeList(directions)
	].join('|');
}

function datastoreIndexDedupeList(values: readonly string[]) {
	let identity = `${values.length}:`;
	for (let index = 0; index < values.length; index++) {
		identity += datastoreIndexDedupePart(values[index]);
	}
	return identity;
}

function datastoreIndexDedupePart(value: string) {
	return `${value.length}:${value}`;
}

function assertDatastoreSchemaModelsSupported(models: ResolvedModelMeta[]) {
	for (let modelIndex = 0; modelIndex < models.length; modelIndex++) {
		const model = models[modelIndex];
		datastoreSchemaHasAncestor(model, 'Datastore schema model');
		validateDatastoreUnindexedMetadata(model.name, model.idField, model.indexes, model.datastore);
		for (let indexIndex = 0; indexIndex < model.indexes.length; indexIndex++) {
			const index = model.indexes[indexIndex];
			if (index.unique !== true) continue;
			throw new ActiveTsConfigurationError(
				`Datastore adapter does not support unique indexes. Unsupported index "${index.name}" on "${model.name}".`
			);
		}
	}
}

function datastoreSchemaHasAncestor(model: ResolvedModelMeta, context: string) {
	const datastore = model.datastore;
	if (datastore === undefined) return false;
	if (!datastore || typeof datastore !== 'object' || Array.isArray(datastore)) {
		throw new ActiveTsConfigurationError(`Datastore metadata for ${model.name} must be an object.`);
	}
	const descriptor = Object.getOwnPropertyDescriptor(datastore, 'ancestor');
	if (!descriptor) {
		if ('ancestor' in datastore) {
			throw new ActiveTsConfigurationError(`${context} "${model.name}".datastore.ancestor must be an own data property.`);
		}
		return false;
	}
	if (!('value' in descriptor)) {
		throw new ActiveTsConfigurationError(`${context} "${model.name}".datastore.ancestor must be a data property.`);
	}
	if (!descriptor.enumerable) {
		throw new ActiveTsConfigurationError(`${context} "${model.name}".datastore.ancestor must be enumerable.`);
	}
	return descriptor.value !== undefined;
}

function normalizeOptionalDatastoreNamespaceOption(value: unknown, context: string) {
	if (value !== undefined && (typeof value !== 'string' || !value || value.includes('\0'))) {
		throw new ActiveTsConfigurationError(
			`${context} must be a non-empty string without null bytes, or undefined for the default namespace.`
		);
	}
	return value as string | undefined;
}

function validateDatastoreOptions(options: DatastoreStoreOptions) {
	if (!options || typeof options !== 'object' || Array.isArray(options)) {
		throw new ActiveTsConfigurationError('Datastore adapter options must be an object.');
	}
	assertPlainFactoryOptions(options, 'Datastore adapter options');
	const record = options as Record<string, unknown>;
	assertNoSymbolOptions(record, 'Datastore adapter options');
	assertKnownOptions(record, DATASTORE_OPTION_KEYS, 'Datastore adapter options');
	const datastoreOptions = ownFactoryOptionValue(record, 'datastoreOptions', 'Datastore adapter option');
	const namespace = ownFactoryOptionValue(record, 'namespace', 'Datastore adapter option');
	const cacheScope = ownFactoryOptionValue(record, 'cacheScope', 'Datastore adapter option');
	const keyEncoding = ownFactoryOptionValue(record, 'keyEncoding', 'Datastore adapter option');
	const keySymbol = ownFactoryOptionValue(record, 'keySymbol', 'Datastore adapter option');
	const typedNumbers = ownFactoryOptionValue(record, 'typedNumbers', 'Datastore adapter option');
	const client = ownFactoryOptionValue(record, 'client', 'Datastore adapter option');
	const allowAggregateScanFallback = ownFactoryOptionValue(
		record,
		'allowAggregateScanFallback',
		'Datastore adapter option'
	);
	const allowQueryScanFallback = ownFactoryOptionValue(
		record,
		'allowQueryScanFallback',
		'Datastore adapter option'
	);
	const requireAncestorTransactionQueries = ownFactoryOptionValue(
		record,
		'requireAncestorTransactionQueries',
		'Datastore adapter option'
	);
	const gaxOptions = ownFactoryOptionValue(record, 'gaxOptions', 'Datastore adapter option');
	if (gaxOptions !== undefined && typeof gaxOptions !== 'function') {
		throw new ActiveTsConfigurationError('Datastore adapter gaxOptions must be a function.');
	}
	const safeDatastoreOptions =
		datastoreOptions === undefined
			? undefined
			: snapshotSdkOptions(datastoreOptions, 'Datastore adapter datastoreOptions');
	const safeNamespace = normalizeOptionalDatastoreNamespaceOption(namespace, 'Datastore adapter namespace');
	if (safeDatastoreOptions !== undefined) {
		normalizeOptionalDatastoreNamespaceOption(
			ownFactoryOptionValue(safeDatastoreOptions, 'namespace', 'Datastore adapter datastoreOptions'),
			'Datastore adapter datastoreOptions namespace'
		);
	}
	if (cacheScope !== undefined && (typeof cacheScope !== 'string' || !cacheScope || cacheScope.includes('\0'))) {
		throw new ActiveTsConfigurationError(
			'Datastore adapter cacheScope must be a non-empty string without null bytes.'
		);
	}
	if (keyEncoding !== undefined && keyEncoding !== 'active-ts' && keyEncoding !== 'native') {
		throw new ActiveTsConfigurationError(
			'Datastore adapter keyEncoding must be "active-ts" or "native".'
		);
	}
	if (keySymbol !== undefined && typeof keySymbol !== 'symbol') {
		throw new ActiveTsConfigurationError('Datastore adapter keySymbol must be a symbol.');
	}
	if (typedNumbers !== undefined && typedNumbers !== 'sdk' && typedNumbers !== 'double') {
		throw new ActiveTsConfigurationError('Datastore adapter typedNumbers must be "sdk" or "double".');
	}
	if (client !== undefined) {
		assertDatastoreTypedNumberClient(
			typedNumbers as DatastoreTypedNumberEncoding | undefined,
			normalizeDatastoreClient(client)
		);
	}
	if (allowAggregateScanFallback !== undefined && typeof allowAggregateScanFallback !== 'boolean') {
		throw new ActiveTsConfigurationError('Datastore adapter allowAggregateScanFallback must be a boolean.');
	}
	if (allowQueryScanFallback !== undefined && typeof allowQueryScanFallback !== 'boolean') {
		throw new ActiveTsConfigurationError('Datastore adapter allowQueryScanFallback must be a boolean.');
	}
	if (requireAncestorTransactionQueries !== undefined && typeof requireAncestorTransactionQueries !== 'boolean') {
		throw new ActiveTsConfigurationError('Datastore adapter requireAncestorTransactionQueries must be a boolean.');
	}
	return {
		datastoreOptions: safeDatastoreOptions,
		namespace: safeNamespace,
		cacheScope,
		keyEncoding,
		keySymbol,
		typedNumbers,
		client,
		allowAggregateScanFallback,
		allowQueryScanFallback,
		requireAncestorTransactionQueries,
		gaxOptions: gaxOptions as DatastoreGaxOptionsProvider | undefined
	} as DatastoreStoreOptions;
}

// Double-encoded typed numbers are written and queried through the SDK's
// double() wrapper; without it the values would silently stay integers.
function assertDatastoreTypedNumberClient(
	typedNumbers: DatastoreTypedNumberEncoding | undefined,
	client: Pick<NormalizedDatastoreClient, 'double'>
) {
	if (typedNumbers === 'double' && client.double === undefined) {
		throw new ActiveTsConfigurationError('Datastore adapter typedNumbers: "double" requires client.double().');
	}
}

function datastoreTransactionOverlayAncestorMatches(
	actual: DatastoreKey | undefined,
	expected: DatastoreKey | undefined,
	adapterNamespace: string | undefined
) {
	if (expected === undefined) return true;
	if (actual === undefined) return false;
	const safeActual = normalizeDatastoreKey(actual);
	const safeExpected = normalizeDatastoreKey(expected);
	const actualNamespace = safeActual.namespace ?? adapterNamespace;
	const expectedNamespace = safeExpected.namespace ?? adapterNamespace;
	if (actualNamespace !== expectedNamespace) return false;
	if (safeActual.path.length < safeExpected.path.length) return false;
	for (let index = 0; index < safeExpected.path.length; index++) {
		const actualPart = safeActual.path[index];
		const expectedPart = safeExpected.path[index];
		if (actualPart.kind !== expectedPart.kind) return false;
		if (entityIdKey(actualPart.id) !== entityIdKey(expectedPart.id)) return false;
	}
	return true;
}

function datastoreTransactionOverlayAncestorsShareShape(
	actual: DatastoreKey | undefined,
	expected: DatastoreKey | undefined
) {
	if (actual === undefined || expected === undefined) return false;
	const safeActual = normalizeDatastoreKey(actual);
	const safeExpected = normalizeDatastoreKey(expected);
	const length = Math.min(safeActual.path.length, safeExpected.path.length);
	for (let index = 0; index < length; index++) {
		if (safeActual.path[index].kind !== safeExpected.path[index].kind) return false;
	}
	return length > 0 || safeActual.path.length === safeExpected.path.length;
}

function datastorePayloadAncestorMatchesScope(
	actual: DatastoreKey | undefined,
	expected: DatastoreKey | undefined,
	adapterNamespace: string | undefined
) {
	if (expected === undefined) return true;
	if (actual === undefined) return false;
	const safeActual = normalizeDatastoreKey(actual);
	const safeExpected = normalizeDatastoreKey(expected);
	const expectedNamespace = safeExpected.namespace ?? adapterNamespace;
	if (safeActual.namespace !== undefined && safeActual.namespace !== expectedNamespace) return false;
	if (safeActual.path.length < safeExpected.path.length) return false;
	for (let index = 0; index < safeExpected.path.length; index++) {
		const actualPart = safeActual.path[index];
		const expectedPart = safeExpected.path[index];
		if (actualPart.kind !== expectedPart.kind) return false;
		if (entityIdKey(actualPart.id) !== entityIdKey(expectedPart.id)) return false;
	}
	return true;
}

function assertDatastorePayloadWithinScopedAncestor(
	model: ResolvedModelMeta,
	id: EntityId,
	data: Record<string, unknown>,
	expectedAncestor: DatastoreKey | undefined,
	context: string,
	adapterNamespace: string | undefined
) {
	if (expectedAncestor === undefined || !model.datastore?.ancestor) return;
	const candidates = datastoreWritePayloadAncestorCandidates(model, id, data);
	let mismatchedAncestor: DatastoreKey | undefined;
	for (let index = 0; index < candidates.length; index++) {
		const candidate = candidates[index];
		const actualAncestor = candidate === undefined
			? undefined
			: normalizeDatastoreKey(candidate, `${context} payload Datastore ancestor`);
		if (datastorePayloadAncestorMatchesScope(actualAncestor, expectedAncestor, adapterNamespace)) return;
		if (actualAncestor === undefined) continue;
		if (
			datastoreTransactionOverlayAncestorsShareShape(actualAncestor, expectedAncestor) ||
			datastorePayloadCanResolveAncestor(model, id, data, context)
		) {
			mismatchedAncestor = actualAncestor;
		}
	}
	if (mismatchedAncestor === undefined) return;
	const scopedNamespace = expectedAncestor.namespace ?? adapterNamespace;
	const actualIdentity = datastoreKeyIdentity(
		mismatchedAncestor.namespace === undefined
			? datastoreKeyWithNamespace(
					mismatchedAncestor,
					scopedNamespace,
					`${context} payload Datastore ancestor`
				)
			: mismatchedAncestor
	);
	const expectedIdentity = datastoreKeyIdentity(
		datastoreKeyWithNamespace(
			expectedAncestor,
			adapterNamespace,
			`${context} scoped Datastore ancestor`
		)
	);
	throw new ActiveTsValidationError(
		`${context} payload Datastore ancestor resolved outside the scoped Datastore ancestor (${actualIdentity} !== ${expectedIdentity}).`
	);
}

type ParsedDatastoreIdInventoryKey = {
	key: DatastoreIdInventoryKey;
	leaf: DatastoreIdInventoryKeyPart;
	activeTsCompatible: boolean;
	unsupportedReason?: string;
};
type DatastoreIdInventoryClassificationResult =
	| { classification: 'match'; reason: '' }
	| {
			classification: Exclude<DatastoreIdInventoryClassification, 'match'>;
			reason: string;
	  };

function normalizeDatastoreIdInventoryOptions(options: unknown) {
	if (!options || typeof options !== 'object' || Array.isArray(options)) {
		throw new ActiveTsConfigurationError('Datastore ID inventory options must be a plain object.');
	}
	assertPlainFactoryOptions(options, 'Datastore ID inventory options');
	const record = options as Record<string, unknown>;
	assertNoSymbolOptions(record, 'Datastore ID inventory options');
	assertKnownOptions(record, DATASTORE_ID_INVENTORY_OPTION_KEYS, 'Datastore ID inventory options');
	const client = ownFactoryOptionValue(record, 'client', 'Datastore ID inventory option');
	if (!client || typeof client !== 'object' || Array.isArray(client)) {
		throw new ActiveTsConfigurationError('Datastore ID inventory client must be an object.');
	}
	const kind = assertSafePhysicalIdentifierLength(
		assertSafeSchemaIdentifier(
			ownFactoryOptionValue(record, 'kind', 'Datastore ID inventory option'),
			'Datastore ID inventory kind'
		),
		'Datastore ID inventory kind'
	);
	const rawIdField = ownFactoryOptionValue(record, 'idField', 'Datastore ID inventory option');
	const idField = assertSafeTopLevelField(rawIdField ?? 'id', 'Datastore ID inventory idField');
	const explicitNamespace = normalizeOptionalDatastoreNamespaceOption(
		ownFactoryOptionValue(record, 'namespace', 'Datastore ID inventory option'),
		'Datastore ID inventory namespace'
	);
	const clientNamespace = normalizeOptionalDatastoreNamespaceOption(
		datastoreMember(client, 'namespace', 'Datastore ID inventory client.namespace'),
		'Datastore ID inventory namespace'
	);
	const namespace = explicitNamespace ?? clientNamespace;
	const rawPageSize = ownFactoryOptionValue(record, 'pageSize', 'Datastore ID inventory option');
	const pageSize = assertSafeLimit(rawPageSize === undefined ? 500 : rawPageSize as number, 'Datastore ID inventory pageSize')!;
	if (pageSize > 1000) {
		throw new ActiveTsConfigurationError('Datastore ID inventory pageSize must not exceed 1000.');
	}
	const keySymbol = ownFactoryOptionValue(record, 'keySymbol', 'Datastore ID inventory option');
	if (keySymbol !== undefined && typeof keySymbol !== 'symbol') {
		throw new ActiveTsConfigurationError('Datastore ID inventory keySymbol must be a symbol.');
	}
	const onIssue = ownFactoryOptionValue(record, 'onIssue', 'Datastore ID inventory option');
	if (onIssue !== undefined && typeof onIssue !== 'function') {
		throw new ActiveTsConfigurationError('Datastore ID inventory onIssue must be a function.');
	}
	return {
		client,
		kind,
		idField,
		namespace: namespace as string | undefined,
		keySymbol: keySymbol as symbol | undefined,
		pageSize,
		onIssue: onIssue as DatastoreIdInventoryOptions['onIssue']
	};
}

function datastoreIdInventoryKey(
	entity: unknown,
	keySymbol: symbol,
	expectedKind: string,
	expectedNamespace: string | undefined,
	context: string
): ParsedDatastoreIdInventoryKey {
	const sourceKey = datastoreEntityKey(entity, keySymbol);
	if (sourceKey === undefined) {
		throw new ActiveTsValidationError(`${context} is missing SDK key metadata.`);
	}
	const reversed: DatastoreIdInventoryKeyPart[] = [];
	const seen = new WeakSet<object>();
	let cursor: unknown = sourceKey;
	let activeTsCompatible = true;
	let unsupportedReason: string | undefined;
	while (cursor !== undefined) {
		if (!cursor || typeof cursor !== 'object' || Array.isArray(cursor)) {
			throw new ActiveTsValidationError(`${context} SDK key parent must be an object.`);
		}
		if (WEAKSET_HAS.call(seen, cursor as object)) {
			throw new ActiveTsValidationError(`${context} SDK key parent cannot contain a cycle.`);
		}
		WEAKSET_ADD.call(seen, cursor as object);
		const partContext = `${context} SDK key part[${reversed.length}]`;
		const rawKind = datastoreIdInventoryKeyProperty(cursor, 'kind', partContext);
		if (typeof rawKind !== 'string' || !rawKind || rawKind.includes('\0')) {
			throw new ActiveTsValidationError(`${partContext}.kind must be a non-empty string without null bytes.`);
		}
		try {
			assertSafePhysicalIdentifierLength(
				assertSafeSchemaIdentifier(rawKind, `${partContext}.kind`),
				`${partContext}.kind`
			);
		} catch (error) {
			activeTsCompatible = false;
			unsupportedReason ??= safeErrorMessage(error);
		}
		const rawName = datastoreIdInventoryKeyProperty(cursor, 'name', partContext);
		const rawId = datastoreIdInventoryKeyProperty(cursor, 'id', partContext);
		if (rawName !== undefined && rawId !== undefined) {
			throw new ActiveTsValidationError(`${partContext} cannot contain both name and id.`);
		}
		let part: DatastoreIdInventoryKeyPart;
		if (rawName !== undefined) {
			if (typeof rawName !== 'string' || !rawName || rawName.includes('\0')) {
				throw new ActiveTsValidationError(`${partContext}.name must be a non-empty string without null bytes.`);
			}
			try {
				assertNativeDatastoreEntityId(rawName, `${partContext}.name`);
			} catch (error) {
				activeTsCompatible = false;
				unsupportedReason ??= safeErrorMessage(error);
			}
			part = Object.freeze({ kind: rawKind, storage: 'name', value: rawName });
		} else if (rawId !== undefined) {
			if (typeof rawId !== 'number' && typeof rawId !== 'string') {
				throw new ActiveTsValidationError(`${partContext}.id must be a number or numeric string.`);
			}
			const id = datastoreEntityIdFromNativeNumeric(rawId, `${partContext}.id`);
			const value = isDatastoreInt64Id(id) ? datastoreInt64IdValue(id) : String(id);
			part = Object.freeze({ kind: rawKind, storage: 'id', value });
		} else {
			throw new ActiveTsValidationError(`${partContext} must contain a complete name or id.`);
		}
		reversed[reversed.length] = part;
		cursor = datastoreIdInventoryKeyProperty(cursor, 'parent', partContext);
	}
	const path: DatastoreIdInventoryKeyPart[] = [];
	for (let index = reversed.length - 1; index >= 0; index--) {
		path[path.length] = reversed[index];
	}
	const leaf = path[path.length - 1];
	if (!leaf || leaf.kind !== expectedKind) {
		throw new ActiveTsValidationError(`${context} SDK key leaf kind must be "${expectedKind}".`);
	}
	const rawNamespace = datastoreIdInventoryKeyProperty(sourceKey, 'namespace', `${context} SDK key`);
	if (
		rawNamespace !== undefined &&
		(typeof rawNamespace !== 'string' || !rawNamespace || rawNamespace.includes('\0'))
	) {
		throw new ActiveTsValidationError(
			`${context} SDK key namespace must be a non-empty string without null bytes, or undefined for the default namespace.`
		);
	}
	const namespace = rawNamespace as string | undefined;
	if (namespace !== expectedNamespace) {
		throw new ActiveTsValidationError(`${context} SDK key namespace must match the inventory namespace.`);
	}
	Object.freeze(path);
	const key = Object.freeze({
		path,
		...(namespace === undefined ? {} : { namespace })
	});
	return { key, leaf, activeTsCompatible, unsupportedReason };
}

function datastoreIdInventoryKeyProperty(key: unknown, property: string, context: string) {
	if (!key || typeof key !== 'object' || Array.isArray(key)) {
		throw new ActiveTsValidationError(`${context} must be an SDK key object.`);
	}
	if (!Object.prototype.hasOwnProperty.call(key, property)) return undefined;
	const descriptor = Object.getOwnPropertyDescriptor(key, property);
	if (!descriptor || !('value' in descriptor)) {
		throw new ActiveTsValidationError(`${context}.${property} must be a data property.`);
	}
	if (!descriptor.enumerable) {
		throw new ActiveTsValidationError(`${context}.${property} must be enumerable.`);
	}
	return descriptor.value;
}

function datastoreIdInventoryPayload(
	entity: unknown,
	idField: string,
	context: string
): DatastoreIdInventoryPayload {
	if (!entity || typeof entity !== 'object' || Array.isArray(entity)) {
		throw new ActiveTsValidationError(`${context} must be an entity object.`);
	}
	if (!Object.prototype.hasOwnProperty.call(entity, idField)) return Object.freeze({ type: 'missing' });
	const descriptor = Object.getOwnPropertyDescriptor(entity, idField);
	if (!descriptor || !('value' in descriptor)) {
		return Object.freeze({ type: 'invalid', actualType: 'accessor' });
	}
	if (!descriptor.enumerable) {
		return Object.freeze({ type: 'invalid', actualType: 'non-enumerable' });
	}
	const value = descriptor.value;
	if (typeof value !== 'string' && typeof value !== 'number') {
		return Object.freeze({
			type: 'invalid',
			actualType: value === null ? 'null' : Array.isArray(value) ? 'array' : typeof value
		});
	}
	try {
		assertSafeEntityId(value, `${context}.${idField}`);
	} catch {
		return Object.freeze({ type: 'invalid', actualType: typeof value });
	}
	if (isDatastoreInt64Id(value)) return Object.freeze({ type: 'int64', value: datastoreInt64IdValue(value) });
	return Object.freeze({ type: typeof value, value }) as DatastoreIdInventoryPayload;
}

function classifyDatastoreIdInventory(
	parsedKey: ParsedDatastoreIdInventoryKey,
	payload: DatastoreIdInventoryPayload,
	idField: string
): DatastoreIdInventoryClassificationResult {
	if (!parsedKey.activeTsCompatible) {
		return {
			classification: 'unsupported-key',
			reason: parsedKey.unsupportedReason ?? 'Datastore key cannot be represented by active-ts.'
		};
	}
	if (payload.type === 'missing') {
		return { classification: 'missing-payload-id', reason: `Payload field "${idField}" is missing.` };
	}
	if (payload.type === 'invalid') {
		return {
			classification: 'invalid-payload-id',
			reason: `Payload field "${idField}" is not a valid string or safe-integer entity ID.`
		};
	}
	const expectedId = parsedKey.leaf.storage === 'id'
		? datastoreEntityIdFromNativeNumeric(parsedKey.leaf.value, 'Datastore inventory key ID')
		: parsedKey.leaf.value;
	const expectedType = isDatastoreInt64Id(expectedId) ? 'int64' : typeof expectedId;
	const payloadText = String(payload.value);
	if (payloadText !== parsedKey.leaf.value) {
		return {
			classification: 'value-mismatch',
			reason: `Physical key and payload field "${idField}" have different values.`
		};
	}
	if (payload.type !== expectedType) {
		return {
			classification: 'type-mismatch',
			reason: `Physical key and payload field "${idField}" have matching text but different ID types.`
		};
	}
	return { classification: 'match', reason: '' };
}

function datastoreIdInventoryPageInfo(info: unknown): { more: boolean; cursor?: string } {
	if (!info || typeof info !== 'object' || Array.isArray(info)) {
		throw new ActiveTsValidationError('Datastore ID inventory query info must be an object.');
	}
	const record = info as Record<string, unknown>;
	const moreResults = ownOptionValue(record, 'moreResults');
	if (typeof moreResults !== 'string') {
		throw new ActiveTsValidationError('Datastore ID inventory query info.moreResults must be a string.');
	}
	if (moreResults === 'NO_MORE_RESULTS') return { more: false };
	if (
		moreResults !== 'NOT_FINISHED' &&
		moreResults !== 'MORE_RESULTS_AFTER_LIMIT' &&
		moreResults !== 'MORE_RESULTS_AFTER_CURSOR'
	) {
		throw new ActiveTsValidationError(
			`Datastore ID inventory query info.moreResults "${moreResults}" is not supported.`
		);
	}
	const rawCursor = ownOptionValue(record, 'endCursor');
	const cursor = assertSafeCursor(rawCursor, 'Datastore ID inventory query info.endCursor');
	if (!cursor) {
		throw new ActiveTsValidationError(
			'Datastore ID inventory query info.endCursor must be a non-empty string when more results are available.'
		);
	}
	return { more: true, cursor };
}

function assertPlainFactoryOptions(options: object, context: string) {
	const prototype = Object.getPrototypeOf(options);
	if (prototype !== Object.prototype && prototype !== null) {
		throw new ActiveTsConfigurationError(`${context} must be a plain object.`);
	}
}

function assertNoSymbolOptions(record: Record<string, unknown>, context: string) {
	if (Object.getOwnPropertySymbols(record).length) {
		throw new ActiveTsConfigurationError(`${context} cannot contain symbol fields.`);
	}
}

function assertKnownOptions(record: Record<string, unknown>, allowedKeys: readonly string[], context: string) {
	const allowed = new Set<string>();
	for (const key of allowedKeys) SET_ADD.call(allowed, key);
	for (const property of Object.getOwnPropertyNames(record)) {
		if (!SET_HAS.call(allowed, property)) {
			throw new ActiveTsConfigurationError(`${context} contains unknown option "${property}".`);
		}
	}
}

function snapshotSdkOptions(value: unknown, context: string) {
	if (!value || typeof value !== 'object' || Array.isArray(value)) {
		throw new ActiveTsConfigurationError(`${context} must be a plain object.`);
	}
	const prototype = Object.getPrototypeOf(value);
	if (prototype !== Object.prototype && prototype !== null) {
		throw new ActiveTsConfigurationError(`${context} must be a plain object.`);
	}
	const record = value as Record<string, unknown>;
	assertNoSymbolOptions(record, context);
	const snapshot = Object.create(null) as Record<string, unknown>;
	for (const key of Object.getOwnPropertyNames(record)) {
		const descriptor = Object.getOwnPropertyDescriptor(record, key);
		if (!descriptor || !('value' in descriptor)) {
			throw new ActiveTsConfigurationError(`${context}.${key} must be a data property.`);
		}
		if (!descriptor.enumerable) {
			throw new ActiveTsConfigurationError(`${context}.${key} must be enumerable.`);
		}
		defineDataProperty(snapshot, key, descriptor.value, { enumerable: true, configurable: true, writable: true });
	}
	return snapshot;
}


function normalizeDatastoreClient(client: unknown) {
	if (!client || typeof client !== 'object' || Array.isArray(client)) {
		throw new ActiveTsConfigurationError('Datastore adapter client must be an object.');
	}
	const key = datastoreMethod(client, 'key', 'Datastore adapter client.key');
	const int = datastoreOptionalMethod(client, 'int', 'Datastore adapter client.int');
	const double = datastoreOptionalMethod(client, 'double', 'Datastore adapter client.double');
	const get = datastoreMethod(client, 'get', 'Datastore adapter client.get');
	const deleteEntity = datastoreMethod(client, 'delete', 'Datastore adapter client.delete');
	const createQuery = datastoreMethod(client, 'createQuery', 'Datastore adapter client.createQuery');
	const runQuery = datastoreMethod(client, 'runQuery', 'Datastore adapter client.runQuery');
	const createAggregationQuery = datastoreOptionalMethod(
		client,
		'createAggregationQuery',
		'Datastore adapter client.createAggregationQuery'
	);
	const runAggregationQuery = datastoreOptionalMethod(
		client,
		'runAggregationQuery',
		'Datastore adapter client.runAggregationQuery'
	);
	const insert = datastoreOptionalMethod(client, 'insert', 'Datastore adapter client.insert');
	const update = datastoreMethod(client, 'update', 'Datastore adapter client.update');
	// As before the gaxOptions provider, an upsert-capable client exposes save()
	// only when a write needs it; it is read on first use, not at construction.
	let saveMethod: ((...args: any[]) => any) | undefined;
	let saveRead = false;
	const readSave = () => {
		if (!saveRead) {
			saveMethod = datastoreOptionalMethod(client, 'save', 'Datastore adapter client.save');
			saveRead = true;
		}
		return saveMethod;
	};
	const upsert = datastoreOptionalMethod(client, 'upsert', 'Datastore adapter client.upsert') ?? readSave();
	return Object.freeze({
		save: (...args: any[]) => {
			const method = readSave();
			if (!method) throw new ActiveTsConfigurationError('Datastore adapter client.save() is required for writes with gaxOptions.');
			return method(...args);
		},
		key,
		int,
		double,
		get,
		delete: deleteEntity,
		createQuery,
		runQuery,
		createAggregationQuery,
		runAggregationQuery,
		insert,
		update,
		upsert
	});
}

function normalizeDatastoreTransaction(transaction: unknown, rootClient: NormalizedDatastoreClient) {
	if (!transaction || typeof transaction !== 'object' || Array.isArray(transaction)) {
		throw new ActiveTsConfigurationError('Datastore transaction must be an object.');
	}
	const run = datastoreMethod(transaction, 'run', 'Datastore transaction.run');
	const commit = datastoreMethod(transaction, 'commit', 'Datastore transaction.commit');
	const rollback = datastoreMethod(transaction, 'rollback', 'Datastore transaction.rollback');
	const get = datastoreMethod(transaction, 'get', 'Datastore transaction.get');
	const deleteEntity = datastoreMethod(transaction, 'delete', 'Datastore transaction.delete');
	const createQuery = datastoreOptionalMethod(transaction, 'createQuery', 'Datastore transaction.createQuery');
	const runQuery = datastoreMethod(transaction, 'runQuery', 'Datastore transaction.runQuery');
	const createAggregationQuery = datastoreOptionalMethod(
		transaction,
		'createAggregationQuery',
		'Datastore transaction.createAggregationQuery'
	);
	const runAggregationQuery = datastoreOptionalMethod(
		transaction,
		'runAggregationQuery',
		'Datastore transaction.runAggregationQuery'
	);
	const insert = datastoreOptionalMethod(transaction, 'insert', 'Datastore transaction.insert');
	const update = datastoreMethod(transaction, 'update', 'Datastore transaction.update');
	const upsert = datastoreOptionalMethod(transaction, 'upsert', 'Datastore transaction.upsert')
		?? datastoreOptionalMethod(transaction, 'save', 'Datastore transaction.save');
	// Set when the last commit() failed after the SDK asked for its own
	// Rollback and the adapter took that Rollback over.
	let rollbackOwed = false;
	return Object.freeze({
		run,
		async commit(...args: unknown[]) {
			rollbackOwed = false;
			const restore = deferSdkCommitRollback(transaction, rollback, () => { rollbackOwed = true; });
			try {
				const result = await commit(...args);
				rollbackOwed = false;
				return result;
			} finally {
				restore?.();
			}
		},
		rollback,
		// Sends the Rollback the SDK asked for after a failed Commit, with the
		// options gaxOptions() returns when it is sent. Like the SDK's own
		// rollback, a failure here never replaces the commit error.
		async rollbackAfterFailedCommit(gaxOptions: () => Record<string, unknown> | undefined) {
			if (!rollbackOwed) return;
			rollbackOwed = false;
			try {
				const options = gaxOptions();
				await (options === undefined ? rollback() : rollback(options));
			} catch {
				// The commit error stays authoritative; an unsent or failed Rollback
				// leaves the transaction to expire on the server.
			}
		},
		client: normalizeDatastoreClient({
			key: rootClient.key,
			int: rootClient.int,
			double: rootClient.double,
			get,
			delete: deleteEntity,
			createQuery: createQuery ?? rootClient.createQuery,
			runQuery,
			createAggregationQuery,
			runAggregationQuery,
			insert,
			update,
			upsert
		})
	});
}

// After any failed Commit, @google-cloud/datastore's Transaction rolls back by
// itself: its private commit path calls `this.rollback(callback)` and settles
// commit() only when that Rollback returns. The call has no call options, so it
// ignores the gaxOptions provider and waits up to the SDK's default Rollback
// deadline (60 s). While commit() runs, the adapter shadows rollback() on the
// transaction object it created: the SDK's callback-only call returns at once
// without an RPC, and the adapter sends that Rollback itself once commit()
// settles, in the caller's async context. Calls with options still reach the
// SDK. A transaction that cannot take the shadow (frozen or non-extensible)
// keeps the SDK's own Rollback, so a Rollback is never sent twice.
function deferSdkCommitRollback(
	transaction: object,
	rollback: (...args: any[]) => any,
	onDeferred: () => void
): (() => void) | undefined {
	const previous = Object.getOwnPropertyDescriptor(transaction, 'rollback');
	const shadow = function (...args: unknown[]) {
		if (args.length === 1 && typeof args[0] === 'function') {
			onDeferred();
			return (args[0] as () => unknown)();
		}
		return rollback(...args);
	};
	try {
		Object.defineProperty(transaction, 'rollback', {
			value: shadow,
			enumerable: false,
			configurable: true,
			writable: true
		});
	} catch {
		return undefined;
	}
	return () => {
		try {
			if (previous) Object.defineProperty(transaction, 'rollback', previous);
			else delete (transaction as { rollback?: unknown }).rollback;
		} catch {
			// The transaction is single-use; a shadow left behind is never called again.
		}
	};
}

function createDatastoreTransactionNativeReadClient(client: NormalizedDatastoreClient): NormalizedDatastoreClient {
	let guarded!: NormalizedDatastoreClient;
	const nativeBuilderTargets = new WeakMap<object, object>();
	const unwrapBuilder = (value: any) => {
		if (!value || (typeof value !== 'object' && typeof value !== 'function')) return value;
		return WEAKMAP_GET.call(nativeBuilderTargets, value) ?? value;
	};
	const unwrapFirstBuilderArg = (args: any[]) => {
		const unwrapped = new Array(args.length);
		for (let index = 0; index < args.length; index++) {
			unwrapped[index] = index === 0 ? unwrapBuilder(args[index]) : args[index];
		}
		return unwrapped;
	};
	const trackRead = (
		operation: string,
		method: (...args: any[]) => any,
		args: any[]
	) => trackAdapterTransactionOperation(guarded, async () => {
		for (let index = 0; index < args.length; index++) {
			if (typeof args[index] !== 'function') continue;
			throw new ActiveTsConfigurationError(
				`Datastore transaction native client.${operation} does not support callback overloads. Use the returned Promise.`
			);
		}
		const invocationArgs = operation === 'runQuery' || operation === 'runAggregationQuery'
			? unwrapFirstBuilderArg(args)
			: args;
		return await method(...invocationArgs);
	});
	const rejectWrite = () => trackAdapterTransactionOperation(guarded, async () => {
		throw new ActiveTsConfigurationError(
			'Datastore transaction native store reads cannot perform SDK writes. Use active-ts transaction write methods.'
		);
	});
	// SDK builders retain their raw scope, so execution must route back through the guarded client.
	const guardBuilder = (
		builder: any,
		kind: 'query' | 'aggregation',
		sourceQuery?: any
	) => {
		if (!builder || typeof builder !== 'object' || Array.isArray(builder)) {
			throw new ActiveTsConfigurationError(`Datastore transaction native ${kind} builder must be an object.`);
		}
		let proxy!: object;
		proxy = new Proxy(Object.create(null), {
			get(_target, property) {
				if (kind === 'query' && property === 'scope') return guarded;
				if (kind === 'aggregation' && property === 'query' && sourceQuery !== undefined) return sourceQuery;
				if (property === 'constructor' || property === '__proto__') return undefined;
				if (property === 'run') {
					return (...args: any[]) => kind === 'query'
						? guarded.runQuery(proxy, ...args)
						: guarded.runAggregationQuery!(proxy, ...args);
				}
				if (property === 'runStream') {
					return () => {
						throw new ActiveTsConfigurationError(
							`Datastore transaction native ${kind} builder.runStream is not supported. Use the Promise-returning run() method.`
						);
					};
				}
				const value = Reflect.get(builder, property, builder);
				if (typeof value !== 'function') return value;
				return (...args: any[]) => {
					const result = Reflect.apply(value, builder, args);
					return result === builder ? proxy : result;
				};
			}
		});
		WEAKMAP_SET.call(nativeBuilderTargets, proxy, builder);
		return proxy;
	};
	const createAggregationQuery = client.createAggregationQuery;
	const runAggregationQuery = client.runAggregationQuery;
	guarded = Object.freeze({
		key: (...args: any[]) => client.key(...args),
		int: client.int ? (...args: any[]) => client.int!(...args) : undefined,
		double: client.double ? (...args: any[]) => client.double!(...args) : undefined,
		get: (...args: any[]) => trackRead('get', client.get, args),
		delete: rejectWrite,
		createQuery: (...args: any[]) => guardBuilder(client.createQuery(...args), 'query'),
		runQuery: (...args: any[]) => trackRead('runQuery', client.runQuery, args),
		createAggregationQuery: createAggregationQuery
			? (...args: any[]) => guardBuilder(
					createAggregationQuery(...unwrapFirstBuilderArg(args)),
					'aggregation',
					args[0]
				)
			: undefined,
		runAggregationQuery: runAggregationQuery
			? (...args: any[]) => trackRead('runAggregationQuery', runAggregationQuery, args)
			: undefined,
		insert: client.insert ? rejectWrite : undefined,
		update: rejectWrite,
		upsert: client.upsert ? rejectWrite : undefined,
		save: rejectWrite
	});
	return guarded;
}

function normalizeDatastoreQuery(query: unknown, context: string) {
	if (!query || typeof query !== 'object' || Array.isArray(query)) {
		throw new ActiveTsConfigurationError(`${context} must be an object.`);
	}
	return query;
}

function datastoreQueryHasMore(info: unknown) {
	if (info === undefined || info === null) return false;
	if (typeof info !== 'object' || Array.isArray(info)) {
		throw new ActiveTsValidationError('Datastore query info must be an object.');
	}
	const moreResults = ownOptionValue(info as Record<string, unknown>, 'moreResults');
	if (moreResults === undefined) return false;
	if (typeof moreResults !== 'string') {
		throw new ActiveTsValidationError('Datastore query info.moreResults must be a string.');
	}
	if (moreResults === 'NO_MORE_RESULTS') return false;
	if (
		moreResults === 'NOT_FINISHED' ||
		moreResults === 'MORE_RESULTS_AFTER_LIMIT' ||
		moreResults === 'MORE_RESULTS_AFTER_CURSOR'
	) return true;
	throw new ActiveTsValidationError(`Datastore query info.moreResults "${moreResults}" is not supported.`);
}

type DatastorePortableCursorPath = 'candidate' | 'scan';

/** Root models retain the v1 wire format. An ancestor model needs a physical tie-breaker. */
type DatastorePortableCursorPosition = { values: unknown[] } & ({ seen: number } | { ancestor: string });

function datastoreContinuationQueryFingerprint(
	model: ResolvedModelMeta,
	plan: Pick<QueryPlan, 'where' | 'sort' | 'select'>,
	physical: {
		projectId: string | undefined;
		databaseId: string | null | undefined;
		namespace: string | undefined;
		ancestor: DatastoreKey | undefined;
		keyEncoding: DatastoreKeyEncoding;
		keyOnlyProjection: boolean;
		typedNumbers: DatastoreTypedNumberEncoding | undefined;
		readOptions: DatastoreSdkReadOptions | undefined;
	},
	portable?: DatastorePortableCursorPosition & { path: DatastorePortableCursorPath }
) {
	const identity: Record<string, unknown> = {
		projectId: physical.projectId,
		databaseId: physical.databaseId,
		namespace: physical.namespace,
		model: model.name,
		idField: model.idField,
		ancestor: physical.ancestor === undefined ? undefined : datastoreKeyIdentity(physical.ancestor),
		keyEncoding: physical.keyEncoding,
		keyOnlyProjection: physical.keyOnlyProjection,
		where: plan.where,
		sort: plan.sort,
		select: plan.select,
		readOptions: physical.readOptions
	};
	// Cursors from the default encoding keep their fingerprint; a double-encoded
	// adapter sends different operands, so its cursors do not cross over.
	if (physical.typedNumbers === 'double') identity.typedNumbers = 'double';
	// An in-process cursor is also bound to its path and to the position it
	// carries; native fingerprints have no such member.
	if (portable !== undefined) identity.portable = portable;
	return createHash('sha256')
		.update(datastoreCanonicalValue(identity, 'Datastore continuation cursor query'))
		.digest('base64url');
}

function datastoreCanonicalValue(value: unknown, context: string, seen = new WeakSet<object>()): string {
	if (value === undefined) return 'u';
	if (value === null) return 'z';
	if (typeof value === 'string') return `s${Buffer.byteLength(value, 'utf8')}:${value}`;
	if (typeof value === 'boolean') return value ? 'b1' : 'b0';
	if (typeof value === 'number') {
		if (!Number.isFinite(value)) throw new ActiveTsConfigurationError(`${context} contains a non-finite number.`);
		return `n${Object.is(value, -0) ? '0' : String(value)}`;
	}
	if (typeof value !== 'object') {
		throw new ActiveTsConfigurationError(`${context} contains an unsupported value.`);
	}
	if (value instanceof Date) {
		const time = Date.prototype.getTime.call(value);
		if (!Number.isFinite(time)) throw new ActiveTsConfigurationError(`${context} contains an invalid Date.`);
		return `d${Date.prototype.toISOString.call(value)}`;
	}
	if (value instanceof Uint8Array) return `x${Buffer.from(value).toString('base64url')}`;
	if (WEAKSET_HAS.call(seen, value)) {
		throw new ActiveTsConfigurationError(`${context} cannot contain circular values.`);
	}
	WEAKSET_ADD.call(seen, value);
	try {
		if (Array.isArray(value)) {
			const items = snapshotArrayInput<unknown>(value, context);
			let encoded = `a${items.length}:`;
			for (let index = 0; index < items.length; index++) {
				const item = datastoreCanonicalValue(items[index], `${context}[${index}]`, seen);
				encoded += `${Buffer.byteLength(item, 'utf8')}:${item}`;
			}
			return encoded;
		}
		const prototype = Object.getPrototypeOf(value);
		if (prototype !== Object.prototype && prototype !== null) {
			throw new ActiveTsConfigurationError(`${context} must contain only plain objects.`);
		}
		if (Object.getOwnPropertySymbols(value).length) {
			throw new ActiveTsConfigurationError(`${context} cannot contain symbol fields.`);
		}
		const keys = Object.getOwnPropertyNames(value);
		for (let index = 1; index < keys.length; index++) {
			const key = keys[index];
			let position = index;
			while (position > 0 && keys[position - 1] > key) {
				keys[position] = keys[position - 1];
				position--;
			}
			keys[position] = key;
		}
		let encoded = `o${keys.length}:`;
		for (let index = 0; index < keys.length; index++) {
			const key = keys[index];
			const descriptor = Object.getOwnPropertyDescriptor(value, key);
			if (!descriptor || !('value' in descriptor) || !descriptor.enumerable) {
				throw new ActiveTsConfigurationError(`${context}.${key} must be an enumerable data property.`);
			}
			const item = datastoreCanonicalValue(descriptor.value, `${context}.${key}`, seen);
			encoded += `${Buffer.byteLength(key, 'utf8')}:${key}${Buffer.byteLength(item, 'utf8')}:${item}`;
		}
		return encoded;
	} finally {
		WEAKSET_DELETE.call(seen, value);
	}
}

function datastoreBulkValueBytes(value: unknown, context: string) {
	const seen = new WeakSet<object>();
	const estimate = (current: unknown, currentContext: string): number => {
		if (current === undefined) return 0;
		if (current === null || typeof current === 'boolean') return 16;
		if (typeof current === 'string') return 16 + Buffer.byteLength(current, 'utf8');
		if (typeof current === 'number') {
			if (!Number.isFinite(current)) {
				throw new ActiveTsValidationError(`${currentContext} contains a non-finite number.`);
			}
			return 24;
		}
		if (typeof current !== 'object') {
			throw new ActiveTsValidationError(`${currentContext} contains an unsupported value.`);
		}
		if (current instanceof Date) {
			const time = Date.prototype.getTime.call(current);
			if (!Number.isFinite(time)) throw new ActiveTsValidationError(`${currentContext} contains an invalid Date.`);
			return 48;
		}
		if (current instanceof Uint8Array) return 16 + current.byteLength;
		if (WEAKSET_HAS.call(seen, current)) {
			throw new ActiveTsValidationError(`${currentContext} cannot contain circular values.`);
		}
		WEAKSET_ADD.call(seen, current);
		try {
			if (Array.isArray(current)) {
				const items = snapshotArrayInput<unknown>(current, currentContext);
				let bytes = 32;
				for (let index = 0; index < items.length; index++) {
					bytes += 16 + estimate(items[index], `${currentContext}[${index}]`);
				}
				return bytes;
			}
			const prototype = Object.getPrototypeOf(current);
			if (prototype !== Object.prototype && prototype !== null) {
				throw new ActiveTsValidationError(`${currentContext} must contain only plain objects.`);
			}
			if (Object.getOwnPropertySymbols(current).length) {
				throw new ActiveTsValidationError(`${currentContext} cannot contain symbol fields.`);
			}
			let bytes = 32;
			for (const key of Object.getOwnPropertyNames(current)) {
				const descriptor = Object.getOwnPropertyDescriptor(current, key);
				if (!descriptor || !('value' in descriptor) || !descriptor.enumerable) {
					throw new ActiveTsValidationError(`${currentContext}.${key} must be an enumerable data property.`);
				}
				bytes += 64 + Buffer.byteLength(key, 'utf8') + estimate(
					descriptor.value,
					`${currentContext}.${key}`
				);
			}
			return bytes;
		} finally {
			WEAKSET_DELETE.call(seen, current);
		}
	};
	return estimate(value, `${context} bulk payload`);
}

function encodeDatastoreContinuationCursor(cursor: unknown, query: string) {
	const safeCursor = assertSafeCursor(cursor, 'Datastore SDK cursor');
	if (!safeCursor) {
		throw new ActiveTsValidationError('Datastore SDK cursor must be a non-empty string.');
	}
	const payload = Object.create(null);
	defineDataProperty(payload, 'v', 2, { enumerable: true, configurable: true, writable: true });
	defineDataProperty(payload, 'kind', 'datastore', { enumerable: true, configurable: true, writable: true });
	defineDataProperty(payload, 'query', query, { enumerable: true, configurable: true, writable: true });
	defineDataProperty(payload, 'cursor', safeCursor, { enumerable: true, configurable: true, writable: true });
	const encoded = Buffer.from(JSON_STRINGIFY(payload), 'utf8').toString('base64url');
	return assertSafeCursor(encoded, 'Datastore continuation cursor')!;
}

function decodeDatastoreContinuationCursor(cursor: string, expectedQuery: string) {
	const invalid = () => new ActiveTsConfigurationError('Invalid Datastore continuation cursor.');
	let decoded: unknown;
	try {
		decoded = JSON_PARSE(Buffer.from(cursor, 'base64url').toString('utf8'));
	} catch {
		throw invalid();
	}
	if (!decoded || typeof decoded !== 'object' || Array.isArray(decoded)) throw invalid();
	if (Object.getPrototypeOf(decoded) !== Object.prototype) throw invalid();
	if (Object.getOwnPropertySymbols(decoded).length) throw invalid();
	const properties = Object.getOwnPropertyNames(decoded);
	if (properties.length !== 4) throw invalid();
	for (let index = 0; index < properties.length; index++) {
		const property = properties[index];
		if (property !== 'v' && property !== 'kind' && property !== 'query' && property !== 'cursor') throw invalid();
	}
	const record = decoded as Record<string, unknown>;
	let version: unknown;
	let kind: unknown;
	let query: unknown;
	let rawCursor: unknown;
	try {
		version = ownOptionValue(record, 'v');
		kind = ownOptionValue(record, 'kind');
		query = ownOptionValue(record, 'query');
		rawCursor = ownOptionValue(record, 'cursor');
	} catch {
		throw invalid();
	}
	if (version !== 2 || kind !== 'datastore' || query !== expectedQuery) throw invalid();
	try {
		const safeCursor = assertSafeCursor(rawCursor, 'Datastore SDK cursor');
		if (!safeCursor) throw invalid();
		return safeCursor;
	} catch {
		throw invalid();
	}
}

// The SDK does not promise the same input order on each candidate scan.
// Digest the normalized ancestor once per tied row so cursors stay bounded
// and do not need to carry the raw key path. The logical id is already in sort.
function datastorePortableAncestorOrder(model: ResolvedModelMeta, kind: string, namespace: string | undefined) {
	const cache = new WeakMap<object, string>();
	return (row: object): string => {
		const cached = WEAKMAP_GET.call(cache, row);
		if (typeof cached === 'string') return cached;
		const id = valueFor(row, model.idField) as EntityId;
		const key = datastoreEntityKey(row, ACTIVE_TS_ENTITY_KEY);
		const context = 'Datastore continuation cursor entity key';
		const ancestor = key === undefined
			? datastorePayloadResolvedAncestor(model, id, row, context)
			: datastoreAncestorFromEntityKey(key, kind, id, context);
		const identity = ancestor === undefined ? '' : datastoreKeyIdentity(datastoreKeyWithNamespace(ancestor, namespace, context));
		const digest = createHash('sha256').update(identity).digest('base64url');
		WEAKMAP_SET.call(cache, row, digest);
		return digest;
	};
}

function pageDatastorePortableRows(
	input: any[],
	sort: CursorSort[],
	plan: Pick<QueryPlan, 'offset' | 'limit'>,
	after: DatastorePortableCursorPosition | undefined,
	ancestorOrder: ((row: object) => string) | undefined
): { rows: any[]; more: boolean; position?: DatastorePortableCursorPosition } {
	const sortedRows = stableSortedCopy(input, (left, right) => {
		const order = compareRowsBySort(left, right, sort);
		if (order !== 0 || !ancestorOrder) return order;
		const a = ancestorOrder(left);
		const b = ancestorOrder(right);
		return a === b ? 0 : a < b ? -1 : 1;
	});
	let start = 0;
	if (after !== undefined) {
		const cursor = { v: 1 as const, kind: 'keyset' as const, sort, values: after.values };
		let seen = 0;
		for (; start < sortedRows.length; start++) {
			const order = compareRowToCursor(sortedRows[start], cursor);
			if (order > 0) break;
			if (order < 0) continue;
			if ('ancestor' in after ? ancestorOrder!(sortedRows[start]) > after.ancestor : ++seen > after.seen) break;
		}
	}
	if (plan.offset !== undefined) start += assertSafeOffset(plan.offset, 'Datastore offset') as number;
	if (start > sortedRows.length) start = sortedRows.length;
	let end = sortedRows.length;
	if (plan.limit !== undefined) {
		const safeLimit = assertSafeLimit(plan.limit, 'Datastore limit') as number;
		if (end - start > safeLimit) end = start + safeLimit;
	}
	const rows: any[] = [];
	for (let index = start; index < end; index++) rows[rows.length] = sortedRows[index];
	if (end === sortedRows.length) return { rows, more: false };
	if (end === start) return { rows, more: true };
	const last = sortedRows[end - 1];
	let values: unknown[];
	try {
		values = cursorValues(last, sort);
	} catch (error) {
		// Sorting compares a later sort field only when the earlier ones tie, so
		// it can order a row whose later value no cursor can hold. Such a page
		// keeps reporting `more` alone.
		if (error instanceof ActiveTsConfigurationError) return { rows, more: true };
		throw error;
	}
	if (ancestorOrder) return { rows, more: true, position: { values, ancestor: ancestorOrder(last) } };
	let seen = 1;
	for (let index = end - 2; index >= 0 && compareRowsBySort(sortedRows[index], last, sort) === 0; index--) seen++;
	return { rows, more: true, position: { values, seen } };
}

function encodeDatastorePortableCursor(position: DatastorePortableCursorPosition, query: string) {
	const values: unknown[] = [];
	for (let index = 0; index < position.values.length; index++) values[index] = position.values[index];
	Object.setPrototypeOf(values, null);
	const payload = Object.create(null);
	defineDataProperty(payload, 'v', 'ancestor' in position ? 2 : 1, { enumerable: true, configurable: true, writable: true });
	defineDataProperty(payload, 'kind', 'datastore-keyset', { enumerable: true, configurable: true, writable: true });
	defineDataProperty(payload, 'query', query, { enumerable: true, configurable: true, writable: true });
	defineDataProperty(payload, 'values', values, { enumerable: true, configurable: true, writable: true });
	if ('ancestor' in position) {
		defineDataProperty(payload, 'ancestor', position.ancestor, { enumerable: true, configurable: true, writable: true });
	} else {
		defineDataProperty(payload, 'seen', position.seen, { enumerable: true, configurable: true, writable: true });
	}
	const encoded = Buffer.from(JSON_STRINGIFY(payload), 'utf8').toString('base64url');
	// A sort key too long for a cursor leaves the page with `more` alone.
	return encoded.length > MAX_SAFE_CURSOR_LENGTH ? undefined : encoded;
}

function decodeDatastorePortableCursor(
	cursor: string,
	sortLength: number,
	scoped: boolean,
	expectedQuery: (position: DatastorePortableCursorPosition) => string
): DatastorePortableCursorPosition {
	const invalid = () => new ActiveTsConfigurationError('Invalid Datastore continuation cursor.');
	let decoded: unknown;
	try {
		decoded = JSON_PARSE(Buffer.from(cursor, 'base64url').toString('utf8'));
	} catch {
		throw invalid();
	}
	if (!decoded || typeof decoded !== 'object' || Array.isArray(decoded)) throw invalid();
	if (Object.getPrototypeOf(decoded) !== Object.prototype) throw invalid();
	if (Object.getOwnPropertySymbols(decoded).length) throw invalid();
	const properties = Object.getOwnPropertyNames(decoded);
	if (properties.length !== 5) throw invalid();
	for (let index = 0; index < properties.length; index++) {
		const property = properties[index];
		if (
			property !== 'v' && property !== 'kind' && property !== 'query' &&
			property !== 'values' && property !== (scoped ? 'ancestor' : 'seen')
		) throw invalid();
	}
	const record = decoded as Record<string, unknown>;
	let version: unknown;
	let kind: unknown;
	let query: unknown;
	let rawValues: unknown;
	let tie: unknown;
	try {
		version = ownOptionValue(record, 'v');
		kind = ownOptionValue(record, 'kind');
		query = ownOptionValue(record, 'query');
		rawValues = ownOptionValue(record, 'values');
		tie = ownOptionValue(record, scoped ? 'ancestor' : 'seen');
	} catch {
		throw invalid();
	}
	if (version !== (scoped ? 2 : 1) || kind !== 'datastore-keyset') throw invalid();
	if (!Array.isArray(rawValues) || rawValues.length !== sortLength) throw invalid();
	const values: unknown[] = [];
	for (let index = 0; index < sortLength; index++) {
		const descriptor = Object.getOwnPropertyDescriptor(rawValues, String(index));
		if (!descriptor || !('value' in descriptor)) throw invalid();
		const value: unknown = descriptor.value;
		if (
			value !== null && typeof value !== 'string' && typeof value !== 'boolean' &&
			(typeof value !== 'number' || !Number.isFinite(value))
		) throw invalid();
		values[index] = value;
	}
	let position: DatastorePortableCursorPosition;
	if (scoped) {
		if (typeof tie !== 'string' || !/^[A-Za-z0-9_-]{43}$/.test(tie)) throw invalid();
		position = { values, ancestor: tie };
	} else {
		if (typeof tie !== 'number' || !Number.isSafeInteger(tie) || tie < 1) throw invalid();
		position = { values, seen: tie };
	}
	if (query !== expectedQuery(position)) throw invalid();
	return position;
}

function datastoreDirectQueryPageInfo(
	info: unknown,
	startCursor: string | undefined,
	rowCount: number,
	query: string
): { more: boolean; cursor?: string } {
	if (!datastoreQueryHasMore(info)) return { more: false };
	if (!info || typeof info !== 'object' || Array.isArray(info)) {
		throw new ActiveTsValidationError('Datastore query info must be an object.');
	}
	const rawEndCursor = ownOptionValue(info as Record<string, unknown>, 'endCursor');
	const endCursor = assertSafeCursor(rawEndCursor, 'Datastore query info.endCursor');
	if (!endCursor) {
		throw new ActiveTsValidationError(
			'Datastore query info.endCursor must be a non-empty string when more results are available.'
		);
	}
	if (startCursor === endCursor) {
		// The emulator repeats its terminal cursor with an empty page.
		if (rowCount === 0) return { more: false };
		throw new ActiveTsValidationError('Datastore query returned a repeated non-empty page cursor.');
	}
	return { more: true, cursor: encodeDatastoreContinuationCursor(endCursor, query) };
}

function datastoreQueryEntities(list: unknown) {
	if (!Array.isArray(list)) throw new ActiveTsValidationError('Datastore query result list must be an array.');
	return snapshotArrayInput(list, 'Datastore query result list');
}

function datastoreResultTuple(value: unknown, context: string) {
	return snapshotArrayInput(value, `${context} result`);
}

function datastoreRequiredResultSlot(value: unknown, context: string, index: number) {
	const tuple = datastoreResultTuple(value, context);
	if (!Object.prototype.hasOwnProperty.call(tuple, index)) {
		throw new ActiveTsValidationError(`${context} result[${index}] is required.`);
	}
	return tuple[index];
}

function isDatastoreAlreadyExistsError(error: unknown) {
	const code = ownErrorValue(error, 'code');
	return code === 6 || code === 'already-exists' || code === 'ALREADY_EXISTS';
}

function isDatastoreNotFoundError(error: unknown) {
	const code = ownErrorValue(error, 'code');
	return code === 5 || code === 'not-found' || code === 'NOT_FOUND';
}

function isDatastoreAbortedError(error: unknown) {
	const code = datastoreErrorCode(error);
	return code === 10 || code === 'aborted' || code === 'ABORTED';
}

function isDatastoreDefiniteCommitFailure(error: unknown) {
	const code = datastoreErrorCode(error);
	return code === 3 || code === 5 || code === 6 || code === 7 || code === 8 || code === 9 ||
		code === 11 || code === 12 || code === 16 ||
		code === 'INVALID_ARGUMENT' || code === 'NOT_FOUND' || code === 'ALREADY_EXISTS' ||
		code === 'PERMISSION_DENIED' || code === 'RESOURCE_EXHAUSTED' || code === 'FAILED_PRECONDITION' ||
		code === 'OUT_OF_RANGE' || code === 'UNIMPLEMENTED' || code === 'UNAUTHENTICATED';
}

function datastoreErrorCode(error: unknown) {
	const code = ownErrorValue(error, 'code') ?? ownErrorValue(error, 'status');
	if (typeof code !== 'string') return code;
	return code.replaceAll('-', '_').toUpperCase();
}

function normalizeDatastoreRetryDelay(value: unknown, fallback: number, context: string) {
	if (value === undefined) return fallback;
	if (
		typeof value !== 'number' ||
		!Number.isSafeInteger(value) ||
		value < 0 ||
		value > DATASTORE_RETRY_DELAY_LIMIT_MS
	) {
		throw new ActiveTsConfigurationError(
			`${context} must be a non-negative safe integer no greater than ${DATASTORE_RETRY_DELAY_LIMIT_MS}.`
		);
	}
	return value;
}

async function waitForDatastoreTransactionRetry(
	attempt: number,
	initialDelayMs: number,
	maxDelayMs: number,
	jitter: boolean
) {
	let ceiling = initialDelayMs;
	for (let index = 1; index < attempt && ceiling < maxDelayMs; index++) {
		ceiling = ceiling > maxDelayMs / 2 ? maxDelayMs : ceiling * 2;
	}
	if (ceiling > maxDelayMs) ceiling = maxDelayMs;
	const waitMs = jitter && ceiling > 0 ? randomInt(ceiling + 1) : ceiling;
	if (waitMs > 0) await delay(waitMs);
}

function datastoreTransactionConflict(error: unknown) {
	const conflict = new ActiveTsConflictError(`Datastore transaction aborted: ${safeErrorMessage(error)}`);
	defineDataProperty(conflict, 'cause', error, { enumerable: false, configurable: true });
	return conflict;
}


function datastoreMethod(target: object, method: string, context: string) {
	const value = datastoreMember(target, method, context, { requireEnumerableOwn: true });
	if (typeof value !== 'function') {
		throw new ActiveTsConfigurationError(`${context} must be a function.`);
	}
	return value.bind(target);
}


function ownOptionValue(record: Record<string, unknown>, key: string) {
	if (!Object.prototype.hasOwnProperty.call(record, key)) return undefined;
	const descriptor = Object.getOwnPropertyDescriptor(record, key);
	if (!descriptor || !('value' in descriptor)) {
		throw new ActiveTsValidationError(`${key} must be a data property.`);
	}
	if (!descriptor.enumerable) {
		throw new ActiveTsValidationError(`${key} must be enumerable.`);
	}
	return descriptor.value;
}

async function resolveDatastoreKeySymbol(loadSdk?: DatastoreSdkLoader) {
	try {
		if (!loadSdk) throw new ActiveTsConfigurationError('Datastore injected entry requires client.');
		const mod = await loadSdk();
		const key = mod.Datastore?.KEY;
		if (typeof key === 'symbol') return key;
	} catch {
		// Injected clients can still work without the optional peer when rows include the model id field.
	}
	return Symbol.for('active-ts.datastore.key');
}
