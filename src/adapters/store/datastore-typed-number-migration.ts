import { setTimeout as delay } from 'node:timers/promises';
import {
	ActiveTsCommittedTransactionError,
	ActiveTsConfigurationError,
	ActiveTsValidationError,
	safeErrorMessage
} from '../../core/errors.js';
import { snapshotAdapterModel } from '../../core/adapter-model.js';
import { snapshotArrayInput } from '../../core/array-input.js';
import { JSON_PARSE, JSON_STRINGIFY } from '../../core/json-intrinsics.js';
import { MAP_ENTRIES, SET_ADD, SET_HAS } from '../../core/collection-intrinsics.js';
import { assertSafeCursor } from '../../core/safe-keys.js';
import type { FieldType, ResolvedModelMeta } from '../../core/types.js';
import {
	assertKnownKeys,
	configurationRecord,
	normalizeNamespace,
	normalizeTransactionOptions,
	optionalDataMember,
	ownDataValue,
	requiredMethod,
	sdkIntegerText,
	snapshotEntityForWrite,
	transactionGet,
	type DatastoreDouble
} from './datastore-id-repair.js';
import type { DatastoreIdInventoryKey, DatastoreTransactionNativeOptions } from './datastore.js';

export type DatastoreTypedNumberMigrationMode = 'dry-run' | 'apply';
/**
 * Why an entity was left as it is. `unsafe-integer`: a typed number field
 * holds an integer outside the safe-integer range. `conflict`: every attempt
 * to rewrite the entity was aborted by a concurrent transaction. `changed`:
 * the entity was deleted or changed after the scan read it and no longer
 * needed the rewrite inside its transaction.
 */
export type DatastoreTypedNumberMigrationSkipReason = 'unsafe-integer' | 'conflict' | 'changed';
export type DatastoreTypedNumberMigrationSkip = {
	readonly reason: DatastoreTypedNumberMigrationSkipReason;
	readonly key: DatastoreIdInventoryKey;
	/** With `unsafe-integer`: the first typed number path holding such an integer. */
	readonly field?: string;
	/** With `unsafe-integer`: that integer's decimal text. */
	readonly value?: string;
};
export type DatastoreTypedNumberMigrationOptions = {
	/** The SDK client; its query and transaction `get()` must honor `wrapNumbers`. */
	client: unknown;
	/** Resolved metadata of the model whose kind is migrated, from `context.meta(Model)`. */
	model: ResolvedModelMeta;
	/** `dry-run` reads and reports; `apply` also rewrites the entities that need it. */
	mode: DatastoreTypedNumberMigrationMode;
	/** Defaults to the client's namespace. Migrate each namespace separately. */
	namespace?: string;
	keySymbol?: symbol;
	/** Entities per query page: 1 to 1000, default 500. */
	pageSize?: number;
	/** Entities this call scans at most. Without it the call scans to the end of the kind. */
	limit?: number;
	/** The `cursor` of an earlier report for the same kind and namespace. */
	cursor?: string;
	/**
	 * A typed number field holding an integer outside the safe-integer range:
	 * `skip` (default) leaves the entity unchanged and reports it; `round`
	 * converts the integer to the nearest double.
	 */
	unsafeIntegers?: 'skip' | 'round';
	transaction?: Pick<DatastoreTransactionNativeOptions, 'gaxOptions' | 'commitGaxOptions' | 'rollbackGaxOptions'>;
	onSkip?: (skip: DatastoreTypedNumberMigrationSkip) => void | Promise<void>;
};
export type DatastoreTypedNumberMigrationReport = {
	readonly kind: string;
	readonly namespace?: string;
	readonly mode: DatastoreTypedNumberMigrationMode;
	/** The `fieldType(path, 'number')` paths that were examined. */
	readonly fields: readonly string[];
	readonly scanned: number;
	readonly pages: number;
	/** Scanned entities holding an integer this helper converts at a typed number path. */
	readonly needsMigration: number;
	/** Scanned entities with no integer at a typed number path. */
	readonly alreadyMigrated: number;
	/** Entities this call rewrote; always 0 in a dry run. */
	readonly migrated: number;
	readonly skipped: Readonly<Record<DatastoreTypedNumberMigrationSkipReason, number>>;
	/** True when the scan reached the end of the kind. */
	readonly done: boolean;
	/** Present when `done` is false: pass it as `cursor` to continue the scan. */
	readonly cursor?: string;
};

/**
 * What the Datastore adapter knows about a model and the SDK. A migrated
 * entity must be what the adapter writes with `typedNumbers: 'double'`, so
 * the helper uses the adapter's kind name, index exclusions and typed number
 * traversal instead of deriving its own.
 */
export type DatastoreTypedNumberMigrationRuntime = {
	kindName(model: ResolvedModelMeta): string;
	excludeFromIndexes(model: ResolvedModelMeta): string[] | undefined;
	mapTypedNumberFields(
		model: ResolvedModelMeta,
		data: unknown,
		map: (value: unknown, field: string) => unknown
	): unknown;
	entityKey(
		entity: unknown,
		keySymbol: symbol,
		kind: string,
		namespace: string | undefined,
		context: string
	): { key: DatastoreIdInventoryKey; sdkKey: unknown };
	resolveKeySymbol(): Promise<symbol>;
	isAbortedError(error: unknown): boolean;
};

const CONTEXT = 'Datastore typed number migration';
const OPTION_KEYS = [
	'client',
	'model',
	'mode',
	'namespace',
	'keySymbol',
	'pageSize',
	'limit',
	'cursor',
	'unsafeIntegers',
	'transaction',
	'onSkip'
] as const;
const CURSOR_FORMAT = 'active-ts/datastore-typed-number-migration';
const CURSOR_KEYS = ['format', 'version', 'kind', 'namespace', 'cursor'] as const;
const DEFAULT_PAGE_SIZE = 500;
const MAX_PAGE_SIZE = 1000;
/** Transactions tried for one entity before it is reported as a conflict. */
const REWRITE_ATTEMPTS = 3;
const REWRITE_RETRY_DELAY_MS = 25;

type EntityState =
	| { status: 'migrated' }
	| { status: 'unsafe-integer'; field: string; value: string }
	| { status: 'convertible'; converted: Record<string, unknown> };

class DatastoreTypedNumberMigrationIndeterminateCommitError extends Error {
	constructor(readonly cause: unknown) {
		super(`${CONTEXT} commit outcome is indeterminate: ${safeErrorMessage(cause)}`);
	}
}

export async function runDatastoreTypedNumberMigration(
	options: DatastoreTypedNumberMigrationOptions,
	runtime: DatastoreTypedNumberMigrationRuntime
): Promise<DatastoreTypedNumberMigrationReport> {
	const record = configurationRecord(options, `${CONTEXT} options`);
	assertKnownKeys(record, OPTION_KEYS, `${CONTEXT} options`, ActiveTsConfigurationError);
	const option = (name: (typeof OPTION_KEYS)[number]) =>
		ownDataValue(record, name, `${CONTEXT} options`, ActiveTsConfigurationError);
	const rawClient = option('client');
	if (!rawClient || typeof rawClient !== 'object' || Array.isArray(rawClient)) {
		throw new ActiveTsConfigurationError(`${CONTEXT} options.client must be an object.`);
	}
	const model = snapshotAdapterModel(option('model') as ResolvedModelMeta, `${CONTEXT} options.model`);
	const kind = runtime.kindName(model);
	const fields: string[] = [];
	for (const [field, type] of MAP_ENTRIES.call(model.fieldTypes) as Iterable<[string, FieldType]>) {
		if (type === 'number') fields[fields.length] = field;
	}
	if (!fields.length) {
		throw new ActiveTsConfigurationError(
			`${CONTEXT} options.model "${model.name}" declares no fieldType(path, 'number') field, so typedNumbers: "double" does not change its entities.`
		);
	}
	const excludeFromIndexes = runtime.excludeFromIndexes(model);
	const mode = option('mode');
	if (mode !== 'dry-run' && mode !== 'apply') {
		throw new ActiveTsConfigurationError(`${CONTEXT} options.mode must be "dry-run" or "apply".`);
	}
	const namespace =
		normalizeNamespace(option('namespace'), `${CONTEXT} options.namespace`, ActiveTsConfigurationError) ??
		normalizeNamespace(
			optionalDataMember(rawClient, 'namespace', `${CONTEXT} client.namespace`),
			`${CONTEXT} client.namespace`,
			ActiveTsConfigurationError
		);
	const pageSize = positiveSafeInteger(option('pageSize') ?? DEFAULT_PAGE_SIZE, `${CONTEXT} options.pageSize`);
	if (pageSize > MAX_PAGE_SIZE) {
		throw new ActiveTsConfigurationError(`${CONTEXT} options.pageSize must not exceed ${MAX_PAGE_SIZE}.`);
	}
	const rawLimit = option('limit');
	const limit = rawLimit === undefined ? undefined : positiveSafeInteger(rawLimit, `${CONTEXT} options.limit`);
	const unsafeIntegers = option('unsafeIntegers') ?? 'skip';
	if (unsafeIntegers !== 'skip' && unsafeIntegers !== 'round') {
		throw new ActiveTsConfigurationError(`${CONTEXT} options.unsafeIntegers must be "skip" or "round".`);
	}
	const onSkip = option('onSkip') as DatastoreTypedNumberMigrationOptions['onSkip'];
	if (onSkip !== undefined && typeof onSkip !== 'function') {
		throw new ActiveTsConfigurationError(`${CONTEXT} options.onSkip must be a function.`);
	}
	const transactionOptions = normalizeTransactionOptions(option('transaction'), `${CONTEXT} options.transaction`);
	const startCursor = decodeResumeCursor(option('cursor'), kind, namespace);
	const explicitKeySymbol = option('keySymbol');
	if (explicitKeySymbol !== undefined && typeof explicitKeySymbol !== 'symbol') {
		throw new ActiveTsConfigurationError(`${CONTEXT} options.keySymbol must be a symbol.`);
	}
	const createQuery = requiredMethod(rawClient, 'createQuery', `${CONTEXT} client.createQuery`);
	const runQuery = requiredMethod(rawClient, 'runQuery', `${CONTEXT} client.runQuery`);
	// A dry run needs neither a transaction nor double(); an apply fails here,
	// before it reads anything, when the client cannot rewrite an entity.
	const transactionFactory =
		mode === 'apply' ? requiredMethod(rawClient, 'transaction', `${CONTEXT} client.transaction`) : undefined;
	const sdkDouble = mode === 'apply' ? requiredMethod(rawClient, 'double', `${CONTEXT} client.double`) : undefined;
	const double: DatastoreDouble = (value) => sdkDouble!(value);
	const clientKeySymbol =
		explicitKeySymbol === undefined ? optionalDataMember(rawClient, 'KEY', `${CONTEXT} client.KEY`) : undefined;
	if (clientKeySymbol !== undefined && typeof clientKeySymbol !== 'symbol') {
		throw new ActiveTsConfigurationError(`${CONTEXT} client.KEY must be a symbol.`);
	}
	const keySymbol: symbol = explicitKeySymbol ?? clientKeySymbol ?? (await runtime.resolveKeySymbol());

	// With wrapNumbers the SDK returns each stored integer as an Int wrapper and
	// each stored double as a plain number. An Int at a typed number path is what
	// the migration converts: unwrapped to a plain number, it is written back as
	// a double by the same preservation step that keeps every other value's type.
	const classify = (entity: Record<string, unknown>, context: string): EntityState => {
		const found: { integers: number; unsafe?: { field: string; value: string } } = { integers: 0 };
		const converted = runtime.mapTypedNumberFields(model, entity, (value, field) => {
			const text = sdkIntegerText(value);
			if (text === undefined) return value;
			if (!/^-?\d+$/.test(text)) {
				throw new ActiveTsValidationError(`${context}.${field} holds an SDK integer without decimal text.`);
			}
			const number = Number(text);
			if (!Number.isSafeInteger(number)) {
				found.unsafe ??= { field, value: text };
				if (unsafeIntegers === 'skip') return value;
			}
			found.integers++;
			return number;
		});
		if (found.unsafe !== undefined && unsafeIntegers === 'skip') return { status: 'unsafe-integer', ...found.unsafe };
		if (found.integers === 0) return { status: 'migrated' };
		return { status: 'convertible', converted: converted as Record<string, unknown> };
	};

	const rewrite = async (sdkKey: unknown, context: string): Promise<'migrated' | 'changed' | 'conflict'> => {
		for (let attempt = 1; attempt <= REWRITE_ATTEMPTS; attempt++) {
			if (attempt > 1) await delay(REWRITE_RETRY_DELAY_MS * (attempt - 1));
			const rawTransaction: unknown = transactionFactory!({ readOnly: false });
			if (!rawTransaction || typeof rawTransaction !== 'object' || Array.isArray(rawTransaction)) {
				throw new ActiveTsConfigurationError(`${CONTEXT} client.transaction() must return an object.`);
			}
			const run = requiredMethod(rawTransaction, 'run', `${CONTEXT} transaction.run`);
			const commit = requiredMethod(rawTransaction, 'commit', `${CONTEXT} transaction.commit`);
			const rollback = requiredMethod(rawTransaction, 'rollback', `${CONTEXT} transaction.rollback`);
			const get = requiredMethod(rawTransaction, 'get', `${CONTEXT} transaction.get`);
			const update = requiredMethod(rawTransaction, 'update', `${CONTEXT} transaction.update`);
			let started = false;
			let committing = false;
			try {
				await run(transactionOptions.gaxOptions === undefined ? undefined : { gaxOptions: transactionOptions.gaxOptions });
				started = true;
				// The scan is not a snapshot. Only this transactional read decides
				// whether and what to write, so a change made after the scan is kept.
				const current = await transactionGet(get, sdkKey, `${context} transaction read`);
				const state = current === undefined ? undefined : classify(current, context);
				if (state?.status !== 'convertible') {
					try {
						await rollback(transactionOptions.rollbackGaxOptions);
					} catch {
						// Nothing was written; a transaction that cannot be rolled back expires.
					}
					return 'changed';
				}
				const entity: { key: unknown; data: Record<string, unknown>; excludeFromIndexes?: string[] } = {
					key: sdkKey,
					data: snapshotEntityForWrite(state.converted, context, undefined, double)
				};
				if (excludeFromIndexes) entity.excludeFromIndexes = [...excludeFromIndexes];
				await update(entity);
				committing = true;
				await commit(transactionOptions.commitGaxOptions);
				return 'migrated';
			} catch (error) {
				const aborted = runtime.isAbortedError(error);
				if (committing) {
					// An aborted commit did not apply and the SDK has rolled it back. Any
					// other commit failure may have been applied.
					if (aborted) continue;
					throw new DatastoreTypedNumberMigrationIndeterminateCommitError(error);
				}
				if (started) {
					try {
						await rollback(transactionOptions.rollbackGaxOptions);
					} catch (rollbackError) {
						if (!aborted) {
							throw new AggregateError(
								[error, rollbackError],
								`${context} rewrite failed and rollback failed: ${safeErrorMessage(error)}`
							);
						}
					}
				}
				if (!aborted) throw error;
			}
		}
		return 'conflict';
	};

	const skipped: Record<DatastoreTypedNumberMigrationSkipReason, number> = {
		'unsafe-integer': 0,
		conflict: 0,
		changed: 0
	};
	let scanned = 0;
	let pages = 0;
	let needsMigration = 0;
	let alreadyMigrated = 0;
	let migrated = 0;
	const report = (done: boolean, sdkCursor: string | undefined): DatastoreTypedNumberMigrationReport =>
		Object.freeze({
			kind,
			...(namespace === undefined ? {} : { namespace }),
			mode,
			fields: Object.freeze([...fields]),
			scanned,
			pages,
			needsMigration,
			alreadyMigrated,
			migrated,
			skipped: Object.freeze({ ...skipped }),
			done,
			...(done || sdkCursor === undefined ? {} : { cursor: encodeResumeCursor(sdkCursor, kind, namespace) })
		});
	const skip = async (
		reason: DatastoreTypedNumberMigrationSkipReason,
		key: DatastoreIdInventoryKey,
		detail?: { field: string; value: string }
	) => {
		skipped[reason]++;
		if (onSkip !== undefined) await onSkip(Object.freeze({ reason, key, ...detail }));
	};

	const seenCursors = new Set<string>();
	// The cursor the page being processed started at. A call that fails reports
	// it, so the page is scanned again and its committed rewrites are skipped.
	let pageCursor = startCursor;
	if (pageCursor !== undefined) SET_ADD.call(seenCursors, pageCursor);
	// The entity whose rewrite is running, named when the call stops there.
	let rewriting: DatastoreIdInventoryKey | undefined;
	try {
		while (true) {
			const pageLimit = limit === undefined ? pageSize : Math.min(pageSize, limit - scanned);
			let query = queryObject(
				namespace === undefined ? createQuery(kind) : createQuery(namespace, kind),
				`${CONTEXT} query`
			);
			query = queryObject(requiredMethod(query, 'limit', `${CONTEXT} query.limit`)(pageLimit), `${CONTEXT} query`);
			if (pageCursor !== undefined) {
				query = queryObject(requiredMethod(query, 'start', `${CONTEXT} query.start`)(pageCursor), `${CONTEXT} query`);
			}
			const result = snapshotArrayInput<unknown>(
				await runQuery(query, { wrapNumbers: true }),
				`${CONTEXT} runQuery result`
			);
			for (const slot of [0, 1]) {
				if (!Object.prototype.hasOwnProperty.call(result, slot)) {
					throw new ActiveTsValidationError(`${CONTEXT} runQuery result[${slot}] is required.`);
				}
			}
			const entities = snapshotArrayInput<unknown>(result[0], `${CONTEXT} runQuery result[0]`);
			const pageInfo = queryPageInfo(result[1]);
			pages++;
			if (pageInfo.more && SET_HAS.call(seenCursors, pageInfo.cursor)) {
				// The emulator repeats its terminal cursor with an empty page.
				if (entities.length === 0) return report(true, undefined);
				throw new ActiveTsValidationError(`${CONTEXT} query returned a repeated non-empty page cursor.`);
			}
			for (let index = 0; index < entities.length; index++) {
				const entity = entities[index];
				if (!entity || typeof entity !== 'object' || Array.isArray(entity)) {
					throw new ActiveTsValidationError(`${CONTEXT} entity[${index}] must be an entity object.`);
				}
				const { key, sdkKey } = runtime.entityKey(entity, keySymbol, kind, namespace, `${CONTEXT} entity[${index}]`);
				// Later failures name the entity by its key, not its place on a page.
				const context = `${CONTEXT} entity ${JSON_STRINGIFY(key)}`;
				const state = classify(entity as Record<string, unknown>, context);
				scanned++;
				if (state.status === 'migrated') {
					alreadyMigrated++;
				} else if (state.status === 'unsafe-integer') {
					await skip('unsafe-integer', key, { field: state.field, value: state.value });
				} else {
					needsMigration++;
					if (mode === 'apply') {
						rewriting = key;
						const outcome = await rewrite(sdkKey, context);
						rewriting = undefined;
						if (outcome === 'migrated') migrated++;
						else await skip(outcome, key);
					}
				}
			}
			if (!pageInfo.more) return report(true, undefined);
			pageCursor = pageInfo.cursor;
			SET_ADD.call(seenCursors, pageCursor);
			if (limit !== undefined && scanned >= limit) return report(false, pageCursor);
		}
	} catch (error) {
		const indeterminate = error instanceof DatastoreTypedNumberMigrationIndeterminateCommitError;
		if (!indeterminate && migrated === 0) throw error;
		const cause = indeterminate ? error.cause : error;
		const stopped = indeterminate
			? 'stopped at a commit with an indeterminate outcome'
			: rewriting === undefined ? 'stopped' : 'stopped at a rewrite';
		const entity = rewriting === undefined ? '' : ` of entity ${JSON_STRINGIFY(rewriting)}`;
		throw new ActiveTsCommittedTransactionError(
			`${CONTEXT} ${stopped}${entity} after ${migrated} rewrite(s) committed; run it again from the reported cursor: ${safeErrorMessage(cause)}`,
			cause,
			report(false, pageCursor)
		);
	}
}

function queryObject(query: unknown, context: string) {
	if (!query || typeof query !== 'object' || Array.isArray(query)) {
		throw new ActiveTsConfigurationError(`${context} must be an object.`);
	}
	return query;
}

function queryPageInfo(info: unknown): { more: false } | { more: true; cursor: string } {
	if (!info || typeof info !== 'object' || Array.isArray(info)) {
		throw new ActiveTsValidationError(`${CONTEXT} query info must be an object.`);
	}
	const record = info as Record<string, unknown>;
	const moreResults = ownDataValue(record, 'moreResults', `${CONTEXT} query info`, ActiveTsValidationError);
	if (typeof moreResults !== 'string') {
		throw new ActiveTsValidationError(`${CONTEXT} query info.moreResults must be a string.`);
	}
	if (moreResults === 'NO_MORE_RESULTS') return { more: false };
	if (
		moreResults !== 'NOT_FINISHED' &&
		moreResults !== 'MORE_RESULTS_AFTER_LIMIT' &&
		moreResults !== 'MORE_RESULTS_AFTER_CURSOR'
	) {
		throw new ActiveTsValidationError(`${CONTEXT} query info.moreResults "${moreResults}" is not supported.`);
	}
	const cursor = assertSafeCursor(
		ownDataValue(record, 'endCursor', `${CONTEXT} query info`, ActiveTsValidationError),
		`${CONTEXT} query info.endCursor`
	);
	if (!cursor) {
		throw new ActiveTsValidationError(
			`${CONTEXT} query info.endCursor must be a non-empty string when more results are available.`
		);
	}
	return { more: true, cursor };
}

// The resume cursor wraps the SDK cursor with the kind and namespace it
// belongs to, so a cursor from another scan is rejected instead of silently
// skipping entities.
function encodeResumeCursor(sdkCursor: string, kind: string, namespace: string | undefined) {
	const payload = { format: CURSOR_FORMAT, version: 1, kind, namespace: namespace ?? null, cursor: sdkCursor };
	return assertSafeCursor(
		Buffer.from(JSON_STRINGIFY(payload), 'utf8').toString('base64url'),
		`${CONTEXT} resume cursor`
	)!;
}

function decodeResumeCursor(value: unknown, kind: string, namespace: string | undefined) {
	if (value === undefined) return undefined;
	const invalid = () =>
		new ActiveTsConfigurationError(
			`${CONTEXT} options.cursor must be the cursor of an earlier report for the same kind and namespace.`
		);
	if (typeof value !== 'string' || !value || value.length > 4096) throw invalid();
	let decoded: unknown;
	try {
		decoded = JSON_PARSE(Buffer.from(value, 'base64url').toString('utf8'));
	} catch {
		throw invalid();
	}
	if (!decoded || typeof decoded !== 'object' || Array.isArray(decoded)) throw invalid();
	const payload = decoded as Record<string, unknown>;
	const properties = Object.getOwnPropertyNames(payload);
	if (properties.length !== CURSOR_KEYS.length) throw invalid();
	for (let index = 0; index < CURSOR_KEYS.length; index++) {
		if (!Object.prototype.hasOwnProperty.call(payload, CURSOR_KEYS[index])) throw invalid();
	}
	if (payload.format !== CURSOR_FORMAT || payload.version !== 1) throw invalid();
	if (payload.kind !== kind || payload.namespace !== (namespace ?? null)) throw invalid();
	if (typeof payload.cursor !== 'string' || !payload.cursor || payload.cursor.includes('\0')) throw invalid();
	return payload.cursor;
}

function positiveSafeInteger(value: unknown, context: string) {
	if (typeof value !== 'number' || !Number.isSafeInteger(value) || value <= 0) {
		throw new ActiveTsConfigurationError(`${context} must be a positive safe integer.`);
	}
	return value;
}
