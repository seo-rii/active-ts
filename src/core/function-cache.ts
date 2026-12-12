import { CacheInvalidationFailures } from './cache-invalidation-failures.js';
import { createHash } from 'node:crypto';
import { assertWellFormedUnicode } from './unicode.js';
import { ActiveContext, getDefaultContext } from './context.js';
import { assertContextTransactionWritable, contextDefaultCacheName, currentTransactionContext } from './context-internal.js';
import { cacheAdapterSource, markCacheAdapterSource } from './cache-utils.js';
import {
	assertCacheableValue,
	assertDefinedCacheValue,
	assertSafeCacheKey,
	assertSafeSchemaIdentifier,
	assertSafeTtl
} from './safe-keys.js';
import { snapshotArrayInput } from './array-input.js';
import { ActiveTsConfigurationError, ActiveTsValidationError } from './errors.js';
import {
	MAP_CLEAR,
	MAP_DELETE,
	MAP_ENTRIES,
	MAP_GET,
	MAP_HAS,
	MAP_KEYS,
	MAP_SET,
	MAP_SIZE,
	SET_ADD,
	SET_DELETE,
	SET_HAS,
	WEAKSET_ADD,
	WEAKSET_DELETE,
	WEAKSET_HAS,
	WEAKMAP_GET,
	WEAKMAP_SET
} from './collection-intrinsics.js';
import type { CacheAdapter, MaybePromise } from './types.js';
import {
	assertCompleteCacheVersioning,
	cacheSupportsVersioning,
	normalizeCacheVersionedSetResult,
	normalizeCacheVersionedValues
} from './cache-versioning.js';

export type FunctionCacheKeyResolver<TInput> = (input: TInput) => MaybePromise<string>;

export type FunctionCacheOptions<TInput, TValue> = {
	prefix: string;
	factory: (input: TInput) => MaybePromise<TValue>;
	key?: FunctionCacheKeyResolver<TInput>;
	namespace?: string | ((input: TInput) => MaybePromise<string>);
	context?: ActiveContext;
	cache?: CacheAdapter | string | false;
	ttl?: number;
	memory?: false | { ttl?: number; maxEntries?: number; sweepSize?: number };
	singleFlight?: boolean;
	staleWhileRevalidate?: number;
	consistency?: 'local' | 'distributed';
};

export type FunctionCacheGetOptions = {
	refresh?: boolean;
};

type MemoryEntry<TValue> = {
	value: TValue;
	expires?: number;
	staleUntil?: number;
	epoch: number;
	publicationEpoch: number;
	runtimeScope: number;
};
type FunctionCacheRuntime = {
	adapter?: CacheAdapter;
	context?: ActiveContext;
	transactionContext?: ActiveContext;
};
type FunctionCachePersistentHit<TValue> = {
	stored: TValue;
	value: TValue;
};
type FunctionCachePersistentRead<TValue> = {
	hit?: FunctionCachePersistentHit<TValue>;
	recoveryEpoch?: number;
	version?: string;
};
type FunctionCacheWriteIntent =
	| { mode: 'authoritative' }
	| { mode: 'backfill'; expectedVersion?: string; expectedPublicationEpoch?: number; refresh?: boolean };
const FUNCTION_CACHE_OPTION_KEYS = [
	'prefix',
	'factory',
	'key',
	'namespace',
	'context',
	'cache',
	'ttl',
	'memory',
	'singleFlight',
	'staleWhileRevalidate',
	'consistency'
] as const;
const FUNCTION_CACHE_MEMORY_OPTION_KEYS = ['ttl', 'maxEntries', 'sweepSize'] as const;
const FUNCTION_CACHE_GET_OPTION_KEYS = ['refresh'] as const;
const FUNCTION_CACHE_INVALIDATION_EPOCH_LIMIT = 4096;
// Invalidations reject old reads; refreshes fence publication while preserving those reads.
// Share the bounded registry so refresh history does not grow independently.
type FunctionCacheEpochs = { invalidation: number; publication: number };
const functionCacheInvalidationEpochs = new Map<string, FunctionCacheEpochs>();
const functionCacheInvalidationFailures = new CacheInvalidationFailures();
const functionCachePendingInvalidations = new Map<string, number>();
const functionCachePendingWrites = new Map<string, Promise<void>>();
const functionCacheTransactionScopes = new WeakMap<ActiveContext, number>();
const functionCacheRuntimeScopes = new WeakMap<object, number>();
const DATE_GET_TIME = Date.prototype.getTime;
const DATE_TO_ISO_STRING = Date.prototype.toISOString;
let functionCacheDefaultInvalidationEpoch = 0;
let nextFunctionCacheTransactionScope = 0;
let nextFunctionCacheRuntimeScope = 0;

export class ActiveFunctionCache<TInput, TValue> {
	readonly stats = {
		memoryHits: 0,
		cacheHits: 0,
		misses: 0,
		sets: 0,
		invalidations: 0
	};

	private readonly diagnosticCounters = {
		failedKeyBypasses: 0,
		recoveryAttempts: 0,
		backfillEpochConflicts: 0,
		backfillMissingVersions: 0,
		backfillVersionConflicts: 0
	};

	/** Counter snapshot; adapterFailedKeys is shared by caches using this adapter. */
	diagnostics() {
		const adapter = this.adapter();
		return {
			...this.diagnosticCounters,
			memoryEntries: MAP_SIZE.call(this.memory),
			inFlightEntries: MAP_SIZE.call(this.inFlight),
			adapterFailedKeys: adapter ? functionCacheInvalidationFailures.failedKeyCount(cacheFailureSource(adapter)) : 0,
			adapterFailureOverflow: adapter ? functionCacheInvalidationFailures.overflowed(cacheFailureSource(adapter)) : false
		};
	}

	private readonly memory = new Map<string, MemoryEntry<TValue>>();
	private memorySweepIterator?: IterableIterator<[string, MemoryEntry<TValue>]>;
	private readonly inFlight = new Map<string, Promise<TValue>>();
	private readonly options: FunctionCacheOptions<TInput, TValue>;

	constructor(options: FunctionCacheOptions<TInput, TValue>) {
		this.options = normalizeFunctionCacheOptions(options) as FunctionCacheOptions<TInput, TValue>;
		assertSafeSchemaIdentifier(this.options.prefix, 'function cache prefix');
		if (typeof this.options.namespace === 'string') assertSafeSchemaIdentifier(this.options.namespace, 'function cache namespace');
		assertSafeTtl(this.options.ttl, 'function cache ttl');
		if (this.options.memory) assertSafeTtl(this.options.memory.ttl, 'function cache memory ttl');
		if (this.options.memory) {
			assertSafeMaxEntries(this.options.memory.maxEntries);
			assertSafeMaxEntries(this.options.memory.sweepSize, 'function cache memory sweepSize');
		}
		assertSafeTtl(this.options.staleWhileRevalidate, 'function cache staleWhileRevalidate');
	}

	async get(input: TInput, options: FunctionCacheGetOptions = {}) {
		input = snapshotFunctionCacheInput(input);
		const getOptions = normalizeFunctionCacheGetOptions(options);
		const capturedRuntime = this.captureRuntime();
		const key = await this.keyFor(input);
		const runtime = capturedRuntime();
		let epoch = this.invalidationEpoch(key);
		const bypassCache = runtime.transactionContext?.isInTransaction() === true;
		const flightScope = this.inFlightScope(runtime);
		let publicationEpoch = this.publicationEpoch(key);
		if (getOptions.refresh && !bypassCache) {
			if (this.options.singleFlight !== false) {
				const flightKey = this.inFlightKey(key, getOptions, epoch, flightScope, publicationEpoch);
				const active = MAP_GET.call(this.inFlight, flightKey) as Promise<TValue> | undefined;
				if (active) return cloneFunctionCacheValue(await active);
			}
			publicationEpoch = this.bumpPublicationEpoch(key);
		}
		if (!bypassCache && !getOptions.refresh && this.options.consistency !== 'distributed') {
			const local = this.memoryGet(key, runtime, { allowStale: true });
			if (local.found) {
				const value = await this.cacheHitValue(key, local.value, runtime);
				if (this.invalidationEpochUnchanged(key, epoch)) {
					if (value !== undefined) {
						this.stats.memoryHits++;
						if (local.stale) void this.refreshInBackground(input, key, epoch, runtime);
						return value;
					}
					if (this.publicationEpochUnchanged(key, publicationEpoch)) MAP_DELETE.call(this.memory, key);
				} else if (runtime.adapter) {
					// The hook outlived its entry. The persistent read has not started
					// yet, so it can safely observe and fill the current generation.
					epoch = this.invalidationEpoch(key);
					publicationEpoch = this.publicationEpoch(key);
				}
			}
		}
		if (this.options.singleFlight !== false) {
			const flightKey = this.inFlightKey(key, getOptions, epoch, flightScope, publicationEpoch);
			const active = MAP_GET.call(this.inFlight, flightKey) as Promise<TValue> | undefined;
			if (active) return cloneFunctionCacheValue(await active);
			const pending = this.getAfterMemoryMiss(input, key, getOptions, epoch, bypassCache, publicationEpoch, runtime);
			MAP_SET.call(this.inFlight, flightKey, pending);
			try {
				return await pending;
			} finally {
				MAP_DELETE.call(this.inFlight, flightKey);
			}
		}
		return await this.getAfterMemoryMiss(input, key, getOptions, epoch, bypassCache, publicationEpoch, runtime);
	}

	private async getAfterMemoryMiss(
		input: TInput,
		key: string,
		getOptions: FunctionCacheGetOptions,
		expectedEpoch: number,
		bypassCache: boolean,
		expectedPublicationEpoch: number,
		runtime: FunctionCacheRuntime
	) {
		let expectedVersion: string | undefined;
		if (!bypassCache && !getOptions.refresh) {
			const cached = await this.cacheGet(key, runtime);
			expectedVersion = cached?.version;
			// Only a recovery performed by this read can advance its publication rights.
			// A concurrent set or invalidation owns its own, newer generation.
			if (cached?.recoveryEpoch !== undefined) {
				expectedEpoch = expectedPublicationEpoch = cached.recoveryEpoch;
			}
			if (cached?.hit !== undefined && this.invalidationEpochUnchanged(key, expectedEpoch)) {
				this.stats.cacheHits++;
				if (this.publicationEpochUnchanged(key, expectedPublicationEpoch)) this.memorySet(key, cached.hit.stored, runtime);
				return cached.hit.value;
			}
		} else if (!bypassCache && this.options.consistency === 'distributed') {
			expectedVersion = await this.refreshCacheVersion(key, runtime);
		}
		this.stats.misses++;
		return await this.compute(input, key, expectedEpoch, expectedVersion, expectedPublicationEpoch, getOptions.refresh === true, runtime);
	}

	async peek(input: TInput) {
		input = snapshotFunctionCacheInput(input);
		if (this.transactionContext()?.isInTransaction()) return undefined;
		const capturedRuntime = this.captureRuntime();
		const key = await this.keyFor(input);
		const runtime = capturedRuntime();
		const epoch = this.invalidationEpoch(key);
		const publicationEpoch = this.publicationEpoch(key);
		const local = this.options.consistency === 'distributed'
			? { found: false as const, value: undefined }
			: this.memoryGet(key, runtime);
		if (local.found) {
			const value = await this.cacheHitValue(key, local.value, runtime);
			if (value !== undefined && this.invalidationEpochUnchanged(key, epoch)) return value;
			MAP_DELETE.call(this.memory, key);
		}
		const cached = await this.cacheGet(key, runtime);
		if (cached?.hit === undefined || !this.invalidationEpochUnchanged(key, epoch)) return undefined;
		if (this.publicationEpochUnchanged(key, publicationEpoch)) this.memorySet(key, cached.hit.stored, runtime);
		return cached.hit.value;
	}

	async set(input: TInput, value: TValue) {
		input = snapshotFunctionCacheInput(input);
		assertCacheableValue(value);
		const committedValue = cloneFunctionCacheValue(value);
		const capturedRuntime = this.captureRuntime();
		const key = await this.keyFor(input);
		const runtime = capturedRuntime();
		const transactionContext = runtime.transactionContext;
		if (transactionContext?.isInTransaction()) {
			assertContextTransactionWritable(transactionContext, 'set function cache entries');
			const deferredRuntime = this.deferredRuntime(transactionContext);
			await transactionContext.afterCommitInternal(async () => {
				const epoch = this.bumpInvalidationEpoch(key);
				MAP_DELETE.call(this.memory, key);
				await this.setResolvedKey(key, committedValue, epoch, deferredRuntime, { mode: 'authoritative' });
			});
			return value;
		}
		const epoch = this.bumpInvalidationEpoch(key);
		MAP_DELETE.call(this.memory, key);
		await this.setResolvedKey(key, committedValue, epoch, runtime, { mode: 'authoritative' });
		return value;
	}

	async invalidate(input: TInput) {
		input = snapshotFunctionCacheInput(input);
		const capturedRuntime = this.captureRuntime();
		const key = await this.keyFor(input);
		const runtime = capturedRuntime();
		const transactionContext = runtime.transactionContext;
		if (transactionContext?.isInTransaction()) {
			assertContextTransactionWritable(transactionContext, 'invalidate function cache entries');
			const deferredRuntime = this.deferredRuntime(transactionContext);
			await transactionContext.afterCommitInternal(async () => { await this.invalidateResolvedKey(key, deferredRuntime); });
			return;
		}
		await this.invalidateResolvedKey(key, runtime);
	}

	private async invalidateResolvedKey(key: string, runtime = this.currentRuntime()) {
		const { adapter, context } = runtime;
		this.distributedAdapter(adapter);
		this.bumpInvalidationEpoch(key);
		markPendingInvalidation(key);
		MAP_DELETE.call(this.memory, key);
		let deleted = false;
		try {
			if (context) {
				await context.runHooks('beforeCacheInvalidate', {
					id: key,
					operation: 'function-cache',
					meta: { prefix: this.options.prefix, key }
				});
			}
			if (adapter) {
				const distributed = this.distributedAdapter(adapter);
				if (distributed) await distributed.invalidateMany([key]);
				else await adapter.deleteMany([key]);
			}
			deleted = true;
		} catch (error) {
			if (adapter) markInvalidationFailure(adapter, key);
			throw error;
		} finally {
			if (!deleted) clearPendingInvalidation(key);
		}
		if (adapter) clearInvalidationFailure(adapter, key);
		const completedEpoch = this.bumpInvalidationEpoch(key);
		clearPendingInvalidation(key);
		if (context) {
			await context.runHooks('afterCacheInvalidate', {
				id: key,
				operation: 'function-cache',
				meta: { prefix: this.options.prefix, key }
			});
		}
		this.stats.invalidations++;
		return completedEpoch;
	}

	clearMemory() {
		MAP_CLEAR.call(this.memory);
		this.memorySweepIterator = undefined;
	}

	snapshotMemory(): Record<string, { value: TValue; expires?: number }> {
		const snapshot: Record<string, { value: TValue; expires?: number }> = {};
		for (const [key, entry] of MAP_ENTRIES.call(this.memory) as Iterable<[string, MemoryEntry<TValue>]>) {
			Object.defineProperty(snapshot, key, {
				value: { value: structuredClone(entry.value), expires: entry.expires },
				enumerable: true,
				configurable: true,
				writable: true
			});
		}
		return snapshot;
	}

	private async setResolvedKey(
		key: string,
		value: TValue,
		expectedEpoch?: number,
		runtime = this.currentRuntime(),
		intent: FunctionCacheWriteIntent = { mode: 'authoritative' }
	) {
		const { adapter, context, transactionContext } = runtime;
		this.distributedAdapter(adapter);
		let cacheValue: TValue;
		try {
			assertCacheableValue(value);
			cacheValue = cloneFunctionCacheValue(value);
			if (context) {
				const before = await context.runHooks('beforeCacheSet', {
					id: key,
					data: cacheValue,
					operation: 'function-cache',
					meta: { prefix: this.options.prefix, key }
				});
				cacheValue = sanitizeFunctionCacheValue(before.data as TValue, 'beforeCacheSet data') as TValue;
			}
			assertCacheableValue(cacheValue);
		} catch (error) {
			if (!transactionContext?.isInTransaction()) this.poisonFailedPreWriteSet(key, adapter);
			throw error;
		}
		if (transactionContext?.isInTransaction()) return value;
		const published = await serializeFunctionCacheWrite(key, async () => {
			if (!this.invalidationEpochUnchanged(key, expectedEpoch) ||
				(intent.mode === 'backfill' && !this.publicationEpochUnchanged(key, intent.expectedPublicationEpoch))) {
				if (intent.mode === 'backfill') this.diagnosticCounters.backfillEpochConflicts++;
				return false;
			}
			if (adapter) {
				try {
					const distributed = this.distributedAdapter(adapter);
					if (distributed) {
						if (intent.mode === 'authoritative') {
							await distributed.setMany([[key, cacheValue]], { ttl: this.options.ttl });
						} else {
							if (intent.expectedVersion === undefined) {
								this.diagnosticCounters.backfillMissingVersions++;
								return false;
							}
							const results = normalizeCacheVersionedSetResult(
								await distributed.setManyVersioned(
									[[key, cacheValue, intent.expectedVersion]],
									{ ttl: this.options.ttl }
								),
								1,
								`Function cache adapter "${adapter.kind}" setManyVersioned`
							);
							if (!results[0]) {
								this.diagnosticCounters.backfillVersionConflicts++;
								return false;
							}
						}
					} else {
						await adapter.setMany([[key, cacheValue]], { ttl: this.options.ttl });
					}
				} catch (error) {
					markInvalidationFailure(adapter, key);
					throw error;
				}
				if (!this.invalidationEpochUnchanged(key, expectedEpoch)) {
					try {
						const distributed = this.distributedAdapter(adapter);
						if (distributed) await distributed.invalidateMany([key]);
						else await adapter.deleteMany([key]);
					} catch (error) {
						markInvalidationFailure(adapter, key);
						throw error;
					}
					return false;
				}
				clearInvalidationFailure(adapter, key);
			}
			if (intent.mode === 'backfill' && !this.publicationEpochUnchanged(key, intent.expectedPublicationEpoch)) return false;
			// Fence reads and factories that started while this refresh was computing too.
			if (intent.mode === 'backfill' && intent.refresh) this.bumpPublicationEpoch(key);
			if (this.options.consistency !== 'distributed') this.memorySet(key, cacheValue, runtime);
			return true;
		});
		if (!published) return value;
		if (context) {
			try {
				await context.runHooks('afterCacheSet', {
					id: key,
					data: cloneFunctionCacheValue(cacheValue),
					operation: 'function-cache',
					meta: { prefix: this.options.prefix, key }
				});
			} catch (error) {
				await this.poisonCommittedSet(key, adapter, error);
				throw error;
			}
		}
		this.stats.sets++;
		return value;
	}

	private poisonFailedPreWriteSet(key: string, adapter: CacheAdapter | undefined) {
		this.bumpInvalidationEpoch(key);
		MAP_DELETE.call(this.memory, key);
		if (adapter) markInvalidationFailure(adapter, key);
	}

	private async poisonCommittedSet(key: string, adapter: CacheAdapter | undefined, cause: unknown) {
		this.bumpInvalidationEpoch(key);
		MAP_DELETE.call(this.memory, key);
		if (!adapter) return;
		try {
			const distributed = this.distributedAdapter(adapter);
			if (distributed) await distributed.invalidateMany([key]);
			else await adapter.deleteMany([key]);
			clearInvalidationFailure(adapter, key);
		} catch (error) {
			markInvalidationFailure(adapter, key);
			throw new AggregateError([cause, error], 'Function cache set hook failed and cleanup failed.');
		}
	}

	private async cacheGet(key: string, runtime: FunctionCacheRuntime): Promise<FunctionCachePersistentRead<TValue> | undefined> {
		const { adapter, context } = runtime;
		const distributed = this.distributedAdapter(adapter);
		if (!adapter) return undefined;
		if (hasPendingInvalidation(key)) return undefined;
		let recoveryEpoch: number | undefined;
		if (hasInvalidationFailure(adapter, key)) {
			if (!distributed) {
				this.diagnosticCounters.failedKeyBypasses++;
				return undefined;
			}
			this.diagnosticCounters.recoveryAttempts++;
			// A fresh fence must invalidate older fills before accepting a version
			// for recovery. Reading the poisoned value's version alone is unsafe.
			recoveryEpoch = await this.invalidateResolvedKey(key, runtime);
		}
		if (context) await this.beforeCacheGet(context, key);
		if (hasPendingInvalidation(key)) return undefined;
		let rawValues: unknown[];
		let version: string | undefined;
		if (distributed) {
			const snapshots = normalizeCacheVersionedValues(
				await distributed.getManyVersioned([key]),
				1,
				`Function cache adapter "${adapter.kind}" getManyVersioned`
			);
			rawValues = [snapshots[0].value];
			version = snapshots[0].version;
		} else {
			rawValues = sanitizeFunctionCacheGetMany(await adapter.getMany([key]), adapter.kind);
		}
		if (hasPendingInvalidation(key)) return undefined;
		const rawValue = rawValues[0] as TValue | undefined;
		const stored = sanitizeFunctionCacheValue(rawValue, `Function cache adapter "${adapter.kind}" getMany result[0]`);
		const value = context ? await this.afterCacheGet(context, key, cloneFunctionCacheValue(stored)) : stored;
		if (value === undefined) return { version, recoveryEpoch };
		return {
			hit: {
				stored: stored === undefined ? value : stored,
				value
			},
			version, recoveryEpoch
		};
	}

	private async refreshCacheVersion(key: string, runtime: FunctionCacheRuntime) {
		const { adapter } = runtime;
		const distributed = this.distributedAdapter(adapter);
		if (!adapter) return undefined;
		if (!distributed) return undefined;
		if (hasPendingInvalidation(key)) return undefined;
		if (hasInvalidationFailure(adapter, key)) this.diagnosticCounters.recoveryAttempts++;
		await serializeFunctionCacheWrite(key, async () => {
			try {
				await distributed.invalidateMany([key]);
				clearInvalidationFailure(adapter, key);
			} catch (error) {
				markInvalidationFailure(adapter, key);
				throw error;
			}
		});
		if (hasPendingInvalidation(key) || hasInvalidationFailure(adapter, key)) return undefined;
		const snapshots = normalizeCacheVersionedValues(
			await distributed.getManyVersioned([key]),
			1,
			`Function cache adapter "${adapter.kind}" getManyVersioned`
		);
		if (hasPendingInvalidation(key) || hasInvalidationFailure(adapter, key)) return undefined;
		return snapshots[0].version;
	}

	private async cacheHitValue(key: string, value: TValue | undefined, runtime: FunctionCacheRuntime) {
		const { context } = runtime;
		if (!context) return value;
		await this.beforeCacheGet(context, key);
		return await this.afterCacheGet(context, key, value);
	}

	private async beforeCacheGet(context: ActiveContext, key: string) {
		await context.runHooks('beforeCacheGet', {
			id: key,
			operation: 'function-cache',
			meta: { prefix: this.options.prefix, key }
		});
	}

	private async afterCacheGet(context: ActiveContext, key: string, value: TValue | undefined) {
		const after = await context.runHooks('afterCacheGet', {
			id: key,
			result: value,
			operation: 'function-cache',
			meta: { prefix: this.options.prefix, key }
		});
		const result = after.result as TValue | undefined;
		return sanitizeFunctionCacheValue(result, 'afterCacheGet result');
	}

	private async compute(
		input: TInput, key: string, expectedEpoch: number, expectedVersion: string | undefined,
		expectedPublicationEpoch: number, refresh: boolean, runtime: FunctionCacheRuntime
	) {
		const value = await this.options.factory(input);
		await this.setResolvedKey(key, value, expectedEpoch, runtime, {
			mode: 'backfill',
			expectedVersion,
			expectedPublicationEpoch,
			refresh
		});
		return value;
	}

	private async refreshInBackground(input: TInput, key: string, expectedEpoch: number, runtime: FunctionCacheRuntime) {
		const publicationEpoch = this.publicationEpoch(key);
		const flightKey = this.inFlightKey(key, { refresh: true }, expectedEpoch, this.inFlightScope(runtime), publicationEpoch);
		if (MAP_HAS.call(this.inFlight, flightKey)) return;
		const pending = this.compute(input, key, expectedEpoch, undefined, publicationEpoch, true, runtime);
		MAP_SET.call(this.inFlight, flightKey, pending);
		try {
			await pending;
		} catch {
			// stale-while-revalidate deliberately keeps the stale value on refresh failure
		} finally {
			MAP_DELETE.call(this.inFlight, flightKey);
		}
	}

	private inFlightKey(key: string, options: FunctionCacheGetOptions, epoch: number, scope: string, publicationEpoch: number) {
		return `${scope}\0${options.refresh ? 'refresh' : 'normal'}\0${epoch}\0${options.refresh ? '' : publicationEpoch}\0${key}`;
	}

	private invalidationEpoch(key: string) {
		return (MAP_GET.call(functionCacheInvalidationEpochs, key) as FunctionCacheEpochs | undefined)?.invalidation ?? functionCacheDefaultInvalidationEpoch;
	}

	private publicationEpoch(key: string) {
		return (MAP_GET.call(functionCacheInvalidationEpochs, key) as FunctionCacheEpochs | undefined)?.publication ?? functionCacheDefaultInvalidationEpoch;
	}

	private bumpPublicationEpoch(key: string) {
		const epoch = this.publicationEpoch(key) + 1;
		this.setEpochs(key, { invalidation: this.invalidationEpoch(key), publication: epoch });
		return epoch;
	}

	private publicationEpochUnchanged(key: string, expectedEpoch: number | undefined) {
		return expectedEpoch === undefined || this.publicationEpoch(key) === expectedEpoch;
	}

	private bumpInvalidationEpoch(key: string) {
		const epoch = Math.max(this.invalidationEpoch(key), this.publicationEpoch(key)) + 1;
		this.setEpochs(key, { invalidation: epoch, publication: epoch });
		return epoch;
	}

	private setEpochs(key: string, epochs: FunctionCacheEpochs) {
		if (MAP_HAS.call(functionCacheInvalidationEpochs, key)) MAP_DELETE.call(functionCacheInvalidationEpochs, key);
		MAP_SET.call(functionCacheInvalidationEpochs, key, epochs);
		pruneFunctionCacheInvalidationEpochs();
	}

	private invalidationEpochUnchanged(key: string, expectedEpoch: number | undefined) {
		return expectedEpoch === undefined || this.invalidationEpoch(key) === expectedEpoch;
	}

	private memoryGet(key: string, runtime: FunctionCacheRuntime, options: { allowStale?: boolean } = {}): { found: boolean; stale: boolean; value?: TValue } {
		this.sweepMemory();
		const entry = MAP_GET.call(this.memory, key) as MemoryEntry<TValue> | undefined;
		if (!entry) return { found: false, stale: false };
		if (entry.runtimeScope !== this.runtimeScope(runtime)) return { found: false, stale: false };
		if (entry.epoch !== this.invalidationEpoch(key) || entry.publicationEpoch !== this.publicationEpoch(key)) {
			MAP_DELETE.call(this.memory, key);
			return { found: false, stale: false };
		}
		if (entry.expires !== undefined && entry.expires <= Date.now()) {
			if (entry.staleUntil !== undefined && entry.staleUntil > Date.now()) {
				if (!options.allowStale) return { found: false, stale: false };
				return { found: true, stale: true, value: cloneFunctionCacheValue(entry.value) };
			}
			MAP_DELETE.call(this.memory, key);
			return { found: false, stale: false };
		}
		return { found: true, stale: false, value: cloneFunctionCacheValue(entry.value) };
	}

	private sweepMemory() {
		const now = Date.now();
		this.memorySweepIterator ??= MAP_ENTRIES.call(this.memory) as IterableIterator<[string, MemoryEntry<TValue>]>;
		for (let count = 0; count < (this.options.memory === false ? 0 : this.options.memory?.sweepSize ?? 16); count++) {
			const next = this.memorySweepIterator.next();
			if (next.done) { this.memorySweepIterator = undefined; break; }
			const [key, entry] = next.value;
			const expiry = entry.staleUntil ?? entry.expires;
			// Mirror memoryGet(): entries fenced by an invalidation or publication epoch
			// are unreadable by every runtime scope, so they can be released as well.
			if (
				entry.epoch !== this.invalidationEpoch(key) ||
				entry.publicationEpoch !== this.publicationEpoch(key) ||
				(expiry !== undefined && expiry <= now)
			) MAP_DELETE.call(this.memory, key);
		}
	}

	private memorySet(key: string, value: TValue, runtime: FunctionCacheRuntime) {
		if (this.options.memory === false || this.options.consistency === 'distributed') return;
		assertCacheableValue(value);
		this.sweepMemory();
		const ttl = this.options.memory?.ttl ?? this.options.ttl;
		const expires = ttl === undefined ? undefined : Date.now() + ttl * 1000;
		const staleUntil =
			expires && this.options.staleWhileRevalidate
				? expires + this.options.staleWhileRevalidate * 1000
				: undefined;
		MAP_SET.call(this.memory, key, {
			value: cloneFunctionCacheValue(value), expires, staleUntil,
			epoch: this.invalidationEpoch(key), publicationEpoch: this.publicationEpoch(key),
			runtimeScope: this.runtimeScope(runtime)
		});
		const maxEntries = this.options.memory?.maxEntries;
		if (maxEntries && MAP_SIZE.call(this.memory) > maxEntries) {
			const first = MAP_KEYS.call(this.memory).next().value;
			if (first) MAP_DELETE.call(this.memory, first);
		}
	}

	private captureRuntime(): () => FunctionCacheRuntime {
		// Resolve eagerly, but preserve key-validation errors ahead of a missing
		// context/adapter error, as before runtime capture was introduced.
		try {
			const runtime = this.currentRuntime();
			return () => runtime;
		} catch (error) {
			return () => { throw error; };
		}
	}

	private currentRuntime(): FunctionCacheRuntime {
		const transactionContext = this.transactionContext();
		return {
			adapter: this.adapter(transactionContext),
			context: this.hookContext(transactionContext),
			transactionContext
		};
	}

	private deferredRuntime(transactionContext: ActiveContext): FunctionCacheRuntime {
		const root = transactionContext.rootContext();
		return {
			adapter: this.deferredAdapter(transactionContext),
			context: this.hookContext(root)
		};
	}

	private deferredAdapter(transactionContext: ActiveContext) {
		const cache = this.options.cache;
		if (cache === false) return undefined;
		if (cache && typeof cache !== 'string') return cache;
		return transactionContext.cacheForDeferredTask(cache ?? contextDefaultCacheName(transactionContext));
	}

	private adapter(context?: ActiveContext) {
		const cache = this.options.cache;
		if (cache === false) return undefined;
		if (cache && typeof cache !== 'string') return cache;
		const activeContext = context ?? this.context();
		return activeContext.cache(cache ?? contextDefaultCacheName(activeContext));
	}

	private distributedAdapter(adapter: CacheAdapter | undefined) {
		if (this.options.consistency !== 'distributed') return undefined;
		if (!adapter) {
			throw new ActiveTsConfigurationError('Distributed function cache consistency requires a cache adapter.');
		}
		if (!cacheSupportsVersioning(adapter)) {
			throw new ActiveTsConfigurationError(
				`Function cache adapter "${adapter.kind}" does not support versioned reads, conditional writes, and atomic invalidation.`
			);
		}
		return adapter;
	}

	private hookContext(context?: ActiveContext) {
		if (this.options.context) return context ?? this.context();
		if (
			this.options.cache === false ||
			(this.options.cache && typeof this.options.cache !== 'string')
		) return undefined;
		return context ?? this.context();
	}

	private runtimeScope(runtime: FunctionCacheRuntime) {
		// Direct standalone caches retain their adapter identity; unrelated default
		// contexts do not change their storage or hooks. Context-backed caches bind
		// local state to the root context, including deferred transaction writes.
		const source = runtime.context?.rootContext() ?? (runtime.adapter ? cacheFailureSource(runtime.adapter) : undefined);
		if (!source) return 0;
		let scope = WEAKMAP_GET.call(functionCacheRuntimeScopes, source) as number | undefined;
		if (scope === undefined) {
			scope = ++nextFunctionCacheRuntimeScope;
			WEAKMAP_SET.call(functionCacheRuntimeScopes, source, scope);
		}
		return scope;
	}

	private inFlightScope(runtime: FunctionCacheRuntime) {
		const context = runtime.transactionContext;
		if (!context?.isInTransaction()) return `root:${this.runtimeScope(runtime)}`;
		return `tx:${functionCacheTransactionScope(context)}`;
	}

	private transactionContext() {
		try {
			return this.context();
		} catch (error) {
			if (
				error instanceof ActiveTsConfigurationError &&
				error.message === 'No default active-ts context is configured.'
			) {
				return currentTransactionContext();
			}
			throw error;
		}
	}

	private context() {
		if (this.options.context) return this.options.context.transactionScopedContext('use function cache context');
		try {
			return getDefaultContext().transactionScopedContext('use function cache context');
		} catch (error) {
			if (
				error instanceof ActiveTsConfigurationError &&
				error.message === 'No default active-ts context is configured.'
			) {
				const transactionContext = currentTransactionContext();
				if (transactionContext) return transactionContext.transactionScopedContext('use function cache context');
			}
			throw error;
		}
	}

	private async keyFor(input: TInput) {
		const raw = this.options.key ? await this.options.key(input) : stableInputKey(input);
		if (typeof raw !== 'string') throw new ActiveTsValidationError('Function cache key resolver must return a string.');
		const namespace =
			typeof this.options.namespace === 'function'
				? validateNamespace(await this.options.namespace(input))
				: this.options.namespace;
		const hash = createHash('sha256').update(assertWellFormedUnicode(raw, 'Function cache key')).digest('base64url');
		const key = namespace === undefined ? `${this.options.prefix}:${hash}` : `${this.options.prefix}:${namespace}:${hash}`;
		return assertSafeCacheKey(key, 'function cache key');
	}
}

// Keep pending writes transient and ordered across cache instances sharing a key.
// Hooks run outside this queue so they can call cache APIs without holding it.
async function serializeFunctionCacheWrite<T>(key: string, write: () => Promise<T>): Promise<T> {
	const previous = MAP_GET.call(functionCachePendingWrites, key) as Promise<void> | undefined;
	let release!: () => void;
	const pending = new Promise<void>(resolve => { release = resolve; });
	MAP_SET.call(functionCachePendingWrites, key, pending);
	if (previous) await previous;
	try {
		return await write();
	} finally {
		release();
		if (MAP_GET.call(functionCachePendingWrites, key) === pending) MAP_DELETE.call(functionCachePendingWrites, key);
	}
}

function validateNamespace(namespace: unknown) {
	if (typeof namespace !== 'string') throw new ActiveTsValidationError('Function cache namespace resolver must return a string.');
	return assertSafeSchemaIdentifier(namespace, 'function cache namespace');
}

function assertSafeMaxEntries(maxEntries: number | undefined, context = 'function cache memory maxEntries') {
	if (maxEntries === undefined) return;
	if (!Number.isSafeInteger(maxEntries) || maxEntries <= 0) {
		throw new ActiveTsValidationError(`${context} must be a positive safe integer.`);
	}
}

function normalizeFunctionCacheOptions(value: unknown): FunctionCacheOptions<unknown, unknown> {
	if (!value || typeof value !== 'object' || Array.isArray(value)) {
		throw new ActiveTsValidationError('function cache options must be a plain object.');
	}
	const prototype = Object.getPrototypeOf(value);
	if (prototype !== Object.prototype && prototype !== null) {
		throw new ActiveTsValidationError('function cache options must be a plain object.');
	}
	const options = value as Record<string, unknown>;
	assertNoSymbolOptions(options, 'function cache options');
	assertKnownFunctionCacheOptionKeys(options, FUNCTION_CACHE_OPTION_KEYS, 'function cache options');
	const prefix = ownOptionValue(options, 'prefix', 'function cache options');
	const factory = ownOptionValue(options, 'factory', 'function cache options');
	const key = ownOptionValue(options, 'key', 'function cache options');
	const namespace = ownOptionValue(options, 'namespace', 'function cache options');
	const memory = ownOptionValue(options, 'memory', 'function cache options');
	const singleFlight = ownOptionValue(options, 'singleFlight', 'function cache options');
	const context = ownOptionValue(options, 'context', 'function cache options');
	const cache = ownOptionValue(options, 'cache', 'function cache options');
	const ttl = ownOptionValue(options, 'ttl', 'function cache options');
	const staleWhileRevalidate = ownOptionValue(options, 'staleWhileRevalidate', 'function cache options');
	const consistency = ownOptionValue(options, 'consistency', 'function cache options');
	if (typeof factory !== 'function') {
		throw new ActiveTsValidationError('function cache factory must be a function.');
	}
	if (key !== undefined && typeof key !== 'function') {
		throw new ActiveTsValidationError('function cache key resolver must be a function.');
	}
	if (
		namespace !== undefined &&
		typeof namespace !== 'string' &&
		typeof namespace !== 'function'
	) {
		throw new ActiveTsValidationError('function cache namespace must be a string or function.');
	}
	let normalizedMemory: FunctionCacheOptions<unknown, unknown>['memory'] = memory as any;
	if (memory !== undefined && memory !== false) {
		if (!memory || typeof memory !== 'object' || Array.isArray(memory)) {
			throw new ActiveTsValidationError('function cache memory options must be false or a plain object.');
		}
		const memoryPrototype = Object.getPrototypeOf(memory);
		if (memoryPrototype !== Object.prototype && memoryPrototype !== null) {
			throw new ActiveTsValidationError('function cache memory options must be false or a plain object.');
		}
		const memoryOptions = memory as Record<string, unknown>;
		assertNoSymbolOptions(memoryOptions, 'function cache memory options');
		assertKnownFunctionCacheOptionKeys(memoryOptions, FUNCTION_CACHE_MEMORY_OPTION_KEYS, 'function cache memory options');
		normalizedMemory = {
			ttl: ownOptionValue(memoryOptions, 'ttl', 'function cache memory options') as number | undefined,
			maxEntries: ownOptionValue(memoryOptions, 'maxEntries', 'function cache memory options') as number | undefined,
			sweepSize: ownOptionValue(memoryOptions, 'sweepSize', 'function cache memory options') as number | undefined
		};
	}
	if (singleFlight !== undefined && typeof singleFlight !== 'boolean') {
		throw new ActiveTsValidationError('function cache singleFlight option must be a boolean.');
	}
	if (context !== undefined && !(context instanceof ActiveContext)) {
		throw new ActiveTsValidationError('function cache context must be an ActiveContext.');
	}
	if (typeof cache === 'string') {
		assertSafeSchemaIdentifier(cache, 'function cache adapter name');
	}
	if (consistency !== undefined && consistency !== 'local' && consistency !== 'distributed') {
		throw new ActiveTsValidationError('function cache consistency must be "local" or "distributed".');
	}
	if (consistency === 'distributed' && memory !== undefined && memory !== false) {
		throw new ActiveTsValidationError('distributed function caches cannot enable process-local memory entries.');
	}
	if (consistency === 'distributed' && staleWhileRevalidate !== undefined) {
		throw new ActiveTsValidationError('distributed function caches cannot use staleWhileRevalidate.');
	}
	const normalizedCache = normalizeFunctionCacheAdapterOption(cache);
	return {
		prefix: prefix as string,
		factory: factory as FunctionCacheOptions<unknown, unknown>['factory'],
		key: key as FunctionCacheOptions<unknown, unknown>['key'],
		namespace: namespace as FunctionCacheOptions<unknown, unknown>['namespace'],
		context: context as ActiveContext | undefined,
		cache: normalizedCache as FunctionCacheOptions<unknown, unknown>['cache'],
		ttl: ttl as number | undefined,
		memory: normalizedMemory,
		singleFlight: singleFlight as boolean | undefined,
		staleWhileRevalidate: staleWhileRevalidate as number | undefined,
		consistency: consistency as 'local' | 'distributed' | undefined
	};
}

function normalizeFunctionCacheGetOptions(value: unknown): FunctionCacheGetOptions {
	if (value === undefined) return {};
	if (!value || typeof value !== 'object' || Array.isArray(value)) {
		throw new ActiveTsValidationError('function cache get options must be a plain object.');
	}
	const prototype = Object.getPrototypeOf(value);
	if (prototype !== Object.prototype && prototype !== null) {
		throw new ActiveTsValidationError('function cache get options must be a plain object.');
	}
	const options = value as Record<string, unknown>;
	assertNoSymbolOptions(options, 'function cache get options');
	assertKnownFunctionCacheOptionKeys(options, FUNCTION_CACHE_GET_OPTION_KEYS, 'function cache get options');
	const refresh = ownOptionValue(options, 'refresh', 'function cache get options');
	if (refresh !== undefined && typeof refresh !== 'boolean') {
		throw new ActiveTsValidationError('function cache get refresh option must be a boolean.');
	}
	return { refresh };
}

function assertNoSymbolOptions(record: Record<string, unknown>, context: string) {
	if (Object.getOwnPropertySymbols(record).length) {
		throw new ActiveTsValidationError(`${context} cannot contain symbol fields.`);
	}
}

function assertKnownFunctionCacheOptionKeys(record: Record<string, unknown>, allowed: readonly string[], context: string) {
	for (const property of Object.getOwnPropertyNames(record)) {
		if (!isKnownFunctionCacheOptionKey(property, allowed)) {
			throw new ActiveTsValidationError(`${context} contains unknown option "${property}".`);
		}
	}
}

function isKnownFunctionCacheOptionKey(property: string, allowed: readonly string[]) {
	for (let index = 0; index < allowed.length; index++) {
		if (allowed[index] === property) return true;
	}
	return false;
}

function ownOptionValue(record: Record<string, unknown>, key: string, context: string) {
	if (!Object.prototype.hasOwnProperty.call(record, key)) return undefined;
	const descriptor = Object.getOwnPropertyDescriptor(record, key);
	if (!descriptor || !('value' in descriptor)) {
		throw new ActiveTsValidationError(`${context} "${key}" must be a data property.`);
	}
	if (!descriptor.enumerable) {
		throw new ActiveTsValidationError(`${context} "${key}" must be enumerable.`);
	}
	return descriptor.value;
}

function normalizeFunctionCacheAdapterOption(cache: unknown) {
	if (cache === undefined || cache === false || typeof cache === 'string') return cache;
	if (!cache || typeof cache !== 'object' || Array.isArray(cache)) {
		throw new ActiveTsValidationError('function cache adapter must be false, a string name, or a cache adapter object.');
	}
	const kind = functionCacheAdapterMember(cache, 'kind');
	const getMany = functionCacheAdapterMember(cache, 'getMany');
	const setMany = functionCacheAdapterMember(cache, 'setMany');
	const deleteMany = functionCacheAdapterMember(cache, 'deleteMany');
	const getManyVersioned = functionCacheAdapterMember(cache, 'getManyVersioned');
	const setManyVersioned = functionCacheAdapterMember(cache, 'setManyVersioned');
	const invalidateMany = functionCacheAdapterMember(cache, 'invalidateMany');
	if (
		typeof kind !== 'string' ||
		!kind ||
		kind.includes('\0') ||
		typeof getMany !== 'function' ||
		typeof setMany !== 'function' ||
		typeof deleteMany !== 'function'
	) {
		throw new ActiveTsValidationError('function cache adapter object must provide kind, getMany, setMany, and deleteMany.');
	}
	const normalized: CacheAdapter = {
		kind,
		getMany: getMany.bind(cache),
		setMany: setMany.bind(cache),
		deleteMany: deleteMany.bind(cache)
	};
	if (getManyVersioned !== undefined) normalized.getManyVersioned = bindFunctionCacheAdapterMethod(cache, getManyVersioned, 'getManyVersioned');
	if (setManyVersioned !== undefined) normalized.setManyVersioned = bindFunctionCacheAdapterMethod(cache, setManyVersioned, 'setManyVersioned');
	if (invalidateMany !== undefined) normalized.invalidateMany = bindFunctionCacheAdapterMethod(cache, invalidateMany, 'invalidateMany');
	assertCompleteCacheVersioning(normalized, 'function cache adapter object');
	return markCacheAdapterSource(Object.freeze(normalized), cache);
}

function bindFunctionCacheAdapterMethod(adapter: object, value: unknown, property: string) {
	if (typeof value !== 'function') {
		throw new ActiveTsValidationError(`function cache adapter object "${property}" must be a function.`);
	}
	return value.bind(adapter);
}

function cacheFailureSource(adapter: CacheAdapter) {
	return cacheAdapterSource(adapter);
}

function hasInvalidationFailure(adapter: CacheAdapter, key: string) {
	return functionCacheInvalidationFailures.has(cacheFailureSource(adapter), key);
}

function markInvalidationFailure(adapter: CacheAdapter, key: string) {
	functionCacheInvalidationFailures.mark(cacheFailureSource(adapter), key);
}

function clearInvalidationFailure(adapter: CacheAdapter, key: string) {
	functionCacheInvalidationFailures.clear(cacheFailureSource(adapter), key);
}

function markPendingInvalidation(key: string) {
	const count = (MAP_GET.call(functionCachePendingInvalidations, key) as number | undefined) ?? 0;
	MAP_SET.call(functionCachePendingInvalidations, key, count + 1);
}

function clearPendingInvalidation(key: string) {
	const count = (MAP_GET.call(functionCachePendingInvalidations, key) as number | undefined) ?? 0;
	if (count <= 1) {
		MAP_DELETE.call(functionCachePendingInvalidations, key);
		return;
	}
	MAP_SET.call(functionCachePendingInvalidations, key, count - 1);
}

function hasPendingInvalidation(key: string) {
	return MAP_HAS.call(functionCachePendingInvalidations, key);
}

function functionCacheTransactionScope(context: ActiveContext) {
	let scope = WEAKMAP_GET.call(functionCacheTransactionScopes, context) as number | undefined;
	if (scope === undefined) {
		scope = ++nextFunctionCacheTransactionScope;
		WEAKMAP_SET.call(functionCacheTransactionScopes, context, scope);
	}
	return scope;
}

function functionCacheAdapterMember(adapter: object, property: string) {
	let current: object | null = adapter;
	while (current && current !== Object.prototype) {
		if (Object.prototype.hasOwnProperty.call(current, property)) {
			const descriptor = Object.getOwnPropertyDescriptor(current, property);
			if (!descriptor || !('value' in descriptor)) {
				throw new ActiveTsValidationError(`function cache adapter object "${property}" must be a data property.`);
			}
			if (current === adapter && !descriptor.enumerable) {
				throw new ActiveTsValidationError(`function cache adapter object "${property}" must be enumerable.`);
			}
			return descriptor.value;
		}
		current = Object.getPrototypeOf(current);
	}
	return undefined;
}

function cloneFunctionCacheValue<TValue>(value: TValue): TValue {
	return value === undefined ? value : structuredClone(value);
}

function sanitizeFunctionCacheGetMany(value: unknown, adapter: string): unknown[] {
	if (!Array.isArray(value) || value.length !== 1) {
		throw new ActiveTsValidationError(`Function cache adapter "${adapter}" getMany result must be an array with 1 entries.`);
	}
	return snapshotArrayInput(value, `Function cache adapter "${adapter}" getMany result`);
}

function sanitizeFunctionCacheValue<TValue>(value: TValue | undefined, context: string): TValue | undefined {
	if (value === undefined) return undefined;
	try {
		assertCacheableValue(value);
		return cloneFunctionCacheValue(value);
	} catch (error) {
		if (error instanceof ActiveTsValidationError) {
			throw new ActiveTsValidationError(`${context}: ${error.message}`);
		}
		throw error;
	}
}

export function createFunctionCache<TInput, TValue>(options: FunctionCacheOptions<TInput, TValue>) {
	return new ActiveFunctionCache(options);
}

export function getFunctionCacheDiagnostics() {
	return {
		invalidationEpochs: MAP_SIZE.call(functionCacheInvalidationEpochs),
		invalidationEpochLimit: FUNCTION_CACHE_INVALIDATION_EPOCH_LIMIT,
		pendingInvalidationKeys: MAP_SIZE.call(functionCachePendingInvalidations)
	};
}

function pruneFunctionCacheInvalidationEpochs() {
	while (MAP_SIZE.call(functionCacheInvalidationEpochs) > FUNCTION_CACHE_INVALIDATION_EPOCH_LIMIT) {
		const next = (MAP_KEYS.call(functionCacheInvalidationEpochs) as IterableIterator<string>).next();
		if (next.done) return;
		const key = next.value;
		const epochs = MAP_GET.call(functionCacheInvalidationEpochs, key) as FunctionCacheEpochs;
		const epoch = Math.max(epochs.invalidation, epochs.publication);
		MAP_DELETE.call(functionCacheInvalidationEpochs, key);
		functionCacheDefaultInvalidationEpoch = Math.max(functionCacheDefaultInvalidationEpoch, epoch + 1);
	}
}

function stableInputKey(input: unknown) {
	return stableStringify(input, new WeakSet());
}

function snapshotFunctionCacheInput<T>(input: T, seen = new WeakMap<object, unknown>()): T {
	if (input === null || typeof input !== 'object') return input;
	const existing = WEAKMAP_GET.call(seen, input);
	if (existing !== undefined) return existing as T;
	const prototype = Object.getPrototypeOf(input);
	// Custom key resolvers can accept opaque objects. Their identity/prototype is
	// caller-owned; plain data nested beside them is still copied below.
	if (!Array.isArray(input) && !(input instanceof Date) && prototype !== Object.prototype && prototype !== null) return input;
	const copy: any = input instanceof Date
		? new Date(DATE_GET_TIME.call(input))
		: Array.isArray(input) ? [] : Object.create(prototype);
	WEAKMAP_SET.call(seen, input, copy);
	for (const key of Reflect.ownKeys(input)) {
		const descriptor = Object.getOwnPropertyDescriptor(input, key)!;
		if ('value' in descriptor) descriptor.value = snapshotFunctionCacheInput(descriptor.value, seen);
		// Copy descriptors without invoking accessors. Default-key validation will
		// reject unsupported properties with the same diagnostics as before.
		Object.defineProperty(copy, key, descriptor);
	}
	return copy;
}

function stableStringify(input: unknown, seen: WeakSet<object>): string {
	if (input === null) return 'null';
	if (typeof input === 'string') return `string:${stableStringComponent(input)}`;
	if (typeof input === 'number') {
		if (!Number.isFinite(input)) throw new ActiveTsValidationError('Function cache default keys only support JSON-like inputs.');
		if (Object.is(input, -0)) return 'number:-0';
		return `number:${String(input)}`;
	}
	if (typeof input === 'boolean') return `boolean:${String(input)}`;
	if (typeof input === 'bigint') return `bigint:${input.toString()}`;
	if (input === undefined || typeof input === 'symbol' || typeof input === 'function') {
		throw new ActiveTsValidationError('Function cache default keys only support JSON-like inputs.');
	}
	if (input instanceof Date) {
		let timestamp: number;
		try {
			timestamp = DATE_GET_TIME.call(input);
		} catch {
			throw new ActiveTsValidationError('Function cache default keys only support JSON-like inputs.');
		}
		if (!Number.isFinite(timestamp)) throw new ActiveTsValidationError('Function cache default keys only support JSON-like inputs.');
		if (Object.getOwnPropertyNames(input).length || Object.getOwnPropertySymbols(input).length) {
			throw new ActiveTsValidationError('Function cache default keys only support JSON-like inputs.');
		}
		return `date:${DATE_TO_ISO_STRING.call(input)}`;
	}
	if (Array.isArray(input)) {
		if (WEAKSET_HAS.call(seen, input)) throw new ActiveTsValidationError('Cannot create a stable cache key for circular input.');
		WEAKSET_ADD.call(seen, input);
		try {
			if (Object.getOwnPropertySymbols(input).length) {
				throw new ActiveTsValidationError('Function cache default keys only support JSON-like inputs.');
			}
			for (const property of Object.getOwnPropertyNames(input)) {
				if (property === 'length') continue;
				if (!isArrayIndexProperty(property, input.length)) {
					throw new ActiveTsValidationError('Function cache default keys only support JSON-like inputs.');
				}
				stableInputPropertyValue(input, property);
			}
			let values = '';
			for (let index = 0; index < input.length; index++) {
				if (!Object.prototype.hasOwnProperty.call(input, index))
					throw new ActiveTsValidationError('Function cache default keys only support JSON-like inputs.');
				if (index > 0) values += ',';
				values += stableStringify(stableInputPropertyValue(input, String(index)), seen);
			}
			return `array:[${values}]`;
		} finally {
			WEAKSET_DELETE.call(seen, input);
		}
	}
	if (typeof input === 'object') {
		const prototype = Object.getPrototypeOf(input);
		if (prototype !== Object.prototype && prototype !== null) {
			throw new ActiveTsValidationError('Function cache default keys only support JSON-like inputs.');
		}
		if (Object.getOwnPropertySymbols(input).length) {
			throw new ActiveTsValidationError('Function cache default keys only support JSON-like inputs.');
		}
		if (WEAKSET_HAS.call(seen, input)) throw new ActiveTsValidationError('Cannot create a stable cache key for circular input.');
		WEAKSET_ADD.call(seen, input);
		try {
			const keys = sortedStableInputPropertyNames(input);
			let entries = '';
			for (let index = 0; index < keys.length; index++) {
				const key = keys[index]!;
				if (index > 0) entries += ',';
				const value = stableStringify(stableInputPropertyValue(input, key), seen);
				entries += `${stableStringComponent(key)}:${value}`;
			}
			return `object:{${entries}}`;
		} finally {
			WEAKSET_DELETE.call(seen, input);
		}
	}
	throw new ActiveTsValidationError('Function cache default keys only support JSON-like inputs.');
}

function stableStringComponent(value: string) {
	return `${value.length}:${value}`;
}

function sortedStableInputPropertyNames(input: object) {
	const names = Object.getOwnPropertyNames(input);
	const sorted: string[] = [];
	for (let index = 0; index < names.length; index++) {
		insertSortedString(sorted, names[index]!);
	}
	return sorted;
}

function insertSortedString(values: string[], value: string) {
	let index = 0;
	while (index < values.length && values[index]! < value) index++;
	for (let move = values.length; move > index; move--) values[move] = values[move - 1]!;
	values[index] = value;
}

function stableInputPropertyValue(input: object, key: string) {
	const descriptor = Object.getOwnPropertyDescriptor(input, key);
	if (!descriptor || !('value' in descriptor)) {
		throw new ActiveTsValidationError('Function cache default keys only support JSON-like inputs.');
	}
	if (!descriptor.enumerable) {
		throw new ActiveTsValidationError('Function cache default keys only support JSON-like inputs.');
	}
	return descriptor.value;
}

function isArrayIndexProperty(property: string, length: number) {
	if (!/^(0|[1-9]\d*)$/.test(property)) return false;
	const index = Number(property);
	return Number.isSafeInteger(index) && index >= 0 && index < length;
}
