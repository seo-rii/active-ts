import { normalizeCacheKeys as snapshotCacheKeys, normalizeCacheEntries as snapshotCacheEntries, normalizeCacheWriteOptions as snapshotCacheWriteOptions } from '../../core/cache-input.js';
import { randomBytes } from 'node:crypto';
import { assertWellFormedUnicode } from '../../core/unicode.js';
import { optionalImport } from '../../core/optional-import.js';
import { createAdapterCloser } from '../../core/adapter-lifecycle.js';
import { assertCacheableValue, assertSafeCacheKey, assertSafeTtl, defineDataProperty } from '../../core/safe-keys.js';
import { ActiveTsValidationError } from '../../core/errors.js';
import type { CacheAdapter, CacheCodec, CacheWriteOptions } from '../../core/types.js';
import {
	normalizeCacheVersion,
	normalizeCacheVersionedEntries
} from '../../core/cache-versioning.js';
import { snapshotArrayInput } from '../../core/array-input.js';
import { SET_ADD, SET_HAS, WEAKSET_ADD, WEAKSET_DELETE, WEAKSET_HAS } from '../../core/collection-intrinsics.js';
import { JSON_PARSE, JSON_STRINGIFY } from '../../core/json-intrinsics.js';

export type RedisValkeyOptions = {
	client?: any;
	url?: string;
	prefix?: string;
	codec?: CacheCodec<string | Buffer>;
	/** Maximum encoded payload bytes per entry, checked before writes and decoding. */
	maxPayloadBytes?: number;
	/** Maximum simultaneous per-key Redis script calls (default: 16). */
	maxConcurrency?: number;
	/** Optional maximum simultaneous decodes per read batch. */
	maxDecodeConcurrency?: number;
};
const REDIS_VALKEY_OPTION_KEYS = ['client', 'url', 'prefix', 'codec', 'maxPayloadBytes', 'maxConcurrency', 'maxDecodeConcurrency'] as const;
const UTF8_BYTE_LENGTH = Buffer.byteLength;
const TYPED_ARRAY_BYTE_LENGTH = Object.getOwnPropertyDescriptor(
	Object.getPrototypeOf(Uint8Array.prototype), 'byteLength'
)!.get!;
// Missing-value revisions are fences, not durable data. CAS always rejects a missing
// revision, so expiry can only cause a safe retry with a newly generated token.
const VERSION_TOMBSTONE_TTL_SECONDS = 24 * 60 * 60;
const VERSIONED_GET_SCRIPT = `
local value = redis.call('GET', KEYS[1])
local valueTtl = -2
if value then
  valueTtl = redis.call('PTTL', KEYS[1])
  if valueTtl <= -2 then
    value = false
  end
end
local version = redis.call('GET', KEYS[2])
if not version then
  version = ARGV[1]
  if value then
    if valueTtl > 0 then
      redis.call('SET', KEYS[2], version, 'PX', valueTtl)
    elseif valueTtl == 0 then
      redis.call('SET', KEYS[2], version, 'PX', 1)
    else
      redis.call('SET', KEYS[2], version)
    end
  else
    redis.call('SET', KEYS[2], version, 'EX', ARGV[2])
  end
elseif value then
  if valueTtl > 0 then
    redis.call('PEXPIRE', KEYS[2], valueTtl)
  elseif valueTtl == 0 then
    redis.call('PEXPIRE', KEYS[2], 1)
  else
    redis.call('PERSIST', KEYS[2])
  end
elseif redis.call('TTL', KEYS[2]) < 0 then
  redis.call('EXPIRE', KEYS[2], ARGV[2])
end
return { value, version }
`;
const VERSIONED_SET_SCRIPT = `
local version = redis.call('GET', KEYS[2])
local replacement = ARGV[4]
if replacement == ARGV[1] then replacement = replacement .. ':rotated' end
if not version then
  redis.call('SET', KEYS[2], replacement, 'EX', ARGV[5])
  return 0
end
if version ~= ARGV[1] then return 0 end
if ARGV[3] == '' then
  redis.call('SET', KEYS[1], ARGV[2])
  redis.call('SET', KEYS[2], replacement)
else
  redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[3])
  redis.call('SET', KEYS[2], replacement, 'EX', ARGV[3])
end
return 1
`;
const UNCONDITIONAL_SET_SCRIPT = `
local token = ARGV[3]
local version = redis.call('GET', KEYS[2])
if version and token == version then token = token .. ':rotated' end
if ARGV[2] == '' then
  redis.call('SET', KEYS[1], ARGV[1])
  redis.call('SET', KEYS[2], token)
else
  redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
  redis.call('SET', KEYS[2], token, 'EX', ARGV[2])
end
return 1
`;
const INVALIDATE_SCRIPT = `
local token = ARGV[1]
local version = redis.call('GET', KEYS[2])
if version and token == version then token = token .. ':rotated' end
redis.call('DEL', KEYS[1])
redis.call('SET', KEYS[2], token, 'EX', ARGV[2])
return 1
`;

const pack = (value: any) => {
	const serialized = JSON_STRINGIFY(snapshotRedisValkeyJson(value));
	if (serialized === undefined) {
		throw new ActiveTsValidationError('redis-valkey cache value must be JSON serializable.');
	}
	return serialized;
};
const unpack = (value: string | Buffer | null) => {
	if (value === null) return undefined;
	try {
		return JSON_PARSE(Buffer.isBuffer(value) ? value.toString('utf8') : value);
	} catch {
		throw new ActiveTsValidationError('redis-valkey cache payload must be valid JSON.');
	}
};

export async function createRedisValkeyCacheAdapter(options: RedisValkeyOptions = {}): Promise<CacheAdapter> {
	options = validateRedisValkeyOptions(options);
	const mod = options.client ? undefined : await optionalImport('redis', 'RedisValkeyCacheAdapter');
	const rawClient = options.client ?? mod.createClient({ url: options.url });
	const close = createAdapterCloser(options.client ? undefined : () => {
		const closeClient = optionalClientMethod(rawClient, 'close', 'Redis client.close')
			?? clientMethod(rawClient, 'quit', 'Redis client.quit');
		return closeClient();
	});
	if (!options.client) await rawClient.connect();
	const client = normalizeRedisValkeyClient(rawClient);
	const codec = options.codec;
	const maxConcurrency = options.maxConcurrency ?? 16;
	const { maxDecodeConcurrency } = options;
	const prefix = normalizePrefix(options.prefix);
	const key = (raw: string) => redisValkeyPhysicalKey(prefix, assertSafeCacheKey(raw, 'redis-valkey cache key'));
	// Build both keys when planning the batch, before any script can run.
	const scriptKeys = (raw: string) => {
		const physical = key(raw);
		return [physical, redisValkeyVersionKey(physical)];
	};
	const encode = async (entryKey: string, value: any) => {
		const physicalKey = key(entryKey);
		const encoded = !codec ? pack(value) : normalizeRedisValkeyEncodedPayload(
			await codec.encode(structuredClone(value), {
				key: physicalKey,
				adapter: 'redis-valkey',
				operation: 'set'
			})
		);
		assertRedisPayloadSize(encoded, options.maxPayloadBytes);
		return cloneRedisValkeyEncodedPayload(encoded);
	};
	const snapshotPayload = (value: string | Buffer | null) => {
		if (value === null) return null;
		assertRedisPayloadSize(value, options.maxPayloadBytes);
		// Eager JSON parsing consumes its buffer synchronously.
		return codec || maxDecodeConcurrency !== undefined ? cloneRedisValkeyEncodedPayload(value) : value;
	};
	const decodeSnapshot = async (entryKey: string, value: string | Buffer | null) => {
		if (value === null) return undefined;
		const physicalKey = key(entryKey);
		const decoded = !codec
			? unpack(value)
			: await codec.decode(value, {
					key: physicalKey,
					adapter: 'redis-valkey',
					operation: 'get'
				});
		assertCacheableValue(decoded);
		return structuredClone(decoded);
	};
	// Keep eager capture inside the async boundary so invalid payloads reject
	// alongside the other in-flight decodes in the default Promise.all path.
	const decode = async (entryKey: string, value: string | Buffer | null) =>
		decodeSnapshot(entryKey, snapshotPayload(value));
	const invalidateVersionedKeys = async (keys: string[]) => {
		const tasks: Array<() => Promise<void>> = [];
		for (let index = 0; index < keys.length; index++) {
			const physicalKeys = scriptKeys(keys[index]);
			tasks[index] = async () => {
				const reply = await client.eval!(INVALIDATE_SCRIPT, {
					keys: physicalKeys,
					arguments: [createRedisVersionToken(), String(VERSION_TOMBSTONE_TTL_SECONDS)]
				});
				if (reply !== 1) {
					throw new ActiveTsValidationError('redis-valkey cache invalidation result must be 1.');
				}
			};
		}
		await runRedisTasks(tasks, maxConcurrency);
	};

	const adapter: CacheAdapter = {
		kind: 'redis-valkey',
		close,
		codecKey: key,
		async getMany(keys) {
			keys = normalizeCacheKeys(keys, 'redis-valkey cache keys');
			if (!keys.length) return [];
			const physicalKeys: string[] = [];
			for (let index = 0; index < keys.length; index++) {
				physicalKeys[index] = key(keys[index]);
			}
			const raw = assertRedisGetManyResult(await client.mGet(physicalKeys), keys.length);
			if (maxDecodeConcurrency !== undefined) {
				// A codec can yield or mutate client-owned buffers. Capture the
				// whole reply before giving the first decoder control.
				const tasks: Array<() => Promise<any | undefined>> = [];
				for (let index = 0; index < raw.length; index++) {
					const payload = snapshotPayload(raw[index]);
					tasks[index] = () => decodeSnapshot(keys[index], payload);
				}
				return await runRedisTasks(tasks, maxDecodeConcurrency);
			}
			const decodeTasks: Array<Promise<any | undefined>> = [];
			for (let index = 0; index < raw.length; index++) {
				decodeTasks[index] = decode(keys[index], raw[index]);
			}
			return await Promise.all(decodeTasks);
		},
		async setMany(entries: Array<[string, any]>, writeOptions: CacheWriteOptions = {}) {
			entries = normalizeCacheEntries(entries, 'redis-valkey cache entries');
			writeOptions = normalizeCacheWriteOptions(writeOptions, 'redis-valkey cache write options');
			if (!entries.length) return;
			const ttl = assertSafeTtl(writeOptions.ttl, 'redis-valkey cache ttl');
			if (client.eval) {
				const encoded: Array<string | Buffer> = [];
				for (let index = 0; index < entries.length; index++) {
					encoded[index] = await encode(entries[index][0], entries[index][1]);
				}
				const tasks: Array<() => Promise<void>> = [];
				for (let index = 0; index < entries.length; index++) {
					const physicalKeys = scriptKeys(entries[index][0]);
					tasks[index] = async () => {
						const reply = await client.eval!(UNCONDITIONAL_SET_SCRIPT, {
							keys: physicalKeys,
							arguments: [
								encoded[index],
								ttl === undefined ? '' : String(Math.ceil(ttl)),
								createRedisVersionToken()
							]
						});
						if (reply !== 1) {
							throw new ActiveTsValidationError('redis-valkey cache set result must be 1.');
						}
					};
				}
				await runRedisTasks(tasks, maxConcurrency);
				return;
			}
			if (ttl !== undefined) {
				const multi = normalizeRedisValkeyMulti(client.multi());
				for (const [entryKey, value] of entries)
					multi.set(key(entryKey), await encode(entryKey, value), { EX: Math.ceil(ttl) });
				assertRedisMultiExecResult(await multi.exec(), entries.length);
				return;
			}
			assertRedisWriteAcknowledgement(
				await client.mSet(await encodeRedisValkeyEntries(entries, key, encode)),
				'redis-valkey cache mSet'
			);
		},
		async deleteMany(keys) {
			keys = normalizeCacheKeys(keys, 'redis-valkey cache keys');
			if (client.eval) {
				await invalidateVersionedKeys(keys);
				return;
			}
			if (keys.length) {
				const physicalKeys: string[] = [];
				for (let index = 0; index < keys.length; index++) {
					physicalKeys[index] = key(keys[index]);
				}
				assertRedisDeleteAcknowledgement(await client.del(physicalKeys), 'redis-valkey cache del');
			}
		}
	};
	if (client.eval) {
		adapter.getManyVersioned = async (keys) => {
			keys = normalizeCacheKeys(keys, 'redis-valkey versioned cache keys');
			const tasks: Array<() => Promise<{ value: any | undefined; version: string }>> = [];
			for (let index = 0; index < keys.length; index++) {
				const entryKey = keys[index];
				const physicalKeys = scriptKeys(entryKey);
				tasks[index] = async () => {
					const reply = assertRedisVersionedGetResult(await client.eval!(VERSIONED_GET_SCRIPT, {
						keys: physicalKeys,
						arguments: [createRedisVersionToken(), String(VERSION_TOMBSTONE_TTL_SECONDS)]
					}));
					return {
						value: await decode(entryKey, reply[0]),
						version: normalizeRedisVersion(reply[1], 'redis-valkey versioned cache revision')
					};
				};
			}
			// Each worker owns a script and its decode until both settle.
			return await runRedisTasks(tasks, Math.min(maxConcurrency, maxDecodeConcurrency ?? maxConcurrency));
		};
		adapter.setManyVersioned = async (entries, writeOptions = {}) => {
			entries = normalizeCacheVersionedEntries(entries, 'redis-valkey versioned cache entries');
			writeOptions = normalizeCacheWriteOptions(writeOptions, 'redis-valkey versioned cache write options');
			const ttl = assertSafeTtl(writeOptions.ttl, 'redis-valkey versioned cache ttl');
			const encoded: Array<string | Buffer> = [];
			for (let index = 0; index < entries.length; index++) {
				encoded[index] = await encode(entries[index][0], entries[index][1]);
			}
			const tasks: Array<() => Promise<boolean>> = [];
			for (let index = 0; index < entries.length; index++) {
				const [entryKey, , expectedVersion] = entries[index];
				const physicalKeys = scriptKeys(entryKey);
				tasks[index] = async () => {
					const reply = await client.eval!(VERSIONED_SET_SCRIPT, {
						keys: physicalKeys,
						arguments: [
							expectedVersion,
							encoded[index],
							ttl === undefined ? '' : String(Math.ceil(ttl)),
							createRedisVersionToken(),
							String(VERSION_TOMBSTONE_TTL_SECONDS)
						]
					});
					if (reply === 0 || reply === 1) return reply === 1;
					throw new ActiveTsValidationError('redis-valkey versioned cache set result must be 0 or 1.');
				};
			}
			return await runRedisTasks(tasks, maxConcurrency);
		};
		adapter.invalidateMany = async (keys) => {
			keys = normalizeCacheKeys(keys, 'redis-valkey invalidation keys');
			await invalidateVersionedKeys(keys);
		};
	}
	return adapter;
}

async function runRedisTasks<T>(tasks: Array<() => Promise<T>>, concurrency: number): Promise<T[]> {
	const results: T[] = [];
	let next = 0;
	let failed = false;
	let firstError: unknown;
	const workers: Array<Promise<void>> = [];
	for (let worker = 0; worker < Math.min(tasks.length, concurrency); worker++) {
		workers[workers.length] = (async () => {
			while (!failed && next < tasks.length) {
				const index = next++;
				try { results[index] = await tasks[index](); }
				catch (error) {
					if (!failed) { failed = true; firstError = error; }
				}
			}
		})();
	}
	// A rejection stops queued work, but already-dispatched Redis calls or decodes
	// must settle before callers can observe batch completion.
	await Promise.all(workers);
	if (failed) throw firstError;
	return results;
}

function assertRedisVersionedGetResult(value: unknown): [string | Buffer | null, string | Buffer] {
	if (!Array.isArray(value) || value.length !== 2) {
		throw new ActiveTsValidationError('redis-valkey versioned cache get result must contain value and revision.');
	}
	const result = snapshotArrayInput<unknown>(value, 'redis-valkey versioned cache get result');
	const stored = result[0];
	const version = result[1];
	if (stored !== null && typeof stored !== 'string' && !Buffer.isBuffer(stored)) {
		throw new ActiveTsValidationError('redis-valkey versioned cache value must be a string, Buffer, or null.');
	}
	if (typeof version !== 'string' && !Buffer.isBuffer(version)) {
		throw new ActiveTsValidationError('redis-valkey versioned cache revision must be a string or Buffer.');
	}
	return [stored as string | Buffer | null, version as string | Buffer];
}

function normalizeRedisVersion(value: string | Buffer, context: string) {
	return normalizeCacheVersion(Buffer.isBuffer(value) ? value.toString('utf8') : value, context);
}

function normalizeRedisCacheKey(value: unknown, context: string) {
	return assertWellFormedUnicode(assertSafeCacheKey(value, context), context);
}

function normalizeCacheKeys(keys: unknown, context: string) {
	return snapshotCacheKeys(keys, context, normalizeRedisCacheKey);
}

function normalizeCacheEntries(entries: unknown, context: string): Array<[string, any]> {
	const snapshot = snapshotCacheEntries(entries, context, normalizeRedisCacheKey);
	for (let index = 0; index < snapshot.length; index++) {
		assertCacheableValue(snapshot[index][1]);
		snapshot[index][1] = structuredClone(snapshot[index][1]);
	}
	return snapshot;
}

function normalizeCacheWriteOptions(options: unknown, context: string): CacheWriteOptions {
	return snapshotCacheWriteOptions(options, context, 'ttl');
}

function assertRedisGetManyResult(value: unknown, expected: number): Array<string | Buffer | null> {
	if (!Array.isArray(value) || value.length !== expected) {
		throw new ActiveTsValidationError(`redis-valkey cache mGet result must be an array with ${expected} entries.`);
	}
	const items = snapshotArrayInput<string | Buffer | null>(value, 'redis-valkey cache mGet result');
	const safeItems: Array<string | Buffer | null> = [];
	for (let index = 0; index < items.length; index++) {
		const item = items[index];
		if (item === null || typeof item === 'string' || Buffer.isBuffer(item)) {
			safeItems[index] = item;
			continue;
		}
		throw new ActiveTsValidationError('redis-valkey cache payload must be a string, Buffer, or null.');
	}
	return safeItems;
}

async function encodeRedisValkeyEntries(
	entries: Array<[string, any]>,
	key: (raw: string) => string,
	encode: (entryKey: string, value: any) => Promise<string | Buffer>
) {
	const encoded = {} as Record<string, string | Buffer>;
	for (let index = 0; index < entries.length; index++) {
		const [entryKey, value] = entries[index];
		defineDataProperty(encoded, key(entryKey), await encode(entryKey, value), {
			enumerable: true,
			configurable: true,
			writable: true
		});
	}
	return encoded;
}

function assertRedisWriteAcknowledgement(value: unknown, context: string) {
	if (value === 'OK' || value === true) return;
	if (value instanceof Error) {
		throw new ActiveTsValidationError(`${context} returned an error.`);
	}
	throw new ActiveTsValidationError(`${context} acknowledgement failed.`);
}

function assertRedisDeleteAcknowledgement(value: unknown, context: string) {
	if (value instanceof Error) {
		throw new ActiveTsValidationError(`${context} returned an error.`);
	}
	if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) return;
	throw new ActiveTsValidationError(`${context} acknowledgement failed.`);
}

function assertRedisMultiExecResult(value: unknown, expected: number) {
	if (!Array.isArray(value)) {
		throw new ActiveTsValidationError('redis-valkey cache multi.exec result must be an array.');
	}
	const replies = snapshotArrayInput(value, 'redis-valkey cache multi.exec result');
	if (replies.length !== expected) {
		throw new ActiveTsValidationError(`redis-valkey cache multi.exec result must contain ${expected} replies.`);
	}
	for (const reply of replies) {
		assertRedisWriteAcknowledgement(reply, 'redis-valkey cache multi.exec reply');
	}
}

function snapshotRedisValkeyJson(value: unknown, path = '$', seen = new WeakSet<object>()): unknown {
	if (value === null || typeof value !== 'object') return value;
	if (WEAKSET_HAS.call(seen, value)) {
		throw new ActiveTsValidationError(`redis-valkey cache value contains circular reference at "${path}".`);
	}
	WEAKSET_ADD.call(seen, value);
	try {
		if (Array.isArray(value)) {
			const next = new Array(value.length);
			Object.setPrototypeOf(next, null);
			for (let index = 0; index < value.length; index++) {
				next[index] = snapshotRedisValkeyJson(redisValkeyJsonDataProperty(value, String(index), `${path}[${index}]`), `${path}[${index}]`, seen);
			}
			return next;
		}
		const prototype = Object.getPrototypeOf(value);
		if (prototype !== Object.prototype && prototype !== null) {
			throw new ActiveTsValidationError(`redis-valkey cache value at "${path}" must be a plain object.`);
		}
		const next: Record<string, unknown> = Object.create(null);
		for (const key of Object.keys(value)) {
			const propertyPath = `${path}.${key}`;
			defineDataProperty(next, key, snapshotRedisValkeyJson(redisValkeyJsonDataProperty(value, key, propertyPath), propertyPath, seen), {
				enumerable: true,
				configurable: true,
				writable: true
			});
		}
		return next;
	} finally {
		WEAKSET_DELETE.call(seen, value);
	}
}

function redisValkeyJsonDataProperty(value: object, key: string, path: string) {
	const descriptor = Object.getOwnPropertyDescriptor(value, key);
	if (!descriptor || !('value' in descriptor)) {
		throw new ActiveTsValidationError(`redis-valkey cache value at "${path}" must be a data property.`);
	}
	if (!descriptor.enumerable) {
		throw new ActiveTsValidationError(`redis-valkey cache value at "${path}" must be enumerable.`);
	}
	return descriptor.value;
}

function validateRedisValkeyOptions(options: RedisValkeyOptions) {
	if (!options || typeof options !== 'object' || Array.isArray(options)) {
		throw new ActiveTsValidationError('redis-valkey cache options must be an object.');
	}
	assertPlainFactoryOptions(options, 'redis-valkey cache options');
	const record = options as Record<string, unknown>;
	assertNoSymbolOptions(record, 'redis-valkey cache options');
	assertKnownOptions(record, REDIS_VALKEY_OPTION_KEYS, 'redis-valkey cache options');
	const client = ownFactoryOptionValue(record, 'client', 'redis-valkey cache option');
	const url = ownFactoryOptionValue(record, 'url', 'redis-valkey cache option');
	const prefix = ownFactoryOptionValue(record, 'prefix', 'redis-valkey cache option');
	const codec = ownFactoryOptionValue(record, 'codec', 'redis-valkey cache option');
	const maxPayloadBytes = ownFactoryOptionValue(record, 'maxPayloadBytes', 'redis-valkey cache option');
	const maxConcurrency = ownFactoryOptionValue(record, 'maxConcurrency', 'redis-valkey cache option');
	const maxDecodeConcurrency = ownFactoryOptionValue(record, 'maxDecodeConcurrency', 'redis-valkey cache option');
	if (maxDecodeConcurrency !== undefined && (
		typeof maxDecodeConcurrency !== 'number' || !Number.isSafeInteger(maxDecodeConcurrency) || maxDecodeConcurrency < 1
	)) {
		throw new ActiveTsValidationError('redis-valkey cache maxDecodeConcurrency must be a positive safe integer.');
	}
	if (maxConcurrency !== undefined && (typeof maxConcurrency !== 'number' || !Number.isSafeInteger(maxConcurrency) || maxConcurrency < 1)) {
		throw new ActiveTsValidationError('redis-valkey cache maxConcurrency must be a positive safe integer.');
	}
	if (maxPayloadBytes !== undefined && (
		typeof maxPayloadBytes !== 'number' || !Number.isSafeInteger(maxPayloadBytes) || maxPayloadBytes < 1
	)) {
		throw new ActiveTsValidationError('redis-valkey cache maxPayloadBytes must be a positive safe integer.');
	}
	if (url !== undefined && typeof url !== 'string') {
		throw new ActiveTsValidationError('redis-valkey cache url must be a string.');
	}
	if (client !== undefined && url !== undefined) {
		throw new ActiveTsValidationError('redis-valkey cache options cannot combine client and url.');
	}
	if (client !== undefined) {
		normalizeRedisValkeyClient(client);
	}
	if (prefix !== undefined) normalizePrefix(prefix);
	if (codec !== undefined) {
		normalizeRedisValkeyCodec(codec);
	}
	return {
		client, url, prefix, codec: codec === undefined ? undefined : normalizeRedisValkeyCodec(codec),
		maxPayloadBytes, maxConcurrency, maxDecodeConcurrency
	} as RedisValkeyOptions;
}

function assertRedisPayloadSize(value: string | Buffer, maxPayloadBytes: number | undefined) {
	if (maxPayloadBytes === undefined) return;
	const bytes = typeof value === 'string' ? UTF8_BYTE_LENGTH(value, 'utf8') : TYPED_ARRAY_BYTE_LENGTH.call(value);
	if (bytes > maxPayloadBytes) {
		throw new ActiveTsValidationError(`redis-valkey cache payload exceeds maxPayloadBytes (${maxPayloadBytes} bytes).`);
	}
}

function assertPlainFactoryOptions(options: object, context: string) {
	const prototype = Object.getPrototypeOf(options);
	if (prototype !== Object.prototype && prototype !== null) {
		throw new ActiveTsValidationError(`${context} must be a plain object.`);
	}
}

function assertNoSymbolOptions(record: Record<string, unknown>, context: string) {
	if (Object.getOwnPropertySymbols(record).length) {
		throw new ActiveTsValidationError(`${context} cannot contain symbol fields.`);
	}
}

function assertKnownOptions(record: Record<string, unknown>, allowedKeys: readonly string[], context: string) {
	const allowed = new Set<string>();
	for (const key of allowedKeys) SET_ADD.call(allowed, key);
	for (const property of Object.getOwnPropertyNames(record)) {
		if (!SET_HAS.call(allowed, property)) {
			throw new ActiveTsValidationError(`${context} contains unknown option "${property}".`);
		}
	}
}

function ownFactoryOptionValue(record: Record<string, unknown>, key: string, context: string) {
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

function normalizeRedisValkeyClient(client: unknown) {
	if (!client || typeof client !== 'object' || Array.isArray(client)) {
		throw new ActiveTsValidationError('redis-valkey cache client must be an object.');
	}
	const mGet = clientMethod(client, 'mGet', 'redis-valkey cache client.mGet');
	const mSet = clientMethod(client, 'mSet', 'redis-valkey cache client.mSet');
	const multi = clientMethod(client, 'multi', 'redis-valkey cache client.multi');
	const del = clientMethod(client, 'del', 'redis-valkey cache client.del');
	const evalCommand = optionalClientMethod(client, 'eval', 'redis-valkey cache client.eval');
	return Object.freeze({ mGet, mSet, multi, del, eval: evalCommand });
}

function normalizeRedisValkeyMulti(multi: unknown) {
	if (!multi || typeof multi !== 'object' || Array.isArray(multi)) {
		throw new ActiveTsValidationError('redis-valkey cache multi result must be an object.');
	}
	const set = clientMethod(multi, 'set', 'redis-valkey cache multi.set');
	const exec = clientMethod(multi, 'exec', 'redis-valkey cache multi.exec');
	return Object.freeze({ set, exec });
}

function normalizeRedisValkeyCodec(codec: unknown): CacheCodec<string | Buffer> {
	if (!codec || typeof codec !== 'object' || Array.isArray(codec)) {
		throw new ActiveTsValidationError('redis-valkey cache codec must be an object.');
	}
	const name = clientMember(codec, 'name', 'redis-valkey cache codec name');
	if (typeof name !== 'string' || !name || name.includes('\0')) {
		throw new ActiveTsValidationError('redis-valkey cache codec name must be a non-empty string.');
	}
	const encode = clientMethod(codec, 'encode', 'redis-valkey cache codec encode');
	const decode = clientMethod(codec, 'decode', 'redis-valkey cache codec decode');
	return Object.freeze({ name, encode, decode });
}

function normalizeRedisValkeyEncodedPayload(value: unknown) {
	if (typeof value === 'string' || Buffer.isBuffer(value)) return value;
	throw new ActiveTsValidationError('redis-valkey cache codec encoded payload must be a string or Buffer.');
}

function cloneRedisValkeyEncodedPayload(value: unknown) {
	const safe = normalizeRedisValkeyEncodedPayload(value);
	return Buffer.isBuffer(safe) ? Buffer.from(safe) : safe;
}

function clientMethod(client: object, method: string, context: string) {
	const value = clientMember(client, method, context);
	if (typeof value !== 'function') {
		throw new ActiveTsValidationError(`${context} must be a function.`);
	}
	return value.bind(client);
}

function optionalClientMethod(client: object, method: string, context: string) {
	const value = clientMember(client, method, context);
	if (value === undefined) return undefined;
	if (typeof value !== 'function') {
		throw new ActiveTsValidationError(`${context} must be a function.`);
	}
	return value.bind(client);
}

function clientMember(client: object, property: string, context: string) {
	let current: object | null = client;
	while (current && current !== Object.prototype) {
		if (Object.prototype.hasOwnProperty.call(current, property)) {
			const descriptor = Object.getOwnPropertyDescriptor(current, property);
			if (!descriptor || !('value' in descriptor)) {
				throw new ActiveTsValidationError(`${context} must be a data property.`);
			}
			if (current === client && !descriptor.enumerable && descriptor.value !== undefined) {
				throw new ActiveTsValidationError(`${context} must be enumerable.`);
			}
			return descriptor.value;
		}
		current = Object.getPrototypeOf(current);
	}
	return undefined;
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

function normalizePrefix(prefix: unknown) {
	if (prefix === undefined || prefix === '') return '';
	if (typeof prefix !== 'string' || prefix.includes('\0')) {
		throw new ActiveTsValidationError('redis-valkey cache prefix must be a string without null bytes.');
	}
	return assertWellFormedUnicode(assertSafeCacheKey(prefix, 'redis-valkey cache prefix'), 'redis-valkey cache prefix');
}

function redisValkeyPhysicalKey(prefix: string, key: string) {
	return assertSafeCacheKey(
		`active-ts:${redisValkeyKeyPart(prefix)}:${redisValkeyKeyPart(key)}`,
		'redis-valkey physical cache key'
	);
}

function redisValkeyVersionKey(valueKey: string) {
	return assertSafeCacheKey(
		`active-ts:version:{${valueKey}}`,
		'redis-valkey physical cache version key'
	);
}

function createRedisVersionToken() {
	return randomBytes(24).toString('base64url');
}

function redisValkeyKeyPart(value: string) {
	return Buffer.from(assertWellFormedUnicode(value, 'redis-valkey cache key component'), 'utf8').toString('base64url');
}
