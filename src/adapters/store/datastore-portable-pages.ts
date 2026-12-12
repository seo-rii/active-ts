import { createHash } from 'node:crypto';
import { WEAKMAP_GET, WEAKMAP_SET } from '../../core/collection-intrinsics.js';
import { compareRowToCursor, compareRowsBySort, cursorValues, sortWithStableId, type CursorSort } from '../../core/cursor.js';
import { datastoreAncestorFromEntityKey, datastoreKeyIdentity, datastoreKeyWithNamespace } from '../../core/datastore-key.js';
import { ActiveTsConfigurationError } from '../../core/errors.js';
import { JSON_PARSE, JSON_STRINGIFY } from '../../core/json-intrinsics.js';
import { valueFor } from '../../core/query-utils.js';
import {
	ACTIVE_TS_ENTITY_KEY,
	MAX_SAFE_CURSOR_LENGTH,
	assertSafeLimit,
	assertSafeOffset,
	defineDataProperty
} from '../../core/safe-keys.js';
import { datastorePayloadResolvedAncestor } from '../../core/store-options.js';
import type { EntityId, QueryPlan, QueryResult, ResolvedModelMeta } from '../../core/types.js';
import { datastoreEntityKey, ownOptionValue } from './datastore-client-properties.js';
import { stableSortedCopy } from './datastore-row-sort.js';

/** Root models retain the v1 wire format. An ancestor model needs a physical tie-breaker. */
export type DatastorePortableCursorPosition = { values: unknown[] } & ({ seen: number } | { ancestor: string });

/** Validate the cursor before any backend read, then page the materialized matches. */
export function prepareDatastorePortablePage(
	model: ResolvedModelMeta,
	plan: QueryPlan,
	options: {
		kind: string;
		namespace: string | undefined;
		withAncestor: boolean;
		scopedTransaction: boolean;
		fingerprint: (sort: CursorSort[], position: DatastorePortableCursorPosition) => string;
		projectRow: (row: any, index: number) => any;
	}
) {
	const sort = sortWithStableId(plan, model.idField);
	const ancestorOrder = options.withAncestor
		? datastorePortableAncestorOrder(model, options.kind, options.namespace)
		: undefined;
	const query = (position: DatastorePortableCursorPosition) => options.fingerprint(sort, position);
	const after = plan.cursor === undefined
		? undefined
		: decodeDatastorePortableCursor(plan.cursor, sort.length, ancestorOrder !== undefined, query);
	return (matches: any[], incomplete = false): QueryResult => {
		const page = pageDatastorePortableRows(matches, sort, plan, after, ancestorOrder);
		const rows: any[] = [];
		for (let index = 0; index < page.rows.length; index++) {
			rows[index] = options.projectRow(page.rows[index], index);
		}
		// An incomplete scan cannot anchor a continuation. Transaction handles
		// do not advertise cursors.
		const cursor = incomplete || options.scopedTransaction || page.position === undefined
			? undefined
			: encodeDatastorePortableCursor(page.position, query(page.position));
		return {
			list: rows,
			count: rows.length,
			...(cursor !== undefined ? { cursor } : {}),
			more: incomplete || page.more
		};
	};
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
