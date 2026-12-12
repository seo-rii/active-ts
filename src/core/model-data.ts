import { datastoreKeyIdentity } from './datastore-key.js';
import { MAP_SIZE } from './collection-intrinsics.js';
import { ActiveTsValidationError, safeErrorMessage } from './errors.js';
import { applyFieldCodecs } from './field-codecs.js';
import { applyFieldTypeTransforms } from './field-types.js';
import { entityIdKey, valueFor } from './query-utils.js';
import {
	assertPlainDataObject,
	assertPortableStoredData,
	assertSafeEntityId,
	cloneSafeData,
	cloneSafeDataObject,
	defineDataProperty
} from './safe-keys.js';
import { datastorePayloadResolvedAncestor } from './store-options.js';
import type { EntityId, ResolvedModelMeta } from './types.js';

export function validateWriteData(meta: ResolvedModelMeta, data: any) {
	const input = cloneSafeDataObject(data, `${meta.name} write data`);
	if (!meta.validator) {
		return input;
	}
	try {
		const clean = cloneSafeData(meta.validator(input));
		assertPlainDataObject(clean, `${meta.name} write data`);
		return clean;
	} catch (error) {
		throw new ActiveTsValidationError(
			`Write validation failed for ${meta.name}: ${safeErrorMessage(error)}`
		);
	}
}

export function encodeWriteData(meta: ResolvedModelMeta, data: any) {
	const encoded = applyFieldCodecs(meta, applyFieldTypeTransforms(meta, data, 'write'), 'write');
	assertPortableStoredData(encoded, `${meta.name} stored data`);
	return encoded;
}

export function validateDecodedData(meta: ResolvedModelMeta, data: any, options: { partial?: boolean } = {}) {
	const info = { hasEntityKey: false };
	const input = cloneSafeData(data, info);
	const decoded = info.hasEntityKey || MAP_SIZE.call(meta.fieldTypes) > 0
		? applyFieldTypeTransforms(meta, input, 'read')
		: input;
	assertPlainDataObject(decoded, `${meta.name} read data`);
	if (options.partial) return decoded;
	if (!meta.validator || meta.readValidation === 'off') return decoded;
	let validated: any;
	try {
		validated = meta.validator(cloneSafeData(decoded));
		const clean = cloneSafeDataObject(validated, `${meta.name} read data`);
		assertReadValidatorPreservesId(meta, decoded, clean);
		assertReadVersion(meta, valueFor(decoded, 'version'), clean, 'read validator');
		assertReadTransformPreservesAncestor(meta, decoded, clean, 'read validator');
		return clean;
	} catch (error) {
		const message = `Read validation failed for ${meta.name}: ${safeErrorMessage(error)}`;
		if (meta.readValidation === 'error') throw new ActiveTsValidationError(message);
		console.warn(message);
		return decoded;
	}
}

export function modelDataValue(item: unknown, context: string): Record<string, any> {
	if (!item || typeof item !== 'object' || Array.isArray(item)) {
		throw new ActiveTsValidationError(`${context} must be a model instance.`);
	}
	const descriptor = Object.getOwnPropertyDescriptor(item, 'data');
	if (!descriptor || !('value' in descriptor)) {
		throw new ActiveTsValidationError(`${context}.data must be a data property.`);
	}
	if (!descriptor.enumerable) {
		throw new ActiveTsValidationError(`${context}.data must be enumerable.`);
	}
	return descriptor.value as Record<string, any>;
}

export function replaceModelData(
	item: { data: Record<string, any> },
	currentData: Record<string, any>,
	clean: Record<string, any>
) {
	if (currentData && typeof currentData === 'object' && !Array.isArray(currentData)) {
		for (const key of Object.keys(currentData)) {
			if (!Object.prototype.hasOwnProperty.call(clean, key)) delete currentData[key];
		}
		for (const key of Object.keys(clean)) {
			defineDataProperty(currentData, key, clean[key], { enumerable: true, configurable: true, writable: true });
		}
		return;
	}
	defineDataProperty(item, 'data', clean, { enumerable: true, configurable: true, writable: true });
}

export function assertResultMatchesId(row: Record<string, unknown>, expectedId: EntityId, idField: string, context: string) {
	const id = valueFor(row, idField);
	if (id === undefined || id === null) {
		throw new ActiveTsValidationError(`${context} is missing id field "${idField}".`);
	}
	assertSafeEntityId(id, `${context}.${idField}`);
	if (entityIdKey(id) !== entityIdKey(expectedId)) {
		throw new ActiveTsValidationError(`${context} id field "${idField}" must match the requested id.`);
	}
}

function assertReadValidatorPreservesId(meta: ResolvedModelMeta, before: Record<string, unknown>, after: Record<string, unknown>) {
	const beforeId = valueFor(before, meta.idField);
	const afterId = valueFor(after, meta.idField);
	if (beforeId === undefined || beforeId === null || afterId === undefined || afterId === null) {
		throw new ActiveTsValidationError(`${meta.name} read validator must preserve id field "${meta.idField}".`);
	}
	assertSafeEntityId(beforeId, `${meta.name}.${meta.idField}`);
	assertSafeEntityId(afterId, `${meta.name}.${meta.idField}`);
	if (entityIdKey(beforeId) !== entityIdKey(afterId)) {
		throw new ActiveTsValidationError(`${meta.name} read validator cannot change id field "${meta.idField}".`);
	}
}

export function validateReadConstructorResult(
	meta: ResolvedModelMeta,
	id: EntityId,
	before: Record<string, unknown> | undefined,
	item: unknown
) {
	const constructedData = modelDataValue(item, `${meta.name} constructor result`);
	assertResultMatchesId(constructedData, id, meta.idField, `${meta.name} constructor result`);
	if (before) {
		assertReadVersion(meta, valueFor(before, 'version'), constructedData, 'constructor');
		assertReadTransformPreservesAncestor(meta, before, constructedData, 'constructor');
	}
}

export function assertReadVersion(
	meta: ResolvedModelMeta,
	expected: unknown,
	row: Record<string, unknown>,
	operation: string
) {
	if (typeof expected === 'number' && valueFor(row, 'version') !== expected) {
		throw new ActiveTsValidationError(`${meta.name} ${operation} cannot change the stored version.`);
	}
}

function assertReadTransformPreservesAncestor(
	meta: ResolvedModelMeta,
	before: Record<string, unknown>,
	after: Record<string, unknown>,
	operation: string
) {
	if (!meta.datastore?.ancestor) return;
	const id = valueFor(before, meta.idField) as EntityId;
	const expected = datastorePayloadResolvedAncestor(meta, id, before, operation);
	if (expected === undefined) return;
	const actual = datastorePayloadResolvedAncestor(meta, id, after, operation);
	if (actual === undefined || datastoreKeyIdentity(expected) !== datastoreKeyIdentity(actual)) {
		throw new ActiveTsValidationError(`${meta.name} ${operation} cannot change the Datastore ancestor.`);
	}
}
