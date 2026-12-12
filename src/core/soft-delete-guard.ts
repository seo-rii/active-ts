import type { ActiveTsHook, ActiveTsHookName } from './types.js';
import { ActiveTsValidationError } from './errors.js';
import { setPath, valueFor } from './query-utils.js';
import { WEAKMAP_DELETE, WEAKMAP_GET, WEAKMAP_SET, WEAKSET_ADD, WEAKSET_HAS } from './collection-intrinsics.js';

const softDeletePlanGuards = new WeakSet<ActiveTsHook>();

export function markSoftDeletePlanGuard<T extends ActiveTsHook>(hook: T): T {
	WEAKSET_ADD.call(softDeletePlanGuards, hook);
	return hook;
}

export function isSoftDeletePlanGuardHook(name: ActiveTsHookName, hook: ActiveTsHook) {
	return (name === 'beforeQuery' || name === 'beforeAggregate') && WEAKSET_HAS.call(softDeletePlanGuards, hook);
}

type RequestedMarker = { field: string; value: string | null };
const requestedMarkers = new WeakMap<object, RequestedMarker>();

// Only the two helpers require an exact marker. A regular save has no such intent.
export async function saveSoftDeleteMarker(
	target: { data: Record<string, unknown>; save(): Promise<unknown> },
	field: string,
	value: string | null
) {
	setPath(target.data, field, value);
	WEAKMAP_SET.call(requestedMarkers, target, { field, value });
	try {
		await target.save();
	} finally {
		WEAKMAP_DELETE.call(requestedMarkers, target);
	}
}

export function assertSoftDeleteMarker(target: object, data: Record<string, unknown>) {
	const marker = WEAKMAP_GET.call(requestedMarkers, target) as RequestedMarker | undefined;
	if (marker && valueFor(data, marker.field) !== marker.value) {
		throw new ActiveTsValidationError(`Validation or hooks changed the requested soft-delete field "${marker.field}".`);
	}
}
