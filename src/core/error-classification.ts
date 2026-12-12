import {
	WEAKMAP_DELETE,
	WEAKMAP_GET,
	WEAKMAP_SET,
	WEAKSET_ADD,
	WEAKSET_DELETE,
	WEAKSET_HAS
} from './collection-intrinsics.js';

const ACTIVE_TS_TRANSACTION_ROLLBACK_SKIPPED = Symbol('active-ts.transaction-rollback-skipped');
const ACTIVE_TS_SAVEPOINT_ROLLBACK_UNCONFIRMED = Symbol('active-ts.savepoint-rollback-unconfirmed');
const TRANSACTION_ROLLBACK_SKIPPED_ERRORS = new WeakSet<object>();
const SAVEPOINT_ROLLBACK_UNCONFIRMED_ERRORS = new WeakSet<object>();
const TRANSACTION_ROLLBACK_OBSERVATIONS = new WeakMap<object, { confirmed: boolean }>();

export function ownErrorValue(error: unknown, key: string) {
	if (!error || typeof error !== 'object' || Array.isArray(error)) return undefined;
	if (!Object.prototype.hasOwnProperty.call(error, key)) return undefined;
	const descriptor = Object.getOwnPropertyDescriptor(error, key);
	if (!descriptor || !('value' in descriptor) || !descriptor.enumerable) return undefined;
	return descriptor.value;
}

export function isPlainErrorObject(value: unknown): value is Record<string, unknown> {
	if (!value || typeof value !== 'object' || Array.isArray(value)) return false;
	const prototype = Object.getPrototypeOf(value);
	return prototype === Object.prototype || prototype === null;
}

export function markTransactionRollbackSkipped<T>(error: T): T | Error {
	if (error && (typeof error === 'object' || typeof error === 'function')) {
		WEAKSET_ADD.call(TRANSACTION_ROLLBACK_SKIPPED_ERRORS, error as object);
		try {
			Object.defineProperty(error, ACTIVE_TS_TRANSACTION_ROLLBACK_SKIPPED, {
				value: true,
				enumerable: false,
				configurable: true
			});
		} catch {
			// The module-local WeakSet keeps frozen errors fail-closed without replacing them.
		}
		return error;
	}
	const wrapped = new Error('Transaction rollback outcome is unconfirmed.', { cause: error });
	WEAKSET_ADD.call(TRANSACTION_ROLLBACK_SKIPPED_ERRORS, wrapped);
	return wrapped;
}

export function transactionRollbackSkipped(error: unknown): boolean {
	if (!error || (typeof error !== 'object' && typeof error !== 'function')) return false;
	if (WEAKSET_HAS.call(TRANSACTION_ROLLBACK_SKIPPED_ERRORS, error as object)) return true;
	try {
		const descriptor = Object.getOwnPropertyDescriptor(error, ACTIVE_TS_TRANSACTION_ROLLBACK_SKIPPED);
		return descriptor !== undefined && 'value' in descriptor && descriptor.value === true;
	} catch {
		return false;
	}
}

export function observeTransactionRollback(callback: object) {
	const observation = {
		confirmed: false,
		dispose: () => { WEAKMAP_DELETE.call(TRANSACTION_ROLLBACK_OBSERVATIONS, callback); }
	};
	WEAKMAP_SET.call(TRANSACTION_ROLLBACK_OBSERVATIONS, callback, observation);
	return observation;
}

export function inheritTransactionRollbackObservation<T extends object>(source: object, callback: T): T {
	const observation = WEAKMAP_GET.call(TRANSACTION_ROLLBACK_OBSERVATIONS, source);
	if (observation) WEAKMAP_SET.call(TRANSACTION_ROLLBACK_OBSERVATIONS, callback, observation);
	return callback;
}

export function confirmTransactionRollback(callback: object) {
	const observation = WEAKMAP_GET.call(TRANSACTION_ROLLBACK_OBSERVATIONS, callback) as
		{ confirmed: boolean } | undefined;
	if (observation) observation.confirmed = true;
}

export function markSavepointRollbackUnconfirmed<T>(error: T): T {
	if (error && (typeof error === 'object' || typeof error === 'function')) {
		try {
			WEAKSET_ADD.call(SAVEPOINT_ROLLBACK_UNCONFIRMED_ERRORS, error as object);
		} catch {
			// Preserve the original savepoint failure if WeakSet tracking fails.
		}
		try {
			Object.defineProperty(error, ACTIVE_TS_SAVEPOINT_ROLLBACK_UNCONFIRMED, {
				value: true,
				enumerable: false,
				configurable: true
			});
		} catch {
			// The module-local WeakSet keeps frozen errors fail-closed without replacing them.
		}
	}
	return error;
}

export function savepointRollbackUnconfirmed(error: unknown): boolean {
	if (!error || (typeof error !== 'object' && typeof error !== 'function')) return false;
	try {
		if (WEAKSET_HAS.call(SAVEPOINT_ROLLBACK_UNCONFIRMED_ERRORS, error as object)) return true;
	} catch {
		// Fall through to own-property inspection if WeakSet lookup fails.
	}
	try {
		const descriptor = Object.getOwnPropertyDescriptor(error, ACTIVE_TS_SAVEPOINT_ROLLBACK_UNCONFIRMED);
		return descriptor !== undefined && 'value' in descriptor && descriptor.value === true;
	} catch {
		return false;
	}
}

export function clearSavepointRollbackUnconfirmed<T>(error: T): T {
	if (error && (typeof error === 'object' || typeof error === 'function')) {
		try {
			WEAKSET_DELETE.call(SAVEPOINT_ROLLBACK_UNCONFIRMED_ERRORS, error as object);
		} catch {
			// Preserve the original error when rollback classification cannot be updated.
		}
		try {
			const descriptor = Object.getOwnPropertyDescriptor(error, ACTIVE_TS_SAVEPOINT_ROLLBACK_UNCONFIRMED);
			if (descriptor && 'value' in descriptor && descriptor.value === true) {
				Object.defineProperty(error, ACTIVE_TS_SAVEPOINT_ROLLBACK_UNCONFIRMED, {
					value: false,
					enumerable: false,
					configurable: true
				});
			}
		} catch {
			// Preserve the original error when rollback classification cannot be updated.
		}
	}
	return error;
}
