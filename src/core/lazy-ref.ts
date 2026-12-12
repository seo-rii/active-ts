import { datastoreKeyIdentity } from './datastore-key.js';
import { ActiveContext } from './context.js';
import { ActiveTsValidationError } from './errors.js';
import { QueryBuilder, relationPreloadSelectFields } from './query.js';
import { loadCompleteRelationQuery } from './relation-query.js';
import {
	assertUnambiguousDatastoreRelationFallback,
	relationAncestorForOwner,
	relationTargetJoinKeys
} from './relation-ancestor.js';
import { assertPortableScalar, valueFor } from './query-utils.js';
import {
	snapshotRelationOwnerLocalKey,
	snapshotRelationResult,
	runAfterRelationLoad
} from './relation-result.js';
import { assertSafeEntityId } from './safe-keys.js';
import { SET_ADD, SET_HAS, WEAKMAP_GET, WEAKMAP_SET } from './collection-intrinsics.js';
import { assertModelSnapshotRelationsAllowed, modelRelationGeneration, MODEL_DATASTORE_WRITE_ANCESTOR } from './model-internal.js';
import type { DatastoreKey, EntityId, ModelConstructor, RelationMeta } from './types.js';
import { contextHasQueryHooks, runTrackedContextOperation } from './context-internal.js';

let warned = new WeakMap<ActiveContext, Set<string>>();
const PROMISE_THEN = Promise.prototype.then;

type LazyLoadOptions = { full?: boolean; hooks?: boolean };
type OwnerJoin = {
	generation: number;
	snapshot: ReturnType<typeof snapshotRelationOwnerLocalKey>;
};
type RelationLoad<T> = {
	context: ActiveContext;
	join: OwnerJoin;
	promise: Promise<T | T[] | null>;
};

function sameJoin(previous: OwnerJoin, current: OwnerJoin) {
	const left = previous.snapshot;
	const right = current.snapshot;
	return previous.generation === current.generation &&
		left.key === right.key &&
		left.targetJoinKey === right.targetJoinKey &&
		(left.datastoreAncestor && datastoreKeyIdentity(left.datastoreAncestor)) ===
			(right.datastoreAncestor && datastoreKeyIdentity(right.datastoreAncestor));
}

export function resetLazyLoadWarnings() {
	warned = new WeakMap();
}

export class LazyRef<TModel = any> implements PromiseLike<TModel | TModel[] | null> {
	private cached?: RelationLoad<TModel>;
	private full?: RelationLoad<TModel>;
	private plannedLoad: boolean;

	constructor(
		private readonly context: ActiveContext,
		private readonly owner: any,
		private readonly relation: RelationMeta,
		planned: boolean
	) {
		this.plannedLoad = planned;
	}

	markPlanned() {
		this.plannedLoad = true;
	}

	prime(value: TModel | TModel[] | null, options: { full?: boolean } = {}) {
		const context = this.scopedContext('prime relations');
		const join = this.refreshOwnerKey(context);
		this.plannedLoad = true;
		this.cached = { context, join, promise: Promise.resolve(value) };
		if (options.full) this.full = this.cached;
	}

	clear() {
		this.cached = undefined;
		this.full = undefined;
	}

	load(options: LazyLoadOptions = {}) {
		const context = this.scopedContext('load relations');
		let join: OwnerJoin;
		try {
			join = this.refreshOwnerKey(context);
		} catch (error) {
			this.clear();
			return Promise.reject(error);
		}
		const full = options.full;
		const cached = full ? this.full : this.cached;
		if (cached?.context === context) return cached.promise;
		this.warnIfUnplanned();
		const promise = runTrackedContextOperation(() => context, () => this.loadNow(options, join));
		const pending = { context, join, promise };
		this.cached = pending;
		if (full) this.full = pending;
		void PROMISE_THEN.call(promise, undefined, () => {
			if (this.full === pending) this.full = undefined;
			if (this.cached === pending) this.cached = undefined;
		});
		return promise;
	}

	then<TResult1 = TModel | TModel[] | null, TResult2 = never>(
		onfulfilled?: ((value: TModel | TModel[] | null) => TResult1 | PromiseLike<TResult1>) | null,
		onrejected?: ((reason: any) => TResult2 | PromiseLike<TResult2>) | null
	): PromiseLike<TResult1 | TResult2> {
		return this.load().then(onfulfilled, onrejected);
	}

	private refreshOwnerKey(context: ActiveContext): OwnerJoin {
		const current = {
			generation: modelRelationGeneration(this.owner),
			snapshot: snapshotRelationOwnerLocalKey(
				context, context.meta(this.owner.constructor), this.owner, this.relation,
				`${this.relation.name} relation owner`
			)
		};
		if (this.cached && !sameJoin(this.cached.join, current)) this.cached = undefined;
		if (this.full && !sameJoin(this.full.join, current)) this.full = undefined;
		return current;
	}

	private scopedContext(operation: string) {
		assertModelSnapshotRelationsAllowed(this.owner);
		const context = this.context.transactionScopedContext(operation);
		const descriptor = Object.getOwnPropertyDescriptor(this.owner, 'context');
		const ownerContext = descriptor && 'value' in descriptor ? descriptor.value : undefined;
		if (ownerContext instanceof ActiveContext) ownerContext.transactionScopedContext(operation);
		return context;
	}

	private async loadNow(options: LazyLoadOptions, join: OwnerJoin) {
		const context = this.scopedContext('load relations');
		const ownerMeta = context.meta(this.owner.constructor as ModelConstructor);
		const expectedOwnerId = valueFor(this.owner.data, ownerMeta.idField);
		if (expectedOwnerId === undefined || expectedOwnerId === null) {
			throw new ActiveTsValidationError(`relation owner is missing id field "${ownerMeta.idField}".`);
		}
		assertSafeEntityId(expectedOwnerId, `${ownerMeta.name}.${ownerMeta.idField}`);
		const scopedDatastoreAncestor = (this.owner as any)[MODEL_DATASTORE_WRITE_ANCESTOR] as DatastoreKey | undefined;
		const expectedDatastoreAncestor = scopedDatastoreAncestor ?? (
			ownerMeta.datastore?.ancestor
				? ownerMeta.datastore.ancestor({ model: ownerMeta, id: expectedOwnerId, data: this.owner.data })
				: undefined
		);
		const emitHooks = options.hooks !== false;
		if (emitHooks) {
			await context.runHooks('beforeRelationLoad', {
				model: ownerMeta,
				target: this.owner,
				operation: 'relation',
				meta: { relation: this.relation.name }
			});
			this.scopedContext('load relations');
			context.validateModelInstance(ownerMeta, this.owner, `beforeRelationLoad ${ownerMeta.name}.${this.relation.name} target`, {
				expectedId: expectedOwnerId,
				expectedDatastoreAncestor,
				partial: false
			});
		}
		const ownerLocalKeySnapshot = snapshotRelationOwnerLocalKey(
			context,
			ownerMeta,
			this.owner,
			this.relation,
			`beforeRelationLoad ${ownerMeta.name}.${this.relation.name} target`
		);
		// A beforeRelationLoad hook can change the key used for this lookup.
		// Keep that snapshot on this load only, even if a newer one has started.
		join.snapshot = ownerLocalKeySnapshot;
		let result = await this.resolveNow(options);
		this.scopedContext('load relations');
		if (emitHooks) {
			const resultSnapshot = snapshotRelationResult(
				context,
				this.relation,
				result,
				`afterRelationLoad ${ownerMeta.name}.${this.relation.name}`
			);
			result = await runAfterRelationLoad(context, {
				ownerMeta,
				owner: this.owner,
				relation: this.relation,
				ownerLocalKey: ownerLocalKeySnapshot,
				validateOwner: (label) => {
					context.validateModelInstance(ownerMeta, this.owner, label, {
						expectedId: expectedOwnerId,
						expectedDatastoreAncestor,
						partial: false
					});
				}
			}, resultSnapshot, result, () => { this.scopedContext('load relations'); }) as TModel | TModel[] | null;
		}
		return result;
	}

	private async resolveNow(options: LazyLoadOptions = {}) {
		const context = this.scopedContext('resolve relations');
		const target = this.relation.target() as ModelConstructor;
		const ownerData = this.owner.data ?? {};
		const localValue = valueFor(ownerData, this.relation.localKey);
		if (localValue === undefined || localValue === null) return this.relation.kind === 'many' ? [] : null;
		const targetMeta = context.meta(target);
		const ownerMeta = context.meta(this.owner.constructor as ModelConstructor);
		const ancestor = relationAncestorForOwner(context, ownerMeta, targetMeta, this.relation, this.owner);
		if (this.relation.foreignKey === targetMeta.idField) assertSafeEntityId(localValue, `${this.relation.name} relation key`);
		else assertPortableScalar(localValue, `${this.relation.name} relation key`);
		const ownerJoinKeys = relationTargetJoinKeys(
			targetMeta,
			this.relation,
			localValue,
			ownerData,
			`${ownerMeta.name}.${this.relation.name}`
		);
		const canMatchTargetAncestorFields = ownerJoinKeys.targetJoinKey !== ownerJoinKeys.joinKey;
		const targetHasDatastoreAncestorFields = (targetMeta.datastore?.ancestorFields?.length ?? 0) > 0;
		if (
			this.relation.kind === 'one' &&
			this.relation.foreignKey === targetMeta.idField &&
			(options.full || !this.relation.preload?.length) &&
			!canMatchTargetAncestorFields &&
			!targetHasDatastoreAncestorFields &&
			!contextHasQueryHooks(context, targetMeta)
		) {
			assertSafeEntityId(localValue, `${this.relation.name} relation key`);
			if (this.relation.ancestor || ancestor !== undefined) {
				let query = new QueryBuilder<any>(context, target);
				if (ancestor) query = query.ancestor(ancestor);
				return await query.find(localValue as EntityId).load();
			}
			return await context.loadById(target, localValue as EntityId);
		}
		let query = new QueryBuilder<any>(context, target).where(this.relation.foreignKey, '=', localValue);
		if (ancestor) query = query.ancestor(ancestor);
		if (!options.full && this.relation.preload?.length) {
			const select = relationPreloadSelectFields(
				context,
				targetMeta,
				[{ field: this.relation.foreignKey, op: '=', value: localValue }],
				[this.relation.foreignKey, ...this.relation.preload]
			);
			if (select) query = query.select(...select);
		}
		const limited = !canMatchTargetAncestorFields && this.relation.kind === 'one';
		const rows = limited
			? (await query.limit(targetMeta.datastore?.ancestor ? 2 : 1).load()).list
			: await loadCompleteRelationQuery(query);
		// A child afterQuery hook can change its foreign key. Match the final
		// join key just as grouped includes do, even without ancestor fields.
		const list: TModel[] = [];
		for (let index = 0; index < rows.length; index++) {
			const targetItem = rows[index];
			const foreignValue = valueFor(targetItem.data, this.relation.foreignKey);
			if (foreignValue === undefined || foreignValue === null) continue;
			const keys = relationTargetJoinKeys(
				targetMeta,
				this.relation,
				foreignValue,
				targetItem.data,
				`${targetMeta.name}.${this.relation.foreignKey}`
			);
			// An unscoped owner can only compare the logical foreign key.
			// Keep all matching ancestors so ambiguous one-to-one reads still fail.
			if ((canMatchTargetAncestorFields ? keys.targetJoinKey : keys.joinKey) === ownerJoinKeys.targetJoinKey) {
				list[list.length] = targetItem;
			}
		}
		if (limited) assertUnambiguousDatastoreRelationFallback(ownerMeta, targetMeta, this.relation, ownerJoinKeys, list);
		if (this.relation.kind === 'one') return list[0] ?? null;
		return list;
	}

	private warnIfUnplanned() {
		const context = this.scopedContext('warn about lazy relation loads');
		if (this.plannedLoad || !context.lazyWarningsEnabled()) return;
		const ownerMeta = context.meta(this.owner.constructor as ModelConstructor);
		const key = `${ownerMeta.name}:${this.relation.name}`;
		let contextWarnings = WEAKMAP_GET.call(warned, context) as Set<string> | undefined;
		if (!contextWarnings) {
			contextWarnings = new Set();
			WEAKMAP_SET.call(warned, context, contextWarnings);
		}
		if (SET_HAS.call(contextWarnings, key)) return;
		SET_ADD.call(contextWarnings, key);
		console.warn(
			`active-ts lazy relation "${key}" was loaded without include(). Add include("${this.relation.name}") to batch it explicitly.`
		);
	}
}
