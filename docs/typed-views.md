# Typed views and bound model constructors

This is an additive experimental contract. Existing `view('name')` and `view<T>('name')` calls remain source-compatible; the latter remains a caller assertion, not proof of the serialized shape.

## Bound models

`Account.use(context)` preserves the concrete constructor type, static members, instance methods and data shape. The previous `as typeof Account` workaround is no longer required. Runtime context selection is unchanged. Rebinding remains explicit: applications must not change a global default context per request.

## Define and register a typed view

```ts doc-test=fragment
const summary = defineTypedView<AccountData>()({
  name: 'summary',
  resolve: ({ data }) => ({ id: data.id, handle: data.handle }),
  parse: (value) => summarySchema.parse(value)
});

defineModel<AccountData>({ name: 'account' })
  .id('id')
  .view(summary)
  .attach(Account);

const BoundAccount = Account.use(requestContext);
const account = await BoundAccount.find(id).load();
if (!account || !(await account.can('read', viewer))) throw new Error('Denied');
const dto = await account.view(summary, viewer);
```

`dto` is inferred from `parse`. The registered wrapper always awaits the parser, including legacy string reads. A typed read checks the exact registered resolver identity, so another same-name descriptor or replaced metadata cannot silently change the contract.

Callbacks are captured when the frozen descriptor is created. Configuration accepts only `name`, `resolve`, and `parse` as enumerable own data properties; getters, symbols, hidden or inherited properties are rejected. Callback-bearing configuration is not passed to the ORM's stored-data validator. A dedicated fresh-process test covers this boundary independently of the rest of the test suite.

`parse` is public so a transport layer can reuse the output contract. Calling it alone does not load or authorize a model. If a parser transforms rather than merely validates, do not apply it twice; a transport integration must choose an explicit validation/serialization boundary.

## Apply a policy and view to an existing row

When another service has already loaded the row, use `createViewContext()` to avoid registering a store just to evaluate a policy and a view. Create one context per request and pass it to the model explicitly. Keep the row and the viewer scoped to the same request.

```ts doc-test=typecheck
import { createViewContext, defineModel, defineTypedView, Model } from 'active-ts';

type NoteRow = { id: number; ownerId: number; title: string; body: string };
class Note extends Model<NoteRow> {}

const title = defineTypedView<NoteRow>()({
  name: 'title',
  resolve: ({ data }) => data.title,
  parse(value) {
    if (typeof value !== 'string') throw new TypeError('Invalid title');
    return value;
  }
});

defineModel<NoteRow>({ name: 'note', cache: false })
  .id('id')
  .policy('read', ({ data, viewer }) => typeof viewer === 'number' && data.ownerId === viewer)
  .view(title)
  .attach(Note);

export async function readTitle(row: NoteRow, viewerId: number) {
  const note = new Note(row, createViewContext());
  if (!(await note.can('read', viewerId))) throw new Error('Denied');
  return note.view(title, viewerId);
}
```

Each call creates a fresh context with its own model metadata and loaders. It has no store, cache or search adapter. Operations that reach a store lookup, such as loading or creating a row, fail with `ActiveTsConfigurationError`. A model constructed from a row remains unpersisted and cannot be saved. Models that require a distributed cache still need a configured context.

Only models bound to this context use it. Unbound calls keep their usual context. Your callbacks can still call other services. Use `createActiveTs` when policies or views need registered adapters.

## Boundaries that remain unchanged

Views do not authorize reads. Perform request-level checks, tenant-scoped lookup and record policies before exposing data. Partial projected models cannot run views. Both callbacks remain inside the existing tracked view operation. An awaited parser rejection inside a transaction rolls back surrounding writes. Models returned after successful commit intentionally rebind to their root context and can be read or saved afterward; they are not expired transaction handles.

The ORM does not introduce a JSON-only DTO restriction; transport adapters may restrict types further. Typed descriptors are server metadata, not browser data. Field selection, nested graph planning, client caches, mutation automation and default-context request scoping are not implemented here.

## Verification

Run `pnpm typecheck`, `pnpm test`, and `pnpm pack:smoke` using the repository lockfile. New runtime cases are in `test/typed-view-regression.test.ts` and `test/typed-view-options-regression.test.ts`. Positive/negative type contracts are in `test/typed-view-types.ts`. Use actual PR CI results rather than an isolated constructor-inference reproduction as evidence of complete-package compatibility.
