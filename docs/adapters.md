# Adapters

Adapters created by the PostgreSQL, MongoDB, Datastore, Firestore, and Redis/Valkey
factories expose an optional `close()` lifecycle method. Retain the factory result and call
`await adapter.close?.()` after application work and transactions have stopped.
It closes only the pool/client created internally by that factory. An injected
`pool` or `client` remains caller-owned, so adapter close is a no-op for those
resources. Concurrent calls share one attempt, successful calls are idempotent,
and a failed close can be retried. Transaction handles do not own their parent
connection. Context and middleware handles do not transfer resource ownership;
close the original factory result.

`@google-cloud/datastore` has no top-level close; a Datastore adapter that built
its own SDK client closes the per-service GAPIC clients the SDK has opened, and
later calls on that client fail instead of opening a new channel. A Datastore
namespace store factory owns the client it creates, so call
`await namespaceStores.close()` rather than closing the adapters returned by
`forNamespace()`, which share that client and do not own it.

After a Firestore adapter starts closing a client it owns, its reads, queries,
writes and transactions reject immediately: the Firestore SDK otherwise leaves
reads issued after `terminate()` pending forever.

In Workers, adapters receive an injected client, so `close()` is a no-op there;
see [closing clients in Workers](workers.md#closing-clients-in-workers) for who
owns the client and when to close it.

Adapters isolate active-ts from backend SDKs. Applications register adapters in
an `ActiveContext`; models select adapters by metadata or by context defaults.

## Store Adapters

| Adapter | Package import | Peer dependency | Notes |
| --- | --- | --- | --- |
| Memory | `active-ts/adapters/store/memory` | none | deterministic tests and local examples |
| Datastore | `active-ts/adapters/store/datastore` | `@google-cloud/datastore` | preserves Datastore key metadata as a symbol; uses Datastore aggregation queries when available |
| Datastore injected | `active-ts/adapters/store/datastore-injected` | injected SDK client | no runtime SDK loader; see [Workers](workers.md) for validation limits |
| Firestore | `active-ts/adapters/store/firestore` | `@google-cloud/firestore` | validates paths; optimizes `count`; numeric aggregates require validated scans |
| MongoDB | `active-ts/adapters/store/mongodb` | `mongodb` | validates names; pipelines count/sum/avg |
| PostgreSQL | `active-ts/adapters/store/postgresql` | `pg` | stores row data in JSONB; optimizes aggregates with SQL |
| SQLite | `active-ts/adapters/store/sqlite` | built-in `node:sqlite` | persistent files or memory; SQL queries, aggregates, unique indexes and transactions |

### Portable Store Capability Matrix

This table describes the built-in adapters' root-handle capabilities. **Yes**
means an adapter advertises the portable contract; **No** means that contract is
unavailable. Requests for unsupported query features are rejected. This is not
a record of which services a particular test run exercised.
See [capability evidence](testing.md#capability-evidence) for the shared checks
and the distinction between support and rejection coverage.

| Portable feature | Memory | PostgreSQL | MongoDB | Datastore | Firestore | SQLite |
| --- | --- | --- | --- | --- | --- | --- |
| `query().select()` | Yes | **No** | Yes | Yes | Yes | Yes |
| Portable cursor | Yes | No | No | Yes, outside transactions | No | No |
| Offset | Yes | Yes | Yes | Yes | Yes | Yes |
| OR branches | Yes | Yes | Yes | No | No | Yes |
| Nested field paths and numeric comparisons | Yes | Yes | Yes | Yes | Yes | Yes |
| `arrayContains` | Yes | No | Yes | No | Yes | No |
| `textContains` / `jsonContains` | Yes | No | No | No | No | No |
| `startsWith` | Yes | Yes | Yes | No | No | Yes |
| Missing fields match `isNull` | Yes | Yes | Yes | Yes | No | Yes |
| JavaScript UTF-16 string order (`utf16StringOrder`) | Yes | Yes | No | No | No | Yes |
| Aggregate helpers | Yes | Yes | Yes | Conditional | Yes | Yes; scalar metadata for min/max |
| Transactions | Yes | Requires pool `connect()` | Requires client `startSession()` | Requires SDK `transaction()` | Yes | Yes |
| Transaction point-read conflict detection | Yes | **No** | With transactions | With transactions | Yes | No |
| Optimistic `expectedVersion` writes | Yes | Yes | Yes | Requires SDK `transaction()` | Yes | Yes |
| Unique schema indexes | No | Yes | Yes | No | No | Yes |
| Trusted native query payloads | No | Yes | Yes | Yes | Yes | No |

Capability omission defaults to unsupported. The legacy ambiguous `contains`
operator is unsupported by every built-in store; use the explicit containment
operators above. Datastore alone supports Datastore ancestor and read-policy
metadata. Its aggregate capability depends on SDK aggregation support or an
explicitly enabled scan fallback; a successful fallback is not evidence of a
bounded backend scan. See [aggregate optimization](#aggregate-optimization).

PostgreSQL portable string equality uses deterministic `C` collation. Ordering,
range filters, and string min/max use reversible comparison keys that match
JavaScript UTF-16 ordering, including supplementary Unicode characters, regardless
of the database locale. The keys are computed in the query; existing JSON indexes
and their uniqueness rules stay unchanged, and text ordering can require a sort
rather than using those indexes. Native SQL keeps its chosen PostgreSQL collation.

`capabilities.utf16StringOrder` marks a store whose portable string sorts,
range filters, string `min`/`max`, and continuation cursors follow JavaScript's
UTF-16 code-unit order, as Memory, PostgreSQL, and SQLite do. MongoDB,
Datastore, and Firestore declare it `false`: they compare strings natively by
Unicode code point, which is UTF-8 byte order. The two orders agree unless, at
the first position where two strings differ, one has a character in
U+E000–U+FFFF (private use, compatibility ideographs, presentation and
halfwidth/fullwidth forms, U+FFFD) and the other a supplementary character
(U+10000 and above, such as most emoji). By code point `'\uFFFF' < '\u{10000}'`;
in UTF-16, where a supplementary character starts with a surrogate from U+D800,
`'\u{10000}' < '\uE000'`. Equality is unaffected. Native string comparisons on
those stores use code-point order. In-process scan fallbacks use UTF-16 order.
The per-adapter details follow the
portable `orderBy()` notes under [aggregate optimization](#aggregate-optimization).
`runStoreAdapterDifferentialContract()` skips the cases that depend on it
unless both adapters declare it.

PostgreSQL portable projection is deliberately unsupported in this version.
Both model `query().select()` and a direct store query with `plan.select` must
reject; do not remove the selection or return full rows as a projection
fallback. A rejection test establishes this boundary, not SQL partial-model
support. An application Typed View can still project a full loaded model into
a DTO, but that does not reduce the columns or JSONB data fetched by the store.

Transaction handles have a narrower surface than the root table. All hide
schema and nested `transaction()` methods. Memory and PostgreSQL advertise
`savepoint: true` on transaction handles, while their root handles advertise
`savepoint: false`. MongoDB and Firestore transaction queries reject native
payloads; Firestore also disables transaction aggregates. Datastore disables
portable cursors and read-policy options inside transactions. Read-only
`ActiveContext` transaction handles reject writes and native reads. Low-level
PostgreSQL read-only transactions can still execute native SELECT queries,
subject to PostgreSQL's SQL read-only restrictions. See the
[transaction option and savepoint table](extensions.md#transactions) for
backend-specific options, retry behavior, and lifetime rules.

`transactionConflictDetection` and `optimisticLock` are separate contracts.
PostgreSQL's ordinary transaction support does not promise to detect a stale
application read followed by an unversioned write. Use explicit version checks
or an appropriate application-owned isolation/locking strategy. Memory's
conflict checks are useful for tests and do not establish PostgreSQL isolation
behavior. Likewise, query limits bound returned rows; they do not bound SQL
statement count, scanned rows, callback work, or per-parent top-k cost.

PostgreSQL model and index identifiers still use active-ts portable schema
identifier rules. The adapter-level `schema` option is a PostgreSQL schema
identifier and is SQL-quoted by the adapter, so it may use PostgreSQL quoted
identifier syntax as long as it is non-empty, has no null bytes, and fits the
PostgreSQL identifier byte limit.

Supported peer ranges:

- `pg`: `^8.0.0`
- `mongodb`: `^7.0.0`
- `@google-cloud/firestore`: `^8.0.0`
- `@google-cloud/datastore`: `^10.0.0`

Example:

```ts doc-test=typecheck
import { createMongoStoreAdapter } from 'active-ts/adapters/store/mongodb';

const store = await createMongoStoreAdapter({
	url: process.env.MONGODB_URL,
	dbName: 'app'
});
```

Datastore models can declare ancestor key and unindexed-field metadata:

```ts doc-test=typecheck
import { Model, createActiveTs, datastoreKey, defineModel, type ActiveContext } from 'active-ts';
import {
	createDatastoreIndexYaml,
	createDatastoreStoreAdapter
} from 'active-ts/adapters/store/datastore';

type CommentData = {
	id: number;
	postId: number;
	body: string;
	updatedAt: number;
	moderation: {
		state: string;
		reviewedAt: number;
	};
};

class Comment extends Model<CommentData> {}

const datastore = await createDatastoreStoreAdapter({
	namespace: process.env.DATASTORE_NAMESPACE,
	datastoreOptions: { projectId: process.env.GOOGLE_CLOUD_PROJECT }
});
const context: ActiveContext = createActiveTs({
	defaultStore: 'datastore',
	stores: { datastore }
});

defineModel<CommentData>({ name: 'comment', store: 'datastore' })
	.id('id')
	.validate((input) => input as CommentData)
	.fieldType('updatedAt', 'number')
	.fieldType('moderation.reviewedAt', 'number')
	.index('updatedAt', { name: 'by_updated_at', directions: ['desc'] })
	.index('moderation.reviewedAt', { name: 'by_reviewed_at', directions: ['desc'] })
	.datastore({
		ancestor: ({ data }) => data ? datastoreKey('post', data.postId) : undefined,
		ancestorFields: ['postId'],
		unindexed: ['body']
	})
	.attach(Comment);

const ScopedComment = Comment.use(context) as typeof Comment;
const postKey = datastoreKey('post', 1);
await ScopedComment.ancestor(postKey).find(10).load();
await ScopedComment.ancestor(postKey).find(10).update({ body: 'edited' });
await ScopedComment.ancestor(postKey).find(10).delete();
await ScopedComment
	.under(postKey)
	.where({ postId: 1 })
	.orderBy({ field: 'updatedAt', direction: 'desc' })
	.load();
await ScopedComment
	.under(postKey)
	.where('moderation.state', '=', 'pending')
	.select('moderation.state', 'moderation.reviewedAt')
	.load();

const schemaPlans = await context.schemaPlan([Comment]);
const indexYaml = createDatastoreIndexYaml([context.meta(Comment)]);
```

Ancestor metadata is used for Datastore writes and `ancestor()`/`under()` query
scopes. Use `Model.ancestor(parent).find(id).load()` for parent-scoped id
lookups; direct `Model.find(id)` remains intentionally rejected for
ancestor-backed Datastore models because it cannot identify the parent key. For
low-level store calls, use `datastoreAncestorOptions(parentKey)` instead of
hand-writing `meta.datastoreAncestor`; it returns a typed options object accepted
by Datastore direct reads and writes.
`createDatastoreIndexYaml()` renders declared model indexes as Google Cloud
Datastore `index.yaml` content with the declared `asc`/`desc` direction for
each indexed field. Models that declare an ancestor resolver emit both
`ancestor: yes` and `ancestor: no` variants because active-ts supports scoped
and unscoped queries for those kinds; ordinary models emit only
`ancestor: no`. Because active-ts appends the model id as an ascending stable
tie-breaker for sorted limited or offset queries, Datastore schema plans and
generated `index.yaml` entries include that id field when it is not already
declared.
`context.schemaPlan([Model])`, direct `store.schema.plan([meta])`, and
`context.schemaApply([Model], { mode: 'safe' })` report Datastore composite
indexes as `status: 'manual'` deployment intent; they do not create remote
Datastore indexes. Use the plan in CI/review, generate the matching
`index.yaml`, and deploy that configuration through the Google Cloud Datastore
index workflow.

Portable Datastore filters, sorts, selections, and aggregate fields accept safe
dotted property paths such as `moderation.state`. Exact nested `fieldCodec()`
paths encode query operands before they reach the SDK. As with top-level Google
store sorts, every dotted sort field must be materialized on all matching rows
and declared with `fieldType()`; include composite dotted paths in model indexes
so schema plans and `createDatastoreIndexYaml()` emit the required properties.

Portable selections normally read complete Datastore entities and project
fields in active-ts. This preserves rows whose selected property is missing and
avoids duplicate rows from array property projections. An exact
`.select(idField)` is the safe exception: the adapter uses SDK
`select('__key__')` and reconstructs the typed id from the returned entity key.
If an injected client does not expose a reliable SDK key symbol, active-ts keeps
the full-row fallback. Transaction overlay queries also keep full rows so they
can merge buffered writes correctly.

Datastore adapters accept a `gaxOptions` provider for request deadlines and
cancellation. It runs immediately before each Datastore RPC the adapter starts,
in the caller's async context, and receives the `operation`: `lookup`,
`runQuery`, `runAggregationQuery`, `beginTransaction`, `commit` or `rollback`.
Return SDK `gaxOptions` for that call, or `undefined` to send the call
unchanged. The returned object is passed as-is, so it may hold a transport's
cancellation handle:

```ts doc-test=typecheck
import { AsyncLocalStorage } from 'node:async_hooks';
import { createDatastoreStoreAdapter } from 'active-ts/adapters/store/datastore-injected';

declare const client: object;
declare const keySymbol: symbol;

// The request handler stores its absolute deadline here for the request's duration.
const requestDeadline = new AsyncLocalStorage<number>();

const store = await createDatastoreStoreAdapter({
	client,
	keySymbol,
	gaxOptions: () => {
		const deadline = requestDeadline.getStore();
		return deadline === undefined ? undefined : { timeout: Math.max(1, deadline - Date.now()) };
	}
});
```

Writes outside a transaction that receive options use the SDK's `save()` with
`method: 'insert'` or `'update'`, because `insert()` and `update()` take no call
options; bulk writes use `save()` and `delete()`. Transaction-scoped writes only
buffer mutations, so their options reach the Commit. Explicit transaction
`native` options win over the provider for the same key. ID inventory and
repair helpers do not call the provider.

After any failed Commit, a `@google-cloud/datastore` transaction sends its
own Rollback without call options and rejects `commit()` only once that
Rollback returns, so it can wait up to the SDK's default 60-second Rollback
deadline. The adapter takes that Rollback over for transactions and atomic bulk
mutations: while a Commit runs, it shadows `rollback()` on the transaction
object it created, so the SDK's call returns without an RPC. After the Commit
fails, the adapter sends the one Rollback itself, before it retries or reports
the failure, with the provider's `rollback` options merged under
`native.rollbackGaxOptions`, in the caller's async context. Commit failures
keep their classification: `ABORTED` is still retried or reported as a
conflict, a definitive rejection is still the SDK error, and any other failure
is still an unknown outcome. A failed Rollback, or a provider that throws for
it, does not replace the commit error; when the provider throws, the adapter
skips the Rollback and the transaction expires on the server. A frozen or
non-extensible transaction object keeps the SDK's own Rollback, without
options, and the adapter sends none, so a Rollback is never sent twice. A
client whose `commit()` does not roll back by itself still gets no Rollback
after a failed Commit. ID repair transactions do not take the Rollback over:
after a failed repair Commit, the SDK's Rollback does not carry the helper's
`rollbackGaxOptions`.

Give `rollback` options that still work once the request is cancelled or out of
time. A provider that returns the request's cancellation handle or remaining
deadline for every operation also applies it to the Rollback after a failed
Commit. That Rollback then fails locally and never reaches Datastore: the
transaction keeps its locks until the server expires it, and other writers to
the same entities wait and then fail with `ABORTED`. In a Worker, against the
Datastore-mode emulator, the next write to an entity after such a cancelled
Commit failed with `ABORTED: Transaction lock timeout` after 6 seconds; with
separate Rollback options it succeeded in 76 milliseconds. Return a short
budget of its own for `rollback`:

```ts doc-test=typecheck
import { AsyncLocalStorage } from 'node:async_hooks';
import { createDatastoreStoreAdapter } from 'active-ts/adapters/store/datastore-injected';

declare const client: object;
declare const keySymbol: symbol;

const requestDeadline = new AsyncLocalStorage<number>();

const store = await createDatastoreStoreAdapter({
	client,
	keySymbol,
	gaxOptions: ({ operation }) => {
		// The Rollback must reach Datastore even when the request has no time left.
		if (operation === 'rollback') return { timeout: 5_000 };
		const deadline = requestDeadline.getStore();
		return deadline === undefined ? undefined : { timeout: Math.max(1, deadline - Date.now()) };
	}
});
```

A transport's cancellation handle needs the same care; see
[Rollback after a cancelled request](workers.md#rollback-after-a-cancelled-request).

Datastore key encoding is selected once per adapter. The default
`keyEncoding: 'active-ts'` preserves active-ts's canonical physical names:
numeric `17` is stored as the Datastore name `number:17`, while string `"17"`
is stored as the name `string:17`. Use `keyEncoding: 'native'` for existing
Google Datastore data whose SDK keys use numeric IDs for numbers and names for
strings:

```ts doc-test=fragment
const datastore = await createDatastoreStoreAdapter({
	client,
	keyEncoding: 'native'
});
```

Native encoding preserves the ID type in every root and ancestor key segment.
Thus number `17`, string `"17"`, and string `"number:17"` address three distinct
Datastore keys. Returned SDK keys are decoded from their `id` versus `name`
fields, and transactions use the same encoding as their parent adapter.
Numeric native IDs must be nonzero because Datastore reserves numeric ID `0`
for incomplete keys. Negative IDs round-trip for legacy data, but Google
discourages them and warns that future support is not guaranteed. Safe integers
use JavaScript numbers. For a signed 64-bit numeric ID outside JavaScript's
safe-integer range, use the opaque branded value returned by
`datastoreInt64Id()` in payload IDs, direct reads, query operands, bulk entries,
and every ancestor segment:

```ts doc-test=fragment
import { datastoreInt64Id, datastoreInt64IdValue } from 'active-ts';

const accountId = datastoreInt64Id('9223372036854775807');
const decimal = datastoreInt64IdValue(accountId);
```

Do not construct or persist the reserved wrapper representation manually.
The adapter rejects the reserved int64 wrapper in a physical string key
name, including ancestor names and ID repair manifests. Use the SDK's numeric
key field for these IDs. Ordinary decimal string names remain distinct.
`datastoreInt64Id()` accepts only canonical, nonzero signed int64 decimals that
cannot be represented safely as a number, and native key construction requires
the SDK client's `int()` helper. Payload IDs must use the same ID representation
as their physical key.

Before moving an existing kind to active-ts, inventory the SDK key `id`/`name`
and the payload ID for every row. Legacy data may contain a numeric physical key
`17` alongside payload ID `"17"`; active-ts rejects that mismatch to prevent
identity aliasing. Rewrite mismatched rows
under an explicit migration manifest before enabling the adapter. Represent the
default namespace as `undefined`, not an empty string, and inventory each
non-default namespace independently. Active-ts rejects `namespace: ''` at key,
adapter, context, inventory, and repair boundaries because the Datastore SDK can
alias it to the default namespace while an application might otherwise assign it
a distinct cache scope or physical identity. Applications upgrading from a build
that accepted an empty namespace should replace it with `undefined`, clear the old
entity-cache scope, rebuild search indexes, migrate queued outbox records, and
regenerate inventory and repair manifests instead of editing reviewed digests.

`inventoryDatastoreIds()` performs that inspection directly through a raw SDK
client without passing incompatible rows through the ORM adapter:

```ts doc-test=fragment
import { Datastore } from '@google-cloud/datastore';
import {
	inventoryDatastoreIds,
	type DatastoreIdInventoryIssue
} from 'active-ts/adapters/store/datastore';

const client = new Datastore({ projectId: process.env.GOOGLE_CLOUD_PROJECT });
const issues: DatastoreIdInventoryIssue[] = [];
const report = await inventoryDatastoreIds({
	client,
	kind: 'account',
	namespace: process.env.DATASTORE_NAMESPACE,
	pageSize: 500,
	onIssue: (issue) => {
		issues.push(issue);
	}
});

console.log(report.counts, issues);
```

The helper scans every page without a projection, preserves each key's full
ancestor path and whether every segment uses an SDK numeric `id` or string
`name`, and awaits `onIssue` for constant-memory manifest output. It reports
matching rows, type/value drift, missing or invalid payload IDs, and valid
Datastore numeric IDs that exceed active-ts's safe-integer range. Malformed SDK
keys, missing cursors, and repeated non-empty pages abort the scan rather than
returning an incomplete report. The Datastore emulator repeats its terminal
cursor with an empty page; that exact no-progress page is treated as the end.
A whole-kind query is not a transactional snapshot and may be eventually
consistent, so quiesce writers and rerun the inventory until consecutive
reports are stable before cutover. The helper is read-only; it never rewrites
mismatches.

Pure type drift can then be converted into a versioned, JSON-serializable
repair manifest. The recommended `key-wins` policy preserves the complete
physical key and changes only the payload ID type:

```ts doc-test=fragment
import {
	applyDatastoreIdRepairManifest,
	createDatastoreIdRepairManifest
} from 'active-ts/adapters/store/datastore';

const manifest = createDatastoreIdRepairManifest({
	report,
	issues,
	// Derive this from project, database, and endpoint configuration.
	target: 'gcp:my-project/(default)@datastore.googleapis.com',
	policy: 'key-wins',
	// Preserve the dataset's exact unindexed-field list, including [].
	excludeFromIndexes: ['body']
});

// Persist and review JSON.stringify(manifest) before this explicit apply step.
const approvedDigest = manifest.digest;
const applied = await applyDatastoreIdRepairManifest({
	client,
	manifest,
	target: 'gcp:my-project/(default)@datastore.googleapis.com',
	confirm: approvedDigest
});
```

Each inventory run assigns one UUID and contiguous issue indexes to its report
and callback rows. Its `issueDigest` also binds their ordered key paths,
payloads, classifications, and reasons to the report. Planning verifies that
every supplied issue comes from that exact run without content changes, that
all reported anomalies are captured, permits only
`type-mismatch` rows, rejects duplicate sources and targets, and requires the
inventory counts to contain no value mismatches, invalid IDs, missing IDs, or
unsupported keys. Those classifications require a model-specific manual
migration; active-ts never guesses which value is authoritative. Every apply
operation starts a separate Datastore transaction, rereads the source payload,
and aborts on stale inventory. An in-place repair is idempotent when its payload
was already fixed.

Use `policy: 'payload-wins'` only when the payload type is the intended public
identity. It changes the leaf key and therefore also requires
`allowKeyMoves: true`. Each transaction verifies that the target key is absent,
inserts the target, and deletes the source; manifest planning rejects move
chains and swaps. The plan must also declare `descendantPolicy:
'verified-none'` or `'migrated-separately'`; active-ts does not infer descendant
ownership. It does not move descendant entities or rewrite foreign keys,
ancestor resolver fields, Redis keys, search object IDs, or external
references. Inventory and migrate those dependencies explicitly before moving
a parent key.

`excludeFromIndexes` is mandatory because the Datastore SDK does not return the
original per-property exclusion flags when it reads an entity. Supply the exact
unindexed-field list so a rewrite neither creates unwanted indexes nor fails on
large values.

The SDK decodes stored integers and doubles to the same JavaScript number and
writes any integer-valued number back as an integer, so a plain copy would store
the double `10` as an integer, `1e21` as the integer `1`, and `2 ** 60` as an
integer the SDK cannot read back. Apply therefore reads each entity with the
SDK's `wrapNumbers: true` option and writes every property other than the ID
field with its stored number type: integers stay integers, including those
outside JavaScript's safe-integer range, and doubles stay doubles, including
integer-valued ones such as `10`, `1e21`, `2 ** 60`, and `-0`, which it wraps
with the client's `double()` helper. Preflight rejects a manifest with
`ActiveTsConfigurationError` before the first transaction if such a value needs
`double()` and the client has none. Pass the `@google-cloud/datastore` client or
one whose client and transaction `get()` honor `wrapNumbers`: a client that
ignores it returns integers as plain numbers, which the helper would write back
as doubles. The repaired ID field takes the replacement ID in the SDK's
encoding, so a number ID is stored as an integer. Other SDK conversions still
apply: a geo point decodes to a plain object and is written back as an embedded
entity, a timestamp decodes to a `Date`, which drops digits below a
millisecond, an embedded entity loses its key, and a value loses its `meaning`.
Migrate kinds with such values separately.

If a later operation fails after earlier per-row
transactions committed, the helper throws `ActiveTsCommittedTransactionError`;
its `result` reports processed, repaired, already-repaired, and indeterminate
counts. A commit RPC can fail after the server committed, so an indeterminate
count requires a fresh inventory rather than replaying the old manifest.
`target` is copied into the reviewed manifest and must match at apply time; use
an environment-derived project/database/endpoint fingerprint so a staging
manifest cannot be accidentally applied through a production client. The
manifest digest covers its target, inventory identity, policy, keys, payload
expectations, and index exclusions. Record that digest separately during
review and pass the approved value as `confirm`; a changed manifest invalidates
the approval. Quiesce writers for the entire inventory/apply/rerun window,
rerun inventory after any partial result, and clear or rebuild external cache
and search data before routing traffic to active-ts. The repair helper
intentionally performs no cache or search invalidation.

Direct Datastore queries support opaque SDK continuation cursors through the
normal query API:

```ts doc-test=fragment
const firstPage = await Comment.query().orderBy('updatedAt').limit(100).load();
const nextPage = firstPage.more && firstPage.cursor
	? await Comment.query()
		.orderBy('updatedAt')
		.limit(100)
		.cursor(firstPage.cursor)
		.load()
	: undefined;
```

active-ts wraps the SDK cursor in a versioned Datastore envelope; treat it as
opaque and pass it back unchanged. A page that reports more results without an
advancing SDK `endCursor` fails instead of returning a looping cursor. The
envelope's SHA-256 query fingerprint binds accidental reuse to the
resolved project, database, namespace, model, query, read policy, key
encoding, and `typedNumbers: 'double'` encoding. It is a consistency check, not a keyed MAC or an authorization
mechanism; do not treat cursor contents as authenticated application input.
Native query callbacks remain responsible for their own cursor format.

Both the memory store and Datastore enforce the 4,096-character limit on the
final encoded cursor. When a valid sort position or SDK cursor is too large
after wrapping, the page still contains its rows and reports `more: true`
without a cursor. Check both fields before continuing. Restart with a shorter
sort key or a different page boundary if you need to traverse the whole
result. Malformed or oversized raw SDK cursors still produce an error.

Queries that filter and sort in process, which are the portable candidate path
and query scan fallback described under
[aggregate optimization](#aggregate-optimization), page through the same
`limit()`/`cursor()` API with a keyset cursor of their own. No single SDK
cursor can mark a page boundary there, because the rows are filtered and
reordered after they are read. The cursor instead holds the sort values and id
of the last row of the page, in a separate versioned envelope, and the next
call continues after that position in the plan's order. The logical id breaks
ties on the requested sort fields. For ancestor queries and models that declare
an ancestor, a digest of the ancestor key breaks any remaining ties. This keeps
rows with the same id under different parents distinct even if the SDK changes
their order between reads. Restart these queries from the first page when
upgrading from a count-based v1 keyset cursor. Other keyset cursors and SDK
continuation cursors keep their existing formats.

- Cost: every page reads all candidate entities again, or the whole kind for
  scan fallback, then filters and sorts them before it returns `limit` rows.
  Paging a result of N rows in pages of P therefore reads the candidates about
  N / P times. The cursor bounds the rows returned, not the work per page.
- Consistency: each page is a separate read. Without a read time, a row
  created, deleted or re-sorted between two pages can be missing from the
  pages or, when its sort value moved past the position, appear twice. Rows
  that did not change are neither repeated nor skipped, because the position
  includes the full tie-breaker, even if the previous boundary row was deleted.
  Pass the same `readAt()` value on every page to page one snapshot; a cursor
  issued at one read time is rejected at another.
- Binding: the fingerprint covers what the native one does, plus the path
  that issued the cursor and the position it carries. A cursor from another
  query, sort, projection, read policy, namespace, ancestor, key encoding or
  `typedNumbers` setting, an SDK cursor envelope, and an edited cursor all fail
  with the same `Invalid Datastore continuation cursor` configuration error as
  an invalid SDK cursor envelope, before any backend read. As above, this is a
  consistency check and not an authorization mechanism.
- Limits: a cursor is at most 4,096 characters. When the last row's sort
  values do not fit, or one of them is not a sortable scalar, the page reports
  `more: true` without a cursor; sort such results by a shorter scalar field.
  A scan fallback that could not read the whole kind also reports
  `more: true` without a cursor. Transaction queries, which merge buffered
  writes into the result, still neither return nor accept cursors.

Existing page-number routes can use the portable `offset()` API during a
migration:

```ts doc-test=fragment
const pageSize = 50;
const page = 3;
const result = await Comment.query()
	.orderBy('updatedAt')
	.offset((page - 1) * pageSize)
	.limit(pageSize)
	.load();
```

Direct Datastore queries map this to SDK `Query.offset()`, including ancestor
queries. Buffered transaction reads instead apply offsets after buffered
creates, updates, and deletes are merged so page boundaries reflect the
transaction view. Offset pagination is compatibility-oriented: Datastore still
processes skipped entities, so use continuation cursors for deep pages and batch
jobs. `offset()` and `cursor()` are mutually exclusive on every query path: a
plan with both is rejected before any read. An offset on the first page is
fine; its cursor continues after the last row that page returned.

Datastore point-in-time and explicit-consistency reads are available without a
native callback. `readAt()` accepts an epoch-millisecond number or `Date`, while
`readConsistency()` accepts `strong` or `eventual`:

```ts doc-test=fragment
const readTime = new Date('2026-07-17T00:00:00.000Z');

const snapshot = await AuditRecord.find(42).readAt(readTime).load();
const page = await AuditRecord
	.query()
	.readAt(readTime)
	.orderBy('createdAt')
	.limit(100)
	.load();
const historicalCount = await AuditRecord.query().readAt(readTime).count();
const eventuallyConsistent = await AuditRecord
	.query()
	.readConsistency('eventual')
	.load();
```

For ancestor-backed models, scope the query before the historical id lookup:

```ts doc-test=fragment
const snapshot = await AuditRecord
	.ancestor(parentKey)
	.readAt(readTime)
	.find(42)
	.load();
```

`Model.find(id).readAt(...).load()` bypasses active-ts entity caches and does not
backfill them, so a historical row cannot replace the current cached value.
Queries and aggregates do not use entity caches. Models returned by `readAt()`
are read-only: instance `save()` and `delete()` fail before hooks or store calls.
Their instance `include()` and `ref()` operations also reject before relation
hooks or reads, including previously retained lazy refs; load each related
snapshot explicitly using the same `readAt()` policy.
Restore data deliberately with a current-state static update that selects the
fields to copy, or use the low-level store API when exact replacement semantics
are required. `readConsistency()` results are current-read models and remain
writable. Historical or explicitly consistent reads reject `include()` because
related rows would otherwise be loaded at a different snapshot; load each
relation explicitly with the same policy. They also reject query-builder
`find().update()` and `find().delete()`.

Low-level store handles can use the typed helper. Its optional `ancestor` field
combines the read policy and direct-read scope without hand-written metadata:

```ts doc-test=fragment
import { datastoreReadOptions } from 'active-ts';

const options = datastoreReadOptions({ readTime, ancestor: parentKey });
const snapshot = await context.store('datastore').get(meta, 42, options);
```

`readTime` and `consistency` are mutually exclusive. Active-ts maps the policy
to the second SDK argument for `get()`, `runQuery()`, and
`runAggregationQuery()`, including every query-scan fallback page and min/max
probe. Reuse the same `readAt()` value when following a continuation cursor.
The Datastore SDK sends that `readTime` with whole-second precision: it floors
the epoch milliseconds to seconds (checked in SDK 10.1.0 and 11.1.0). A read
time inside the current second therefore selects the snapshot at the start of
that second, so `readAt(Date.now())` can omit a write committed a few
milliseconds earlier. To observe a write, use a whole-second read time taken
after that second has ended, or use `readConsistency('strong')` for a current
read.
Low-level `getMany()` calls with more than 1,000 unique IDs are split into SDK
lookup chunks only inside a Datastore transaction or with an explicit
`datastoreReadOptions({ readTime })`; otherwise they fail before backend access
instead of combining rows from different snapshots. Multi-spec aggregate scan
fallbacks likewise require a transaction or explicit `readTime`.
Datastore transactions reject per-operation read policies because the SDK does
not allow `readTime` or read consistency inside a transaction. Native query and
aggregate callbacks also reject the high-level policy because active-ts cannot
force a callback's SDK calls to use it; pass SDK read options inside that
callback when deliberately using the low-level escape hatch. Backend retention
and valid point-in-time windows remain Datastore service constraints.

Do not mix `active-ts` and `native` entities in the same database, namespace,
and kind. A valid native string name such as `"number:17"` is indistinguishable
from the physical name used for active-ts numeric ID `17`, so the adapter does
not perform fallback or dual reads. Choose the mode that matches the dataset
and migrate physical keys explicitly before changing it.

Datastore key compatibility does not make independently implemented caches
compatible. Use a single-writer cutover, disable entity caching during a
dual-writer window, or implement application-owned invalidation through the
generic plugin, transaction, and outbox APIs before either side writes shared
entities. Never assume that cache keys, codecs, or invalidation protocols are
interchangeable merely because the backing Datastore keys match.

Datastore orders values by type before value, and every integer sorts below
every double, so the integer `10` sorts below the double `9.99`. The SDK writes
an integer-valued JavaScript number as an integer and any other number as a
double. With the default `typedNumbers: 'sdk'`, a `fieldType(path, 'number')`
field holding both kinds of value is therefore compared by representation in
native operations: `price > 9.5` over `9.99` and `10` returns only `9.99`, an
ascending sort returns `10` before `9.99`, a typed `min('price')` returns `10`,
and continuation cursors page in that order. Equality matches only a value of
the same representation. Fields without `fieldType()` metadata are not
affected: their portable candidate filters widen numeric bounds across both
representations and compare in process.

Set `typedNumbers: 'double'` to store every value of a typed number field as a
Datastore double:

```ts doc-test=fragment
const datastore = await createDatastoreStoreAdapter({
	client,
	typedNumbers: 'double'
});
```

The adapter then wraps every number at each `fieldType(path, 'number')` path
with the client's `double()` helper. That includes nested dotted paths such as
`metrics.score` and the numbers in an array at such a path, because Datastore
indexes each array element under the property name. It applies to create,
update, bulk upsert, buffered transaction writes, and the adapters that
`createDatastoreNamespaceStoreFactory()` returns. Native `=`, `!=`, `<`, `<=`,
`>`, `>=`, `in`, and `between` operands on those fields, including the filters
of native aggregates and typed `min`/`max` lookups, are sent as doubles too. Native
filters, sorts, extrema, and cursors then compare those values numerically. Reads
decode doubles to ordinary JavaScript numbers. Untyped numbers keep the SDK
encoding. The option requires a client with `double()`; an injected client
without it is rejected when the adapter or namespace factory is created. Native
query callbacks receive the plan's plain numbers and must wrap their own
operands with `client.double()`. Continuation cursors are bound to the setting,
so an adapter with the other setting rejects them.

Enabling the option on a populated kind is a data migration. A double operand
does not match an integer-encoded entity: after the switch, `price = 10` no
longer finds an entity stored with the integer `10`, and range filters, sorts,
and extrema still place such entities below every double. Rewrite every
existing entity of each affected kind with `migrateDatastoreTypedNumbers()`,
described below, before routing reads to an adapter with
`typedNumbers: 'double'`, and keep every writer on the same setting. The ID
repair helpers keep each stored number's type, so a repair neither migrates a
row nor undoes its migration. The one exception is the ID field a repair
rewrites: a number ID is stored as an integer, so if the model declares
`fieldType()` with `'number'` on its ID field, run the migration again after a
repair gives rows a number ID.

`migrateDatastoreTypedNumbers()` rewrites the entities of one model's kind so
that every number at a `fieldType(path, 'number')` path is stored as a double.
Like the ID helpers it works on the raw SDK client, outside the adapter. It has
a read-only `dry-run` mode and an `apply` mode, and both return the same
report. The procedure is a dry run, the apply calls, a verifying dry run, and
only then the switch to `typedNumbers: 'double'`:

```ts doc-test=fragment
import { Datastore } from '@google-cloud/datastore';
import {
	migrateDatastoreTypedNumbers,
	type DatastoreTypedNumberMigrationSkip
} from 'active-ts/adapters/store/datastore';

const client = new Datastore({ projectId: process.env.GOOGLE_CLOUD_PROJECT });
const model = context.meta(Product);
const namespace = process.env.DATASTORE_NAMESPACE;

// 1. Dry run: scan the kind and report, without writing.
const skips: DatastoreTypedNumberMigrationSkip[] = [];
const plan = await migrateDatastoreTypedNumbers({
	client,
	model,
	namespace,
	mode: 'dry-run',
	onSkip: (skip) => {
		skips.push(skip);
	}
});
console.log(plan.scanned, plan.needsMigration, plan.alreadyMigrated, plan.skipped, skips);

// 2. Apply in bounded calls. Store report.cursor to resume after a stop.
let cursor: string | undefined;
do {
	const report = await migrateDatastoreTypedNumbers({
		client,
		model,
		namespace,
		mode: 'apply',
		limit: 5000,
		cursor
	});
	console.log(report.migrated, report.skipped);
	cursor = report.cursor;
} while (cursor !== undefined);

// 3. Verify: a complete dry run must find nothing left.
const check = await migrateDatastoreTypedNumbers({ client, model, namespace, mode: 'dry-run' });
const left = check.needsMigration + check.skipped['unsafe-integer'];
if (left !== 0) throw new Error(`${left} entities still hold integer typed numbers`);

// 4. Only now create the adapters with typedNumbers: 'double'.
```

`model` is the resolved metadata from `context.meta(Model)`. It supplies the
kind, the typed number paths, and the `datastore.unindexed` list; a model
without a `'number'` field type is rejected. `namespace` defaults to the
client's namespace, and each namespace is migrated separately. `pageSize` (1 to
1000, default 500) sets the query page, and `keySymbol` is only needed for a
client without the SDK's `KEY`.

The scan is a kind query read with the SDK's `wrapNumbers: true` option, which
returns a stored integer as an SDK `Int` and a stored double as a plain number.
An entity needs migration when a typed number path holds a stored integer. The
helper walks entities with the adapter's own traversal, so it covers nested
dotted paths such as `metrics.score` and the numbers in arrays along a path,
and it never converts a number at an untyped path. An integer-valued double
such as `10` is already migrated. The report counts each scanned entity once:

- `alreadyMigrated`: no typed number path holds an integer.
- `needsMigration`: it holds at least one integer the helper converts.
- `skipped['unsafe-integer']`: it holds an integer outside the safe-integer
  range, described below.

`migrated` counts the entities an `apply` call rewrote and is `0` in a dry
run. An entity that needed migration and was not rewritten is also counted
under `skipped.conflict` or `skipped.changed`. `onSkip` receives each skipped
entity's reason and key, in the key format of the ID inventory, and is awaited.

Each rewrite runs in its own read-write transaction. The transaction reads the
entity again with `wrapNumbers`, checks that it still holds an integer at a
typed number path, and writes back the entity it just read, never the scanned
copy, so a change made after the scan is kept. A concurrent write between that
read and the commit aborts the commit; the helper then retries with a new
read, up to three attempts, and reports an entity that keeps conflicting as
`conflict`. An entity that was deleted or changed after the scan, and that
its transaction no longer finds in need of the rewrite, is reported as
`changed` and nothing is written; the next run classifies it again. The
`transaction` option takes the same `gaxOptions`, `commitGaxOptions`, and
`rollbackGaxOptions` as ID repair.

Only the integers at typed number paths change. Every other value is written
with its stored type by the logic ID repair uses: integers stay integers,
including those outside the safe-integer range, and doubles stay doubles,
including integer-valued ones. The entity is rewritten under the SDK key it was
read with, so the helper takes no `keyEncoding` and covers ancestor-backed
entities. The write carries the model's `datastore.unindexed` list, exactly as
an adapter write does, so a migrated entity is stored as an adapter with
`typedNumbers: 'double'` would have written it. Declare the kind's complete
exclusion list on the model first: the SDK does not return a stored value's
exclusion flag, so the rewrite indexes a property that only another writer
excluded, and fails on one too large to index. Unless `unsafeIntegers: 'round'`
rounds one, no value changes numerically, so entity caches and search documents
stay valid.

The migration is idempotent: a second run reports every entity as
`alreadyMigrated` and writes nothing. `limit` bounds the entities one call
scans; without it the call scans to the end of the kind. A report with
`done: false` carries a `cursor` for the next call, which is bound to the kind
and namespace and rejected for any other. A kind that ends exactly on a limit
can take one more call that scans nothing. If a call fails after a rewrite
committed, or its commit outcome is unknown, it throws
`ActiveTsCommittedTransactionError`; its message names the entity being
rewritten and its `result` is the report so far, with a `cursor` that scans the
failed page again. Running a call again is always safe.

A stored integer outside the safe-integer range cannot, in general, become the
same value as a double. An adapter read of such an entity already fails,
because the SDK does not decode that integer to a number. By default,
`unsafeIntegers: 'skip'`, an entity with such an integer at a typed number path
is left completely unchanged, including its other typed numbers, and `onSkip`
receives the path as `field` and the integer's decimal text as `value`. Correct
these entities by hand, or pass `unsafeIntegers: 'round'` to convert each one
to the nearest double. Rounding loses precision whenever the integer has no
exact double, and distinct integers can become equal.

An adapter with the default encoding still stores integer-valued typed numbers
as integers. While one is writing to the kind it creates new entities that
need migration, and because `update()` writes the whole entity it turns
migrated entities back. The kind also holds both encodings for as long as the
migration runs, so typed number filters, sorts, and extrema can be wrong for
either setting during that time: an integer operand does not match a migrated
entity, and a double operand does not match one that is not migrated yet. Stop
every writer of the kind before the `apply` step, and the readers that depend
on those queries, and start them again with `typedNumbers: 'double'` after the
verifying dry run. If a default-encoding writer ran during or after an `apply`
pass, the migration is not finished: stop it, or switch it to
`typedNumbers: 'double'`, which never stores an integer at a typed path, then
repeat the `apply` and dry-run steps. Only a clean dry run taken after the last
default-encoding write shows that the kind is ready. A kind query is not a
transactional snapshot either, so an entity created during a scan can be missed
until that final dry run.

The rewrite uses the SDK entity API like ID repair, so the SDK conversions
listed there apply to each entity it rewrites: a geo point becomes an embedded
entity, a timestamp loses digits below a millisecond, an embedded entity loses
its key, and a value loses its `meaning`. Active-ts adapters write none of
those, so a kind written only through active-ts is unaffected; rewrite a kind
that another writer populated with such values by other means. Pass the
`@google-cloud/datastore` client or one whose `runQuery()` and transaction
`get()` honor `wrapNumbers`: a client that ignores the option returns integers
as plain numbers, and every entity is then reported as already migrated.
`apply` also requires the client's `double()` and `transaction()`. Rewrites
run one transaction at a time; migrate namespaces in parallel processes to go
faster.

If an ancestor-backed Datastore model declares search indexes, set
`datastore.ancestorFields` to the payload fields needed by the ancestor resolver.
Built-in projecting search adapters store and retrieve those fields even when
they are not searchable fields. Use `ancestorFields: []` only when the resolver
does not need payload fields, for example a constant or id-only ancestor key.

When `createDatastoreStoreAdapter({ namespace })` is configured, the adapter
namespace is part of the effective Datastore key even if an ancestor resolver
returns an unnamespaced `datastoreKey()`. Active-ts carries that effective
namespace into ancestor-scoped search document identities and outbox metadata,
so two Datastore contexts with different adapter namespaces can share a search
adapter without overwriting each other's ancestor-backed search documents. If an
ancestor resolver returns an explicit namespace, it must match the adapter
namespace.

Administrative import, restore, and tenant-maintenance code can share one
namespace-neutral SDK client while selecting a fixed namespace per operation:

```ts doc-test=fragment
import {
	createDatastoreNamespaceStoreFactory
} from 'active-ts/adapters/store/datastore';

const namespaceStores = await createDatastoreNamespaceStoreFactory({
	client,
	cacheScopePrefix: `${projectId}:${databaseId}`,
	keyEncoding: 'native'
});
const tenantStore = await namespaceStores.forNamespace(namespace);
const defaultNamespaceStore = await namespaceStores.forNamespace();
```

`forNamespace()` returns a complete `StoreAdapter`, including transaction
support when the shared client provides it. The returned adapter is permanently
scoped to that namespace; the factory never mutates `client.namespace` and does
not retain adapters in an unbounded tenant map. It rejects a fixed-namespace
client, `datastoreOptions.namespace`, and top-level `namespace` or `cacheScope`
options because those would make per-operation selection ambiguous.
Native query callbacks deliberately receive the shared raw SDK client and may
address another namespace; use that low-level escape hatch only when the
callback validates its target namespace explicitly.
When the factory creates the SDK client from `datastoreOptions`, it owns that
client: `namespaceStores.close()` shuts it down for every namespace adapter. With
an injected `client`, `close()` is a no-op and the caller keeps ownership.

Every `DatastoreStoreAdapter`, including adapters returned by `forNamespace()`,
also exposes low-level batch mutations for import, restore, and maintenance
jobs:

```ts doc-test=fragment
const meta = context.meta(Account);

await tenantStore.bulk.upsertMany(meta, [
	{ id: 1, data: { id: 1, email: 'one@example.com' } },
	{ id: 2, data: { id: 2, email: 'two@example.com' } }
], { chunkSize: 500 });

await tenantStore.bulk.deleteMany(meta, [1, 2]);
```

`upsertMany()` has explicit update-or-insert semantics, unlike the strict
single-row `create()` and `update()` methods. It applies the model's static
`datastore.unindexed` fields and validates typed ids, payload ids, native key
encoding, namespace, and ancestors before the first SDK call. For an
ancestor-backed delete, provide the physical ancestor per entry:

```ts doc-test=fragment
await tenantStore.bulk.deleteMany(meta, [{
	id: 7,
	options: {
		meta: { datastoreAncestor: datastoreKey('account', 1) }
	}
}]);
```

The default mode uses non-transactional SDK batch calls. `chunkSize` bounds
each call, but already-completed chunks remain committed if a later call fails.
Datastore can also partially apply the mutations within one failed
non-transactional commit. Use `{ atomic: true }` when all mutations must commit
together; it opens one Datastore transaction and cannot be combined with
`chunkSize`. The whole transaction must remain within Datastore's transaction
size and runtime limits. Before any SDK write, active-ts applies a defensive
protobuf-size estimate with an 8 MiB request budget below Datastore's 10 MiB API
request limit and the documented per-entity limit. Non-atomic batches split on
that budget; an oversized atomic batch is rejected in full before its
transaction starts. The estimate is intentionally conservative and does not
replace backend limits.

This is intentionally a raw adapter API. Its `data` is the encoded store
representation, and it does not run model validation, field codecs, hooks,
entity-cache invalidation, search synchronization, or outbox plugins. Prefer it
for quiesced administrative jobs. Online model writes should continue through
`Model.create()`, `save()`, and `delete()` so lifecycle side effects remain
coherent. Non-transactional batch behavior follows the
[Datastore batch operation contract](https://cloud.google.com/datastore/docs/concepts/entities#batch_operations),
and atomic mode follows the
[Datastore transaction contract](https://cloud.google.com/datastore/docs/concepts/transactions).

Entity caches also use the physical store identity. The Datastore adapter
derives `StoreAdapter.cacheScope` from configured project, database, and
namespace values. Native key encoding adds a distinct suffix while the default
active-ts scope remains backward compatible. For an internally created SDK
client, adapter construction awaits `client.getProjectId()`, so Application
Default Credentials are bound to the resolved project in cache scopes and
cursor fingerprints. An injected client is caller-owned and may implement that
method with arbitrary work, so active-ts does not call it during registration;
only an own `client.options.projectId` data property is used. If either project
or database identity cannot be verified, injected clients receive a random
per-client scope component. Pass an explicit stable scope when separate client
objects or process restarts should reuse the same cache keys:

```ts doc-test=fragment
const datastore = await createDatastoreStoreAdapter({
	client,
	namespace,
	cacheScope: `${projectId}:${databaseId}:${namespace}`
});
```

The resolved or explicitly configured project is exposed as
`StoreAdapter.datastoreProjectId`; `undefined` means an injected client did not
declare one. An internal SDK resolution failure or any invalid project ID fails
adapter construction. The adapter also snapshots the SDK's synchronous
`getDatabaseId()` as `StoreAdapter.datastoreDatabaseId`:
`null` means the SDK default database and a string names an explicit database;
`undefined` means the client did not expose a verifiable database identity.
`StoreAdapter.datastoreKeyEncoding` similarly exposes `"active-ts"` or
`"native"`. Context, transaction, savepoint, read-only, and middleware handles
preserve all three values so migration integrations can verify the physical store
before handling traffic.

`cacheScope` is opaque to active-ts and must identify the complete physical
store addressed by that adapter, including its key encoding. When setting an
explicit scope, include the mode yourself. Store middleware and transaction wrappers
preserve it. `datastoreOptions` configures only clients created by active-ts and
does not describe an injected client's identity. Custom store adapters should expose a non-empty stable
`cacheScope` whenever two adapter instances using the same model names and ids
can point at different physical data while sharing a cache.

For `createDatastoreNamespaceStoreFactory()`, `cacheScopePrefix` identifies the
shared physical project and database. The factory length-prefixes that identity,
the key encoding, and the namespace so arbitrary component contents cannot
collide. Supply a stable prefix when distributed cache entries must survive
process restarts; without it, adapters from the same factory still share a
per-client identity and remain isolated from every other namespace.

When the injected Datastore client exposes `transaction()`, the Datastore store
adapter advertises active-ts transaction support and routes transactional
`get`, `query`, `create`, `update`, and `delete` calls through the SDK
transaction object. Active-ts read-only transactions reject writes in the
transaction-scoped store. Portable isolation levels and timeouts are not mapped
for Datastore and fail fast; Datastore's normal entity-group transaction
constraints still apply. Datastore does not expose portable savepoints, so
`join: 'savepoint'` fails before running the nested callback. Write transactions
keep Datastore native function queries enabled and pass the transaction-scoped client to the native callback;
read-only transactions reject native store reads because native callbacks can
perform arbitrary SDK work. Datastore transaction `native` options may pass SDK
call options with `gaxOptions`, `commitGaxOptions`, and `rollbackGaxOptions` for
the SDK begin/commit/rollback calls. `maxAttempts` opts into retrying `ABORTED`
conflicts; `retryInitialDelayMs`, `retryMaxDelayMs`, and `retryJitter` control
bounded exponential backoff with jitter. The transaction callback can run up to
`maxAttempts` times, so it must be idempotent and must not perform irreversible
external side effects unless the application deduplicates or defers them.
Definitive commit rejections are returned as ordinary failures. Other commit
failures, such as a lost response, `DEADLINE_EXCEEDED` or `UNAVAILABLE`, may
have been applied: they raise `ActiveTsUnknownTransactionOutcomeError` with
`phase === "commit"` and the SDK error in `cause`, and suppress both commit and
rollback hooks. Firestore reports its unknown commit outcomes the same way.
The same transaction support provides `capabilities.optimisticLock`, so models
with a numeric `version` field can `save()` and `delete()`; see
[optimistic locking](extensions.md#optimistic-locking).
Datastore mode databases using
`OPTIMISTIC_WITH_ENTITY_GROUPS` can set
`requireAncestorTransactionQueries: true` on `createDatastoreStoreAdapter()` to
reject transaction `query()` and `aggregate()` calls, including native callback
plans, unless they carry `meta.datastoreAncestor`.

MongoDB adapters expose active-ts transaction support when the client provides
`startSession()`. All portable reads and writes receive the same MongoDB session,
and active-ts serializes their driver calls because the MongoDB driver does not
support parallel operations within one transaction. Transaction-scoped handles
close after callback settlement, do not expose schema or nested transaction
methods, and reject native query payloads so a callback cannot silently execute
outside the session. Read-only transactions reject portable writes.

Set `cacheScope` to an opaque, stable identity for the complete physical MongoDB
store when multiple processes share a distributed entity cache. Include every
boundary that can hold different rows for the same model name and id, such as
cluster and database identity. active-ts does not derive this value from `url`
because connection strings can contain credentials and aliases; adapters without
an explicit scope can only use local cache ownership, and models configured for
distributed cache consistency reject them. Empty scopes and scopes containing
null bytes are rejected. Transaction-scoped MongoDB adapters preserve the parent
scope.

MongoDB does not map portable `isolation` levels and does not expose savepoints.
`timeoutMs` becomes the session's client-side timeout and is also applied to
commit and abort. `native` accepts MongoDB `readConcern`, `writeConcern`,
`readPreference`, and `maxCommitTimeMS` transaction options. active-ts uses the
MongoDB Core API rather than `withTransaction()`: it runs the application
callback exactly once and invokes `commitTransaction()` once. MongoDB 7 may
internally retry a retryable commit command; that driver behavior never reruns
the application callback. Only an error carrying MongoDB's
`UnknownTransactionCommitResult` label is exposed as
`ActiveTsUnknownTransactionOutcomeError` with `phase === "commit"`,
`outcome === "unknown"`, and the driver error in `cause`. It suppresses both
commit and rollback hooks. `TransientTransactionError`, `NoSuchTransaction`,
`WriteConflict`, and unlabeled commit failures use definitive rollback
semantics. Applications must reconcile an unknown outcome rather than blindly
retrying the unit of work.

The MongoDB 7 driver retries one retryable abort command and normally suppresses
abort command failures as required by the transactions specification. If an
injected session implementation does reject `abortTransaction()`, active-ts
reports `ActiveTsUnknownTransactionOutcomeError` with `phase === "abort"`.
MongoDB transactions require a replica set or sharded cluster.

Firestore `!=` and `in` filters never match a field whose value is `null`,
while portable `!=` with a non-null value and `in` lists containing `null` do.
The Firestore adapter sends those filters as an OR with `== null`, which
needs the SDK `Filter` class. An adapter that creates its client loads it from
`@google-cloud/firestore`; with an injected client it uses the installed SDK's
export, or pass it as the `filter` option alongside `aggregateField`. When no
`Filter` class is available, those filters are rejected instead of omitting
null rows. Missing fields still match neither filter.

Firestore adapters expose active-ts transaction support through
`client.runTransaction()`. Transaction-scoped `get`, `getMany`, `query`,
`create`, `update`, and `delete` calls run through the SDK transaction object.
Firestore requires transaction reads before writes, so active-ts returns
buffered rows for ids written in the same transaction and rejects unbuffered
reads after a write with a clear configuration error. Firestore transaction
queries do not support native function payloads, portable isolation levels, or
timeouts. Firestore SDK transactions do not expose portable savepoints, so
`join: 'savepoint'` fails before running the nested callback. Transaction
`native` options may pass the Firestore SDK transaction options `maxAttempts`,
`readOnly`, and `readTime`; active-ts `readOnly` is merged
into those SDK options and rejects writes before reaching the SDK transaction
object.
The SDK runs the callback again after an attempt it can retry, up to
`maxAttempts` times (five by default), so the callback must be idempotent. A
commit that was aborted by a concurrent transaction applied nothing, and the
adapter lets the SDK retry it; a commit aborted on every attempt raises
`ActiveTsConflictError` with the SDK error as its `cause`. After a commit whose
outcome is unknown, such as `UNAVAILABLE` or `DEADLINE_EXCEEDED`, the callback
never runs again, because the first attempt may have been applied, and the
transaction raises `ActiveTsUnknownTransactionOutcomeError` with
`phase === "commit"`. The adapter learns why a commit failed by wrapping the
SDK transaction object's `commit()`; with a client whose transaction object
has no such method or cannot be extended, any SDK retry after a completed
write attempt is refused as unknown.
Firestore always provides `capabilities.optimisticLock`, so models with a
numeric `version` field can `save()` and `delete()`; see
[optimistic locking](extensions.md#optimistic-locking).

MongoDB portable reads, updates and deletes explicitly use `locale: "simple"`
collation so a collection default cannot change string ID or predicate matching.
Schema planning rejects existing collections with a non-simple default collation;
create or migrate a simple-collation collection before managing its indexes.
Native callbacks remain explicit SDK escape hatches.

## SQLite

`createSqliteStoreAdapter()` uses Node's built-in
[`node:sqlite`](https://nodejs.org/download/release/v22.13.0/docs/api/sqlite.html)
module. Use Node.js 22.13 or newer; no external SQLite driver is needed. The
Node 22 API remains experimental. The default database is `:memory:`; pass a
filename for durable storage.

```ts doc-test=typecheck
import { createActiveTs, defineModel, Model } from 'active-ts';
import { createSqliteStoreAdapter } from 'active-ts/adapters/store/sqlite';

class Note extends Model<{ id: number; title: string }> {}
defineModel<Note['data']>('notes').id('id')
  .validate(data => data as Note['data']).attach(Note);

const store = await createSqliteStoreAdapter({ filename: 'notes.sqlite' });
try {
  const context = createActiveTs({ stores: { default: store } });
  await store.schema!.apply([context.meta(Note)], { mode: 'safe' });
  const Notes = Note.use(context);
  await Notes.create({ id: 1, title: 'First note' });
  console.log((await Notes.find(1).load())?.data.title);
} finally {
  await store.close();
}
```

You can inject an existing `DatabaseSync` with `{ database }` instead of a
filename. The adapter closes a database it created; the caller owns an injected
database. SQLite calls are synchronous inside the async StoreAdapter API, so
large queries can block the Node event loop.
Default file cache scopes include the host and physical file identity; injected
connections share a scope only when they share the same `DatabaseSync` object.
Set an explicit `cacheScope` when coordinating independently injected handles
or a shared file across hosts.

Rows use a typed ID key and a JSON document. SQL performs filtering, ordering,
pagination and aggregation; no implicit full-result JavaScript scan is used.
The adapter registers internal deterministic SQLite functions on its connection
to validate sortable scalars and preserve JavaScript UTF-16 string order.
Declare scalar field metadata for `min`/`max`. Unique indexes, optimistic version
checks, nested field predicates and portable projections are supported. Cursor,
containment operators, native payloads and Datastore read policies reject.
Field path segments containing quotes, backslashes or control characters, and
numeric-only segments, also reject. Unique indexed values must be scalars;
explicit null participates in uniqueness, while missing values can repeat.
Create tables and indexes with `store.schema.apply()`. Schema health checks
require the adapter's exact table/index definitions, including JSON validation
and strict tables; independently authored equivalent DDL may be rejected.

Writable transactions use `BEGIN IMMEDIATE`; read-only transactions use deferred
`BEGIN` so they do not reserve the writer lock. Both serialize access to a
shared connection and retain SQLite snapshot isolation. Independent writers can
commit while a WAL-mode read-only transaction keeps its existing snapshot.
Unrelated root operations wait for the active transaction; using that root
handle from its own callback rejects. Use the supplied transaction handle,
which closes when the callback settles. Savepoints isolate child callbacks.
The supported options are `readOnly` and `isolation: 'serializable'`; other
isolation levels, `timeoutMs` and `native` reject. No application callback is
retried automatically, and the adapter does not advertise portable concurrent
point-read conflict detection. File locking can still reject competing writers
on other connections.

## Cache Adapters

| Adapter | Package import | Peer dependency | Notes |
| --- | --- | --- | --- |
| Memory | `active-ts/adapters/cache/memory` | none | test-only cache with snapshots and stats |
| Redis/Valkey | `active-ts/adapters/cache/redis-valkey` | `redis` | batch `mGet`, JSON payloads, TTL support, optional cache codec |

Supported peer range: `redis` `^5.0.0`.

Example:

```ts doc-test=typecheck
import { createRedisValkeyCacheAdapter } from 'active-ts/adapters/cache/redis-valkey';

const cache = await createRedisValkeyCacheAdapter({
	url: process.env.REDIS_URL,
	prefix: 'entity-cache:v2',
	maxPayloadBytes: 1024 * 1024
});
```

`maxPayloadBytes` is an optional positive safe integer. It limits each encoded
entry using UTF-8 bytes for strings and byte length for Buffers, including custom
codec envelopes. Reads reject oversized payloads before JSON parsing or codec
decoding. Writes check the encoded payload before sending it to Redis; encoding
or size failures reject a prepared batch before any backend write, including
versioned CAS batches. Backend failures can still produce partial writes.
The default leaves payload size unrestricted for compatibility. This budget
applies to encoded entries; codecs that expand compressed data also need their
own decoded-size limits. It does not limit aggregate batch bytes or Redis RPCs.

`maxConcurrency` controls simultaneous per-key Redis script calls and defaults
to 16. Set it to a positive safe integer to fit the application's connection and
request budget. Versioned reads, writes and invalidations preserve input result
order. A failure stops queued work and waits for already dispatched calls before
rejecting; successful peer writes are not rolled back. Payload encoding still
finishes before any write script is dispatched, so codec/size failures cannot
partially write a prepared batch. This option bounds concurrency, not total RPCs.

For a costly asynchronous codec, set `maxDecodeConcurrency` to a positive
safe integer. For example, `maxDecodeConcurrency: 2` permits two simultaneous
decodes per read batch. Ordinary reads still use one `mGet` and retain its
whole reply. The adapter checks payload sizes and snapshots Buffers before
starting bounded decodes. Results retain input order. On the first observed
failure, the adapter stops dispatching queued work and waits for started
decodes before reporting that failure. A versioned read keeps each script and
its decode together, so the smaller of the two concurrency limits applies.

Omitting `maxDecodeConcurrency` keeps eager decoding with `Promise.all` after
`mGet`. Versioned reads then use only `maxConcurrency`. Neither limit applies
across independent batches.

Cache codecs can wrap any cache adapter, or be passed directly to Redis/Valkey
for encryption-style extensions:

```ts doc-test=fragment
import { createAesGcmCacheCodec, createCodecCacheAdapter } from 'active-ts';

const cacheKey = Buffer.from(process.env.CACHE_ENCRYPTION_KEY!, 'base64url');

const encryptedCache = createCodecCacheAdapter(
	cache,
	createAesGcmCacheCodec({ key: cacheKey })
);

const redisWithCodec = await createRedisValkeyCacheAdapter({
	url: process.env.REDIS_URL,
	codec: createAesGcmCacheCodec({ key: cacheKey })
});
```

### Preserving signed zero

The default JSON codec writes both `-0` and `+0` as `0`, including numbers
inside arrays and objects. Memory entries preserve the sign. A function cache
can therefore return `-0` on its first computation and `+0` on a Redis hit,
even though its default input keys distinguish the two numbers.

For a cache that holds only finite numbers, a custom codec can emit the JSON
number literal `-0` explicitly. Give it a dedicated prefix so existing entries
and writers using other formats stay separate.

```ts doc-test=typecheck
import type { CacheCodec } from 'active-ts';
import { createRedisValkeyCacheAdapter } from 'active-ts/adapters/cache/redis-valkey';

function finiteNumber(value: unknown): number {
	if (typeof value !== 'number' || !Number.isFinite(value)) throw new TypeError('Expected a finite number');
	return value;
}

const numbers: CacheCodec<string | Buffer> = {
	name: 'signed-number-v1',
	encode: value => Object.is(value, -0) ? '-0' : String(finiteNumber(value)),
	decode: payload => finiteNumber(JSON.parse(String(payload)))
};

const cache = await createRedisValkeyCacheAdapter({
	url: process.env.REDIS_URL,
	prefix: 'measurements:v1',
	codec: numbers
});
await cache.setMany([['offset', -0]]);
const [offset] = await cache.getMany(['offset']);
console.log(Object.is(offset, -0)); // true
await cache.close?.();
```

## Search Adapters

| Adapter | Package import | Peer dependency | Notes |
| --- | --- | --- | --- |
| Memory | `active-ts/adapters/search/memory` | none | searches declared fields and supports process-local revision writes for tests |
| Native | `active-ts/adapters/search/native` | none | maps search fields to store `textContains` queries |
| Algolia | `active-ts/adapters/search/algolia` | `algoliasearch` | validates writes; revision-ordered writes are unsupported |
| Elasticsearch | `active-ts/adapters/search/elasticsearch` | `@elastic/elasticsearch` | supports persistent revision writes and delete tombstones |
| OpenSearch | `active-ts/adapters/search/opensearch` | `@opensearch-project/opensearch` | supports persistent revision writes and delete tombstones through the OpenSearch SDK |
| Meilisearch | `active-ts/adapters/search/meilisearch` | `meilisearch` | waits for successful indexing tasks; revision-ordered writes are unsupported |

Supported peer ranges:

- `algoliasearch`: `^5.0.0`
- `@elastic/elasticsearch`: `^8.0.0`
- `@opensearch-project/opensearch`: `^3.9.0`
- `meilisearch`: `^0.62.0` (Node.js 22.12+ on Node 22)

Example:

```ts doc-test=typecheck
import { createElasticsearchSearchAdapter } from 'active-ts/adapters/search/elasticsearch';

const search = await createElasticsearchSearchAdapter({
	node: process.env.ELASTICSEARCH_URL
});
```

Built-in search adapters keep the projected document's id field as the logical
model id. Algolia, Elasticsearch, and OpenSearch require each ordinary hit's
canonical backend `objectID`/`_id` to agree with that logical id, including its
string/number type. Missing, malformed, or conflicting identities reject the
response. For Datastore ancestor models and root models with a physical
Datastore search scope, the backend key contains a digest. The hit must
include its logical id. For scoped roots the adapter verifies the digest
against that id and the store scope. For ancestor models it retains the
backend key so the context can filter hits from other namespaces.

Algolia continuation cursors are opaque, versioned tokens bound to the physical
index, logical ID field, query text, native filters, projection, and requested
page size. Reuse a cursor only with the same search options; legacy numeric
page strings are rejected. Cursors detect accidental query changes and are not
authentication tokens or a snapshot of changing index contents/settings.

Search adapters can advertise `capabilities.revisionWrites: true` and accept a
monotonic write fence:

```ts doc-test=typecheck
import type { ResolvedModelMeta, SearchAdapter } from 'active-ts';

declare const search: SearchAdapter;
declare const meta: ResolvedModelMeta;

await search.index(meta, 1, { id: 1, name: 'Ada' }, { revision: 42 });
await search.delete(meta, 1, { revision: 43 });
```

For a given physical document identity, only a revision strictly greater than
the retained revision may change state. Older and equal writes resolve as
successful no-ops. A revisioned delete must retain its revision indefinitely so
a delayed lower-revision index cannot recreate the document. Elasticsearch and OpenSearch
implement this with external versions and hidden tombstone documents; normal
search results exclude those tombstones. Memory retains revisions until
`clear()`. Adapters without the capability reject revision options instead of
silently weakening the contract. Elasticsearch and OpenSearch indexes with strict mappings
must allow the reserved `active_ts_deleted` boolean field. Index replacement
must preserve tombstones, or stop search writers and replay authoritative rows
with newer revisions before accepting delayed traffic; deleting the target
index also deletes its retained fences. `requireRevisionWrites: true` rejects
direct index and delete calls without a revision. Enable it only after stopping
or draining older workers, and keep it enabled once all writers share the same
durable revision allocator.

### OpenSearch

Install `@opensearch-project/opensearch` alongside active-ts. This adapter uses
the OpenSearch JavaScript SDK and its request/response envelopes.

```ts doc-test=typecheck
import { createOpenSearchSearchAdapter } from 'active-ts/adapters/search/opensearch';

const search = await createOpenSearchSearchAdapter({
  node: 'http://127.0.0.1:9201',
  indexPrefix: 'app-',
  requireRevisionWrites: true
});
```

Declare indexes with `.search('opensearch', ['title'])`. Schema operations return
manual mapping plans; provision `${indexPrefix}${model.name}` with OpenSearch
tooling. Review mappings for the declared fields and logical ID. A `keyword`
ID mapping supports both numeric and string logical IDs without dynamic numeric
mapping rejecting later string values. Strict mappings must also allow the
reserved `active_ts_deleted` boolean. The adapter preserves the original JSON
ID type and keeps numeric and string document identities distinct.

Portable full-text search and projection are supported. Portable `where` and
cursor options reject; use native OpenSearch filters and pagination. Native
`query`, `_source`, `size`, `from`, and `search_after` cannot override a model's
declared portable search fields. Use native-only model metadata for a complete
native query body, and omit portable `limit` when native pagination owns size.
Search visibility follows OpenSearch refresh behavior.

Revision writes use external versions, and revisioned deletes retain hidden
tombstones. Older/equal revisions are successful no-ops. Keep the tombstones
and use one durable, monotonically increasing revision allocator for all
writers; `requireRevisionWrites` prevents unversioned calls from bypassing the
fence. This capability allows normal outbox synchronization without enabling
unsafe unfenced writes.

### Meilisearch

Install `meilisearch` alongside active-ts. The Community Edition can be
self-hosted; the adapter uses the same HTTP API as hosted Meilisearch.

```ts doc-test=typecheck
import { createMeilisearchSearchAdapter } from 'active-ts/adapters/search/meilisearch';

const search = await createMeilisearchSearchAdapter({
  host: 'http://127.0.0.1:7700',
  apiKey: process.env.MEILISEARCH_API_KEY,
  indexPrefix: 'app_',
  taskTimeoutMs: 5_000,
  taskIntervalMs: 50
});
```

Create each `${indexPrefix}${model.name}` index with primary key `active_ts_id`
before using it. Schema operations return manual setup plans. Configure the
index's searchable attributes for the declared search fields, and its displayed
attributes to include those fields, the logical model ID, required Datastore
ancestor fields and `active_ts_id`. The internal key keeps numeric and string
IDs distinct; application results retain their original ID type and omit the
internal key. Writes check the index metadata and reject a different primary
key. Reads validate the returned internal identities without fetching index
metadata, so an index-scoped API key with only the `search` action can search.

Indexing requires `indexes.get`, `documents.add` and `tasks.get`; deletion
requires `indexes.get`, `documents.delete` and `tasks.get`. Give applications
only the actions and index scopes they need. Index/settings provisioning and
API-key administration remain separate setup responsibilities.

Index writes replace the complete projected document, so fields removed from
the next projection do not survive a replacement. Index and delete operations
wait for the returned task to succeed. Failed or canceled tasks reject; a wait
timeout does not cancel the remote operation and leaves its outcome unresolved.

Portable full-text queries, projected results and cursor pagination are
supported. Native options can supply Meilisearch filters or sort settings when
the corresponding index attributes have been configured. The adapter owns
query, pagination and field-selection parameters and rejects conflicting native
options. The server's configured result window still limits pagination.

Portable `where` and revision-fenced writes are unsupported. In particular,
waiting for a task does not reject older document revisions. Outbox search sync
therefore retains its normal refusal to use an unfenced backend unless the
application explicitly enables `allowUnsafeUnfencedSearchWrites`.

## Registering Adapters

```ts doc-test=fragment
const context = createActiveTs({
	defaultStore: 'primary',
	defaultCache: 'cache',
	defaultSearch: 'search',
	stores: { primary: store },
	caches: { cache },
	search: { search }
});
```

Per-model metadata can override defaults:

```ts doc-test=fragment
defineModel<AccountData>({
	name: 'account',
	store: 'primary',
	cache: { adapter: 'cache', ttl: 60 },
	search: 'search'
});
```

Adapters can be wrapped with middleware before registration:

```ts doc-test=fragment
const store = createStoreMiddlewareAdapter(postgres, [traceStore(), retryStore()]);
const cache = createCacheMiddlewareAdapter(redis, [cacheMetrics()]);
const search = createSearchMiddlewareAdapter(elasticsearch, [searchMetrics()]);
```

Middleware runs at the adapter boundary and is useful for retry, tracing,
metrics, tenancy, rate limits, and SDK-specific policies.

## Native Hooks

Store and search builders expose `native()` for backend-specific operations:

```ts doc-test=fragment
await Account.query().native({
	text: 'select data from "account" where id = $1',
	values: ['1']
}).load();
```

`native()` bypasses the shared DSL. Treat it as trusted-only code and keep
values parameterized through the target SDK.

Native search wraps a store adapter. Portable native search still returns the
same projected search-document shape as other search adapters, not arbitrary
full store rows. If a searched field uses a field codec, the codec must provide
`encodeQuery` and opt in to `queryOperators: ['textContains']` so native search
can query the stored representation safely.

## Schema Planning

Adapters may implement:

- `schema.plan(models)` - report collections/tables/indexes that would be
  created
- `schema.apply(models, { mode: 'safe' })` - apply non-destructive changes

PostgreSQL and MongoDB can create collections/tables and indexes. Firestore
reports index intent but does not apply remote index configuration. Firestore
plans retain each declared index and add a variant ending in the logical model
ID ascending when the declaration omits that field. This variant supports the
stable ordering added to limited portable queries. Existing field directions
are preserved, and an explicitly declared matching variant is reused. Deploy
both query shapes when the application uses both limited and unlimited queries.

MongoDB preserves numeric field-name order in compound sorts and indexes with
ordered SDK maps. Index discovery requests raw BSON because JavaScript objects
reorder integer-like keys. Injected clients can return ordered `Map` keys; an
ordinary object with compound numeric keys is rejected because it cannot prove
the physical index order.


## Adapter Contract

Adapter authors should run the shared contracts for every adapter kind they
provide:

```ts doc-test=fragment
import {
	runCacheAdapterContract,
	runSearchAdapterContract,
	runStoreAdapterContract
} from 'active-ts/testing';

await runStoreAdapterContract(adapter);
await runCacheAdapterContract(cache);
await runSearchAdapterContract(search);
```

Store adapters that advertise backend-specific native query support with
`capabilities.native: true` must pass `nativeProbe` to
`runStoreAdapterContract()` and assert a native payload reaches the expected
backend handle:

```ts doc-test=fragment
await runStoreAdapterContract(adapter, {
	nativeProbe: async ({ adapter, model }) => {
		const rows = await adapter.query(model, {
			native: {
				payload: (input: { model: { name: string }; plan: { native?: unknown } }) => {
					const { model: nativeModel, plan } = input;
					if (nativeModel.name !== model.name || plan.native == null) {
						throw new Error('native payload was not routed');
					}
					return backend.collection(model.name).where('name', '==', 'alpha');
				}
			},
			where: [],
			or: [],
			sort: [],
			include: []
		});
		if (rows.list.length !== 1) {
			throw new Error('native probe did not read the expected row');
		}
	}
});
```

If a search backend is eventually consistent, pass an explicit polling window:

```ts doc-test=fragment
await runSearchAdapterContract(search, {
	settleMs: 5_000,
	pollIntervalMs: 100
});
```

For multiple store adapters:

```ts doc-test=fragment
await createAdapterContractSuite({
	memory: () => new MemoryStoreAdapter(),
	postgresql: () => createPostgresStoreAdapter({ pool })
}, {
	nativeProbe: async ({ adapter, model }) => {
		// Assert backend-specific native routing for native-capable adapters.
		await adapter.query(model, {
			native: {
				payload: (input: { model: { name: string } }) => input.model.name
			},
			where: [],
			or: [],
			sort: [],
			include: []
		});
	}
}).run();
```

The store contract checks create, duplicate-create conflict behavior, get,
getMany, requested-id validation for direct reads, query, update, delete, typed
id collisions, projection id inclusion, OR branches, `startsWith`, explicit
containment operators, missing-field null semantics, nested fields, native
function query payloads with required backend-aware probes, aggregates, cursor
pagination, offset pagination, and safe schema application where the adapter
advertises support.

Store adapters must return a boolean `more` value for limited portable queries.
Adapters that do not advertise active-ts cursor support must not expose backend
native cursors through `QueryResult.cursor`; they can still report `more: true`
to indicate that the returned page was trimmed.

The cache contract checks key validation, duplicate-key `setMany()` rejection,
`getMany()` ordering, cloning, TTL expiry, delete behavior, and invalid-write
atomicity. The search contract checks declared-field projection, typed id
isolation, delete/reindex behavior, result shape, unsafe index payload rejection,
unsupported option fail-fast behavior, and search schema plan normalization when
available. For backend-specific native search support, adapters that advertise
`capabilities.native: true` must pass `nativeProbe` to `runSearchAdapterContract()`
and assert a native payload reaches the expected adapter path.
`runSearchAdapterContract()` is an indexing contract and requires
`capabilities.index: true`; use a separate read-only adapter test if an adapter
intentionally cannot index.

Search adapters follow the same portable cursor rule as store adapters: only
adapters that advertise cursor support may expose `QueryResult.cursor`.

## Aggregate Optimization

`StoreAdapter.aggregate()` is optional. Query builders call it when available.
If an adapter does not support native aggregates, active-ts rejects aggregate
helpers by default; opt into the filtered `query()` fallback only with
`aggregate.allowQueryFallback: true`.

```ts doc-test=fragment
const total = await Account.query().where('score', '>=', 10).sum('score');
```

Memory and SQLite scale numeric inputs before accumulating sums and averages
to reduce intermediate overflow. Memory also compensates for rounding during
cancellation. SQLite materializes matching rows within the aggregate statement
to compute a scale from the row count. These helpers return floating-point
numbers. Rounding can vary by backend and input order, so use a tolerance
appropriate for your data when comparing results. Public aggregate helpers
reject sums outside the finite number range.

Built-in optimized paths:

- memory computes aggregates without incrementing query stats
- PostgreSQL emits `count`, `sum`, `avg`, `min`, and `max` SQL aggregates
- MongoDB emits one aggregation pipeline with `$group` for `count`, `sum`, and
  `avg`
- Datastore uses aggregation queries for count-only plans or `sum`/`avg` of
  one common field. Combining count with numeric aggregates, or aggregating
  different fields, requires `allowAggregateScanFallback: true` because native
  aggregation intersects the entities containing all aggregate fields. With
  this option it runs a validated full-row
  query scan. `min` and `max` use ordered `limit(1)` lookups for fields declared
  with scalar `fieldType()` metadata unless scan fallback is enabled. At most
  five aggregate specs are accepted. Specs that would require more than one
  native backend request are rejected rather than combining different
  snapshots; a multi-spec scan requires an explicit `readTime` or transaction
- Firestore uses native aggregate queries for count-only plans. `sum` and
  `avg`, including combined count/numeric plans, require
  `allowAggregateScanFallback: true` and a validated scan. Firestore's native
  numeric aggregates ignore invalid nonnumeric values and intersect the set
  of documents containing every requested field, which differs from the
  portable contract. No scan is started without the explicit opt-in. `min`
  and `max` use an ordered `limit(1)` lookup only for fields declared with
  scalar `fieldType()` metadata

Some backend SDKs cannot express every portable aggregate semantic natively.
MongoDB `min`/`max`, Datastore emulator-safe full-row aggregate scans, and
Firestore aggregate paths that cannot use SDK aggregate helpers or typed
`min`/`max` lookups require the adapter-level
`allowAggregateScanFallback: true` option before active-ts will run a validated
scan. This option is separate from the context-level
`aggregate.allowQueryFallback: true`: the context option controls stores that
omit `aggregate()`, while the adapter option controls built-in backend scans.

Custom store adapters can omit `aggregate()` while prototyping by enabling the
explicit fallback in test/dev contexts. Production adapters should implement
native aggregate support or leave aggregate helpers unsupported.

The core aggregate fallback requires a complete query result. If the store
returns `more: true`, it throws before returning an aggregate, even when a
continuation cursor is available. Use native aggregates or explicitly paginate
the query and compute the aggregate with an application-owned read policy and
execution budget. The fallback does not silently aggregate only the first page
or start an unbounded scan.

Datastore array properties have different scalar-filter semantics from the
portable active-ts evaluator. For scalar fields without `fieldType()` metadata,
the adapter therefore treats native `=`, `in`, `between`, and range filters only
as candidate selectors, reads every candidate page, applies portable filtering
and stable sorting, and only then applies `offset` and `limit`. Datastore orders
every integer below every double, so a candidate's numeric range bounds are
widened to cover both representations before the exact portable comparison. Untyped `!=` and
`isNotNull`, and every `isNull`, can require a whole-kind scan because a native
filter may omit portable matches; these paths require
`allowQueryScanFallback: true`. Both in-process paths page with their own
keyset continuation cursors, and each page reads the candidates again; the
Datastore cursor notes under [Store Adapters](#store-adapters) give the cost,
consistency and limits. Declare truly scalar fields with `fieldType()` to enable direct
native filtering where its semantics are equivalent. Leave full-scan fallback
disabled in production unless a bounded scan is intentionally acceptable.

Firestore and Datastore portable `orderBy()` plans require the sorted field to
be the model id field or a declared `fieldType()` path. Google backends can omit
rows where the ordered property is missing, so sortable non-id fields should be
materialized and declared in model metadata. Firestore and Datastore also reject
`limit()` queries that have inequality filters but no explicit first
`orderBy()`/`order()` on an inequality field; add the sort yourself so limited
pages have a portable ordering contract.

Datastore and Firestore compare strings in native queries by code point, not
in JavaScript's UTF-16 order (`utf16StringOrder: false`). On Datastore, sorts,
range filters, typed `min`/`max` lookups, and continuation cursors on
`fieldType(path, 'string')` fields run natively in that order. A query that
also has an untyped filter takes the portable candidate path and sorts and
pages in process in UTF-16 order, but a typed string range filter in it still selects
candidates natively, so the result keeps only rows that match in both orders:
`label < '\uE000'` omits `'\u{10000}'`. Query scan fallback and aggregate scan
fallback compare in process. On Firestore every portable sort and range filter,
and a single typed `min`/`max` lookup, run natively in code-point order;
aggregate scan fallback compares in process. Firestore has no portable cursors.

MongoDB portable `orderBy()` follows the same metadata requirement for non-id
fields. MongoDB's native ordering for missing, null, arrays, objects, and mixed
scalar values differs from active-ts' portable comparator, so declare sortable
scalar fields with `fieldType()`.

MongoDB's simple collation uses Unicode code-point order for native sorts
and range filters, so U+E000 sorts before U+10000 (`utf16StringOrder: false`).
Portable `min` and `max` require `allowAggregateScanFallback: true`. The adapter
applies the filters in MongoDB and reduces the returned rows in JavaScript.
For those same two strings the minimum is U+10000 and the maximum is U+E000.
MongoDB has no portable cursors.

Datastore typed `min`/`max` with a non-null `!=` operand requires
`allowAggregateScanFallback: true` unless another predicate already excludes
null on the aggregate field. The scan preserves portable null handling without
adding a second negative filter, which the backend does not support. An existing
`!= null` predicate is reused by the optimized path.

Firestore portable field paths use dot-separated map segments. The adapter rejects
`*`, `~`, `/`, `[` and `]` in model field declarations, query paths, schema indexes,
and stored property names before calling SDK query or write methods. This keeps
created data addressable by the same portable query API, including nested objects
and arrays. For existing Firestore fields containing these characters, use the
native Firestore SDK with `FieldPath` objects; portable queries do not escape or
silently rename those fields.

Datastore native numeric aggregates rely on the declared numeric field contract;
use `allowAggregateScanFallback: true` to validate legacy or externally written
values. The scan ignores missing/null aggregate values and rejects nonnumeric
values. A multi-aggregate scan also requires `readAt()` or a Datastore transaction
to keep all results on one snapshot.

Datastore ID inventory and repair preserve all supported native numeric keys,
including negative safe integers and both signed-int64 boundaries. Inventory
payloads represent branded IDs explicitly as `{ type: 'int64', value: '<decimal>' }`;
physical key paths retain canonical decimal strings. Repair manifests survive a
JSON round trip without converting these IDs through JavaScript numbers. Applying
an int64 source, target, or ancestor requires the Datastore client's `int()` method.
Key-wins repairs keep the branded logical ID in the entity payload; payload-wins
repairs preserve the distinction between numeric IDs and decimal string names.

SQLite schema application creates versioned expression indexes matching scalar equality/range predicates. Existing unique constraint indexes remain in place, and a separate lookup index is added without changing their null/missing semantics. Old nonunique `active_ts_` indexes from earlier releases are preserved; applications may remove them separately after reviewing their schema. Lookup indexes support filtering; a separate sort may still be needed for portable mixed-type ordering.
