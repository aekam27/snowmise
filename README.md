# Snowmise

[![CI](https://github.com/aekam27/snowmise/actions/workflows/ci.yml/badge.svg)](https://github.com/aekam27/snowmise/actions/workflows/ci.yml)

Snowmise wraps the Snowflake Node.js driver with promises, async iteration and a
per-connection result cache. Two matching reads can share one driver call.
Changing a bind value changes the request, even if the SQL text stays the same.

## Install 0.2.0

Use Node.js 22 or newer. Install the built package from the
[GitHub release](https://github.com/aekam27/snowmise/releases/tag/v0.2.0).

```sh
npm install https://github.com/aekam27/snowmise/releases/download/v0.2.0/snowmise-0.2.0.tgz
node node_modules/snowmise/examples/seats.cjs
```

The [example](examples/seats.cjs) replaces the driver call locally. It creates
a connection object without opening a session. No credentials or warehouse needed.

```text
Seats: 12, 14, 12
Repeat: 14
Driver calls: 2
```

## Run a query

Use a Snowflake account and your application's authentication settings.
This example uses an OAuth token supplied by the environment.

```ts
import { Snowflake } from 'snowmise';

const db = new Snowflake({
    account: process.env.SNOWFLAKE_ACCOUNT!,
    authenticator: 'OAUTH',
    token: process.env.SNOWFLAKE_TOKEN,
    warehouse: process.env.SNOWFLAKE_WAREHOUSE,
});

try {
    await db.connect();
    const sql = 'select ? as seat';
    const rows = await Promise.all([12, 14, 12].map(n => db.execute(sql, [n])));
    console.log(rows, db.cacheStats());
    db.clearCache();
    for await (const row of db.executeAsyncStream('select 1 as n')) {
        console.log(row);
    }
} finally {
    await db.destroy();
}
```

CommonJS users can use `const { Snowflake } = require('snowmise')`.
For account and authentication options see the
[Snowflake Node.js driver](https://docs.snowflake.com/en/developer-guide/node-js/nodejs-driver).

## How reads share work

`execute(sqlText, binds?, cacheTtlMs = 60000, useHash = true)` returns
`Promise<Row[]>`. Bind values are strings, finite numbers, booleans or null.
You can pass a single array or a batch of arrays.

- The lookup includes the exact SQL, the ordered bind values with their types,
  and the TTL in milliseconds. Snowmise snapshots the bind array at call time.
  `useHash = false` keeps a plain lookup key in this instance. External keys are
  opaque in either mode.
- Only statements beginning with `SELECT` after whitespace and containing no
  semicolon except an optional final one qualify. This conservative
  check skips complex SQL. Other statements run independently and invalidate
  prior reads on completion. This includes writes, `USE ROLE`, `WITH` queries and
  reads with leading comments.
- Set TTL to `0` for a volatile or side-effecting read such as
  `db.execute('select current_timestamp()', undefined, 0)`. It always goes to
  the driver and leaves other cached reads alone. Negative or fractional TTLs
  are rejected. Treat shared results as read-only.
- `clearCache()` immediately detaches pending reads and removes stored results.
  Existing callers can finish. A late answer cannot refill the cleared cache.
  Call this after changing data or context through `db.conn` or another client.
- `cacheStats()` returns a snapshot of `hits`, `misses`, `shared`, `bypasses`,
  `storeErrors`, `entries` and `inFlight`. The first five are cumulative.
  The last two count live entries and pending shared reads. No SQL or values
  are included. Failed queries can be retried. `SnowflakeError.cause` retains
  the original execution error.

## Cache options

`new Snowflake(connectionOptions, cacheStore?, configurationOptions?, cacheStoreConfigs?)`
passes connection settings to the SDK. The third argument configures the SDK
globally. Each instance owns its cache and statement handles.

```ts
const db = new Snowflake(connectionOptions, 'redis', undefined, {
    connectionString: process.env.REDIS_URL,
    maxEntries: 128,
});
```

Omit the store for a local result map, or use `'inmemory'` for `node-cache`
and its options. The fourth argument accepts a positive integer `maxEntries`
for all stores. The default is 256 completed results. New entries evict the
oldest when full. Expiry starts when the driver returns. Expired entries are
discarded on lookup, eviction, inspection or teardown. Large results are best
streamed.

The `'redis'` option uses ioredis, a local index and a unique Redis key per
result with millisecond expiry. It isolates instances even on the same Redis
database. Restarting a process starts a fresh cache. Only use a trusted Redis
instance suitable for the data in the rows. Values that cannot round-trip
through JSON stay local. Missing or malformed entries trigger a fresh read.
Store failures warn without printing SQL, credentials or driver errors.

## Connections, streams and statements

- `connect()` and `connectAsync()` resolve after the corresponding SDK flow.
  `isConnectionUp()` and `isValidConnection()` return promises for booleans.
  `id`, `serviceName` and `conn` expose driver information and the raw connection.
- `executeAsyncStream(sqlText, binds?)` yields rows after the statement is ready.
  It bypasses result caching. Breaking the loop closes the readable stream.
- `createStatement(sqlText, onComplete, binds?, streamData?, getStream?, getStreamFn?)`
  returns a local handle. Use `onComplete(error, rows)` for the result. Setting
  `streamData` collects streamed rows. Also set `getStream` and supply
  `getStreamFn` to own the readable stream and its error handling.
- Pass the handle to `getStatementSQLText`, `getStatementExecutionStatus`,
  `getColumnsReturnedByStatement`, `getColumnReturnedByStatement(handle, nameOrIndex)`,
  `getNumRows`, `getNumUpdatedRows`, `getSessionState` or `getRequestId`.
  A handle can be the request ID when the server has yet to assign a query ID.
  `cancel(handle)` removes the handle on success. `releaseStatement(handle)`
  forgets a completed statement without cancelling it.
- `destroy()` closes the cache, forgets handles and ends the driver connection.
  Create a new instance to reconnect.

## Development

```sh
npm ci
npm run lint
npm test
npm run example
npm pack
```

`npm test` compiles TypeScript and uses Node's test runner. Set
`SNOWMISE_TEST_REDIS` to the URL of a disposable Redis instance to include
the integration tests. CI runs them on Node 22, 24 and 26, installs the packed
tarball in a fresh project and runs the seat example. All Snowflake network
calls are substituted in these tests.

See the [changelog](CHANGELOG.md) for upgrades from earlier versions.
