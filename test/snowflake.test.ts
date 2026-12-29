import assert from 'node:assert/strict';
import { test } from 'node:test';
import { setImmediate as tick } from 'node:timers/promises';
import { Readable } from 'node:stream';
import SDK = require('snowflake-sdk');
import { Snowflake, SnowflakeError, type Bind, type Row } from '../pkg';
import { driver, options } from './driver';

const sql = 'select ? as seat';

test('supplies SDK configuration, connection options and identifiers', (t) => {
    const configure = t.mock.method(SDK, 'configure');
    const create = t.mock.method(SDK, 'createConnection');
    const db = new Snowflake(options, undefined, { logLevel: 'ERROR' });
    assert.deepEqual(configure.mock.calls[0]?.arguments, [{ logLevel: 'ERROR' }]);
    assert.deepEqual(create.mock.calls[0]?.arguments, [options]);
    assert.equal(db.id, db.conn.getId());
    assert.equal(db.serviceName, db.conn.getServiceName());
    SDK.configure({ logLevel: 'OFF' });
});

test('rejects unsupported stores and invalid cache sizes', () => {
    assert.throws(() => new Snowflake(options, 'other' as never), SnowflakeError);
    assert.throws(() => new Snowflake(options, null, undefined, { maxEntries: 0 }), /maxEntries/);
});

for (const store of [null, 'inmemory'] as const) {
    for (const hash of [true, false]) {
        test(`${store ?? 'local'} hash=${hash} shares only the two matching requests`, async (t) => {
            const { db, calls, behavior, completions } = driver(store);
            t.after(() => db.destroy());
            behavior.deferred = true;
            const seat = (n: number) => db.execute(sql, [n], 60000, hash);
            const answers = Promise.all([seat(12), seat(14), seat(12)]);
            await tick();
            assert.deepEqual(
                calls.map((call) => call.binds),
                [[12], [14]],
            );
            assert.equal(db.cacheStats().inFlight, 2);
            completions.reverse().forEach((finish) => finish());
            const a = [{ call: 1, binds: [12] }];
            const b = [{ call: 2, binds: [14] }];
            assert.deepEqual(await answers, [a, b, a]);
            assert.deepEqual(await seat(14), b);
            assert.deepEqual(db.cacheStats(), {
                hits: 1,
                misses: 2,
                shared: 1,
                bypasses: 0,
                entries: 2,
                inFlight: 0,
                storeErrors: 0,
            });
        });
    }
}

test('distinguishes types, delimiters, order, batch boundaries and SQL', async () => {
    const { db, calls } = driver();
    const args: (Bind[] | Bind[][])[] = [
        [1],
        ['1'],
        [true],
        ['true'],
        [null],
        ['null'],
        [0],
        [false],
        [''],
        ['a,b', 'c'],
        ['a', 'b,c'],
        [1, 2],
        [2, 1],
        [[1], [2]],
        [[1, 2]],
        ['__proto__'],
    ];
    for (const values of args) {
        await db.execute(sql, values);
        await db.execute(sql, values);
    }
    await db.execute('select ? as other', [1]);
    assert.equal(calls.length, args.length + 1);
});

test('snapshots bind arrays before the first await', async () => {
    const { db, calls } = driver();
    const binds = [[4, 5]];
    const work = db.execute(sql, binds);
    binds[0]![0] = 6;
    await work;
    await db.execute(sql, [[4, 5]]);
    assert.deepEqual(
        calls.map((item) => item.binds),
        [[[4, 5]]],
    );
});

test('invalid bind values cannot hit a cached null', async () => {
    const { db, calls } = driver();
    await db.execute(sql, [null]);
    for (const value of [NaN, Infinity, undefined]) {
        await assert.rejects(db.execute(sql, [value as number]), SnowflakeError);
    }
    assert.equal(calls.length, 1);
});

test('different TTL policies stay separate and bad durations fail early', async () => {
    const { db, calls } = driver();
    await Promise.all([db.execute(sql, [1], 100), db.execute(sql, [1], 200)]);
    for (const ttl of [-1, NaN, Infinity, 1.5]) {
        await assert.rejects(db.execute(sql, [1], ttl), /cacheTtlMs/);
    }
    assert.equal(calls.length, 2);
});

test('expiry is exact and reads do not extend it, even at time zero', async (t) => {
    const { db, calls } = driver();
    let now = 0;
    t.mock.method(Date, 'now', () => now);
    const read = () => db.execute(sql, [1], 125);
    const a = await read();
    now = 124;
    assert.deepEqual(await read(), a);
    now = 125;
    assert.notDeepEqual(await read(), a);
    assert.equal(calls.length, 2);
});

test('TTL zero bypasses warm rows and other callers without replacing the cache', async () => {
    const { db, calls } = driver();
    const original = await db.execute(sql, [1]);
    const a = db.execute(sql, [1], 0);
    const b = db.execute(sql, [1], 0);
    assert.notDeepEqual(await a, original);
    assert.notDeepEqual(await a, await b);
    assert.deepEqual(await db.execute(sql, [1]), original);
    assert.equal(calls.length, 3);
    assert.equal(db.cacheStats().bypasses, 2);
});

test('writes execute every time and invalidate previous reads', async () => {
    const { db, calls } = driver();
    const before = await db.execute(sql, [1]);
    const write = () => db.execute('insert into seats values (?)', [[1], [2]]);
    await Promise.all([write(), write()]);
    assert.notDeepEqual(await db.execute(sql, [1]), before);
    assert.equal(calls.length, 4);
    assert.deepEqual(calls[1]?.binds, [[1], [2]]);
});

test('multiple statements never share a promise', async () => {
    const { db, calls } = driver();
    const run = () => db.execute('select 1; delete from fake');
    await Promise.all([run(), run()]);
    assert.equal(calls.length, 2);
});

test('a completed result cannot repopulate a cleared cache or delete new work', async () => {
    const { db, calls, behavior, completions } = driver();
    behavior.deferred = true;
    const first = db.execute(sql, [1]);
    await tick();
    db.clearCache();
    const second = db.execute(sql, [1]);
    await tick();
    assert.equal(completions.length, 2);
    completions[0]!();
    await first;
    assert.equal(db.cacheStats().entries, 0);
    const third = db.execute(sql, [1]);
    assert.equal(db.cacheStats().inFlight, 1);
    completions[1]!();
    assert.deepEqual(await third, await second);
    assert.deepEqual(await db.execute(sql, [1]), await second);
    assert.equal(calls.length, 2);
});

test('old results finishing last cannot overwrite a newer answer', async () => {
    const { db, behavior, completions } = driver();
    behavior.deferred = true;
    const first = db.execute(sql, [1]);
    await tick();
    db.clearCache();
    behavior.deferred = false;
    const second = await db.execute(sql, [1]);
    completions[0]!();
    assert.notDeepEqual(await first, second);
    assert.deepEqual(await db.execute(sql, [1]), second);
});

test('bounded cache evicts the oldest completed entry', async () => {
    const { db, calls } = driver(null, { maxEntries: 2 });
    for (const n of [1, 2, 3, 2, 1]) await db.execute(sql, [n]);
    assert.equal(calls.length, 4);
    assert.equal(db.cacheStats().entries, 2);
    db.clearCache();
    assert.equal(db.cacheStats().entries, 0);
});

test('an empty result is a cache hit', async () => {
    const { db, calls, behavior } = driver();
    behavior.rows = [];
    assert.deepEqual(await db.execute(sql, [1]), []);
    assert.deepEqual(await db.execute(sql, [1]), []);
    assert.equal(calls.length, 1);
});

test('driver failure rejects both waiters with the original cause and permits retry', async () => {
    const { db, calls, behavior } = driver();
    behavior.error = new Error('query failed');
    const first = db.execute(sql, [1]);
    const second = db.execute(sql, [1]);
    for (const p of [first, second]) {
        await assert.rejects(p, (err) => err instanceof SnowflakeError && err.cause === behavior.error);
    }
    behavior.error = undefined;
    await db.execute(sql, [1]);
    assert.equal(calls.length, 2);
    assert.equal(db.cacheStats().inFlight, 0);
});

test('a synchronous driver throw does not poison the next request', async (t) => {
    const { db } = driver();
    t.mock.method(
        db.conn,
        'execute',
        () => {
            throw new Error('driver threw');
        },
        { times: 1 },
    );
    await assert.rejects(db.execute(sql, [1]), /driver threw/);
    assert.equal((await db.execute(sql, [1])).length, 1);
});

test('connections do not share pending work, cached rows or statement handles', async () => {
    const a = driver(),
        b = driver();
    a.behavior.rows = [{ name: 'one' }];
    b.behavior.rows = [{ name: 'two' }];
    const results = await Promise.all([a.db.execute(sql, [1]), b.db.execute(sql, [1])]);
    assert.notDeepEqual(results[0], results[1]);
    assert.deepEqual(await b.db.execute(sql, [1]), b.behavior.rows);
    const id = a.db.createStatement(sql, () => {}, [1]);
    assert.throws(() => b.db.getRequestId(id), SnowflakeError);
});

test('early statement handles use request ids until the driver has a query id', () => {
    const { db, behavior } = driver();
    const id = db.createStatement(
        sql,
        (error, rows) => {
            assert.ifError(error);
            assert.deepEqual(rows, [{ call: 1, binds: [1] }]);
        },
        [1],
    );
    const second = db.createStatement(sql, () => {}, [2]);
    assert.notEqual(id, second);
    assert.equal(db.getRequestId(id), 'request-1');
    assert.equal(db.getStatementSQLText(id), sql);
    assert.equal(db.getStatementExecutionStatus(id), 'complete');
    assert.deepEqual(db.getColumnsReturnedByStatement(id), ['N']);
    assert.equal(db.getColumnReturnedByStatement(id, 0), 'N');
    assert.equal(db.getNumRows(id), 1);
    assert.equal(db.getNumUpdatedRows(id), 0);
    assert.deepEqual(db.getSessionState(id), { id: 1 });
    behavior.queryId = 'query-id';
    assert.equal(
        db.createStatement(sql, () => {}),
        'query-id',
    );
    assert.equal(db.releaseStatement(id), true);
    assert.equal(db.releaseStatement(id), false);
    assert.throws(() => db.getNumRows(id), SnowflakeError);
});

test('failed cancellation can be retried and success removes the handle', async () => {
    const { db, behavior } = driver();
    const id = db.createStatement(sql, () => {});
    behavior.cancelError = new Error('retry');
    await assert.rejects(db.cancel(id), /retry/);
    behavior.cancelError = undefined;
    await db.cancel(id);
    assert.throws(() => db.getRequestId(id), SnowflakeError);
});

test('async stream waits for the statement, forwards binds and closes on early exit', async () => {
    const { db, behavior, calls, completions } = driver();
    behavior.deferred = true;
    const source = Readable.from([{ n: 1 }, { n: 2 }]);
    behavior.stream = () => source;
    const iter = db.executeAsyncStream(sql, [1]);
    const first = iter.next();
    assert.equal(calls[0]?.streamResult, true);
    assert.deepEqual(calls[0]?.binds, [1]);
    assert.equal(source.readableFlowing, null);
    completions[0]!();
    assert.deepEqual((await first).value, { n: 1 });
    await iter.return(undefined);
    assert.equal(source.destroyed, true);
});

test('async streams propagate driver and stream errors', async () => {
    const { db, behavior } = driver();
    behavior.error = new Error('prepare failed');
    await assert.rejects(db.executeAsyncStream(sql).next(), /prepare failed/);
    behavior.error = undefined;
    behavior.stream = () =>
        new Readable({
            read() {
                this.destroy(new Error('broken stream'));
            },
        });
    await assert.rejects(db.executeAsyncStream(sql).next(), /broken stream/);
});

test('streaming statement returns all rows or passes the stream to the caller', async () => {
    const { db, behavior } = driver();
    const collect = () =>
        new Promise<Row[] | null>((resolve, reject) => {
            db.createStatement(sql, (err, rows) => (err ? reject(err) : resolve(rows)), [1], true);
        });
    assert.deepEqual(await collect(), [{ N: 1 }, { N: 2 }]);
    const stream = await new Promise<Readable>((resolve, reject) => {
        db.createStatement(sql, reject, [1], true, true, resolve);
    });
    assert.deepEqual(await stream.toArray(), [{ N: 1 }, { N: 2 }]);
    behavior.error = new Error('failed to start');
    await assert.rejects(collect(), /failed to start/);
    behavior.error = undefined;
    behavior.stream = () =>
        new Readable({
            read() {
                this.destroy(new Error('stream error'));
            },
        });
    await assert.rejects(collect(), /stream error/);
});

test('both connection flows and liveness methods use the driver', async (t) => {
    const { db } = driver();
    t.mock.method(db.conn, 'isUp', () => true);
    t.mock.method(db.conn, 'isValidAsync', async () => true);
    await db.connect();
    await db.connectAsync();
    assert.equal(await db.isConnectionUp(), true);
    assert.equal(await db.isValidConnection(), true);
});

test('callback and promise connection failures both reject', async () => {
    const { db } = driver();
    db.conn.connect = (cb) => {
        cb?.(new Error('auth failed') as SDK.SnowflakeError, db.conn);
        return db.conn;
    };
    await assert.rejects(db.connect(), /auth failed/);
    await assert.rejects(db.connectAsync(), /auth failed/);
    db.conn.connectAsync = async () => {
        throw new Error('configuration');
    };
    await assert.rejects(db.connectAsync(), /configuration/);
});

test('teardown clears caches and statements even when the driver fails', async () => {
    const { db } = driver('inmemory');
    const id = db.createStatement(sql, () => {});
    await db.execute(sql, [1]);
    db.conn.destroy = (cb) => cb?.(new Error('already gone') as SDK.SnowflakeError, db.conn);
    await assert.rejects(db.destroy(), /already gone/);
    await db.destroy();
    assert.throws(() => db.getRequestId(id), SnowflakeError);
    assert.equal(db.cacheStats().entries, 0);
    assert.equal(await db.isValidConnection(), false);
    assert.equal(await db.isConnectionUp(), false);
    await assert.rejects(db.execute(sql, [1]), /destroyed/);
});

test('a statement that changes session context also invalidates cached reads', async () => {
    const { db } = driver();
    await db.execute(sql, [1]);
    db.createStatement('use role example', () => {});
    assert.equal(db.cacheStats().entries, 0);
    await db.execute(sql, [1]);
    const stream = db.executeAsyncStream('call example()');
    await stream.next();
    await stream.return(undefined);
    assert.equal(db.cacheStats().entries, 0);
});
