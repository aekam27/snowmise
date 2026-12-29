import assert from 'node:assert/strict';
import { test, type TestContext } from 'node:test';
import { Redis } from 'ioredis';
import { driver } from './driver';

const connectionString = process.env.SNOWMISE_TEST_REDIS;
const sql = 'select ? as seat';
const setting = { skip: !connectionString && 'Set SNOWMISE_TEST_REDIS to a disposable Redis URL' };

function redisDriver(t: TestContext) {
    const fake = driver('redis', { connectionString });
    t.after(() => fake.db.destroy());
    return fake;
}

test('shared Redis isolates identical SQL across instances, including unhashed keys', setting, async (t) => {
    const a = redisDriver(t);
    const b = redisDriver(t);
    await Promise.all([a.db.connect(), b.db.connectAsync()]);
    a.behavior.rows = [{ owner: 'one' }];
    b.behavior.rows = [{ owner: 'two' }];
    const put = t.mock.method(Redis.prototype, 'set');
    const read = (db: typeof a.db) => db.execute(sql, ['private-bind'], 60000, false);
    await read(a.db);
    await read(b.db);
    assert.deepEqual(await read(a.db), a.behavior.rows);
    assert.deepEqual(await read(b.db), b.behavior.rows);
    assert.equal(a.calls.length, 1);
    assert.equal(b.calls.length, 1);
    const keys = put.mock.calls.map((call) => String(call.arguments[0]));
    assert.equal(new Set(keys).size, 2);
    for (const key of keys) assert.match(key, /^snowmise:[0-9a-f-]+$/);
    assert.equal(a.db.cacheStats().storeErrors, 0);
    assert.equal(b.db.cacheStats().storeErrors, 0);
});

test('Redis uses exact millisecond TTLs and clears only this instance', setting, async (t) => {
    const { db } = redisDriver(t);
    const inspector = new Redis(connectionString!);
    t.after(() => inspector.disconnect());
    const put = t.mock.method(Redis.prototype, 'set');
    await db.execute(sql, [42], 750);
    const args = put.mock.calls[0]!.arguments;
    assert.deepEqual(args.slice(2), ['PX', 750]);
    const key = String(args[0]);
    const ttl = await inspector.pttl(key);
    assert.ok(ttl > 0 && ttl <= 750);
    db.clearCache();
    await db.destroy();
    assert.equal(await inspector.exists(key), 0);
    assert.equal(db.cacheStats().entries, 0);
});

test('a missing or malformed Redis entry is fetched again', setting, async (t) => {
    const { db, calls } = redisDriver(t);
    const inspector = new Redis(connectionString!);
    t.after(() => inspector.disconnect());
    const warn = t.mock.method(console, 'warn', () => {});
    const put = t.mock.method(Redis.prototype, 'set');
    const read = () => db.execute(sql, [2]);
    const first = await read();
    await inspector.del(String(put.mock.calls[0]!.arguments[0]));
    const second = await read();
    assert.notDeepEqual(second, first);
    await inspector.set(String(put.mock.calls[1]!.arguments[0]), '{}', 'PX', 5000);
    assert.notDeepEqual(await read(), second);
    assert.equal(calls.length, 3);
    assert.equal(warn.mock.callCount(), 1);
    assert.equal(db.cacheStats().storeErrors, 1);
});

test('store failures fall back locally without logging connection or query data', setting, async (t) => {
    const { db, calls } = redisDriver(t);
    const warn = t.mock.method(console, 'warn', () => {});
    const fail = async () => {
        throw new Error('private-value');
    };
    t.mock.method(Redis.prototype, 'ping', fail);
    t.mock.method(Redis.prototype, 'set', fail);
    await db.connect();
    const read = () => db.execute(sql, ['private-value']);
    assert.deepEqual(await read(), await read());
    assert.equal(calls.length, 1);
    assert.equal(db.cacheStats().storeErrors, 2);
    assert.doesNotMatch(JSON.stringify(warn.mock.calls.map((c) => c.arguments)), /private-value/);
});

test('typed rows survive cache hits without JSON conversion', setting, async (t) => {
    const { db, behavior, calls } = redisDriver(t);
    for (const value of [123n, new Date(0), Buffer.from([1, 2, 3])]) {
        db.clearCache();
        behavior.rows = [{ value }];
        await db.execute(sql, [1]);
        assert.deepEqual(await db.execute(sql, [1]), [{ value }]);
    }
    assert.equal(calls.length, 3);
    assert.equal(db.cacheStats().storeErrors, 0);
});

test('a slow Redis write remains shared and cannot undo invalidation', setting, async (t) => {
    const { db, calls } = redisDriver(t);
    const started = Promise.withResolvers<void>();
    const finish = Promise.withResolvers<void>();
    t.mock.method(Redis.prototype, 'set', async () => {
        started.resolve();
        await finish.promise;
        return 'OK';
    });
    const first = db.execute(sql, [1]);
    await started.promise;
    const same = db.execute(sql, [1]);
    db.clearCache();
    finish.resolve();
    assert.deepEqual(await first, await same);
    assert.equal(db.cacheStats().entries, 0);
    await db.execute(sql, [1]);
    assert.equal(calls.length, 2);
});

test('destroy drains deletes before disconnecting Redis', setting, async (t) => {
    const { db } = redisDriver(t);
    const inspector = new Redis(connectionString!);
    t.after(() => inspector.disconnect());
    const put = t.mock.method(Redis.prototype, 'set');
    await Promise.all([db.execute(sql, [1]), db.execute(sql, [2])]);
    const keys = put.mock.calls.map((call) => String(call.arguments[0]));
    assert.equal(await inspector.exists(...keys), 2);
    await db.destroy();
    assert.equal(await inspector.exists(...keys), 0);
    assert.equal(db.cacheStats().storeErrors, 0);
});
