import SDK = require('snowflake-sdk');
import { Readable } from 'node:stream';
import { Snowflake, type CacheStore, type CacheStoreConfigs, type Row } from '../pkg';

SDK.configure({ logLevel: 'OFF' });
export const options = { account: 'demo', username: 'demo', password: 'demo' };

/** Use a real, disconnected SDK connection. Only the network calls are replaced. */
export function driver(store?: CacheStore, config?: CacheStoreConfigs) {
    const db = new Snowflake(options, store, undefined, config);
    const calls: SDK.StatementOption[] = [];
    const completions: Array<() => void> = [];
    const behavior = {
        deferred: false,
        error: undefined as Error | undefined,
        cancelError: undefined as Error | undefined,
        rows: undefined as Row[] | undefined,
        stream: () => Readable.from([{ N: 1 }, { N: 2 }]),
        queryId: undefined as string | undefined,
    };
    db.conn.execute = ((opts: SDK.StatementOption) => {
        const id = calls.push(opts);
        const statement = {
            getRequestId: () => 'request-' + id,
            getQueryId: () => behavior.queryId,
            getSqlText: () => opts.sqlText,
            getStatus: () => 'complete',
            getColumns: () => ['N'],
            getColumn: () => 'N',
            getNumRows: () => 1,
            getNumUpdatedRows: () => 0,
            getSessionState: () => ({ id }),
            cancel: (callback: SDK.StatementCallback) =>
                callback(behavior.cancelError as SDK.SnowflakeError | undefined, statement),
            streamRows: () => behavior.stream(),
        } as unknown as SDK.RowStatement;
        const rows = behavior.rows ?? [{ call: id, binds: opts.binds }];
        const done = () => opts.complete?.(behavior.error as SDK.SnowflakeError | undefined, statement, rows);
        if (behavior.deferred) completions.push(done);
        else done();
        return statement;
    }) as SDK.Connection['execute'];
    db.conn.connect = (callback) => {
        callback?.(undefined, db.conn);
        return db.conn;
    };
    db.conn.connectAsync = async (callback) => db.conn.connect(callback);
    db.conn.destroy = (callback) => callback?.(undefined, db.conn);
    return { db, behavior, calls, completions };
}
