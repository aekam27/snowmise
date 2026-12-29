import * as SDK from 'snowflake-sdk';
import { QueryCache, isRead } from './QueryCache';
import { Readable } from 'stream';
import { SnowflakeError } from './interfaces/SnowflakeError';
import { ConnectionOptions } from './interfaces/Connection';
import { ConfigurationOptions } from './interfaces/Configurations';
import { Bind, CacheStore, CacheStoreConfigs, CacheStats, Row } from './interfaces/ExecutionOptions';

export class Snowflake {
    private readonly connection: SDK.Connection;
    private readonly cache: QueryCache;
    private readonly statementIdMap = new Map<string, SDK.RowStatement>();
    private closed = false;

    constructor(
        connectionOptions: ConnectionOptions,
        cacheStore?: CacheStore,
        configurationOptions?: ConfigurationOptions,
        cacheStoreConfigs?: CacheStoreConfigs,
    ) {
        if (
            configurationOptions &&
            Object.prototype.toString.call(configurationOptions) === '[object Object]'
        ) {
            SDK.configure(configurationOptions);
        }
        this.connection = SDK.createConnection(connectionOptions);
        this.cache = new QueryCache(cacheStore, cacheStoreConfigs);
    }

    get id(): string {
        return this.connection.getId();
    }

    get conn(): SDK.Connection {
        return this.connection;
    }

    get serviceName(): string {
        return this.connection.getServiceName();
    }

    public async isConnectionUp(): Promise<boolean> {
        return !this.closed && this.connection.isUp();
    }

    public async isValidConnection(): Promise<boolean> {
        return !this.closed && this.connection.isValidAsync();
    }

    private ensureOpen(): void {
        if (this.closed) throw new SnowflakeError('This Snowflake connection has been destroyed.');
    }

    public async connectAsync(): Promise<void> {
        this.ensureOpen();
        // SDK 3 reports authentication errors through its callback and some
        // configuration errors through the returned promise.
        await new Promise<void>((resolve, reject) => {
            this.connection.connectAsync((err) => (err ? reject(err) : resolve())).catch(reject);
        });
        await this.cache.check();
    }

    public async connect(): Promise<void> {
        this.ensureOpen();
        await new Promise<void>((resolve, reject) => {
            this.connection.connect((err) => (err ? reject(err) : resolve()));
        });
        await this.cache.check();
    }

    public async destroy(): Promise<void> {
        if (this.closed) return;
        this.closed = true;
        this.statementIdMap.clear();
        await this.cache.close();
        await new Promise<void>((resolve, reject) => {
            this.connection.destroy((err) => (err ? reject(err) : resolve()));
        });
    }

    /** Invalidate completed reads and detach pending work without cancelling its callers. */
    public clearCache(): void {
        this.cache.clear();
    }

    public cacheStats(): CacheStats {
        return this.cache.stats();
    }

    /** A zero TTL always makes a new driver call. Positive TTLs are in milliseconds. */
    public async execute(
        sqlText: string,
        binds?: Bind[] | Bind[][],
        cacheTtlMs: number = 60000,
        useHash: boolean = true,
    ): Promise<Row[]> {
        this.ensureOpen();
        try {
            // The key and the eventual driver call must use the same values,
            // even if the caller reuses its array before the first await.
            const snapshot = binds ? structuredClone(binds) : undefined;
            return await this.cache.run(sqlText, snapshot, cacheTtlMs, useHash, () => {
                this.ensureOpen();
                return new Promise<Row[]>((resolve, reject) => {
                    this.connection.execute({
                        sqlText,
                        binds: snapshot,
                        complete: (err, _statement, rows) => (err ? reject(err) : resolve(rows ?? [])),
                    });
                });
            });
        } catch (error) {
            if (error instanceof SnowflakeError) throw error;
            throw new SnowflakeError(error instanceof Error ? error.message : String(error), {
                cause: error,
            });
        }
    }

    public async *executeAsyncStream(sqlText: string, binds?: Bind[] | Bind[][]): AsyncGenerator<Row> {
        this.ensureOpen();
        const stmt = await new Promise<SDK.RowStatement>((resolve, reject) => {
            this.connection.execute({
                sqlText,
                binds,
                streamResult: true,
                complete: (err, statement) => {
                    if (!isRead(sqlText)) this.clearCache();
                    if (err) reject(err);
                    else resolve(statement as SDK.RowStatement);
                },
            });
        });
        for await (const row of stmt.streamRows()) yield row as Row;
    }

    public createStatement(
        sqlText: string,
        onComplete: (err: SDK.SnowflakeError | undefined, rows: Row[] | null) => void,
        binds?: Bind[] | Bind[][],
        streamData?: boolean,
        getStream?: boolean,
        getStreamFn?: (stream: Readable) => void,
    ): string {
        this.ensureOpen();
        const executionOptions: SDK.StatementOption = { sqlText };
        if (binds) {
            executionOptions.binds = binds as SDK.Binds;
        }
        if (streamData) {
            executionOptions.streamResult = true;
            executionOptions.complete = (err, stmt) => {
                if (err) {
                    onComplete(err, null);
                    return;
                }
                const stream = stmt.streamRows();
                if (getStream && getStreamFn) {
                    getStreamFn(stream);
                    return;
                }
                const rows: Row[] = [];
                stream
                    .on('readable', function (this: Readable) {
                        let row;
                        while ((row = this.read()) !== null) {
                            rows.push(row as Row);
                        }
                    })
                    .on('end', () => onComplete(undefined, rows))
                    .on('error', (streamErr: SDK.SnowflakeError) => onComplete(streamErr, null));
            };
        } else {
            executionOptions.complete = (err, _stmt, rows) => {
                onComplete(err, (rows ?? null) as Row[] | null);
            };
        }
        const complete = executionOptions.complete;
        executionOptions.complete = (err, stmt, rows) => {
            if (!isRead(sqlText)) this.clearCache();
            complete(err, stmt, rows);
        };
        const stmt = this.connection.execute(executionOptions);
        // A query id arrives from the server later. The request id exists immediately.
        const id = stmt.getQueryId() ?? stmt.getRequestId();
        this.statementIdMap.set(id, stmt);
        return id;
    }

    public getStatementSQLText(stmtId: string): string {
        return this.requireStatement(stmtId).getSqlText();
    }

    public getStatementExecutionStatus(stmtId: string): SDK.StatementStatus {
        return this.requireStatement(stmtId).getStatus();
    }

    public getColumnsReturnedByStatement(stmtId: string): SDK.Column[] | undefined {
        return this.requireStatement(stmtId).getColumns();
    }

    public getColumnReturnedByStatement(stmtId: string, columnIdentifier: string | number): SDK.Column {
        return this.requireStatement(stmtId).getColumn(columnIdentifier);
    }

    public getNumRows(stmtId: string): number {
        return this.requireStatement(stmtId).getNumRows();
    }

    public getSessionState(stmtId: string): object | undefined {
        return this.requireStatement(stmtId).getSessionState();
    }

    public getRequestId(stmtId: string): string {
        return this.requireStatement(stmtId).getRequestId();
    }

    public getNumUpdatedRows(stmtId: string): number | undefined {
        return this.requireStatement(stmtId).getNumUpdatedRows();
    }

    public cancel(stmtId: string): Promise<void> {
        const stmt = this.requireStatement(stmtId);
        return new Promise<void>((resolve, reject) => {
            stmt.cancel((err) => {
                if (err) {
                    reject(err);
                } else {
                    this.statementIdMap.delete(stmtId);
                    resolve();
                }
            });
        });
    }

    private requireStatement(stmtId: string): SDK.RowStatement {
        const stmt = this.statementIdMap.get(stmtId);
        if (!stmt) {
            throw new SnowflakeError('Either the statement id is invalid or expired.');
        }
        return stmt;
    }

    /** Release a completed statement handle without sending a cancellation request. */
    public releaseStatement(stmtId: string): boolean {
        return this.statementIdMap.delete(stmtId);
    }
}
