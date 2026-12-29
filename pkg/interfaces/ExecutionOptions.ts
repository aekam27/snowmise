export interface ExecuteOptions {
    streamResult?: boolean | undefined;
    fetchAsString?: Array<'String' | 'Boolean' | 'Number' | 'Date' | 'JSON' | 'Buffer'> | undefined;
    parameters?: Record<string, unknown>;
}

/** A single bind variable, matching the set of values the driver accepts. */
export type Bind = string | number | boolean | null;

/** A single result row, keyed by column name. */
export type Row = Record<string, unknown>;

export type CacheStore = 'inmemory' | 'redis' | null;

export interface CacheStoreConfigs {
    /** Bound the per-instance index of completed results. Default 256. */
    maxEntries?: number;
    /** Redis connection string. Ignored by the in-memory store. */
    connectionString?: string;
    /** Other options are forwarded to node-cache. */
    [key: string]: unknown;
}

export interface CacheStats {
    readonly hits: number;
    readonly misses: number;
    readonly shared: number;
    readonly bypasses: number;
    readonly storeErrors: number;
    readonly entries: number;
    readonly inFlight: number;
}
