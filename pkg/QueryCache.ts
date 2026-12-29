import { createHash, randomUUID } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import type { Redis } from 'ioredis';
import type NodeCache from 'node-cache';
import type { CacheStore, CacheStoreConfigs, Row, Bind, CacheStats } from './interfaces/ExecutionOptions';
import { SnowflakeError } from './interfaces/SnowflakeError';

interface Entry {
    expires: number;
    storeKey: string;
    local?: Row[];
}

// Conservative default for execute(). Callers can still bypass volatile SELECTs with TTL zero.
export function isRead(sql: string): boolean {
    return /^\s*select\b/i.test(sql) && !sql.trimEnd().replace(/;$/, '').includes(';');
}

export class QueryCache {
    private readonly pending = new Map<string, Promise<Row[]>>();
    private readonly entries = new Map<string, Entry>();
    private readonly counts = { hits: 0, misses: 0, shared: 0, bypasses: 0, storeErrors: 0 };
    private readonly limit: number;
    private readonly redis?: Redis;
    private readonly memory?: NodeCache;
    private generation = 0;

    constructor(store?: CacheStore, config: CacheStoreConfigs = {}) {
        const { maxEntries = 256, connectionString, ...options } = config;
        if (!Number.isSafeInteger(maxEntries) || maxEntries < 1) {
            throw new SnowflakeError('maxEntries must be a positive integer.');
        }
        this.limit = maxEntries;
        if (store === 'redis') {
            const { Redis } = require('ioredis') as typeof import('ioredis');
            const settings = { maxRetriesPerRequest: 1, commandTimeout: 1500, connectTimeout: 1500 };
            this.redis = connectionString ? new Redis(connectionString, settings) : new Redis(settings);
            // Failed operations are counted below. Avoid logging connection details.
            this.redis.on('error', () => {});
        } else if (store === 'inmemory') {
            const NodeCache = require('node-cache') as typeof import('node-cache');
            this.memory = new NodeCache({ checkperiod: 120, ...options });
        } else if (store != null) {
            throw new SnowflakeError('Invalid cache store type.');
        }
    }

    async check(): Promise<void> {
        if (!this.redis) return;
        try {
            await this.redis.ping();
        } catch {
            this.storeError();
        }
    }

    private storeError(): void {
        this.counts.storeErrors++;
        console.warn('snowmise: cache store unavailable. Continuing without that entry.');
    }

    stats(): CacheStats {
        const now = Date.now();
        for (const [key, entry] of this.entries) {
            if (entry.expires <= now) this.evict(key);
        }
        return { ...this.counts, inFlight: this.pending.size, entries: this.entries.size };
    }

    clear(): void {
        // Older callers can still finish, but can neither refill this cache nor
        // delete a newer promise with the same lookup key.
        this.generation++;
        this.pending.clear();
        for (const key of this.entries.keys()) this.evict(key);
    }

    async close(): Promise<void> {
        this.clear();
        this.memory?.close();
        if (!this.redis) return;
        try {
            // Wait for queued deletes before closing the connection.
            await this.redis.quit();
        } catch {
            this.storeError();
        } finally {
            this.redis.disconnect();
        }
    }

    private evict(key: string): void {
        const entry = this.entries.get(key);
        if (!entry) return;
        this.entries.delete(key);
        this.discard(entry);
    }

    private discard(entry: Entry): void {
        if (entry.local) return;
        this.memory?.del(entry.storeKey);
        // A unique key per fill makes late deletes harmless. TTL is the backstop.
        void this.redis?.del(entry.storeKey).catch(() => this.storeError());
    }

    run(
        sql: string,
        binds: Bind[] | Bind[][] | undefined,
        ttl: number,
        hash: boolean,
        load: () => Promise<Row[]>,
    ): Promise<Row[]> {
        if (!Number.isSafeInteger(ttl) || ttl < 0) {
            throw new SnowflakeError('cacheTtlMs must be a non-negative integer.');
        }
        // Conservative allowlist. Never coalesce writes, calls or session changes.
        if (!isRead(sql)) {
            this.counts.bypasses++;
            return load().finally(() => this.clear());
        }
        if (!ttl) {
            this.counts.bypasses++;
            return load();
        }
        // JSON preserves the bind types and row boundaries. Invalid JS values
        // (e.g. NaN) would silently become null, so reject them before lookup.
        const tuple = JSON.stringify([sql, binds ?? [], ttl], (_key, value: unknown) => {
            if (
                value === null ||
                Array.isArray(value) ||
                typeof value === 'string' ||
                typeof value === 'boolean' ||
                Number.isFinite(value)
            )
                return value;
            throw new SnowflakeError('Expected string, finite number, boolean or null binds.');
        });
        const key = hash ? createHash('sha256').update(tuple).digest('hex') : tuple;
        const shared = this.pending.get(key);
        if (shared) {
            this.counts.shared++;
            return shared;
        }
        const generation = this.generation;
        // Install the promise before either a cache read or driver callback can run.
        const work = Promise.resolve()
            .then(() => this.resolve(key, ttl, generation, load))
            .finally(() => {
                if (this.pending.get(key) === work) this.pending.delete(key);
            });
        this.pending.set(key, work);
        return work;
    }

    private async resolve(
        key: string,
        ttl: number,
        generation: number,
        load: () => Promise<Row[]>,
    ): Promise<Row[]> {
        const entry = this.entries.get(key);
        if (entry && generation === this.generation) {
            const rows = entry.expires > Date.now() ? await this.read(entry) : undefined;
            if (rows && entry.expires > Date.now() && generation === this.generation) {
                this.counts.hits++;
                return rows;
            }
            if (this.entries.get(key) === entry) this.evict(key);
        }
        this.counts.misses++;
        const rows = await load();
        if (generation !== this.generation) return rows;
        const next: Entry = { expires: Date.now() + ttl, storeKey: 'snowmise:' + randomUUID() };
        await this.write(next, rows, ttl);
        if (generation !== this.generation || next.expires <= Date.now()) {
            this.discard(next);
            return rows;
        }
        if (this.entries.size >= this.limit) {
            const oldest = this.entries.keys().next();
            if (!oldest.done) this.evict(oldest.value);
        }
        this.entries.set(key, next);
        return rows;
    }

    private async read(entry: Entry): Promise<Row[] | undefined> {
        if (entry.local) return entry.local;
        try {
            if (this.memory) return this.memory.get<Row[]>(entry.storeKey);
            const value = await this.redis?.get(entry.storeKey);
            if (value == null) return;
            const rows: unknown = JSON.parse(value);
            if (
                Array.isArray(rows) &&
                rows.every((row) => row && typeof row === 'object' && !Array.isArray(row))
            ) {
                return rows;
            }
            this.storeError();
        } catch {
            this.storeError();
        }
        return undefined;
    }

    private async write(entry: Entry, rows: Row[], ttl: number): Promise<void> {
        try {
            if (this.memory && this.memory.set(entry.storeKey, rows, ttl / 1000)) return;
            if (this.redis) {
                // Keep Dates, binary columns and BigInts local if JSON changes their type.
                let json: string | undefined;
                try {
                    json = JSON.stringify(rows);
                } catch {
                    // BigInt and cyclic values cannot be encoded as JSON.
                }
                if (json && isDeepStrictEqual(rows, JSON.parse(json))) {
                    await this.redis.set(entry.storeKey, json, 'PX', ttl);
                    return;
                }
            }
        } catch {
            this.storeError();
        }
        entry.local = rows;
    }
}
