export class SnowflakeError extends Error {
    constructor(message: string, options?: ErrorOptions) {
        super(message || 'Snowmise query failed.', options);
        this.name = 'SnowflakeError';
    }
}
