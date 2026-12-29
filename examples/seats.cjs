// Run after npm run build. The SDK creates a local object. We never connect.
const assert = require('node:assert/strict');
const { Snowflake } = require('..');
const sdk = require('snowflake-sdk');

sdk.configure({ logLevel: 'OFF', disableTelemetry: true });
const db = new Snowflake({ account: 'demo', username: 'demo', password: 'demo' });
let calls = 0;
db.conn.execute = ({ binds, complete }) => {
    calls++;
    setImmediate(() => complete(undefined, undefined, [{ SEAT: binds[0] }]));
};

async function main() {
    const seat = async (n) => (await db.execute('select ? as seat', [n]))[0].SEAT;
    const seats = await Promise.all([seat(12), seat(14), seat(12)]);
    const repeat = await seat(14);
    console.log('Seats:', seats.join(', '));
    console.log('Repeat:', repeat);
    console.log('Driver calls:', calls);
    assert.deepEqual(seats, [12, 14, 12]);
    assert.equal(repeat, 14);
    assert.equal(calls, 2);
}

main().catch((error) => {
    console.error(error);
    process.exitCode = 1;
});
