const test = require('node:test');
const assert = require('node:assert/strict');
const createProcessor = require('../domuz.processor');

const nano = {
    fromISOString(value) {
        return value;
    },
    toString(value) {
        return value;
    }
};

function validMessage() {
    return {
        date: '2026-12-16T14:01:34.292Z',
        name: 'Boven',
        pump: { active: true },
        heatArea: [{
            name: 'Badkamer',
            actualTemp: 21.9,
            targetTemp: 22,
            requestedDayTemp: 22,
            requestedNightTemp: 19,
            areaState: '0',
            mode: 'day'
        }],
        heatCtrls: [{
            heatCtrlNumber: 1,
            state: null,
            valveState: 16
        }]
    };
}

function process(processor, message) {
    return new Promise(resolve => {
        processor.processMsg(message, (processed, requeue) => {
            resolve({ processed, requeue });
        });
    });
}

test('writes a message as one batched set of points', async () => {
    let writtenPoints;
    const processor = createProcessor({
        writePoints(points) {
            writtenPoints = points;
            return Promise.resolve();
        }
    }, nano);

    const result = await process(processor, JSON.stringify(validMessage()));

    assert.deepEqual(result, { processed: true, requeue: undefined });
    assert.equal(writtenPoints.length, 2);
    assert.equal(writtenPoints[0].measurement, 'roomTemp');
    assert.equal(writtenPoints[1].measurement, 'heatCtrls');
    assert.equal(writtenPoints[1].fields.state, 0);
});

test('discards malformed JSON instead of requeuing it', async () => {
    let writeCount = 0;
    const processor = createProcessor({
        writePoints() {
            writeCount++;
            return Promise.resolve();
        }
    }, nano);

    const result = await process(processor, '{invalid');

    assert.deepEqual(result, { processed: false, requeue: false });
    assert.equal(writeCount, 0);
});

test('discards messages with an invalid structure', async () => {
    const processor = createProcessor({
        writePoints() {
            throw new Error('write should not be called');
        }
    }, nano);
    const message = validMessage();
    message.heatArea[0].actualTemp = 'not a number';

    const result = await process(processor, JSON.stringify(message));

    assert.deepEqual(result, { processed: false, requeue: false });
});

test('requeues transient InfluxDB write failures', async () => {
    const processor = createProcessor({
        writePoints() {
            return Promise.reject(new Error('InfluxDB unavailable'));
        }
    }, nano);

    const result = await process(processor, JSON.stringify(validMessage()));

    assert.deepEqual(result, { processed: false, requeue: true });
});

test('requeues synchronous InfluxDB write failures', async () => {
    const processor = createProcessor({
        writePoints() {
            throw new Error('InfluxDB write threw');
        }
    }, nano);

    const result = await process(processor, JSON.stringify(validMessage()));

    assert.deepEqual(result, { processed: false, requeue: true });
});

test('acknowledges messages that contain no points', async () => {
    let writeCount = 0;
    const processor = createProcessor({
        writePoints() {
            writeCount++;
            return Promise.resolve();
        }
    }, nano);
    const message = validMessage();
    message.heatArea = [];
    message.heatCtrls = [];

    const result = await process(processor, JSON.stringify(message));

    assert.deepEqual(result, { processed: true, requeue: undefined });
    assert.equal(writeCount, 0);
});
