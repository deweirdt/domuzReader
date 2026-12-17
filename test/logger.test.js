const test = require('node:test');
const assert = require('node:assert/strict');
const createLogger = require('../logger');

test('filters messages below the configured log level', () => {
    const originalLevel = process.env.LOG_LEVEL;
    const originalLog = console.log;
    const originalError = console.error;
    const output = [];

    process.env.LOG_LEVEL = 'error';
    console.log = message => output.push(message);
    console.error = message => output.push(message);

    try {
        const logger = createLogger('test');
        logger.info('hidden');
        logger.error('visible', { attempt: 1 });

        assert.equal(output.length, 1);
        assert.equal(JSON.parse(output[0]).message, 'visible');
    } finally {
        console.log = originalLog;
        console.error = originalError;
        if (originalLevel === undefined) {
            delete process.env.LOG_LEVEL;
        } else {
            process.env.LOG_LEVEL = originalLevel;
        }
    }
});

test('throttles repeated warnings by key', () => {
    const originalLevel = process.env.LOG_LEVEL;
    const originalError = console.error;
    const output = [];

    process.env.LOG_LEVEL = 'warn';
    console.error = message => output.push(message);

    try {
        const logger = createLogger('test');
        logger.warnThrottled('retry', 'retrying', {}, 60000);
        logger.warnThrottled('retry', 'retrying', {}, 60000);

        assert.equal(output.length, 1);
    } finally {
        console.error = originalError;
        if (originalLevel === undefined) {
            delete process.env.LOG_LEVEL;
        } else {
            process.env.LOG_LEVEL = originalLevel;
        }
    }
});
