const test = require('node:test');
const assert = require('node:assert/strict');
const EventEmitter = require('node:events');

function createChannel() {
    const channel = new EventEmitter();
    channel.assertExchange = (_exchange, _type, _options, callback) => {
        if (callback) callback(null);
    };
    channel.prefetch = () => {};
    channel.assertQueue = (_queue, _options, callback) => callback(null);
    channel.bindQueue = (_queue, _exchange, _key, _options, callback) => callback(null);
    channel.consume = (_queue, handler, _options, callback) => {
        channel.handler = handler;
        callback(null);
    };
    channel.publish = (_exchange, _key, _content, _options, callback) => {
        channel.publishedCount = (channel.publishedCount || 0) + 1;
        callback(null);
    };
    channel.ack = () => {};
    channel.nack = () => {};
    channel.connection = { close() {} };
    return channel;
}

function loadController(channels) {
    const amqpPath = require.resolve('amqplib/callback_api');
    const dotenvPath = require.resolve('dotenv');
    const controllerPath = require.resolve('../amqp.controller');
    const connection = new EventEmitter();

    const channelList = Array.isArray(channels) ? channels : [channels];
    connection.createConfirmChannel = callback => callback(null, channelList.shift());
    require.cache[amqpPath] = {
        exports: {
            connect(_url, callback) {
                callback(null, connection);
            }
        }
    };
    require.cache[dotenvPath] = {
        exports: { config() {} }
    };
    delete require.cache[controllerPath];

    process.env.RABBIT_MQ_USERNAME = 'test';
    process.env.RABBIT_MQ_PASSWORD = 'test';
    process.env.RABBIT_MQ_HOST = 'localhost';
    process.env.RABBIT_MQ_EXCHANGE = 'test.exchange';

    return require('../amqp.controller');
}

test('requeues transient processing failures', () => {
    const channel = createChannel();
    let nackArguments;
    channel.nack = (...args) => {
        nackArguments = args;
    };
    const controller = loadController(channel);

    controller.setupConnection();
    controller.consume('test.exchange', 'test.queue', (_message, confirm) => {
        confirm(false, true);
    });
    const message = { content: Buffer.from('{}') };
    channel.handler(message);

    assert.deepEqual(nackArguments, [message, false, true]);
});

test('discards permanent processing failures', () => {
    const channel = createChannel();
    let nackArguments;
    channel.nack = (...args) => {
        nackArguments = args;
    };
    const controller = loadController(channel);

    controller.setupConnection();
    controller.consume('test.exchange', 'test.queue', (_message, confirm) => {
        confirm(false, false);
    });
    const message = { content: Buffer.from('{}') };
    channel.handler(message);

    assert.deepEqual(nackArguments, [message, false, false]);
});

test('requeues processing exceptions', () => {
    const channel = createChannel();
    let nackArguments;
    channel.nack = (...args) => {
        nackArguments = args;
    };
    const controller = loadController(channel);

    controller.setupConnection();
    controller.consume('test.exchange', 'test.queue', () => {
        throw new Error('processor crashed');
    });
    const message = { content: Buffer.from('{}') };
    channel.handler(message);

    assert.deepEqual(nackArguments, [message, false, true]);
});

test('ignores null deliveries', () => {
    const channel = createChannel();
    let nackCount = 0;
    channel.nack = () => {
        nackCount++;
    };
    const controller = loadController(channel);

    controller.setupConnection();
    controller.consume('test.exchange', 'test.queue', () => {});
    channel.handler(null);

    assert.equal(nackCount, 0);
});

test('re-registers the consumer after a channel closes', async () => {
    const firstChannel = createChannel();
    const secondChannel = createChannel();
    const controller = loadController([firstChannel, secondChannel]);

    controller.setupConnection();
    controller.consume('test.exchange', 'test.queue', (_message, confirm) => {
        confirm(true);
    });

    firstChannel.emit('close');
    await new Promise(resolve => setTimeout(resolve, 1100));

    assert.equal(typeof secondChannel.handler, 'function');
});

test('queues messages when the channel is not ready', () => {
    const channel = createChannel();
    const controller = loadController(channel);

    controller.publish({ name: 'Boven' });

    controller.setupConnection();
    assert.equal(channel.publishedCount, 1);
});

test('retries consumption when the channel is not ready', async () => {
    const channel = createChannel();
    const controller = loadController(channel);

    controller.consume('test.exchange', 'test.queue', () => {});
    controller.setupConnection();
    await new Promise(resolve => setTimeout(resolve, 1100));

    assert.equal(typeof channel.handler, 'function');
});
