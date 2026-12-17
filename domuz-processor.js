const amqp = require('./amqp.controller');
require('dotenv').config();
const Influx = require('influx');
const nano = require('nano-seconds');
const createProcessor = require('./domuz.processor');
const createLogger = require('./logger');
const logger = createLogger('domuz-processor');



const influx = new Influx.InfluxDB({
    host: process.env.INFLUX_HOST,
    database: process.env.INFLUX_DB_NAME,
});

const processor = createProcessor(influx, nano);

function setupDatabase() {
    influx.getDatabaseNames()
        .then(names => {
            if (!names.includes(process.env.INFLUX_DB_NAME)) {
                return influx.createDatabase(process.env.INFLUX_DB_NAME);
            }
        })
        .then(() => {
            logger.info("InfluxDB initialized", {
                database: process.env.INFLUX_DB_NAME
            });
            amqp.setupConnection();
            amqp.consume(
                process.env.RABBIT_MQ_EXCHANGE,
                process.env.RABBIT_MQ_QUEUE,
                processor.processMsg
            );
        })
        .catch(err => {
            logger.warn("Could not initialize InfluxDB; retrying", {
                database: process.env.INFLUX_DB_NAME,
                error: err
            });
            setTimeout(setupDatabase, 1000);
        });
}

setupDatabase();