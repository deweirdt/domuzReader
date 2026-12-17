const createLogger = require('./logger');
const logger = createLogger('processor');

function createProcessor(influx, nano) {
    function isValidMessage(message) {
        if (!message ||
            typeof message !== 'object' ||
            typeof message.name !== 'string' ||
            typeof message.date !== 'string' ||
            !Number.isFinite(Date.parse(message.date)) ||
            !message.pump ||
            typeof message.pump.active !== 'boolean' ||
            !Array.isArray(message.heatArea) ||
            !Array.isArray(message.heatCtrls)) {
            return false;
        }

        return message.heatArea.every(isValidRoom) &&
            message.heatCtrls.every(isValidHeatCtrl);
    }

    function isValidRoom(room) {
        return room &&
            typeof room === 'object' &&
            typeof room.name === 'string' &&
            isFiniteNumber(room.actualTemp) &&
            isFiniteNumber(room.targetTemp) &&
            isFiniteNumber(room.requestedDayTemp) &&
            isFiniteNumber(room.requestedNightTemp) &&
            (typeof room.areaState === 'string' || typeof room.areaState === 'number') &&
            typeof room.mode === 'string';
    }

    function isValidHeatCtrl(heatCtrl) {
        return heatCtrl &&
            typeof heatCtrl === 'object' &&
            isFiniteNumber(heatCtrl.heatCtrlNumber) &&
            isFiniteNumber(heatCtrl.valveState) &&
            (heatCtrl.state === null || isFiniteNumber(heatCtrl.state));
    }

    function isFiniteNumber(value) {
        return typeof value === 'number' && Number.isFinite(value);
    }

    function buildPoints(message) {
        const roomPoints = message.heatArea.map(room => ({
            measurement: 'roomTemp',
            tags: {
                collector: message.name,
                room: room.name,
            },
            fields: {
                pump: message.pump.active ? 1 : 0,
                actualTemp: room.actualTemp,
                targetTemp: room.targetTemp,
                requestedDayTemp: room.requestedDayTemp,
                requestedNightTemp: room.requestedNightTemp,
                areaState: room.areaState,
                mode: room.mode
            },
            timestamp: nano.toString(nano.fromISOString(message.date))
        }));

        const heatCtrlPoints = message.heatCtrls.map(heatCtrl => ({
            measurement: 'heatCtrls',
            tags: {
                collector: message.name,
                heatCtrlNumber: heatCtrl.heatCtrlNumber
            },
            fields: {
                state: heatCtrl.state === null ? 0 : heatCtrl.state,
                percentage: heatCtrl.valveState
            },
            timestamp: nano.toString(nano.fromISOString(message.date))
        }));

        return roomPoints.concat(heatCtrlPoints);
    }

    function processMsg(msg, confirm) {
        let message;
        try {
            message = JSON.parse(msg);
        } catch (err) {
            logger.warn("Discarding malformed AMQP message", { error: err });
            confirm(false, false);
            return;
        }

        if (!isValidMessage(message)) {
            logger.warn("Discarding invalid AMQP message", {
                collector: message && message.name,
                messageDate: message && message.date
            });
            confirm(false, false);
            return;
        }

        logger.debug("Received AMQP message", {
            collector: message.name,
            messageDate: message.date,
            roomCount: message.heatArea.length,
            controllerCount: message.heatCtrls.length
        });
        let points;
        try {
            points = buildPoints(message);
        } catch (err) {
            logger.error("Could not build AMQP message points", {
                collector: message.name,
                messageDate: message.date,
                error: err
            });
            confirm(false, false);
            return;
        }

        if (points.length === 0) {
            logger.debug("AMQP message contained no points", {
                collector: message.name,
                messageDate: message.date
            });
            confirm(true);
            return;
        }

        Promise.resolve()
            .then(() => influx.writePoints(points))
            .then(() => {
                logger.debug("AMQP message stored", {
                    collector: message.name,
                    messageDate: message.date,
                    pointCount: points.length
                });
                confirm(true);
            })
            .catch((err) => {
                logger.error("Could not store AMQP message; requeuing", {
                    collector: message.name,
                    messageDate: message.date,
                    pointCount: points.length,
                    error: err
                });
                confirm(false, true);
            });
    }

    return {
        processMsg,
        isValidMessage,
        buildPoints
    };
}

module.exports = createProcessor;
