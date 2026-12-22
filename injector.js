require('dotenv').config()
const amqp = require('./amqp.controller');
const xml2js = require('xml2js');
const domuzDevices = require('./domuz-lookup.json');
const createLogger = require('./logger');
const logger = createLogger('injector');
const crypto = require('crypto');


const http = require('http');

const parserOptions = {
    // Domuz firmware occasionally emits malformed XML, so tolerate it
    // instead of dropping every readout with a strict parser error.
    strict: false,
    normalizeTags: true,
    normalize: true,
};

const RAW_XML_LOG_LIMIT = 16 * 1024;


function startReadout() {
    logger.info("Starting device readout", {
        deviceCount: domuzDevices.length
    });
    domuzDevices.forEach( (domuzDevice) => {
      readoutDevice(domuzDevice);
    });
}

function readoutDevice(domuzDevice) {
    logger.debug("Reading device data", {
        device: domuzDevice.alias,
        ip: domuzDevice.ip
    });

    const options = {
        //...
        hostname: domuzDevice.ip,
        path: '/data/static.xml',
        timeout: 3000,
    };  

    const req = http.get(options, (resp) => {
        let packet = '';

        if (resp.statusCode < 200 || resp.statusCode >= 300) {
            logger.warn("Device returned an unsuccessful HTTP status", {
                device: domuzDevice.alias,
                ip: domuzDevice.ip,
                statusCode: resp.statusCode
            });
            resp.resume();
            return;
        }

        resp.setEncoding('utf8');
    
        resp.on('data', (chunk) => {
            packet += chunk;
        });
    
        resp.on('end', () => {
            try {
                parseXml(packet, function(err, result) {
                    if(err) {
                        logger.error("Could not parse device XML", {
                            device: domuzDevice.alias,
                            error: err,
                            ...buildXmlDiagnostic(packet)
                        });

                    } else {
                        const domuzData = parseData(result);
                        if (domuzData) {
                            logger.debug("Device data parsed", {
                                device: domuzDevice.alias
                            });
                            amqp.publish(domuzData);
                        }
                    }
                    packet = '';
                });
            } catch(err) {
                logger.error("Could not process device response", {
                    device: domuzDevice.alias,
                    error: err
                });
                packet = '';
            }
        
        }).on('error', (err) => {
            logger.error("Could not read device response", {
                device: domuzDevice.alias,
                ip: domuzDevice.ip,
                error: err
            });
        });
      }).on("error", (err) => {
        logger.error("Could not request device data", {
            device: domuzDevice.alias,
            ip: domuzDevice.ip,
            error: err
        });
      });

    req.setTimeout(options.timeout, () => {
        const error = new Error("Request timed out");
        logger.warn("Device request timed out", {
            device: domuzDevice.alias,
            ip: domuzDevice.ip,
            timeoutMs: options.timeout
        });
        req.destroy(error);
    });

}

function parseXml(packet, callback) {
    xml2js.parseString(packet, parserOptions, (error, result) => {
        if (!error) {
            callback(null, result);
            return;
        }

        const recoveredXml = recoverTruncatedXml(packet);
        if (recoveredXml) {
            xml2js.parseString(recoveredXml, parserOptions, callback);
            return;
        }

        callback(error);
    });
}

function recoverTruncatedXml(packet) {
    const nullIndex = packet.indexOf('\0');
    if (nullIndex < 0) {
        return undefined;
    }

    let xmlPrefix = packet.slice(0, nullIndex);
    const lastOpen = xmlPrefix.lastIndexOf('<');
    const lastClose = xmlPrefix.lastIndexOf('>');
    if (lastOpen > lastClose) {
        xmlPrefix = xmlPrefix.slice(0, lastOpen);
    }

    const openTags = [];
    const tagPattern = /<(\/?)([A-Za-z_][\w:.-]*)([^<>]*)>/g;
    let match;

    while ((match = tagPattern.exec(xmlPrefix)) !== null) {
        const [, closingSlash, tagName, attributes] = match;
        if (closingSlash) {
            const matchingIndex = openTags.lastIndexOf(tagName);
            if (matchingIndex >= 0) {
                openTags.splice(matchingIndex);
            }
        } else if (!attributes.trim().endsWith('/')) {
            openTags.push(tagName);
        }
    }

    if (openTags.length === 0) {
        return undefined;
    }

    return `${xmlPrefix}${openTags.reverse().map(tag => `</${tag}>`).join('')}`;
}

function buildXmlDiagnostic(packet) {
    const rawXml = String(packet);
    const rawXmlBuffer = Buffer.from(rawXml);
    const rawXmlLength = rawXmlBuffer.length;

    return {
        rawXml: rawXmlBuffer.subarray(0, RAW_XML_LOG_LIMIT).toString('utf8'),
        rawXmlLength,
        rawXmlSha256: crypto.createHash('sha256').update(rawXmlBuffer).digest('hex'),
        rawXmlTruncated: rawXmlLength > RAW_XML_LOG_LIMIT
    };
}


function parseData(data) {

    let heatArea = [];
    let heatCtrls = [];
    try {
        const device = asArray(data?.devices?.device)[0];
        if (!device) {
            return undefined;
        }

        for(let heatCtrl of asArray(device.heatctrl)) {
            const valveState = getNumber(heatCtrl.actor_percent);
            const heatCtrlNumber = getNumber(getAttribute(heatCtrl, 'nr'));
            const heatAreaNr = getNumber(heatCtrl.heatarea_nr);
            if (!Number.isFinite(valveState) ||
                !Number.isFinite(heatCtrlNumber) ||
                !Number.isFinite(heatAreaNr)) {
                continue;
            }

            const state = getNumber(heatCtrl.heatctrl_state);
            let dummy = {
                inuse: !!getNumber(heatCtrl.inuse),
                heatCtrlNumber,
                heatAreaNr,
                state: Number.isFinite(state) ? state : null,
                valveState
            }
            heatCtrls.push(dummy);
        }
        
        for(let area of asArray(device.heatarea)) {
            const areaNumber = getNumber(getAttribute(area, 'nr'));
            const actualTemp = getNumber(area.t_actual);
            const targetTemp = getNumber(area.t_target);
            const requestedDayTemp = getNumber(area.t_heat_day);
            const requestedNightTemp = getNumber(area.t_heat_night);
            if (!Number.isFinite(areaNumber) ||
                !Number.isFinite(actualTemp) ||
                !Number.isFinite(targetTemp) ||
                !Number.isFinite(requestedDayTemp) ||
                !Number.isFinite(requestedNightTemp)) {
                continue;
            }

            let dummy = {
                name: getFirst(area.heatarea_name),
                areaNumber,
                actualTemp,
                targetTemp,
                requestedDayTemp,
                requestedNightTemp,
                areaState: getFirst(area.heatarea_state),
                mode: getHeaterMode(getFirst(area.heatarea_mode)),
                heatCtrls: heatCtrls.filter(x =>
                    x.heatAreaNr === areaNumber)
            }
            heatArea.push(dummy);
        }

        let domuzData = {
            date: new Date(),
            name: getFirst(device.name),
            pump: {
                active: !!getNumber(
                    asArray(device.pump_output)[0]?.pump_isactive
                )
            },
            heatArea: heatArea,
            heatCtrls: heatCtrls
        }
        return domuzData;
    } catch(err) {
        logger.error("Could not parse Domuz data", { error: err });
        return undefined;
    }
}

function getAttribute(element, name) {
    const attributes = element && element.$;
    if (!attributes) {
        return undefined;
    }
    return attributes[name] ?? attributes[name.toUpperCase()];
}

function getFirst(value) {
    return Array.isArray(value) ? value[0] : value;
}

function getNumber(value) {
    const first = getFirst(value);
    return first === undefined || first === null ? undefined : Number(first);
}

function asArray(value) {
    if (value === undefined || value === null) {
        return [];
    }
    return Array.isArray(value) ? value : [value];
}

function getHeaterMode(data) {
    let mode;
    switch(data) {
        case '0': mode = "auto";
            break;
        case '1': mode = "day";
            break;
        case '2': mode = "night";
            break;
        case '3': mode = "off";
            break;
        default: mode = "unknown";
            break;
    }
    return mode;
}


module.exports = {
    parseXml,
    parseData,
    getHeaterMode,
    buildXmlDiagnostic
};

if (require.main === module) {
    amqp.setupConnection();

    startReadout();
    setInterval(startReadout, 5000);
    logger.info("Domuz readout process started", {
        pollIntervalMs: 5000
    });
}

