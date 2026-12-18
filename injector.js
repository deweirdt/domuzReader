require('dotenv').config()
const amqp = require('./amqp.controller');
const xml2js = require('xml2js');
const domuzDevices = require('./domuz-lookup.json');
const createLogger = require('./logger');
const logger = createLogger('injector');


const http = require('http');

const parser = new xml2js.Parser( {
    // Domuz firmware occasionally emits malformed XML, so tolerate it
    // instead of dropping every readout with a strict parser error.
    strict: false,
    normalizeTags: true,
    normalize: true,
});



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
                            error: err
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
    parser.parseString(packet, callback);
}


function parseData(data) {

    let heatArea = [];
    let heatCtrls = [];
    try {
        for(let heatCtrl of asArray(data.devices.device[0].heatctrl)) {
            let dummy = {
                inuse: !!Number(heatCtrl.inuse[0]),
                heatCtrlNumber: Number(getAttribute(heatCtrl, 'nr')),
                heatAreaNr: Number(heatCtrl.heatarea_nr[0]),
                state: Number(heatCtrl.heatctrl_state[0]),
                valveState: Number(heatCtrl.actor_percent[0])
            }
            heatCtrls.push(dummy);
        }
        
        for(let area of asArray(data.devices.device[0].heatarea)) {
            let dummy = {
                name: area.heatarea_name[0],
                areaNumber: Number(getAttribute(area, 'nr')),
                actualTemp: Number(area.t_actual[0]),
                targetTemp: Number(area.t_target[0]),
                requestedDayTemp: Number(area.t_heat_day[0]),
                requestedNightTemp: Number(area.t_heat_night[0]),
                areaState: area.heatarea_state[0],
                mode: getHeaterMode(area.heatarea_mode[0]),
                heatCtrls: heatCtrls.filter(x =>
                    x.heatAreaNr === Number(getAttribute(area, 'nr')))
            }
            heatArea.push(dummy);
        }

        let domuzData = {
            date: new Date(),
            name: data.devices.device[0].name[0],
            pump: {
                active: !!Number(data.devices.device[0].pump_output[0].pump_isactive[0])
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
    const attributes = element.$;
    return attributes[name] ?? attributes[name.toUpperCase()];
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
    getHeaterMode
};

if (require.main === module) {
    amqp.setupConnection();

    startReadout();
    setInterval(startReadout, 5000);
    logger.info("Domuz readout process started", {
        pollIntervalMs: 5000
    });
}

