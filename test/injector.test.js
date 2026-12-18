const test = require('node:test');
const assert = require('node:assert/strict');
const { parseXml, parseData, getHeaterMode } = require('../injector');

function xmlResult() {
    return {
        devices: {
            device: [{
                name: ['Boven'],
                pump_output: [{ pump_isactive: ['1'] }],
                heatctrl: [{
                    $: { nr: '1' },
                    inuse: ['1'],
                    heatarea_nr: ['1'],
                    heatctrl_state: ['1'],
                    actor_percent: ['16']
                }],
                heatarea: [{
                    $: { nr: '1' },
                    heatarea_name: ['Badkamer'],
                    t_actual: ['21.9'],
                    t_target: ['22'],
                    t_heat_day: ['22'],
                    t_heat_night: ['19'],
                    heatarea_state: ['0'],
                    heatarea_mode: ['1']
                }]
            }]
        }
    };
}

test('converts a valid Domuz XML result', () => {
    const result = parseData(xmlResult());

    assert.equal(result.name, 'Boven');
    assert.equal(result.pump.active, true);
    assert.equal(result.heatArea[0].name, 'Badkamer');
    assert.equal(result.heatArea[0].actualTemp, 21.9);
    assert.equal(result.heatArea[0].mode, 'day');
    assert.equal(result.heatCtrls[0].valveState, 16);
});

test('returns undefined for an invalid Domuz XML result', () => {
    assert.equal(parseData({}), undefined);
});

test('tolerates malformed XML emitted by Domuz devices', async () => {
    const malformedXml = [
        '<devices><device><name>Boven</name></device></devices\u0000>',
        '<devices><device attr\u0016="x"><name>Boven</name></device></devices>',
        '<devices><device><name>{<x}</name></device></devices>',
        '<devices><device><na\u0000me>Boven</na\u0000me></device></devices>',
        '<devices><device><name>Boven</name><\u0000></device></devices>',
        '<devices><device><name>Boven</name></other></devices>'
    ];

    for (const xml of malformedXml) {
        const result = await new Promise((resolve, reject) => {
            parseXml(xml, (error, parsed) => {
                if (error) {
                    reject(error);
                } else {
                    resolve(parsed);
                }
            });
        });

        assert.ok(result);
    }
});

test('maps heater modes', () => {
    assert.equal(getHeaterMode('0'), 'auto');
    assert.equal(getHeaterMode('1'), 'day');
    assert.equal(getHeaterMode('2'), 'night');
    assert.equal(getHeaterMode('3'), 'off');
    assert.equal(getHeaterMode('unknown'), 'unknown');
});
