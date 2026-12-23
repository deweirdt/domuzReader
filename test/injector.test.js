const test = require('node:test');
const assert = require('node:assert/strict');
const {
    parseXml,
    parseData,
    getHeaterMode,
    buildXmlDiagnostic
} = require('../injector');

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
    assert.equal(parseData(null), undefined);
});

test('handles single-element Domuz collections', () => {
    const result = xmlResult();
    const device = result.devices.device[0];
    device.heatctrl = device.heatctrl[0];
    device.heatarea = device.heatarea[0];

    const parsed = parseData(result);

    assert.equal(parsed.heatCtrls.length, 1);
    assert.equal(parsed.heatArea.length, 1);
    assert.equal(parsed.heatArea[0].heatCtrls.length, 1);
});

test('handles missing optional heat control state', () => {
    const result = xmlResult();
    delete result.devices.device[0].heatctrl[0].heatctrl_state;

    const parsed = parseData(result);

    assert.equal(parsed.heatCtrls[0].state, null);
});

test('skips malformed heat controls and keeps matching area controls', () => {
    const result = xmlResult();
    const device = result.devices.device[0];
    device.heatctrl.push({
        $: { nr: '2' },
        inuse: ['1'],
        heatarea_nr: ['1'],
        actor_percent: ['not a number']
    });
    device.heatctrl.push({
        $: { nr: '3' },
        inuse: ['1'],
        heatarea_nr: ['99'],
        actor_percent: ['20']
    });

    const parsed = parseData(result);

    assert.equal(parsed.heatCtrls.length, 2);
    assert.deepEqual(parsed.heatArea[0].heatCtrls.map(control =>
        control.heatCtrlNumber), [1]);
});

test('skips incomplete heat areas without throwing', () => {
    const result = xmlResult();
    delete result.devices.device[0].heatarea[0].t_heat_day;

    const parsed = parseData(result);

    assert.deepEqual(parsed.heatArea, []);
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

test('recovers XML truncated before appended binary data', async () => {
    const xml = [
        '<devices><device><name>Boven</name>',
        '<iodevice><ison>1</ison><ISO',
        '\0'.repeat(100)
    ].join('');

    const result = await new Promise((resolve, reject) => {
        parseXml(xml, (error, parsed) => {
            if (error) {
                reject(error);
            } else {
                resolve(parsed);
            }
        });
    });

    assert.equal(result.devices.device[0].name[0], 'Boven');
    assert.equal(result.devices.device[0].iodevice[0].ison[0], '1');
});

test('uses a fresh XML parser for every response', () => {
    let callbackCount = 0;

    for (let i = 0; i < 100; i++) {
        parseXml('<devices/>', () => {
            callbackCount++;
        });
    }

    assert.equal(callbackCount, 100);
});

test('builds bounded raw XML diagnostics', () => {
    const rawXml = 'x'.repeat(20 * 1024);
    const diagnostic = buildXmlDiagnostic(rawXml);

    assert.equal(diagnostic.rawXml.length, 16 * 1024);
    assert.equal(diagnostic.rawXmlLength, 20 * 1024);
    assert.equal(diagnostic.rawXmlTruncated, true);
    assert.match(diagnostic.rawXmlSha256, /^[0-9a-f]{64}$/);
});

test('uses UTF-8 byte length for raw XML diagnostics', () => {
    const rawXml = 'é'.repeat(12 * 1024);
    const diagnostic = buildXmlDiagnostic(rawXml);

    assert.equal(diagnostic.rawXmlLength, Buffer.byteLength(rawXml));
    assert.equal(diagnostic.rawXml.length, 8 * 1024);
    assert.equal(diagnostic.rawXmlTruncated, true);
});

test('maps attributes from tolerant XML parsing', async () => {
    const xml = [
        '<devices><device>',
        '<name>Boven</name>',
        '<pump_output><pump_isactive>1</pump_isactive></pump_output>',
        '<heatctrl nr="1"><inuse>1</inuse><heatarea_nr>1</heatarea_nr>',
        '<heatctrl_state>1</heatctrl_state><actor_percent>16</actor_percent></heatctrl>',
        '<heatarea nr="1"><heatarea_name>Badkamer</heatarea_name>',
        '<t_actual>21.9</t_actual><t_target>22</t_target>',
        '<t_heat_day>22</t_heat_day><t_heat_night>19</t_heat_night>',
        '<heatarea_state>0</heatarea_state><heatarea_mode>1</heatarea_mode>',
        '</heatarea>',
        '</device></devices>'
    ].join('');

    const parsed = await new Promise((resolve, reject) => {
        parseXml(xml, (error, result) => {
            if (error) {
                reject(error);
            } else {
                resolve(result);
            }
        });
    });
    const result = parseData(parsed);

    assert.equal(result.heatCtrls[0].heatCtrlNumber, 1);
    assert.equal(result.heatArea[0].areaNumber, 1);
});

test('maps heater modes', () => {
    assert.equal(getHeaterMode('0'), 'auto');
    assert.equal(getHeaterMode('1'), 'day');
    assert.equal(getHeaterMode('2'), 'night');
    assert.equal(getHeaterMode('3'), 'off');
    assert.equal(getHeaterMode('unknown'), 'unknown');
});
