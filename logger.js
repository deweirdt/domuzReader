const levels = {
    debug: 10,
    info: 20,
    warn: 30,
    error: 40
};

function createLogger(component) {
    const configuredLevel = levels[String(process.env.LOG_LEVEL || 'info').toLowerCase()] || levels.info;
    const throttledWarnings = new Map();

    function normalizeFields(fields) {
        const normalized = {};

        for (const [key, value] of Object.entries(fields || {})) {
            if (value instanceof Error) {
                normalized[key] = {
                    name: value.name,
                    message: value.message,
                    stack: value.stack
                };
            } else {
                normalized[key] = value;
            }
        }

        return normalized;
    }

    function write(level, message, fields) {
        if (levels[level] < configuredLevel) return;

        const entry = {
            timestamp: new Date().toISOString(),
            level,
            component,
            message,
            ...normalizeFields(fields)
        };
        const output = JSON.stringify(entry);

        if (level === 'warn' || level === 'error') {
            console.error(output);
        } else {
            console.log(output);
        }
    }

    return {
        debug(message, fields) {
            write('debug', message, fields);
        },
        info(message, fields) {
            write('info', message, fields);
        },
        warn(message, fields) {
            write('warn', message, fields);
        },
        error(message, fields) {
            write('error', message, fields);
        },
        warnThrottled(key, message, fields, intervalMs = 60000) {
            const now = Date.now();
            const nextAllowedAt = throttledWarnings.get(key) || 0;

            if (now < nextAllowedAt) return;

            throttledWarnings.set(key, now + intervalMs);
            write('warn', message, fields);
        }
    };
}

module.exports = createLogger;
