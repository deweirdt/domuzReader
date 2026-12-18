# domuzReader

DomuzReader collects heating-system data from Domuz devices, publishes the
readings to RabbitMQ, and stores them in InfluxDB.

## Components

The project has two Node.js processes:

- `injector.js` reads `/data/static.xml` from each configured Domuz device,
  converts the XML to JSON, and publishes a message to RabbitMQ.
- `domuz-processor.js` consumes those messages and writes room temperature and
  heat-controller values to InfluxDB.

The shared `amqp.controller.js` module manages the RabbitMQ connection,
confirm channel, publishing, queue consumption, acknowledgements, and
reconnection.

## Requirements

- Node.js and npm
- RabbitMQ with a fanout exchange
- InfluxDB
- One or more Domuz devices reachable over the local network

Install the dependencies:

```sh
npm install
```

## Configuration

Create a `.env` file in the project root:

```dotenv
RABBIT_MQ_USERNAME=guest
RABBIT_MQ_PASSWORD=guest
RABBIT_MQ_HOST=localhost
RABBIT_MQ_EXCHANGE=domuz.fanout
RABBIT_MQ_QUEUE=domuz.processor

INFLUX_HOST=localhost
INFLUX_DB_NAME=domuz
LOG_LEVEL=info
```

The RabbitMQ variables are used as follows:

| Variable | Purpose |
| --- | --- |
| `RABBIT_MQ_USERNAME` | RabbitMQ username |
| `RABBIT_MQ_PASSWORD` | RabbitMQ password |
| `RABBIT_MQ_HOST` | RabbitMQ host, optionally including its port |
| `RABBIT_MQ_EXCHANGE` | Durable fanout exchange |
| `RABBIT_MQ_QUEUE` | Durable queue used by the processor |
| `LOG_LEVEL` | Logging level: `debug`, `info`, `warn`, or `error` |

The InfluxDB variables configure the database host and database name.

Logs are emitted as JSON lines with a timestamp, level, component, message,
and contextual fields. Use `LOG_LEVEL=debug` only when investigating a
specific issue because debug logs include message metadata and more frequent
operational details.

The injector reads the list of devices from `domuz-lookup.json`. Each entry
contains the device IP address and a display name:

```json
[
  {
    "ip": "192.168.1.212",
    "alias": "Boven"
  }
]
```

## Running

Start the publisher:

```sh
node injector.js
```

The injector performs an immediate readout and then polls all configured
devices every five seconds.

Start the processor in another terminal or service:

```sh
node domuz-processor.js
```

The processor creates the configured InfluxDB database if it does not exist,
then connects to RabbitMQ and starts consuming the configured queue.

For production deployments, run both processes under a service manager such as
systemd or Docker Compose, and configure restart-on-failure behavior.

## Testing

Run the automated tests with:

```sh
npm test
```

The tests cover AMQP acknowledgement and channel recovery, processor validation
and batched writes, and Domuz XML conversion.

## Message format

The injector publishes JSON messages with this general structure:

```json
{
  "date": "2026-12-16T14:01:34.292Z",
  "name": "Boven",
  "pump": {
    "active": true
  },
  "heatArea": [
    {
      "name": "Badkamer",
      "areaNumber": 1,
      "actualTemp": 21.9,
      "targetTemp": 22,
      "requestedDayTemp": 22,
      "requestedNightTemp": 19,
      "areaState": "0",
      "mode": "day",
      "heatCtrls": []
    }
  ],
  "heatCtrls": [
    {
      "inuse": true,
      "heatCtrlNumber": 1,
      "heatAreaNr": 1,
      "state": 1,
      "valveState": 16
    }
  ]
}
```

The `date` value is used as the InfluxDB timestamp. The `name` value identifies
the collector or Domuz device.

## InfluxDB measurements

The processor writes:

- `roomTemp` for every item in `heatArea`
- `heatCtrls` for every item in `heatCtrls`

`roomTemp` fields include pump state, actual and target temperatures, requested
day/night temperatures, area state, and heater mode. `heatCtrls` fields include
controller state and valve percentage.

## RabbitMQ behavior

The publisher uses a durable fanout exchange and persistent messages. If a
publish fails or the channel is unavailable, the message is kept in the
in-process offline queue and retried after the channel is restored.

The processor uses manual acknowledgements:

- A successfully processed message is acknowledged.
- A malformed message or message with an invalid structure is discarded.
- A failed InfluxDB write is negatively acknowledged and requeued.
- A synchronous processing exception is also requeued.

Connection and channel failures trigger retries. The consumer re-registers
itself after a channel closes, so a RabbitMQ acknowledgement timeout or other
channel error does not permanently stop consumption.

The processor initializes the configured InfluxDB database with a retry loop.
It writes all room and controller points from a message in one batched request.

Because the offline publish queue is in memory, it is not preserved when the
process exits.

## Troubleshooting

### No messages are consumed

Check the processor logs for:

- RabbitMQ connection errors
- Queue assertion or binding errors
- Channel close or consumer registration errors

Confirm that `RABBIT_MQ_EXCHANGE` and `RABBIT_MQ_QUEUE` match the publisher and
processor configuration, and verify that the queue is bound to the fanout
exchange.

### Messages remain unacknowledged

The processor logs `Could not process AMQP message` when an InfluxDB write
fails. The message is then requeued. Check the InfluxDB host, database, and
server health.

An acknowledgement timeout in RabbitMQ is usually preceded by a processing
failure that prevented the message callback from completing. The current
consumer recovers by recreating the channel and re-registering the queue
consumer.

### Device data is missing

Verify that each IP in `domuz-lookup.json` is reachable and exposes
`/data/static.xml`. The injector tolerates malformed XML occasionally emitted
by Domuz firmware and logs parsing or HTTP errors only when a readout cannot
be recovered.

### RabbitMQ reconnects repeatedly

Verify the host, username, password, and port. The connection string is
constructed from the `RABBIT_MQ_*` variables, so credentials containing URL
reserved characters may need URL encoding.
