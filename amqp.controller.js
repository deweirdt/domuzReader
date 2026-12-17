const amqp = require('amqplib/callback_api');
require('dotenv').config();
const createLogger = require('./logger');
const logger = createLogger('amqp');

var offlinePubQueue = [];
var amqpConn = null;
var channel = null;
var reconnectTimer = null;
var amqpConnection = null;
var channelUnavailableSince = null;

module.exports = {
  setupConnection,
  publish,
  consume
}

function setupConnection() {
  logger.info("Starting AMQP connection");
  amqpConnection = 'amqp://' + process.env.RABBIT_MQ_USERNAME + ':' + process.env.RABBIT_MQ_PASSWORD + '@' + process.env.RABBIT_MQ_HOST;
  amqp.connect(amqpConnection, function (err, conn) {
  
    if (err) {
      logger.warn("AMQP connection failed; retrying", { error: err });
      return scheduleConnection();
    }
    conn.on("error", function(err) {
      if (err.message !== "Connection closing") {
        logger.error("AMQP connection error", { error: err });
      }
    });
    conn.on("close", function() {
      logger.warn("AMQP connection closed; reconnecting");
      channel = null;
      return scheduleConnection();
    });
    logger.info("AMQP connection established");
    amqpConn = conn;
    whenConnected();
  });
  
}

function scheduleConnection() {
  if (reconnectTimer) return;
  reconnectTimer = setTimeout(function() {
    reconnectTimer = null;
    setupConnection();
  }, 1000);
}

function whenConnected() {
  startPublisher();
}

function startPublisher() {
  amqpConn.createConfirmChannel(function(err, ch) {
    if(closeOnErr(err)) return;

    ch.on("error", function(err) {
      logger.error("AMQP channel error", { error: err });
    });

    ch.on("close", function() {
      logger.warn("AMQP channel closed");
      if (channel === ch) {
        channel = null;
        setTimeout(startPublisher, 1000);
      }
    });

    ch.prefetch(10);
    ch.assertExchange(process.env.RABBIT_MQ_EXCHANGE, 'fanout', {
      durable: true
    }, function(err) {
      if (err) {
        logger.error("Could not assert AMQP exchange", {
          exchange: process.env.RABBIT_MQ_EXCHANGE,
          error: err
        });
        ch.close();
        return;
      }

      channel = ch;
      channelUnavailableSince = null;
      logger.info("AMQP channel ready", {
        exchange: process.env.RABBIT_MQ_EXCHANGE,
        queuedMessages: offlinePubQueue.length
      });
      while(true) {
        var queuedMessage = offlinePubQueue.shift();
        if( !queuedMessage ) {
          logger.debug("Offline publish queue is empty");
          break;
        }
        publish(queuedMessage);
      }
    });
  });
}

function publish(data) {
  try {
    var activeChannel = channel;
    if (!activeChannel) {
      offlinePubQueue.push(data);
      logger.warn("AMQP channel is not ready; queued message", {
        exchange: process.env.RABBIT_MQ_EXCHANGE,
        queuedMessages: offlinePubQueue.length
      });
      return;
    }

    activeChannel.publish(process.env.RABBIT_MQ_EXCHANGE,
                      '', 
                      Buffer.from(JSON.stringify(data)), 
                      { persistent: true },
                      function(err,ok) {
      if(err) {
        logger.error("Could not publish AMQP message", {
          exchange: process.env.RABBIT_MQ_EXCHANGE,
          error: err
        });
        offlinePubQueue.push(data);
        activeChannel.connection.close();
      }
      
    });
    } catch(e) {
      logger.error("Exception publishing AMQP message", {
        exchange: process.env.RABBIT_MQ_EXCHANGE,
        error: e
      });
      offlinePubQueue.push(data);
      logger.warn("AMQP message added to offline queue", {
        queuedMessages: offlinePubQueue.length
      });
    }
}

function closeOnErr(err) {
  if(!err) return false;
  logger.error("Could not create AMQP channel", { error: err });
  amqpConn.close();
  return true;
}

function consume(exchangeName, queueName, consumeMethod) {
  try {
    var activeChannel = channel;
    if (!activeChannel) {
      if (channelUnavailableSince === null) {
        channelUnavailableSince = Date.now();
      }

      logger.debug("AMQP channel is not configured; retrying consumer", {
        exchange: exchangeName,
        queue: queueName
      });

      if (Date.now() - channelUnavailableSince >= 60000) {
        logger.warnThrottled(
          'channel-unavailable',
          "AMQP channel has remained unavailable",
          {
            exchange: exchangeName,
            queue: queueName,
            unavailableForMs: Date.now() - channelUnavailableSince
          },
          60000
        );
      }

      setTimeout(consume, 1000, exchangeName, queueName, consumeMethod);
      return;
    }

    activeChannel.once("close", function() {
      logger.debug("Consumer waiting for a replacement channel", {
        exchange: exchangeName,
        queue: queueName
      });
      setTimeout(consume, 1000, exchangeName, queueName, consumeMethod);
    });

    logger.info("AMQP consumer configured", {
      exchange: exchangeName,
      queue: queueName
    });
    activeChannel.assertQueue(queueName, {durable: true}, function(err) {
      if (err) {
        logger.error("Could not assert AMQP queue", {
          queue: queueName,
          error: err
        });
        setTimeout(consume, 1000, exchangeName, queueName, consumeMethod);
        return;
      }

      activeChannel.bindQueue(queueName, exchangeName, '', {}, function(bindErr) {
        if (bindErr) {
          logger.error("Could not bind AMQP queue", {
            exchange: exchangeName,
            queue: queueName,
            error: bindErr
          });
          setTimeout(consume, 1000, exchangeName, queueName, consumeMethod);
          return;
        }

        activeChannel.consume(queueName, function(msg) {
          if (!msg) return;

          try {
            consumeMethod(msg.content.toString(), function(processed, requeue) {
              try {
                if (processed) {
                  logger.debug("AMQP message acknowledged", {
                    queue: queueName
                  });
                  activeChannel.ack(msg);
                } else {
                  logger.warn("AMQP message rejected", {
                    queue: queueName,
                    requeue: requeue !== false
                  });
                  activeChannel.nack(msg, false, requeue !== false);
                }
              } catch(e) {
                logger.error("Exception acknowledging AMQP message", {
                  queue: queueName,
                  error: e
                });
              }
            });
          } catch(e) {
            logger.error("Exception processing AMQP message", {
              queue: queueName,
              error: e
            });
            try {
              activeChannel.nack(msg, false, true);
            } catch(nackError) {
              logger.error("Exception requeueing AMQP message", {
                queue: queueName,
                error: nackError
              });
            }
          }
        }, {noAck: false}, function(consumeErr) {
          if (consumeErr) {
            logger.error("Could not start AMQP consumer", {
              exchange: exchangeName,
              queue: queueName,
              error: consumeErr
            });
            setTimeout(consume, 1000, exchangeName, queueName, consumeMethod);
          }
        });
      });
    });
  } 
  catch(e) {
      logger.error("Could not configure AMQP consumer", {
        exchange: exchangeName,
        queue: queueName,
        error: e
      });
      setTimeout(consume, 1000, exchangeName, queueName, consumeMethod);
  }
}