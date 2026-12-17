const amqp = require('amqplib/callback_api');
require('dotenv').config();

var offlinePubQueue = [];
var amqpConn = null;
var channel = null;
var reconnectTimer = null;

module.exports = {
  setupConnection,
  publish,
  consume
}

function setupConnection() {
  console.log("Startup AMQPConnection");
  amqpConnection = 'amqp://' + process.env.RABBIT_MQ_USERNAME + ':' + process.env.RABBIT_MQ_PASSWORD + '@' + process.env.RABBIT_MQ_HOST;
  amqp.connect(amqpConnection, function (err, conn) {
  
    if (err) {
      console.error("[AMQP]", err.message);
      console.log("[AMQP] retrying");
      return scheduleConnection();
    }
    conn.on("error", function(err) {
      console.log("[AMQP] error happened: ", err);
      if (err.message !== "Connection closing") {
        console.error("[AMQP] conn error", err.message);
      }
    });
    conn.on("close", function() {
      console.error("[AMQP] reconnecting");
      channel = null;
      return scheduleConnection();
    });
    console.log("[AMQP] connected");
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
      console.log("[AMQP] channel error", err.message);
    });

    ch.on("close", function() {
      console.log("[AMQP] channel closed");
      if (channel === ch) {
        channel = null;
        setTimeout(startPublisher, 1000);
      }
    });

    ch.prefetch(10);
    ch.assertExchange(process.env.RABBIT_MQ_EXCHANGE, 'fanout', {
      durable: true
    });
    
    channel = ch;
    console.log("Flushing the queued messages");
    while(true) {
      queuedMessage = offlinePubQueue.shift();
      if( !queuedMessage ) {
        console.log("No message in the cached sending queue");
        break;
      }
      publish(queuedMessage);
    }
  });
}

function publish(data) {
  try {
    var activeChannel = channel;
    activeChannel.publish(process.env.RABBIT_MQ_EXCHANGE,
                      '', 
                      Buffer.from(JSON.stringify(data)), 
                      { persistent: true },
                      function(err,ok) {
      if(err) {
        console.error("Could not publish put on local stack", err);
        offlinePubQueue.push(data);
        activeChannel.connection.close();
      } else {
        //console.log("Message correctly stored on the AMQP");
      }
      
    });
    } catch(e) {
      console.log("Exception pushing on broker", e.message);
      offlinePubQueue.push(data);
      console.log("local stack is containing: %d, items", offlinePubQueue.length);
    }
}

function closeOnErr(err) {
  if(!err) return false;
  console.log("[AMQP] error", err);
  amqpConn.close();
  return true;
}

function consume(exchangeName, queueName, consumeMethod) {
  try {
    var activeChannel = channel;
    if (!activeChannel) {
      throw new Error("Channel is not configured yet");
    }

    activeChannel.once("close", function() {
      console.log("Channel was closed");
      setTimeout(consume, 1000, exchangeName, queueName, consumeMethod);
    });

    console.log("Channel has been configured exchangeName: %s, queueName: %s", exchangeName, queueName);
    activeChannel.assertQueue(queueName, {durable: true}, function(err) {
      if (err) {
        console.error("[AMQP] could not assert queue", err.message);
        setTimeout(consume, 1000, exchangeName, queueName, consumeMethod);
        return;
      }

      activeChannel.bindQueue(queueName, exchangeName, '', {}, function(bindErr) {
        if (bindErr) {
          console.error("[AMQP] could not bind queue", bindErr.message);
          setTimeout(consume, 1000, exchangeName, queueName, consumeMethod);
          return;
        }

        activeChannel.consume(queueName, function(msg) {
          if (!msg) return;

          //Call the callback function to the user
          try {
            consumeMethod(msg.content.toString(), function(processed) {
              try {
                if (processed) {
                  console.log("Message got processed, we can ack");
                  activeChannel.ack(msg);
                } else {
                  console.log("Message could not be processed, requeueing");
                  activeChannel.nack(msg, false, true);
                }
              } catch(e) {
                console.error("[AMQP] exception when acknowledging message", e.message);
              }
            });
          } catch(e) {
            console.error("[AMQP] exception when consuming data", e.message);
            try {
              activeChannel.nack(msg, false, true);
            } catch(nackError) {
              console.error("[AMQP] exception when requeueing message", nackError.message);
            }
          }
        }, {noAck: false}, function(consumeErr) {
          if (consumeErr) {
            console.error("[AMQP] could not start consuming", consumeErr.message);
            setTimeout(consume, 1000, exchangeName, queueName, consumeMethod);
          }
        });
      });
    });
  } 
  catch(e) {
      console.log("Channel is not configured yet:", e.message);
      setTimeout(consume, 1000, exchangeName, queueName, consumeMethod);
  }
}