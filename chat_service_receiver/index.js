//chat_service_receiver/index.js
const PORT = 3004;
const express = require('express');
const bodyParser = require('body-parser');
const cors = require('cors');
const amqp = require('amqplib');

const app = express();
app.use(bodyParser.json());
app.use(cors());

const RABBITMQ_URL = 'amqp://localhost';
const CHAT_EXCHANGE = 'chat_messages';

let channel = null;
let amqpConn = null;

const io = require('socket.io')(PORT, {
  cors: {
    origin: '*', // adjust in production
    methods: ['GET', 'POST']
  }
});

async function connectRabbitMQ(retries = 5) {
  try {
    amqpConn = await amqp.connect(RABBITMQ_URL);
    channel = await amqpConn.createChannel();
    await channel.assertExchange(CHAT_EXCHANGE, 'fanout', { durable: false });
    console.log('Connected to RabbitMQ');
  } catch (err) {
    console.error('RabbitMQ connect error:', err.message);
    if (retries > 0) {
      console.log(`Retrying RabbitMQ connection (${retries} left) in 2s...`);
      await new Promise(r => setTimeout(r, 2000));
      return connectRabbitMQ(retries - 1);
    } else {
      throw err;
    }
  }
}

async function startConsuming() {
  if (!channel) throw new Error('Channel not initialized');

  const q = await channel.assertQueue('', { exclusive: true });
  await channel.bindQueue(q.queue, CHAT_EXCHANGE, '');

  channel.consume(q.queue, (msg) => {
    if (!msg || !msg.content) return;
    try {
      const messageData = JSON.parse(msg.content.toString());
      // Expect messageData: { sender, receiver, message, timestamp }
      deliverMessageToParticipants(messageData);
    } catch (err) {
      console.error('Error parsing consumed message:', err);
    }
  }, { noAck: true });

  console.log('Chat service is consuming messages from RabbitMQ exchange:', CHAT_EXCHANGE);
}

function deliverMessageToParticipants(messageData) {
  const { sender, receiver } = messageData;
  // Send to receiver if online
  if (receiver && users.has(receiver)) {
    const socketId = users.get(receiver);
    io.to(socketId).emit('new_message', messageData);
  }
  // Also send to sender if online (ack/echo)
  if (sender && users.has(sender)) {
    const socketId = users.get(sender);
    io.to(socketId).emit('new_message', messageData);
  }
  // Additionally emit a server-wide event for monitoring UIs if desired
  // io.emit('message_event', messageData);
}

async function start() {
  try {
    await connectRabbitMQ();
    await startConsuming();

    server.listen(PORT, () => {
      console.log(`Chat Service is running on port ${PORT}`);
    });

    // Handle graceful shutdown
    const cleanup = async () => {
      console.log('Shutting down Chat Service...');
      try {
        if (channel) await channel.close();
        if (amqpConn) await amqpConn.close();
      } catch (err) {
        console.warn('Error closing AMQP connection:', err);
      }
      server.close(() => process.exit(0));
    };
    process.on('SIGINT', cleanup);
    process.on('SIGTERM', cleanup);

  } catch (err) {
    console.error('Failed to start Chat Service:', err);
    process.exit(1);
  }
}

start();