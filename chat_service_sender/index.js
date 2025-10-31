// chat_service_sender.js
const PORT = 3001;
const express = require('express');
const bodyParser = require('body-parser');
const cors = require('cors');
const http = require('http');
const amqp = require('amqplib');
const { Server } = require('socket.io');

const app = express();
app.use(bodyParser.json());
app.use(cors());

const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: '*', // adjust in production
    methods: ['GET', 'POST']
  }
});

const RABBITMQ_URL = 'amqp://localhost';
const CHAT_EXCHANGE = 'chat_messages';

let channel = null;
let amqpConn = null;

// In-memory map: username -> socketId
const users = new Map();
// Reverse map: socketId -> username
const sockets = new Map();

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

// Publish safely to RabbitMQ
function publishMessage(messageObj) {
  if (!channel) {
    console.error('Cannot publish: RabbitMQ channel not ready');
    return false;
  }
  try {
    const payload = JSON.stringify(messageObj);
    channel.publish(CHAT_EXCHANGE, '', Buffer.from(payload));
    return true;
  } catch (err) {
    console.error('Publish error:', err);
    return false;
  }
}

/* Socket.IO handling */
io.on('connection', (socket) => {
  console.log('New client connected:', socket.id);

  // Client should register with a username after connecting
  // payload: { username: 'alice' }
  socket.on('register', (payload) => {
    try {
      const username = (payload && payload.username) ? String(payload.username) : null;
      if (!username) {
        socket.emit('register_error', { message: 'username required' });
        return;
      }

      users.set(username, socket.id);
      sockets.set(socket.id, username);

      console.log(`User registered: ${username} -> ${socket.id}`);

      // Notify the registering client of success and current online users
      socket.emit('registered', { username });
      io.emit('online_users', Array.from(users.keys()));
    } catch (err) {
      console.error('register handler error:', err);
      socket.emit('register_error', { message: 'server error' });
    }
  });

  // Sending message from client side
  // payload: { sender: 'alice', receiver: 'bob', message: 'hi' }
  socket.on('send_message', (payload) => {
    try {
      if (!payload || !payload.sender || !payload.receiver || !payload.message) {
        socket.emit('send_error', { message: 'sender, receiver and message required' });
        return;
      }

      const messageObj = {
        sender: String(payload.sender),
        receiver: String(payload.receiver),
        message: String(payload.message),
        timestamp: payload.timestamp || new Date().toISOString()
      };

      // Publish to RabbitMQ for History Service and for Chat Service consumption
      const ok = publishMessage(messageObj);
      if (!ok) {
        socket.emit('send_error', { message: 'failed to publish message' });
      } else {
        // Optionally ack immediately that message broadcast was attempted
        socket.emit('sent', { ok: true, message: messageObj });
      }
    } catch (err) {
      console.error('send_message handler error:', err);
      socket.emit('send_error', { message: 'server error' });
    }
  });

  socket.on('disconnect', () => {
    const username = sockets.get(socket.id);
    if (username) {
      users.delete(username);
      sockets.delete(socket.id);
      console.log(`Client disconnected: ${socket.id} (user: ${username})`);
      io.emit('online_users', Array.from(users.keys()));
    } else {
      console.log(`Client disconnected: ${socket.id} (unregistered)`);
    }
  });

  // Optional: allow client to request online users
  socket.on('get_online_users', () => {
    socket.emit('online_users', Array.from(users.keys()));
  });
});

/* HTTP endpoints */
app.get('/health', (req, res) => {
  res.json({ status: 'ok', service: 'chat_service' });
});

// Return current online users
app.get('/online', (req, res) => {
  res.json({ online: Array.from(users.keys()) });
});

/* Start-up */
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
