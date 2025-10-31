const PORT = 3003;
const express = require('express');
const bodyParser = require('body-parser');
const cors = require('cors');
const app = express();
const mysql = require('mysql2/promise');
const amqp = require('amqplib');

app.use(bodyParser.json());
app.use(cors());

const RABBITMQ_URL = 'amqp://localhost';
const CHAT_EXCHANGE = 'chat_messages';
let channel;
let pool;

async function initDB() {
  pool = mysql.createPool({
    host: "localhost",
    user: "root",
    password: "Viswa@123",
    database: "chat_service",
    waitForConnections: true,
    connectionLimit: 10
  });
}

async function setupRabbitMQ() {
  const connection = await amqp.connect(RABBITMQ_URL);
  channel = await connection.createChannel();
  await channel.assertExchange(CHAT_EXCHANGE, 'fanout', { durable: false });
  console.log('RabbitMQ setup complete');
}

async function startConsuming() {
  const q = await channel.assertQueue('', { exclusive: true });
  await channel.bindQueue(q.queue, CHAT_EXCHANGE, '');
  
  channel.consume(q.queue, async (msg) => {
    if (msg.content) {
      try {
        const messageData = JSON.parse(msg.content.toString());
        console.log('Storing message:', messageData);
        
        await pool.execute(
          'INSERT INTO history (sender, receiver, message, timestamp) VALUES (?, ?, ?, ?)',
          [
            messageData.sender, 
            messageData.receiver, 
            messageData.message,
            messageData.timestamp || new Date()
          ]
        );
        
        console.log('Message stored in history');
      } catch (err) {
        console.error('Error storing message:', err);
      }
    }
  }, { noAck: true });
  
  console.log('Started consuming messages from RabbitMQ');
}

// Health check endpoint
app.get('/health', (req, res) => {
  res.status(200).send({ status: 'ok' });
});

// Optional: Get all messages (for debugging)
app.get('/all-messages', async (req, res) => {
  try {
    const [rows] = await pool.execute(
      'SELECT * FROM history ORDER BY timestamp DESC LIMIT 100'
    );
    res.status(200).send(rows);
  } catch (err) {
    console.error('Error fetching messages:', err);
    res.status(500).send({ message: 'Server error' });
  }
});

initDB()
  .then(() => setupRabbitMQ())
  .then(() => startConsuming())
  .then(() => {
    app.listen(PORT, () => {
      console.log(`History Service is running on port ${PORT}`);
    });
  })
  .catch((err) => {
    console.error('Error setting up History Service:', err);
    process.exit(1);
  });