const PORT = 3002;
const express = require('express');
const bodyParser = require('body-parser');
const cors = require('cors');
const app = express();
const mysql = require('mysql2/promise');

app.use(bodyParser.json());
app.use(cors());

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

// Login endpoint
app.post('/login', async (req, res) => {
  try {
    const { username, password } = req.body;
    
    if (!username || !password) {
      return res.status(400).send({ message: 'Username and password required' });
    }

    const [rows] = await pool.execute(
      'SELECT username FROM users WHERE username = ? AND password = ?',
      [username, password]
    );

    if (rows.length > 0) {
      res.status(200).send({ 
        message: 'Login successful',
        username: rows[0].username 
      });
    } else {
      res.status(401).send({ message: 'Invalid credentials' });
    }
  } catch (err) {
    console.error('Login error:', err);
    res.status(500).send({ message: 'Server error' });
  }
});

// Get all users except the requesting user
app.get('/users/:currentUser', async (req, res) => {
  try {
    const currentUser = req.params.currentUser;
    const [rows] = await pool.execute(
      'SELECT username FROM users WHERE username != ?',
      [currentUser]
    );
    res.status(200).send(rows);
  } catch (err) {
    console.error('Get users error:', err);
    res.status(500).send({ message: 'Server error' });
  }
});

// Get chat history between two users
app.get('/history/:user1/:user2', async (req, res) => {
  try {
    const { user1, user2 } = req.params;
    
    const [rows] = await pool.execute(
      `SELECT sender, receiver, message, timestamp 
       FROM history 
       WHERE (sender = ? AND receiver = ?) OR (sender = ? AND receiver = ?)
       ORDER BY timestamp ASC`,
      [user1, user2, user2, user1]
    );
    
    res.status(200).send(rows);
  } catch (err) {
    console.error('Get history error:', err);
    res.status(500).send({ message: 'Server error' });
  }
});

// Register new user (bonus feature)
app.post('/register', async (req, res) => {
  try {
    const { username, password } = req.body;
    
    if (!username || !password) {
      return res.status(400).send({ message: 'Username and password required' });
    }

    await pool.execute(
      'INSERT INTO users (username, password) VALUES (?, ?)',
      [username, password]
    );
    
    res.status(201).send({ message: 'User registered successfully' });
  } catch (err) {
    if (err.code === 'ER_DUP_ENTRY') {
      res.status(409).send({ message: 'Username already exists' });
    } else {
      console.error('Register error:', err);
      res.status(500).send({ message: 'Server error' });
    }
  }
});

initDB().then(() => {
  app.listen(PORT, () => {
    console.log(`User Service is running on port ${PORT}`);
  });
}).catch(err => {
  console.error('Database connection failed:', err);
  process.exit(1);
});