require('dotenv').config();
const dns = require('dns');
dns.setServers(['8.8.8.8', '1.1.1.1']);
const http = require('http');
const express = require('express');
const cors = require('cors');
const { MongoClient } = require('mongodb');
const { Expo } = require('expo-server-sdk');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT) || 5000;
const MONGO_URL = process.env.MongoURL;
const DB_NAME = process.env.DB_NAME || 'test';

if (!MONGO_URL) {
  console.error('Missing MongoURL in .env');
  process.exit(1);
}

const DEFAULT_OWNERS = [
  { ownerId: 'parthu', password: '123' },
  { ownerId: 'sai', password: '123' },
  { ownerId: 'vinith', password: '123' },
];

const app = express();
app.use(cors());
app.use(express.json());

const expo = new Expo();
const server = http.createServer(app);
const wss = new WebSocketServer({ server, path: '/ws' });

// Map<WebSocket, { ownerId: string }>
const wsClients = new Map();

let db;
let ownersCollection;
let ordersCollection;
let changeStream;

async function seedOwners() {
  for (const owner of DEFAULT_OWNERS) {
    await ownersCollection.updateOne(
      { ownerId: owner.ownerId },
      {
        $setOnInsert: {
          ownerId: owner.ownerId,
          password: owner.password,
          fcmToken: null,
          isLoggedIn: false,
          createdAt: new Date(),
        },
      },
      { upsert: true }
    );
  }
  console.log('Verified default owners in "owners" collection:', DEFAULT_OWNERS.map((o) => o.ownerId).join(', '));
}

function formatOrderNotification(order) {
  const orderCode = order.orderId || String(order._id || '').slice(-6).toUpperCase();
  const restaurant = order.restaurantName || 'New Order';
  const customer = order.userName || 'Customer';
  const amount = order.grandTotal ?? order.totalPrice ?? 0;
  const itemCount = order.totalCount ?? (Array.isArray(order.items) ? order.items.length : 1);

  return {
    title: `New Order ${orderCode}`.trim(),
    body: `${restaurant} • ${customer} • ${itemCount} item(s) • ₹${amount}`,
    data: {
      orderId: order.orderId || String(order._id),
      mongoId: String(order._id),
      restaurantName: restaurant,
      userName: customer,
      grandTotal: amount,
    },
  };
}

async function notifyLoggedInOwners(order) {
  const payload = formatOrderNotification(order);

  // 1. Find all logged-in owners with a registered token in `owners` collection
  const loggedInOwners = await ownersCollection
    .find({ isLoggedIn: true, fcmToken: { $nin: [null, ''] } })
    .toArray();

  const loggedInIds = new Set(
    (await ownersCollection.find({ isLoggedIn: true }).toArray()).map((o) => o.ownerId)
  );

  console.log(
    `New order detected (${payload.title}). Logged-in owners with token: ${loggedInOwners.length}`
  );

  // 2. Send Expo Push Notifications to registered mobile tokens
  const messages = [];
  for (const owner of loggedInOwners) {
    if (Expo.isExpoPushToken(owner.fcmToken)) {
      messages.push({
        to: owner.fcmToken,
        sound: 'order_ring.wav',
        title: payload.title,
        body: payload.body,
        data: payload.data,
        priority: 'high',
        channelId: 'orders-ring',
      });
    } else {
      console.warn(`Owner ${owner.ownerId} has non-Expo token: ${owner.fcmToken}`);
    }
  }

  if (messages.length > 0) {
    const chunks = expo.chunkPushNotifications(messages);
    for (const chunk of chunks) {
      try {
        const tickets = await expo.sendPushNotificationsAsync(chunk);
        console.log('Expo push tickets:', JSON.stringify(tickets));
      } catch (err) {
        console.error('Error sending Expo push chunk:', err);
      }
    }
  }

  // 3. Broadcast over WebSocket to currently connected logged-in mobiles
  const wsPayload = JSON.stringify({
    type: 'NEW_ORDER',
    order,
    notification: payload,
  });

  for (const [client, meta] of wsClients.entries()) {
    if (client.readyState === 1 && meta.ownerId && loggedInIds.has(meta.ownerId)) {
      client.send(wsPayload);
    }
  }
}

function startOrdersWatcher() {
  if (changeStream) {
    try {
      changeStream.close();
    } catch {
      // ignore close errors
    }
  }

  console.log(`Watching "${DB_NAME}.orders" collection for new inserts...`);
  changeStream = ordersCollection.watch([{ $match: { operationType: 'insert' } }], {
    fullDocument: 'updateLookup',
  });

  changeStream.on('change', async (change) => {
    try {
      if (change.operationType === 'insert' && change.fullDocument) {
        await notifyLoggedInOwners(change.fullDocument);
      }
    } catch (err) {
      console.error('Error processing order change:', err);
    }
  });

  changeStream.on('error', (err) => {
    console.error('Change stream error, restarting in 3s:', err.message);
    setTimeout(startOrdersWatcher, 3000);
  });
}

// WebSocket connection handler
wss.on('connection', (ws) => {
  wsClients.set(ws, { ownerId: null });

  ws.on('message', (raw) => {
    try {
      const msg = JSON.parse(raw.toString());
      if (msg.type === 'AUTH' && typeof msg.ownerId === 'string') {
        wsClients.set(ws, { ownerId: msg.ownerId.trim().toLowerCase() });
        ws.send(JSON.stringify({ type: 'AUTH_OK', ownerId: msg.ownerId.trim().toLowerCase() }));
      }
    } catch {
      // ignore malformed messages
    }
  });

  ws.on('close', () => {
    wsClients.delete(ws);
  });
});

// Routes
app.get('/health', (_req, res) => {
  res.json({ ok: true, db: DB_NAME, watching: 'orders', ownersCollection: 'owners' });
});

app.post('/api/auth/login', async (req, res) => {
  try {
    const rawId = typeof req.body?.id === 'string' ? req.body.id.trim().toLowerCase() : '';
    const password = typeof req.body?.password === 'string' ? req.body.password : '';
    const fcmToken = typeof req.body?.fcmToken === 'string' ? req.body.fcmToken.trim() : null;
    const deviceName = typeof req.body?.deviceName === 'string' ? req.body.deviceName : null;
    const platform = typeof req.body?.platform === 'string' ? req.body.platform : null;

    if (!rawId || !password) {
      return res.status(400).json({ ok: false, message: 'ID and password are required.' });
    }

    const owner = await ownersCollection.findOne({ ownerId: rawId });
    if (!owner || owner.password !== password) {
      return res.status(401).json({ ok: false, message: 'Invalid ID or password.' });
    }

    const now = new Date();
    const updateFields = {
      isLoggedIn: true,
      lastLoginAt: now,
      updatedAt: now,
    };

    if (fcmToken) {
      updateFields.fcmToken = fcmToken;
    }
    if (deviceName) {
      updateFields.deviceName = deviceName;
    }
    if (platform) {
      updateFields.platform = platform;
    }

    await ownersCollection.updateOne({ ownerId: rawId }, { $set: updateFields });

    return res.json({
      ok: true,
      owner: {
        ownerId: rawId,
        isLoggedIn: true,
        fcmToken: fcmToken || owner.fcmToken || null,
        lastLoginAt: now.toISOString(),
      },
    });
  } catch (err) {
    console.error('Login error:', err);
    return res.status(500).json({ ok: false, message: 'Internal server error' });
  }
});

app.post('/api/auth/register-token', async (req, res) => {
  try {
    const ownerId = typeof req.body?.ownerId === 'string' ? req.body.ownerId.trim().toLowerCase() : '';
    const fcmToken = typeof req.body?.fcmToken === 'string' ? req.body.fcmToken.trim() : '';
    const deviceName = typeof req.body?.deviceName === 'string' ? req.body.deviceName : null;
    const platform = typeof req.body?.platform === 'string' ? req.body.platform : null;

    if (!ownerId || !fcmToken) {
      return res.status(400).json({ ok: false, message: 'ownerId and fcmToken are required.' });
    }

    const result = await ownersCollection.updateOne(
      { ownerId },
      {
        $set: {
          fcmToken,
          isLoggedIn: true,
          deviceName,
          platform,
          updatedAt: new Date(),
        },
      }
    );

    if (result.matchedCount === 0) {
      return res.status(404).json({ ok: false, message: 'Owner not found.' });
    }

    return res.json({ ok: true, ownerId, fcmToken });
  } catch (err) {
    console.error('Register token error:', err);
    return res.status(500).json({ ok: false, message: 'Internal server error' });
  }
});

app.post('/api/auth/logout', async (req, res) => {
  try {
    const ownerId = typeof req.body?.ownerId === 'string' ? req.body.ownerId.trim().toLowerCase() : '';
    if (!ownerId) {
      return res.status(400).json({ ok: false, message: 'ownerId is required.' });
    }

    await ownersCollection.updateOne(
      { ownerId },
      {
        $set: {
          isLoggedIn: false,
          fcmToken: null,
          updatedAt: new Date(),
        },
      }
    );

    for (const [client, meta] of wsClients.entries()) {
      if (meta.ownerId === ownerId) {
        wsClients.set(client, { ownerId: null });
      }
    }

    return res.json({ ok: true });
  } catch (err) {
    console.error('Logout error:', err);
    return res.status(500).json({ ok: false, message: 'Internal server error' });
  }
});

app.get('/api/orders', async (_req, res) => {
  try {
    const orders = await ordersCollection.find().sort({ _id: -1 }).limit(50).toArray();
    return res.json({ ok: true, orders });
  } catch (err) {
    console.error('Fetch orders error:', err);
    return res.status(500).json({ ok: false, message: 'Internal server error' });
  }
});

async function start() {
  const client = new MongoClient(MONGO_URL);
  await client.connect();
  console.log('Connected to MongoDB');

  db = client.db(DB_NAME);
  ownersCollection = db.collection('owners');
  ordersCollection = db.collection('orders');

  await seedOwners();
  startOrdersWatcher();

  server.listen(PORT, '0.0.0.0', () => {
    console.log(`Order Notification Backend running on http://0.0.0.0:${PORT}`);
  });
}

start().catch((err) => {
  console.error('Failed to start server:', err);
  process.exit(1);
});
