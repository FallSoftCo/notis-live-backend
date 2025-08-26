const express = require('express');
const cors = require('cors');
const cron = require('node-cron');
const { messaging, db } = require('./firebase-config');
require('dotenv').config();

const app = express();
const PORT = process.env.PORT || 3000;

// Middleware
app.use(cors());
app.use(express.json());

// Available topics
const TOPICS = {
  'app-store-demo': {
    id: 'app-store-demo',
    name: 'App Store Demo',
    description: 'Demo topic for app store review (sends notifications every 5 minutes)'
  },
  'lostt-in': {
    id: 'lostt-in',
    name: 'Lostt-In',
    description: 'Notifications for lostt-in updates'
  },
  'tlyt-lol': {
    id: 'tlyt-lol',
    name: 'TLYT LOL',
    description: 'Notifications for tlyt-lol content'
  }
};

// Initialize topics in Firestore
async function initializeTopics() {
  try {
    const topicsRef = db.collection('topics');
    
    for (const [topicId, topicData] of Object.entries(TOPICS)) {
      await topicsRef.doc(topicId).set(topicData, { merge: true });
    }
    
    console.log('Topics initialized in Firestore');
  } catch (error) {
    console.error('Error initializing topics:', error);
  }
}

// Routes

// Get all available topics
app.get('/api/topics', async (req, res) => {
  try {
    const topicsSnapshot = await db.collection('topics').get();
    const topics = [];
    
    topicsSnapshot.forEach(doc => {
      topics.push({ id: doc.id, ...doc.data() });
    });
    
    res.json({ topics });
  } catch (error) {
    console.error('Error fetching topics:', error);
    res.status(500).json({ error: 'Failed to fetch topics' });
  }
});

// Subscribe device to topics
app.post('/api/subscribe', async (req, res) => {
  try {
    const { token, topics } = req.body;
    
    if (!token || !topics || !Array.isArray(topics)) {
      return res.status(400).json({ error: 'Token and topics array are required' });
    }
    
    // Subscribe to each topic
    const results = [];
    for (const topic of topics) {
      try {
        await messaging.subscribeToTopic([token], topic);
        results.push({ topic, success: true });
        
        // Track subscription in Firestore
        await db.collection('subscriptions').doc(`${token}_${topic}`).set({
          token,
          topic,
          subscribedAt: new Date(),
          active: true
        });
      } catch (error) {
        console.error(`Error subscribing to topic ${topic}:`, error);
        results.push({ topic, success: false, error: error.message });
      }
    }
    
    res.json({ results });
  } catch (error) {
    console.error('Error in subscribe endpoint:', error);
    res.status(500).json({ error: 'Failed to subscribe to topics' });
  }
});

// Unsubscribe device from topics
app.post('/api/unsubscribe', async (req, res) => {
  try {
    const { token, topics } = req.body;
    
    if (!token || !topics || !Array.isArray(topics)) {
      return res.status(400).json({ error: 'Token and topics array are required' });
    }
    
    // Unsubscribe from each topic
    const results = [];
    for (const topic of topics) {
      try {
        await messaging.unsubscribeFromTopic([token], topic);
        results.push({ topic, success: true });
        
        // Update subscription in Firestore
        await db.collection('subscriptions').doc(`${token}_${topic}`).set({
          token,
          topic,
          unsubscribedAt: new Date(),
          active: false
        }, { merge: true });
      } catch (error) {
        console.error(`Error unsubscribing from topic ${topic}:`, error);
        results.push({ topic, success: false, error: error.message });
      }
    }
    
    res.json({ results });
  } catch (error) {
    console.error('Error in unsubscribe endpoint:', error);
    res.status(500).json({ error: 'Failed to unsubscribe from topics' });
  }
});

// Send notification to topics
app.post('/api/send', async (req, res) => {
  try {
    const { topic, title, body, data = {} } = req.body;
    
    if (!topic || !title || !body) {
      return res.status(400).json({ error: 'Topic, title, and body are required' });
    }
    
    const message = {
      topic,
      notification: {
        title,
        body
      },
      data: {
        timestamp: new Date().toISOString(),
        ...data
      },
      android: {
        notification: {
          channelId: 'default',
          priority: 'high'
        }
      },
      apns: {
        payload: {
          aps: {
            badge: 1,
            sound: 'default'
          }
        }
      }
    };
    
    const response = await messaging.send(message);
    
    // Log the sent message
    await db.collection('sent_messages').add({
      topic,
      title,
      body,
      data,
      messageId: response,
      sentAt: new Date()
    });
    
    res.json({ messageId: response, success: true });
  } catch (error) {
    console.error('Error sending message:', error);
    res.status(500).json({ error: 'Failed to send message' });
  }
});

// Health check
app.get('/health', (req, res) => {
  res.json({ status: 'ok', timestamp: new Date().toISOString() });
});

// Demo notification scheduler - runs every 5 minutes
let notificationCounter = 1;
cron.schedule('*/5 * * * *', async () => {
  try {
    const demoMessages = [
      `Demo notification #${notificationCounter} - Testing push delivery`,
      `App Store Review Demo - Message ${notificationCounter}`,
      `Notification system working - Test ${notificationCounter}`,
      `Push delivery active - Demo ${notificationCounter}`
    ];
    
    const title = 'App Store Demo';
    const body = demoMessages[notificationCounter % demoMessages.length];
    
    const message = {
      topic: 'app-store-demo',
      notification: {
        title,
        body
      },
      data: {
        timestamp: new Date().toISOString(),
        counter: notificationCounter.toString(),
        type: 'demo'
      },
      android: {
        notification: {
          channelId: 'default',
          priority: 'high'
        }
      },
      apns: {
        payload: {
          aps: {
            badge: 1,
            sound: 'default'
          }
        }
      }
    };
    
    const response = await messaging.send(message);
    console.log(`Demo notification sent: ${response} - Counter: ${notificationCounter}`);
    
    // Log the demo message
    await db.collection('sent_messages').add({
      topic: 'app-store-demo',
      title,
      body,
      data: message.data,
      messageId: response,
      sentAt: new Date(),
      type: 'automated_demo'
    });
    
    notificationCounter++;
  } catch (error) {
    console.error('Error sending demo notification:', error);
  }
});

// Initialize and start server
async function startServer() {
  await initializeTopics();
  
  app.listen(PORT, () => {
    console.log(`Server running on port ${PORT}`);
    console.log(`Demo notifications will be sent every 5 minutes to 'app-store-demo' topic`);
  });
}

startServer().catch(console.error);