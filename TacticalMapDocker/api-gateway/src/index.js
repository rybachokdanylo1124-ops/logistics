const express = require('express');
const amqp = require('amqplib');
const cors = require('cors');

const app = express();
app.use(cors());
app.use(express.json());

const PORT = process.env.PORT || 3000;
const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://localhost';
const QUEUE = 'planning_tasks';

async function start() {
    let retries = 20;
    while(retries > 0) {
        try {
            console.log(`[API] Connecting to RabbitMQ at ${RABBITMQ_URL}...`);
            const conn = await amqp.connect(RABBITMQ_URL);
            const ch = await conn.createChannel();
            
            // Використовуємо durable: false для спрощення розробки та уникнення конфліктів
            await ch.assertQueue(QUEUE, { durable: false });

            app.post('/api/calculate', (req, res) => {
                const task = { 
                    id: req.body.id, 
                    start: req.body.start,
                    end: req.body.end, 
                    threats: req.body.threats,
                    timestamp: Date.now()
                };
                
                try {
                    ch.sendToQueue(QUEUE, Buffer.from(JSON.stringify(task)));
                    console.log(`[API] -> Task sent to queue: ${task.id}`);
                    res.json({ status: 'OK', message: 'Task queued', taskId: task.id });
                } catch (err) {
                    console.error('[API] Error sending to queue:', err);
                    res.status(500).json({ error: 'Failed to queue task' });
                }
            });

            app.get('/health', (req, res) => res.send('API Gateway OK'));

            app.listen(PORT, () => console.log(`[API] 🚀 Server READY on port ${PORT}`));
            break;
        } catch (e) {
            console.error(`[API] Connection failed: ${e.message}. Retrying in 5s...`);
            retries--;
            await new Promise(r => setTimeout(r, 5000));
        }
    }
}
start();