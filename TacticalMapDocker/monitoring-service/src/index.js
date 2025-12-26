const amqp = require('amqplib');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 3002;
const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://localhost';
const QUEUE = 'planning_results';

const io = new Server(PORT, { 
    cors: { origin: "*" },
    transports: ['websocket', 'polling']
});

async function start() {
    let retries = 20;
    while(retries > 0) {
        try {
            console.log(`[MONITOR] Connecting to RabbitMQ at ${RABBITMQ_URL}...`);
            const conn = await amqp.connect(RABBITMQ_URL);
            const ch = await conn.createChannel();
            await ch.assertQueue(QUEUE, { durable: false });

            console.log(`[MONITOR] 📡 WebSocket Server Active on port ${PORT}`);

            ch.consume(QUEUE, (msg) => {
                if (!msg) return;
                try {
                    const data = JSON.parse(msg.content.toString());
                    console.log(`[MONITOR] Route received for ${data.taskId}`);
                    io.emit('plan_update', data);
                    ch.ack(msg);
                } catch (err) {
                    console.error('[MONITOR] Error parsing message:', err);
                    ch.ack(msg);
                }
            });

            // Fake Telemetry
            setInterval(() => {
                io.emit('telemetry_update', {
                    fuel: Math.floor(60 + Math.random()*20) + '%',
                    speed: Math.floor(40 + Math.random()*15)
                });
            }, 2000);
            break;
        } catch (e) {
            console.error(`[MONITOR] Connection error: ${e.message}`);
            retries--;
            await new Promise(r => setTimeout(r, 5000));
        }
    }
}
start();