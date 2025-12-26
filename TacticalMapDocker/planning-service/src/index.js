const amqp = require('amqplib');

const Q_IN = 'planning_tasks';
const Q_OUT = 'planning_results';

// --- CONFIG ---
const GRID_RES = 0.003; // ~300m precision (Lower = finer but slower)
const TRUCK = { fuel_per_100km: 48, speed_kmh: 40 };

// --- HELPERS ---
function getDist(p1, p2) {
    return Math.sqrt(Math.pow(p1.lat - p2.lat, 2) + Math.pow(p1.lng - p2.lng, 2));
}

function realDistKm(p1, p2) {
    const R = 6371; 
    const dLat = (p2.lat - p1.lat) * Math.PI/180;
    const dLon = (p2.lng - p1.lng) * Math.PI/180;
    const a = Math.sin(dLat/2)**2 + Math.cos(p1.lat*Math.PI/180)*Math.cos(p2.lat*Math.PI/180)*Math.sin(dLon/2)**2;
    return R * 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1-a));
}

// --- A* ALGORITHM ---
function findPath(start, end, threats) {
    const sNode = { lat: start[0], lng: start[1], g: 0, f: 0, parent: null };
    const eNode = { lat: end[0], lng: end[1] };
    
    let openSet = [sNode];
    let closedSet = new Set();
    let iterations = 0;
    const MAX_ITER = 5000; // Increase limit for complex detours

    // Grid snap helper
    const snap = (val) => Math.round(val / GRID_RES) * GRID_RES;

    while (openSet.length > 0 && iterations < MAX_ITER) {
        iterations++;
        
        // Min F
        let lowInd = 0;
        for(let i=0; i<openSet.length; i++) {
            if(openSet[i].f < openSet[lowInd].f) lowInd = i;
        }
        let current = openSet[lowInd];

        // Goal Check
        if (getDist(current, eNode) < GRID_RES * 1.5) {
            let path = [];
            let temp = current;
            while(temp) { path.push([temp.lat, temp.lng]); temp = temp.parent; }
            return path.reverse().concat([[eNode.lat, eNode.lng]]);
        }

        openSet.splice(lowInd, 1);
        const key = `${snap(current.lat)},${snap(current.lng)}`;
        if (closedSet.has(key)) continue;
        closedSet.add(key);

        // Neighbors (8-way)
        const dirs = [
            [0, 1], [0, -1], [1, 0], [-1, 0], 
            [1, 1], [1, -1], [-1, 1], [-1, -1]
        ];

        for (let dir of dirs) {
            const nLat = current.lat + (dir[0] * GRID_RES);
            const nLng = current.lng + (dir[1] * GRID_RES);
            
            // Check Bounds (Safety box around start/end)
            // (Skipped for brevity, but recommended in prod)

            // --- CRITICAL THREAT CHECK ---
            let penalty = 0;
            let blocked = false;

            for(let t of threats) {
                const dist = Math.sqrt(Math.pow(nLat - t.lat, 2) + Math.pow(nLng - t.lng, 2));
                // Convert meters to rough degrees (1 deg ~ 111km)
                const radiusDeg = (t.radius / 111000) * 1.1; // +10% buffer
                
                if(dist < radiusDeg) {
                    blocked = true; // Hard block
                    break;
                }
                // Soft penalty zone (near threat)
                if(dist < radiusDeg * 1.5) penalty += 50;
            }

            if(blocked) continue; // Wall

            const moveCost = Math.sqrt(dir[0]**2 + dir[1]**2);
            const gScore = current.g + moveCost + penalty;
            const hScore = getDist({lat: nLat, lng: nLng}, eNode);

            // Simple "add to open" (no requeue optimization for speed)
            // Only add if not visited
            const nKey = `${snap(nLat)},${snap(nLng)}`;
            if (!closedSet.has(nKey)) {
                // Check if better path exists in openSet (optional optimization)
                openSet.push({ 
                    lat: nLat, lng: nLng, 
                    g: gScore, 
                    f: gScore + hScore, 
                    parent: current 
                });
            }
        }
    }
    
    // If no path found, return blocked straight line
    return [[start[0], start[1]], [end[0], end[1]]]; 
}

async function start() {
    let retries = 20;
    while(retries > 0) {
        try {
            console.log('[AI] Connecting to RabbitMQ...');
            const conn = await amqp.connect(process.env.RABBITMQ_URL || 'amqp://localhost');
            const ch = await conn.createChannel();
            
            await ch.assertQueue(Q_IN, { durable: false });
            await ch.assertQueue(Q_OUT, { durable: false });

            console.log('[AI] Enhanced A* Engine READY');

            ch.consume(Q_IN, (msg) => {
                if (!msg) return;
                
                try {
                    const data = JSON.parse(msg.content.toString());
                    console.log(`[AI] Computing route for ${data.id} with ${data.threats.length} threats`);
                    
                    const path = findPath(data.start, data.end, data.threats);
                    
                    // Metrics
                    let distKm = 0;
                    for(let i=0; i<path.length-1; i++) {
                        distKm += realDistKm(
                            {lat: path[i][0], lng: path[i][1]}, 
                            {lat: path[i+1][0], lng: path[i+1][1]}
                        );
                    }

                    // Check if path is just a straight line (failure)
                    const isDirect = path.length === 2;
                    const hasThreats = data.threats.length > 0;
                    const risk = (isDirect && hasThreats) ? 'BLOCKED' : (hasThreats ? 'MEDIUM' : 'LOW');

                    const response = {
                        taskId: data.id,
                        path: path,
                        metrics: { 
                            dist: distKm, 
                            fuel: distKm * (TRUCK.fuel_per_100km / 100), 
                            risk 
                        }
                    };

                    ch.sendToQueue(Q_OUT, Buffer.from(JSON.stringify(response)));
                    ch.ack(msg);
                } catch (e) {
                    console.error(e);
                    ch.ack(msg);
                }
            });
            break;
        } catch (e) {
            retries--;
            await new Promise(r => setTimeout(r, 2000));
        }
    }
}
start();