const WebSocket = require('ws');
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const path = require('path');
const express = require('express');
const http = require('http');

// Load protobuf
const PROTO_PATH = path.join(__dirname, 'proto', 'smartpark.proto');
const packageDefinition = protoLoader.loadSync(PROTO_PATH, {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
});
const smartpark = grpc.loadPackageDefinition(packageDefinition).smartpark;

// gRPC clients
const grpcClient = new smartpark.ParkingEntryService(
  'localhost:50051',
  grpc.credentials.createInsecure()
);

const monitorClient = new smartpark.OccupancyMonitorService(
  'localhost:50051',
  grpc.credentials.createInsecure()
);

const valetClient = new smartpark.ValetCoordinationService(
  'localhost:50051',
  grpc.credentials.createInsecure()
);

// WebSocket server setup
const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

// Serve static files
app.use(express.static('public'));

// Store connected WebSocket clients
const wsClients = new Set();

// SINGLE gRPC occupancy stream untuk semua clients (Server-Initiated Events)
let globalOccupancyStream = null;
let currentOccupancyData = { totalSlots: 10, availableSlots: 10, lastUpdate: new Date().toISOString() };

function initGlobalOccupancyStream() {
  if (globalOccupancyStream) return;
  
  console.log('📡 Memulai global occupancy stream...');
  globalOccupancyStream = monitorClient.subscribeOccupancy({});
  
  globalOccupancyStream.on('data', (update) => {
    currentOccupancyData = {
      totalSlots: update.total_slots,
      availableSlots: update.available_slots,
      lastUpdate: update.last_update,
      percentage: (update.available_slots / update.total_slots) * 100
    };
    
    // Broadcast ke semua browser yang terhubung
    const message = JSON.stringify({
      type: 'OCCUPANCY_UPDATE',
      data: currentOccupancyData
    });
    
    wsClients.forEach(client => {
      if (client.readyState === WebSocket.OPEN) {
        client.send(message);
      }
    });
    
    console.log(`📊 Broadcast: ${update.available_slots}/${update.total_slots} slots available`);
    
    // SERVER-INITIATED: Alert jika parkir hampir penuh
    if (update.available_slots <= 2 && update.available_slots > 0) {
      const alertMsg = JSON.stringify({
        type: 'ALERT',
        data: {
          level: 'WARNING',
          message: `⚠️ Parkir tersisa ${update.available_slots} slot! Segera penuh.`
        }
      });
      wsClients.forEach(client => {
        if (client.readyState === WebSocket.OPEN) {
          client.send(alertMsg);
        }
      });
    }
    
    if (update.available_slots === 0) {
      const alertMsg = JSON.stringify({
        type: 'ALERT',
        data: {
          level: 'FULL',
          message: `❌ PARKIRAN PENUH! Tidak ada slot tersisa.`
        }
      });
      wsClients.forEach(client => {
        if (client.readyState === WebSocket.OPEN) {
          client.send(alertMsg);
        }
      });
    }
  });
  
  globalOccupancyStream.on('error', (err) => {
    console.error('Occupancy stream error:', err.message);
    globalOccupancyStream = null;
    // Try to reconnect after 5 seconds
    setTimeout(initGlobalOccupancyStream, 5000);
  });
  
  globalOccupancyStream.on('end', () => {
    console.log('Occupancy stream ended');
    globalOccupancyStream = null;
  });
}

// ============== WEBSOCKET HANDLER ==============
wss.on('connection', (ws) => {
  console.log('🟢 Browser terhubung via WebSocket');
  wsClients.add(ws);
  
  // Send current occupancy data immediately to new client
  const currentMsg = JSON.stringify({
    type: 'OCCUPANCY_UPDATE',
    data: currentOccupancyData
  });
  ws.send(currentMsg);
  
  // Kirim status koneksi berhasil
  const connectedMsg = JSON.stringify({
    type: 'ACTIVITY_LOG',
    data: {
      timestamp: new Date().toISOString(),
      message: '✅ Terhubung ke server Smart-Park'
    }
  });
  ws.send(connectedMsg);
  
  // Handle pesan dari browser (Command & Control Bridge)
  ws.on('message', async (message) => {
    try {
      const command = JSON.parse(message);
      console.log('📥 Command dari browser:', command);
      
      switch (command.type) {
        case 'ENTER_PARKING':
          grpcClient.enterParking({ license_plate: command.licensePlate }, (error, response) => {
            if (error) {
              ws.send(JSON.stringify({
                type: 'COMMAND_RESULT',
                command: 'ENTER_PARKING',
                success: false,
                error: error.message,
                code: error.code
              }));
            } else {
              ws.send(JSON.stringify({
                type: 'COMMAND_RESULT',
                command: 'ENTER_PARKING',
                success: true,
                data: {
                  ticketId: response.ticket_id,
                  slotNumber: response.slot_number,
                  message: response.message
                }
              }));
              
              broadcastActivity(`🚗 Kendaraan masuk: ${command.licensePlate} -> Slot ${response.slot_number}`);
            }
          });
          break;
          
        case 'VALET_ACTION':
          const valetCall = valetClient.coordinateValet();
          
          valetCall.on('data', (response) => {
            ws.send(JSON.stringify({
              type: 'COMMAND_RESULT',
              command: 'VALET_ACTION',
              success: true,
              data: {
                status: response.status,
                instruction: response.instruction,
                assignedSlot: response.assigned_slot
              }
            }));
            
            broadcastActivity(`👔 Valet: ${response.status} - ${response.instruction}`);
          });
          
          valetCall.write({
            valet_id: command.valetId || 'WEB-VALET',
            ticket_id: command.ticketId || '',
            action: command.action,
            location: command.location || 'web_interface'
          });
          
          // End the call after a short delay to allow response
          setTimeout(() => {
            valetCall.end();
          }, 1000);
          break;
          
           case 'CHECK_TICKET_BY_PLATE': {
  const lookupCall = valetClient.coordinateValet();

  lookupCall.on('data', (response) => {
    ws.send(JSON.stringify({
      type: 'COMMAND_RESULT',
      command: 'CHECK_TICKET_BY_PLATE',
      success: response.status !== 'ERROR',
      data: {
        status: response.status,
        instruction: response.instruction,
        assignedSlot: response.assigned_slot
      },
      error: response.status === 'ERROR' ? response.instruction : null
    }));

    broadcastActivity(`🔎 Cek ticket plat: ${command.licensePlate} → ${response.instruction}`);
  });

  lookupCall.write({
    valet_id: 'SECURITY-' + Date.now(),
    ticket_id: '',
    action: 'lookup_plate',
    location: command.licensePlate || ''
  });

  setTimeout(() => {
    lookupCall.end();
  }, 1000);

  break;
}

        case 'GET_STATUS':
          // Kirim status terkini (tanpa membuat stream baru)
          ws.send(JSON.stringify({
            type: 'STATUS_SNAPSHOT',
            data: {
              totalSlots: currentOccupancyData.totalSlots,
              availableSlots: currentOccupancyData.availableSlots,
              lastUpdate: currentOccupancyData.lastUpdate
            }
          }));
          break;
      }
    } catch (err) {
      console.error('Error processing WebSocket message:', err);
      ws.send(JSON.stringify({
        type: 'ERROR',
        message: 'Invalid command format'
      }));
    }
  });
  
  ws.on('close', () => {
    console.log('🔴 Browser terputus');
    wsClients.delete(ws);
  });
  
  ws.on('error', (error) => {
    console.error('WebSocket error:', error.message);
    wsClients.delete(ws);
  });
});

// Helper: Broadcast activity log ke semua client
function broadcastActivity(message) {
  const activityMsg = JSON.stringify({
    type: 'ACTIVITY_LOG',
    data: {
      timestamp: new Date().toISOString(),
      message: message
    }
  });
  
  wsClients.forEach(client => {
    if (client.readyState === WebSocket.OPEN) {
      client.send(activityMsg);
    }
  });
}

// Start global occupancy stream
initGlobalOccupancyStream();

// Start WebSocket + HTTP server
const PORT = 8081;
server.listen(PORT, () => {
  console.log(`🌐 WebSocket Server running on http://localhost:${PORT}`);
  console.log(`📡 WebSocket endpoint: ws://localhost:${PORT}`);
});

// Graceful shutdown
process.on('SIGINT', () => {
  console.log('\n🛑 Shutting down...');
  if (globalOccupancyStream) {
    globalOccupancyStream.end();
  }
  server.close(() => {
    process.exit(0);
  });
});