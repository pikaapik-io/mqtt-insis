const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const path = require('path');

const PROTO_PATH = path.join(__dirname, 'proto', 'smartpark.proto');
const packageDefinition = protoLoader.loadSync(PROTO_PATH, {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
});
const smartpark = grpc.loadPackageDefinition(packageDefinition).smartpark;

// In-memory state
let parkingSlots = {
  total: 10,
  available: 10,
  tickets: new Map(), // ticketId -> {licensePlate, slotNumber, status}
  slotMap: new Map(), // slotNumber -> licensePlate
};

let monitorClients = [];

// Helper functions
function generateTicketId() {
  return 'TKT-' + Date.now() + '-' + Math.floor(Math.random() * 1000);
}

function normalizePlate(plate) {
  return String(plate || '').toUpperCase().replace(/[\s-]/g, '');
}

function findActiveTicketByPlate(licensePlate) {
  const normalizedPlate = normalizePlate(licensePlate);

  for (const [ticketId, ticket] of parkingSlots.tickets.entries()) {
    if (
      normalizePlate(ticket.license_plate) === normalizedPlate &&
      ticket.status === 'parked'
    ) {
      return { ticketId, ticket };
    }
  }

  return null;
}
function broadcastOccupancy() {
  const update = {
    total_slots: parkingSlots.total,
    available_slots: parkingSlots.available,
    last_update: new Date().toISOString(),
  };
  monitorClients.forEach((callback) => {
    try {
      callback(update);
    } catch (err) {
      console.log('Client disconnected');
    }
  });
  // Remove dead clients (simple cleanup)
  monitorClients = monitorClients.filter(cb => typeof cb === 'function');
}

// Service 1: Unary - Parking Entry
function enterParking(call, callback) {
  const rawLicensePlate = call.request.license_plate;
  const license_plate = normalizePlate(rawLicensePlate);
  
  // Validate license plate format (simple: minimal 3 chars, alphanumeric)
  if (!license_plate || license_plate.length < 3 || !/^[A-Z0-9]+$/.test(license_plate))  {
    return callback({
      code: grpc.status.INVALID_ARGUMENT,
      message: 'INVALID_ARGUMENT: Plat nomor harus minimal 3 karakter alfanumerik'
    });
  }
  
  const existing = findActiveTicketByPlate(license_plate);
if (existing) {
  return callback({
    code: grpc.status.ALREADY_EXISTS,
    message: `ALREADY_EXISTS: Plat ${license_plate} sudah parkir. Ticket ID: ${existing.ticketId}, Slot: ${existing.ticket.slot_number}`
  });
}
  // Check available slots
  if (parkingSlots.available <= 0) {
    return callback({
      code: grpc.status.RESOURCE_EXHAUSTED,
      message: 'OUT_OF_RESOURCES: Parkiran penuh!'
    });
  }
  
  // Find available slot number
  let slotNumber = null;
  for (let i = 1; i <= parkingSlots.total; i++) {
    const slotKey = `B-${i}`;
    if (!parkingSlots.slotMap.has(slotKey)) {
      slotNumber = slotKey;
      break;
    }
  }
  
  // Generate ticket
  const ticketId = generateTicketId();
  parkingSlots.tickets.set(ticketId, {
    license_plate,
    slot_number: slotNumber,
    status: 'parked',
    timestamp: new Date().toISOString()
  });
  parkingSlots.slotMap.set(slotNumber, license_plate);
  parkingSlots.available--;
  
  // Broadcast update to all monitors
  broadcastOccupancy();
  
  console.log(`✅ Kendaraan masuk: ${license_plate} -> ${slotNumber} (Tiket: ${ticketId})`);
  
  callback(null, {
    ticket_id: ticketId,
    slot_number: slotNumber,
    message: `Parkir berhasil! Silakan parkir di slot ${slotNumber}`
  });
}

// Service 2: Server-side streaming - Occupancy Monitor
function subscribeOccupancy(call) {
  console.log('📺 Client monitor terhubung');
  
  // Send initial update immediately
  const initialUpdate = {
    total_slots: parkingSlots.total,
    available_slots: parkingSlots.available,
    last_update: new Date().toISOString(),
  };
  call.write(initialUpdate);
  
  // Add to clients list
  const writeFn = (update) => call.write(update);
  monitorClients.push(writeFn);
  
  // Handle client disconnect
  call.on('cancelled', () => {
    console.log('📺 Client monitor terputus');
    const index = monitorClients.indexOf(writeFn);
    if (index !== -1) monitorClients.splice(index, 1);
  });
}

// Service 3: Bi-directional streaming - Valet Coordination
function coordinateValet(call) {
  console.log(`👔 Valet terhubung (bi-directional stream)`);
  
  call.on('data', (request) => {
    const { valet_id, ticket_id, action, location } = request;
    
    console.log(`📥 Dari valet ${valet_id}: ${action} - Ticket: ${ticket_id}`);
    
    let response = {};
    
    switch (action) {
      case 'parking':
        // Cek tiket valid
        if (!parkingSlots.tickets.has(ticket_id)) {
          response = {
            status: 'ERROR',
            instruction: `NOT_FOUND: Tiket ${ticket_id} tidak ditemukan`,
            assigned_slot: ''
          };
        } else {
          const ticket = parkingSlots.tickets.get(ticket_id);
          response = {
            status: 'OK',
            instruction: `Silakan parkir mobil di slot ${ticket.slot_number}`,
            assigned_slot: ticket.slot_number
          };
        }
        break;
        
      case 'retrieve':
  if (!parkingSlots.tickets.has(ticket_id)) {
    response = {
      status: 'ERROR',
      instruction: `NOT_FOUND: Tiket ${ticket_id} tidak ditemukan`,
      assigned_slot: ''
    };
  } else {
    const ticket = parkingSlots.tickets.get(ticket_id);

    if (ticket.status !== 'parked') {
      response = {
        status: 'ERROR',
        instruction: `INVALID_STATUS: Mobil dengan tiket ${ticket_id} sudah keluar. Status: ${ticket.status}`,
        assigned_slot: ticket.slot_number || ''
      };
    } else {
      const releasedSlot = ticket.slot_number;

      // Mobil keluar, slot dikosongkan
      parkingSlots.slotMap.delete(releasedSlot);
      parkingSlots.available = Math.min(parkingSlots.total, parkingSlots.available + 1);

      ticket.status = 'exited';
      ticket.exit_timestamp = new Date().toISOString();
      parkingSlots.tickets.set(ticket_id, ticket);

      // Kirim update realtime ke frontend
      broadcastOccupancy();

      response = {
        status: 'OK',
        instruction: `Mobil plat ${ticket.license_plate} berhasil keluar dari slot ${releasedSlot}. Slot sekarang tersedia kembali.`,
        assigned_slot: releasedSlot
      };
    }
  }
  break;

    case 'lookup_plate': {
  const plate = normalizePlate(location);

  if (!plate) {
    response = {
      status: 'ERROR',
      instruction: 'INVALID_ARGUMENT: Plat nomor wajib diisi untuk cek ticket ID',
      assigned_slot: ''
    };
    break;
  }

  const found = findActiveTicketByPlate(plate);

  if (!found) {
    response = {
      status: 'ERROR',
      instruction: `NOT_FOUND: Tidak ada kendaraan aktif dengan plat ${plate}`,
      assigned_slot: ''
    };
  } else {
    response = {
      status: 'OK',
      instruction: `Plat ${found.ticket.license_plate} sedang parkir. Ticket ID: ${found.ticketId}, Slot: ${found.ticket.slot_number}, Status: ${found.ticket.status}`,
      assigned_slot: found.ticket.slot_number
    };
  }

  break;
}
        
      case 'status':
        response = {
          status: 'INFO',
          instruction: `Parkiran tersisa ${parkingSlots.available} dari ${parkingSlots.total} slot`,
          assigned_slot: ''
        };
        break;
        
      default:
        response = {
          status: 'ERROR',
          instruction: `INVALID_ARGUMENT: Aksi '${action}' tidak dikenal`,
          assigned_slot: ''
        };
    }
    
    call.write(response);
    console.log(`📤 Ke valet ${valet_id}: ${response.status} - ${response.instruction}`);
  });
  
  call.on('end', () => {
    console.log('👔 Valet disconnected');
    call.end();
  });
  
  call.on('error', (err) => {
    console.log('Valet stream error:', err.message);
  });
}

// Start server
function main() {
  const server = new grpc.Server();
  
  server.addService(smartpark.ParkingEntryService.service, {
    enterParking: enterParking
  });
  
  server.addService(smartpark.OccupancyMonitorService.service, {
    subscribeOccupancy: subscribeOccupancy
  });
  
  server.addService(smartpark.ValetCoordinationService.service, {
    coordinateValet: coordinateValet
  });
  
  const address = '0.0.0.0:50051';
  server.bindAsync(address, grpc.ServerCredentials.createInsecure(), (err, port) => {
    if (err) {
      console.error('Failed to bind server:', err);
      return;
    }
    console.log(`🚗 Smart-Park gRPC Server running at ${address}`);
    console.log(`📊 Total slots: ${parkingSlots.total}`);
    server.start();
  });
}

main();