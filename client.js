const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const path = require('path');
const readline = require('readline');

const PROTO_PATH = path.join(__dirname, 'proto', 'smartpark.proto');
const packageDefinition = protoLoader.loadSync(PROTO_PATH, {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
});
const smartpark = grpc.loadPackageDefinition(packageDefinition).smartpark;

const client = new smartpark.ParkingEntryService(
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

const rl = readline.createInterface({
  input: process.stdin,
  output: process.stdout
});

function showMenu() {
  console.log(`
╔══════════════════════════════════════╗
║     SMART-PARK gRPC CLIENT           ║
╠══════════════════════════════════════╣
║ 1. 🚗 Entry Parkir (Unary)           ║
║ 2. 📺 Monitor Slot (Server Stream)   ║
║ 3. 👔 Valet Service (Bi Stream)      ║
║ 4. ❌ Exit                           ║
╚══════════════════════════════════════╝
  `);
  rl.question('Pilih menu: ', handleMenu);
}

function handleMenu(choice) {
  switch (choice) {
    case '1':
      entryParkir();
      break;
    case '2':
      monitorSlot();
      break;
    case '3':
      valetService();
      break;
    case '4':
      console.log('👋 Terima kasih!');
      rl.close();
      process.exit(0);
      break;
    default:
      console.log('❌ Pilihan tidak valid!');
      showMenu();
  }
}

function entryParkir() {
  rl.question('Masukkan plat nomor (contoh: B1234XYZ): ', (licensePlate) => {
    client.enterParking({ license_plate: licensePlate }, (error, response) => {
      if (error) {
        console.log(`❌ Gagal: ${error.message}`);
      } else {
        console.log(`✅ Berhasil!`);
        console.log(`   Tiket ID: ${response.ticket_id}`);
        console.log(`   Slot: ${response.slot_number}`);
        console.log(`   Pesan: ${response.message}`);
      }
      setTimeout(showMenu, 2000);
    });
  });
}

function monitorSlot() {
  console.log('📺 Memulai monitor slot... (tekan Ctrl+C untuk berhenti)\n');
  const call = monitorClient.subscribeOccupancy({});
  
  call.on('data', (update) => {
    console.log(`[${update.last_update}] 📊 Slot tersedia: ${update.available_slots}/${update.total_slots}`);
  });
  
  call.on('error', (error) => {
    console.log('❌ Monitor error:', error.message);
    showMenu();
  });
  
  call.on('end', () => {
    console.log('📺 Monitor stream ended');
    showMenu();
  });
}

async function valetService() {
  console.log('\n👔 Mode Valet Coordination (bi-directional stream)');
  console.log('Commands: park <ticket_id> | retrieve <ticket_id> | status | exit\n');
  
  const call = valetClient.coordinateValet();
  
  call.on('data', (response) => {
    console.log(`📞 Server response: [${response.status}] ${response.instruction} ${response.assigned_slot ? `Slot: ${response.assigned_slot}` : ''}`);
  });
  
  call.on('error', (error) => {
    console.log('❌ Valet stream error:', error.message);
  });
  
  const valetId = 'VALET-' + Math.floor(Math.random() * 1000);
  console.log(`👔 Valet ID: ${valetId} (terhubung)\n`);
  
  const askCommand = () => {
    rl.question('> ', (input) => {
      if (input === 'exit') {
        call.end();
        console.log('👔 Keluar dari valet mode');
        setTimeout(showMenu, 1000);
        return;
      }
      
      const [command, param] = input.split(' ');
      
      let request = { valet_id: valetId };
      
      switch (command) {
        case 'park':
          if (!param) {
            console.log('❌ Usage: park <ticket_id>');
            askCommand();
            return;
          }
          request.action = 'parking';
          request.ticket_id = param;
          request.location = 'parking_area';
          break;
          
        case 'retrieve':
          if (!param) {
            console.log('❌ Usage: retrieve <ticket_id>');
            askCommand();
            return;
          }
          request.action = 'retrieve';
          request.ticket_id = param;
          request.location = 'retrieval_area';
          break;
          
        case 'status':
          request.action = 'status';
          request.ticket_id = '';
          request.location = '';
          break;
          
        default:
          console.log('❌ Commands: park, retrieve, status, exit');
          askCommand();
          return;
      }
      
      call.write(request);
      askCommand();
    });
  };
  
  askCommand();
}

// Start the client
console.log('🚗 Smart-Park gRPC Client');
showMenu();