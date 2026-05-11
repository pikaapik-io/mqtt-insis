/**
 * Smart-Park Sensor Simulator
 * Mensimulasikan kamera/sensor di gerbang parkir yang mengirim data plat nomor
 * via MQTT ke Bridge.
 *
 * Mode:
 *   node sensor_sim.js           → interactive menu
 *   node sensor_sim.js auto      → kirim plat acak setiap 5 detik otomatis
 *   node sensor_sim.js send B1234XYZ  → kirim 1 plat langsung
 */

const mqtt     = require('mqtt');
const readline = require('readline');

// ─── MQTT config (harus sama dengan bridge) ───────────────────────────────────
const BROKER_URL = 'mqtt://localhost:1883';

const TOPICS = {
  SENSOR_ENTRY:      'smartpark/entry/sensor',
  FEEDBACK:          'smartpark/entry/feedback',
  OCCUPANCY_DISPLAY: 'smartpark/occupancy/display',
  ALERT:             'smartpark/alert',
};

// ─── Sample plat nomor Surabaya / Jatim ──────────────────────────────────────
const SAMPLE_PLATES = [
  'L1234ABC', 'L5678DEF', 'L9012GHI', 'W3456JKL', 'W7890MNO',
  'N2345PQR', 'AG1234ST', 'AE5678UV', 'S9012WXY', 'B1111ZZZ',
  'D2222AAA', 'F3333BBB', 'L4444CCC', 'W5555DDD', 'N6666EEE',
];

// ─── Connect ──────────────────────────────────────────────────────────────────
const mode = process.argv[2];
const argPlate = process.argv[3];

console.log('🎮 Smart-Park Sensor Simulator');
console.log(`🔌 Menghubungkan ke broker: ${BROKER_URL}\n`);

const client = mqtt.connect(BROKER_URL, {
  clientId: `smartpark-sensor-sim-${Date.now()}`,
  clean: true,
  reconnectPeriod: 3000,
});

client.on('connect', () => {
  console.log('✅ Simulator terhubung ke broker MQTT\n');

  // Subscribe ke semua topik untuk monitoring
  const subs = [TOPICS.FEEDBACK, TOPICS.OCCUPANCY_DISPLAY, TOPICS.ALERT];
  client.subscribe(subs, { qos: 1 }, (err) => {
    if (!err) console.log(`👂 Listening: ${subs.join(', ')}\n`);
  });

  // Pilih mode berdasarkan argumen CLI
  if (mode === 'auto') {
    runAutoMode();
  } else if (mode === 'send' && argPlate) {
    sendPlate(argPlate, () => {
      setTimeout(() => { client.end(); process.exit(0); }, 3000);
    });
  } else {
    runInteractiveMode();
  }
});

// ─── Incoming messages (monitoring respons dari bridge) ───────────────────────
client.on('message', (topic, buf) => {
  const raw = buf.toString();
  const time = new Date().toLocaleTimeString('id-ID');

  if (topic === TOPICS.FEEDBACK) {
    try {
      const d = JSON.parse(raw);
      if (d.success) {
        console.log(`\n[${time}] ✅ FEEDBACK  → Plat: ${d.license_plate} | Tiket: ${d.ticket_id} | Slot: ${d.slot_number}`);
      } else {
        console.log(`\n[${time}] ❌ FEEDBACK  → Plat: ${d.license_plate} | Error: ${d.error}`);
      }
    } catch { console.log(`\n[${time}] 📩 FEEDBACK  → ${raw}`); }
  }

  if (topic === TOPICS.OCCUPANCY_DISPLAY) {
    try {
      const d = JSON.parse(raw);
      const bar = makeBar(d.available_slots, d.total_slots);
      console.log(`[${time}] 📊 OCCUPANCY → ${bar} ${d.available_slots}/${d.total_slots} tersedia (${100 - d.percentage_full}% kosong)`);
    } catch { /* skip */ }
  }

  if (topic === TOPICS.ALERT) {
    try {
      const d = JSON.parse(raw);
      const icon = d.level === 'FULL' ? '🔴' : '⚠️ ';
      console.log(`\n[${time}] ${icon} ALERT     → [${d.level}] ${d.message}`);
    } catch { console.log(`\n[${time}] ⚠️  ALERT    → ${raw}`); }
  }
});

client.on('error',     (e) => console.error('❌ MQTT error:', e.message));
client.on('reconnect', ()  => console.log('🔄 Reconnecting...'));

// ─── Mode: Interactive ────────────────────────────────────────────────────────
function runInteractiveMode() {
  const rl = readline.createInterface({ input: process.stdin, output: process.stdout });

  function showMenu() {
    console.log(`
╔══════════════════════════════════════════╗
║      🎮 SENSOR SIMULATOR - SMART PARK   ║
╠══════════════════════════════════════════╣
║ 1. Kirim plat nomor manual               ║
║ 2. Kirim plat nomor acak                 ║
║ 3. Kirim burst (5 kendaraan sekaligus)   ║
║ 4. Mode auto (kirim setiap 5 detik)      ║
║ 5. Exit                                  ║
╚══════════════════════════════════════════╝`);
    rl.question('\nPilih: ', handleMenu);
  }

  function handleMenu(choice) {
    switch (choice.trim()) {
      case '1':
        rl.question('Masukkan plat nomor: ', (plate) => {
          sendPlate(plate.trim().toUpperCase(), () => setTimeout(showMenu, 500));
        });
        break;
      case '2':
        sendPlate(randomPlate(), () => setTimeout(showMenu, 500));
        break;
      case '3':
        console.log('\n💥 Mengirim 5 kendaraan dengan jeda 1 detik...');
        sendBurst(5, 1000, showMenu);
        break;
      case '4':
        rl.close();
        runAutoMode();
        break;
      case '5':
        console.log('\n👋 Simulator berhenti.');
        client.end();
        process.exit(0);
        break;
      default:
        console.log('❌ Pilihan tidak valid.');
        showMenu();
    }
  }

  showMenu();
}

// ─── Mode: Auto (kirim plat acak periodik) ────────────────────────────────────
function runAutoMode() {
  const interval = 5000;
  console.log(`\n🤖 AUTO MODE — kirim plat acak setiap ${interval / 1000} detik`);
  console.log('   Tekan Ctrl+C untuk berhenti\n');

  let count = 0;
  const timer = setInterval(() => {
    count++;
    const plate = randomPlate();
    console.log(`\n[Auto #${count}] Mengirim plat: ${plate}`);
    sendPlate(plate);
  }, interval);

  process.on('SIGINT', () => {
    clearInterval(timer);
    console.log('\n\n🛑 Auto mode dihentikan.');
    client.end(true, {}, () => process.exit(0));
  });
}

// ─── Helpers ──────────────────────────────────────────────────────────────────
function sendPlate(plate, callback) {
  if (!plate || plate.length < 3) {
    console.log('⚠️  Plat nomor terlalu pendek, dilewati.');
    if (callback) callback();
    return;
  }

  // Format payload JSON seperti sensor kamera nyata
  const payload = JSON.stringify({
    plate:      plate,
    sensor_id:  'CAM-GATE-01',
    confidence: (Math.random() * 10 + 90).toFixed(1) + '%', // simulasi akurasi OCR
    timestamp:  new Date().toISOString(),
  });

  client.publish(TOPICS.SENSOR_ENTRY, payload, { qos: 1 }, (err) => {
    if (err) {
      console.log(`❌ Gagal kirim: ${err.message}`);
    } else {
      console.log(`📤 SENSOR → [${TOPICS.SENSOR_ENTRY}]: ${payload}`);
    }
    if (callback) callback();
  });
}

function sendBurst(count, delayMs, done) {
  let i = 0;
  const next = () => {
    if (i >= count) { if (done) setTimeout(done, 500); return; }
    const plate = randomPlate();
    console.log(`   [${i + 1}/${count}] Kirim: ${plate}`);
    sendPlate(plate, () => { i++; setTimeout(next, delayMs); });
  };
  next();
}

function randomPlate() {
  // 50% dari sample list, 50% generate acak
  if (Math.random() > 0.5) {
    return SAMPLE_PLATES[Math.floor(Math.random() * SAMPLE_PLATES.length)];
  }
  const prefixes = ['L', 'W', 'N', 'B', 'D', 'F', 'AG', 'AE', 'S'];
  const prefix   = prefixes[Math.floor(Math.random() * prefixes.length)];
  const num      = Math.floor(Math.random() * 9000 + 1000);
  const letters  = 'ABCDEFGHJKLMNPQRSTUVWXYZ';
  const suffix   = Array.from({ length: 3 }, () => letters[Math.floor(Math.random() * letters.length)]).join('');
  return `${prefix}${num}${suffix}`;
}

function makeBar(available, total) {
  const pct   = available / total;
  const filled = Math.round((1 - pct) * 10);
  return '[' + '█'.repeat(filled) + '░'.repeat(10 - filled) + ']';
}
