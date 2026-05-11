/**
 * Smart-Park MQTT Bridge
 * Microservice Translator: MQTT (sensor/hardware) <-> gRPC (backend)
 *
 * Topics yang digunakan:
 *   SUB  smartpark/entry/sensor       <- data plat dari sensor kamera
 *   PUB  smartpark/entry/feedback     -> hasil tiket ke display gerbang
 *   PUB  smartpark/occupancy/display  -> status slot real-time ke display
 *   PUB  smartpark/alert              -> alert (parkir hampir penuh/penuh)
 */

const mqtt  = require('mqtt');
const grpc  = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const path  = require('path');

// ─── Load protobuf ────────────────────────────────────────────────────────────
const PROTO_PATH = path.join(__dirname, 'proto', 'smartpark.proto');
const pkgDef = protoLoader.loadSync(PROTO_PATH, {
  keepCase: true, longs: String, enums: String, defaults: true, oneofs: true,
});
const smartpark = grpc.loadPackageDefinition(pkgDef).smartpark;

// ─── gRPC clients ─────────────────────────────────────────────────────────────
const entryClient = new smartpark.ParkingEntryService(
  'localhost:50051', grpc.credentials.createInsecure()
);
const monitorClient = new smartpark.OccupancyMonitorService(
  'localhost:50051', grpc.credentials.createInsecure()
);

// ─── MQTT topics ──────────────────────────────────────────────────────────────
const TOPICS = {
  SENSOR_ENTRY:       'smartpark/entry/sensor',
  FEEDBACK:           'smartpark/entry/feedback',
  OCCUPANCY_DISPLAY:  'smartpark/occupancy/display',
  ALERT:              'smartpark/alert',
};

// ─── Connect ke broker MQTT (public broker untuk testing) ─────────────────────
// Ganti URL ini ke broker lokal/cloud kamu jika sudah punya
const BROKER_URL = 'mqtt://localhost:1883';

console.log(`🔌 Menghubungkan ke MQTT broker: ${BROKER_URL}`);
const mqttClient = mqtt.connect(BROKER_URL, {
  clientId: `smartpark-bridge-${Date.now()}`,
  clean: true,
  reconnectPeriod: 3000,
  connectTimeout: 10000,
});

// ─── MQTT event: connected ────────────────────────────────────────────────────
mqttClient.on('connect', () => {
  console.log('✅ MQTT Bridge terhubung ke broker');

  // Subscribe ke topik sensor entry
  mqttClient.subscribe(TOPICS.SENSOR_ENTRY, { qos: 1 }, (err) => {
    if (err) {
      console.error('❌ Gagal subscribe:', err.message);
    } else {
      console.log(`📡 Subscribe ke: ${TOPICS.SENSOR_ENTRY}`);
      console.log('🌉 Bridge siap menerima data sensor\n');
    }
  });

  // Mulai stream occupancy dari gRPC dan forward ke MQTT
  startOccupancyBridge();
});

// ─── MQTT event: message (dari sensor) ───────────────────────────────────────
mqttClient.on('message', (topic, payloadBuffer) => {
  const raw = payloadBuffer.toString();
  console.log(`\n📩 MQTT IN  [${topic}]: ${raw}`);

  if (topic === TOPICS.SENSOR_ENTRY) {
    handleSensorEntry(raw);
  }
});

mqttClient.on('error',       (err) => console.error('❌ MQTT error:', err.message));
mqttClient.on('reconnect',   ()    => console.log('🔄 MQTT reconnecting...'));
mqttClient.on('offline',     ()    => console.log('📴 MQTT offline'));

// ─── Handler: terima data sensor → panggil gRPC → publish feedback ────────────
function handleSensorEntry(raw) {
  let licensePlate;

  // Payload bisa plain string ("B1234XYZ") atau JSON ({"plate":"B1234XYZ"})
  try {
    const parsed = JSON.parse(raw);
    licensePlate = parsed.plate || parsed.license_plate || parsed.licensePlate;
  } catch {
    licensePlate = raw.trim();
  }

  if (!licensePlate) {
    console.warn('⚠️  Payload tidak mengandung plat nomor, diabaikan.');
    return;
  }

  console.log(`🚗 Memanggil gRPC enterParking untuk: ${licensePlate}`);

  // Panggil gRPC unary
  entryClient.enterParking({ license_plate: licensePlate }, (err, response) => {
    let feedback;

    if (err) {
      console.error(`❌ gRPC error: ${err.message}`);
      feedback = {
        success:       false,
        license_plate: licensePlate,
        error:         err.message,
        timestamp:     new Date().toISOString(),
      };
    } else {
      console.log(`✅ gRPC OK → Tiket: ${response.ticket_id}, Slot: ${response.slot_number}`);
      feedback = {
        success:       true,
        license_plate: licensePlate,
        ticket_id:     response.ticket_id,
        slot_number:   response.slot_number,
        message:       response.message,
        timestamp:     new Date().toISOString(),
      };
    }

    // Publish feedback ke display gerbang
    const payload = JSON.stringify(feedback);
    mqttClient.publish(TOPICS.FEEDBACK, payload, { qos: 1 }, (pubErr) => {
      if (pubErr) {
        console.error('❌ Gagal publish feedback:', pubErr.message);
      } else {
        console.log(`📤 MQTT OUT [${TOPICS.FEEDBACK}]: ${payload}`);
      }
    });
  });
}

// ─── Occupancy Bridge: gRPC stream → MQTT publish ────────────────────────────
function startOccupancyBridge() {
  console.log('📊 Memulai occupancy bridge (gRPC stream → MQTT)...');

  const stream = monitorClient.subscribeOccupancy({});

  stream.on('data', (update) => {
    const data = {
      total_slots:     update.total_slots,
      available_slots: update.available_slots,
      occupied_slots:  update.total_slots - update.available_slots,
      percentage_full: Math.round(((update.total_slots - update.available_slots) / update.total_slots) * 100),
      last_update:     update.last_update,
    };

    // Publish ke display occupancy
    mqttClient.publish(TOPICS.OCCUPANCY_DISPLAY, JSON.stringify(data), { qos: 0 });
    console.log(`📤 MQTT OUT [${TOPICS.OCCUPANCY_DISPLAY}]: ${data.available_slots}/${data.total_slots} slot tersedia`);

    // Publish alert jika hampir penuh atau penuh
    if (data.available_slots === 0) {
      const alert = { level: 'FULL', message: 'PARKIRAN PENUH! Tidak ada slot tersisa.', timestamp: new Date().toISOString() };
      mqttClient.publish(TOPICS.ALERT, JSON.stringify(alert), { qos: 1 });
      console.log(`🔴 ALERT published: ${alert.message}`);
    } else if (data.available_slots <= 2) {
      const alert = { level: 'WARNING', message: `Parkir tersisa ${data.available_slots} slot!`, timestamp: new Date().toISOString() };
      mqttClient.publish(TOPICS.ALERT, JSON.stringify(alert), { qos: 1 });
      console.log(`⚠️  ALERT published: ${alert.message}`);
    }
  });

  stream.on('error', (err) => {
    console.error('❌ Occupancy stream error:', err.message);
    console.log('🔄 Retry occupancy bridge dalam 5 detik...');
    setTimeout(startOccupancyBridge, 5000);
  });

  stream.on('end', () => {
    console.log('📊 Occupancy stream ended, retry...');
    setTimeout(startOccupancyBridge, 5000);
  });
}

// ─── Graceful shutdown ────────────────────────────────────────────────────────
process.on('SIGINT', () => {
  console.log('\n🛑 Menutup MQTT Bridge...');
  mqttClient.end(true, {}, () => {
    console.log('👋 Bridge berhenti.');
    process.exit(0);
  });
});
