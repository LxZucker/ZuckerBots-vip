import fs from 'node:fs/promises';
import path from 'node:path';

const ROOT = process.cwd();
const FILENAME = path.join(ROOT, 'zucker-control-tower.json');
const folder = path.basename(ROOT).toLowerCase();

const vipMatch = folder.match(/zuckerbots?-vip(\d+)/i);
const vipId = process.env.ZUCKER_VIP_ID
  || (vipMatch ? Number(vipMatch[1]) : folder === 'zuckerbots-vip' ? 1 : null);

const startedAt = new Date().toISOString();
let whatsappConnected = false;
let whatsappNumber = null;
let customerName = null;
let timer = null;
let writing = false;

async function writeHeartbeat() {
  if (writing) return;
  writing = true;

  try {
    const data = {
      schemaVersion: 1,
      vipId,
      pid: process.pid,
      startedAt,
      heartbeatAt: new Date().toISOString(),
      whatsappConnected,
      whatsappNumber,
      customerName,
      status: whatsappConnected ? 'busy' : 'free'
    };

    const temporaryFile = `${FILENAME}.tmp`;

    await fs.writeFile(
      temporaryFile,
      JSON.stringify(data, null, 2),
      { encoding: 'utf8', mode: 0o600 }
    );

    await fs.rename(temporaryFile, FILENAME);
  } catch (error) {
    console.error(`[CONTROL TOWER] Falha no heartbeat: ${error.message}`);
  } finally {
    writing = false;
  }
}

export function startControlTowerHeartbeat() {
  if (timer) return;

  writeHeartbeat();
  timer = setInterval(writeHeartbeat, 120000);
  timer.unref?.();

  console.log(`[CONTROL TOWER] Monitoramento iniciado para VIP${vipId ?? '?'}.`);
}

export function setControlTowerWhatsAppConnected(connected, number = null) {
  whatsappConnected = Boolean(connected);
  whatsappNumber = whatsappConnected && typeof number === 'string'
    ? number.replace(/\D/g, '').slice(0, 15) || null
    : null;
  writeHeartbeat();
}

export function setControlTowerCustomerName(name) {
  customerName = typeof name === 'string' && name.trim()
    ? name.trim().slice(0, 80)
    : null;
  writeHeartbeat();
}
