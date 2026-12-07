#!/usr/bin/env node
/**
 * ============================================================================
 * SD-to-QNAP Media Ingest Utility (Standalone Node.js Application)
 * ============================================================================
 *
 * A zero-dependency, single-file Node.js web application that:
 *  1. Automatically watches for inserted SD cards / removable media across
 *     macOS (/Volumes), Linux & QNAP USB (/media, /run/media, /mnt, /share/external),
 *     and Windows (D:\ - Z:\), plus manual folder mounting and demo simulation.
 *  2. Recursively discovers camera/drone video files (.mp4, .mov, .mkv, .avi,
 *     .webm, .mts, .mxf, .m4v) and serves HTTP Range-enabled video previews.
 *  3. Streams user-selected videos to a QNAP NAS via:
 *       - Mounted QNAP Share / Local Path (e.g. /share/Multimedia/SD_Ingest)
 *       - QNAP WebDAV (HTTP/HTTPS MKCOL + streaming PUT)
 *       - Simulation / Dry-Run Mode for safe end-to-end testing
 *     with live Server-Sent Events (SSE) progress, throughput, ETA, cancel/retry,
 *     atomic .part writes, and inline SHA-256 verification.
 *  4. Sends multipart HTML + Plain-Text SMTP notification emails (with direct
 *     QNAP File Station links and SHA-256 checksums) using a built-in native
 *     Node.js net/tls SMTP client (supports port 465 SMTPS, 587 STARTTLS, 25).
 *
 * Usage:
 *   node qnap_sd_ingest.js
 *   node qnap_sd_ingest.js --port=3080 --dest=/share/Multimedia/SD_Ingest
 *
 * Environment Variables (all optional, also configurable in the Web UI):
 *   PORT, HOST, QNAP_DEST_MODE (share|webdav|simulation),
 *   QNAP_SHARE_PATH, QNAP_WEBDAV_URL, QNAP_WEBDAV_USER, QNAP_WEBDAV_PASS,
 *   QNAP_WEB_URL, AUTO_DATE_FOLDER (true|false),
 *   SMTP_HOST, SMTP_PORT, SMTP_SECURE (true|false), SMTP_USER, SMTP_PASS,
 *   SMTP_FROM, EMAIL_TO, WATCH_INTERVAL_MS, CUSTOM_WATCH_DIR
 */

'use strict';

const http = require('http');
const https = require('https');
const fs = require('fs');
const fsp = fs.promises;
const path = require('path');
const os = require('os');
const net = require('net');
const tls = require('tls');
const crypto = require('crypto');
const { EventEmitter } = require('events');

// ============================================================================
// 1. CLI ARGUMENT PARSING & RUNTIME CONFIGURATION
// ============================================================================

function parseCliArgs(argv) {
  const args = {};
  for (const raw of argv.slice(2)) {
    if (raw.startsWith('--')) {
      const eqIdx = raw.indexOf('=');
      if (eqIdx > 2) {
        args[raw.slice(2, eqIdx)] = raw.slice(eqIdx + 1);
      } else {
        args[raw.slice(2)] = true;
      }
    }
  }
  return args;
}

const CLI = parseCliArgs(process.argv);

const VIDEO_EXTENSIONS = new Set([
  'mp4', 'mov', 'mkv', 'avi', 'webm', 'mts', 'mxf', 'm4v',
]);

const MIME_TYPES = {
  mp4: 'video/mp4',
  m4v: 'video/mp4',
  mov: 'video/quicktime',
  webm: 'video/webm',
  mkv: 'video/x-matroska',
  avi: 'video/x-msvideo',
  mts: 'video/mp2t',
  mxf: 'application/mxf',
};

const IGNORED_DIRS = new Set([
  '.Spotlight-V100',
  '.Trashes',
  '.fseventsd',
  '.TemporaryItems',
  '$RECYCLE.BIN',
  'System Volume Information',
  '@Recycle',
  '.@__thumb',
]);

const IGNORED_MAC_VOLUMES = new Set([
  'Macintosh HD',
  'Macintosh HD - Data',
  'Recovery',
  'Preboot',
  'VM',
  'Update',
  'com.apple.TimeMachine.localsnapshots',
]);

// OpenShift's nodejs S2I image exposes port 8080 by default
const defaultPort = (process.env.OPENSHIFT_BUILD_NAME || process.env.KUBERNETES_SERVICE_HOST) ? 8080 : 3080;

const config = {
  host: CLI.host || process.env.HOST || '0.0.0.0',
  port: Number(CLI.port || process.env.PORT || process.env.OPENSHIFT_NODEJS_PORT || defaultPort),
  watchIntervalMs: Number(process.env.WATCH_INTERVAL_MS || 3000),
  customWatchDir: CLI.watch || process.env.CUSTOM_WATCH_DIR || '',

  // QNAP Destination settings
  destMode: CLI.mode || process.env.QNAP_DEST_MODE || 'simulation', // 'share' | 'webdav' | 'simulation'
  qnapSharePath: CLI.dest || process.env.QNAP_SHARE_PATH || '/share/Multimedia/SD_Ingest',
  autoDateFolder: process.env.AUTO_DATE_FOLDER !== 'false',
  projectTag: '',
  qnapWebUrl: (process.env.QNAP_WEB_URL || 'http://192.168.1.50:8080').replace(/\/+$/, ''),

  // QNAP WebDAV settings
  webdavUrl: (process.env.QNAP_WEBDAV_URL || 'http://192.168.1.50:8080/Multimedia/SD_Ingest').replace(/\/+$/, ''),
  webdavUser: process.env.QNAP_WEBDAV_USER || '',
  webdavPass: process.env.QNAP_WEBDAV_PASS || '',
  webdavRejectUnauthorized: process.env.WEBDAV_REJECT_UNAUTHORIZED !== 'false',

  // Email notification settings
  emailEnabled: true,
  emailRecipients: process.env.EMAIL_TO || 'postprod@studio-nas.local',
  emailSubjectTemplate: '[QNAP Ingest] {count} new video(s) uploaded to {folder}',
  emailFrequency: 'batch', // 'batch' | 'per-video'
  includeFileStation: true,
  includeSha256: true,

  // SMTP transport settings (optional; if smtpHost is blank, emails run in Dry-Run preview mode)
  smtpHost: process.env.SMTP_HOST || '',
  smtpPort: Number(process.env.SMTP_PORT || 587),
  smtpSecure: process.env.SMTP_SECURE === 'true',
  smtpUser: process.env.SMTP_USER || '',
  smtpPass: process.env.SMTP_PASS || '',
  smtpFrom: process.env.SMTP_FROM || 'qnap-ingest@studio-nas.local',
};

// ============================================================================
// 2. SHARED UTILITIES
// ============================================================================

function uid(prefix = 'id') {
  return `${prefix}_${Date.now()}_${crypto.randomBytes(3).toString('hex')}`;
}

function getExtension(filename) {
  const idx = filename.lastIndexOf('.');
  return idx > 0 ? filename.slice(idx + 1).toLowerCase() : '';
}

function sanitizeFilename(name) {
  return path.basename(String(name || 'video.mp4')).replace(/[^a-zA-Z0-9._-]/g, '_');
}

function sanitizeSubfolder(str) {
  return String(str || '')
    .replace(/\.\./g, '')
    .replace(/^[\\/]+|[\\/]+$/g, '')
    .replace(/[^a-zA-Z0-9._\-/]/g, '_')
    .replace(/\/+/g, '/');
}

function formatBytes(bytes) {
  if (!bytes || bytes <= 0) return '0 B';
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  const i = Math.min(units.length - 1, Math.floor(Math.log(bytes) / Math.log(1024)));
  const val = bytes / Math.pow(1024, i);
  return `${i === 0 ? Math.round(val) : val.toFixed(2)} ${units[i]}`;
}

function escapeHtml(str) {
  return String(str == null ? '' : str)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

function getPublicConfig() {
  return {
    destMode: config.destMode,
    qnapSharePath: config.qnapSharePath,
    autoDateFolder: config.autoDateFolder,
    projectTag: config.projectTag,
    qnapWebUrl: config.qnapWebUrl,
    webdavUrl: config.webdavUrl,
    webdavUser: config.webdavUser,
    hasWebdavPass: Boolean(config.webdavPass),
    emailEnabled: config.emailEnabled,
    emailRecipients: config.emailRecipients,
    emailSubjectTemplate: config.emailSubjectTemplate,
    emailFrequency: config.emailFrequency,
    includeFileStation: config.includeFileStation,
    includeSha256: config.includeSha256,
    smtpHost: config.smtpHost,
    smtpPort: config.smtpPort,
    smtpSecure: config.smtpSecure,
    smtpUser: config.smtpUser,
    hasSmtpPass: Boolean(config.smtpPass),
    smtpFrom: config.smtpFrom,
    resolvedDestination: resolveDestinationPath(),
    platform: process.platform,
  };
}

function resolveDestinationPath() {
  const today = new Date().toISOString().slice(0, 10);
  const tag = sanitizeSubfolder(config.projectTag);
  const segments = [];
  if (config.autoDateFolder) segments.push(today);
  if (tag) segments.push(tag);

  if (config.destMode === 'webdav') {
    const base = (config.webdavUrl || 'http://192.168.1.50:8080/Multimedia/SD_Ingest').replace(/\/+$/, '');
    return segments.length ? `${base}/${segments.join('/')}` : base;
  }

  const base = (config.qnapSharePath || '/share/Multimedia/SD_Ingest').replace(/[\\/]+$/, '');
  const sep = base.includes('\\') && !base.includes('/') ? '\\' : '/';
  return segments.length ? `${base}${sep}${segments.join(sep)}` : base;
}

function buildFileStationUrl(destPath) {
  const webBase = (config.qnapWebUrl || 'http://192.168.1.50:8080').replace(/\/+$/, '');
  let cleanPath = destPath;
  if (/^https?:\/\//i.test(cleanPath)) {
    try {
      cleanPath = new URL(cleanPath).pathname;
    } catch (_) {}
  }
  cleanPath = cleanPath.replace(/^\/share/, '').replace(/\\/g, '/');
  if (!cleanPath.startsWith('/')) cleanPath = `/${cleanPath}`;
  return `${webBase}/cgi-bin/filemanager/utilRequest.cgi?func=open&path=${encodeURIComponent(cleanPath)}`;
}

// ============================================================================
// 3. CENTRAL APPLICATION STATE & SSE BROADCASTER
// ============================================================================

const state = {
  volumes: new Map(),      // volumeId -> { id, name, rootPath, source, detectedAt, files: [...] }
  filesById: new Map(),    // fileId -> file record
  activeVolumeId: null,
  queue: [],               // Array of transfer job objects
  isUploading: false,
  activityLogs: [],        // Recent event logs
  sentEmails: [],          // Dispatched email history
};

const sseClients = new Set();

function broadcastSSE(eventName, payload) {
  const frame = `event: ${eventName}\ndata: ${JSON.stringify(payload)}\n\n`;
  for (const res of sseClients) {
    try {
      res.write(frame);
    } catch (_) {
      sseClients.delete(res);
    }
  }
}

function serializeVolumes() {
  const list = [];
  for (const vol of state.volumes.values()) {
    const totalSize = vol.files.reduce((sum, f) => sum + f.size, 0);
    list.push({
      id: vol.id,
      name: vol.name,
      rootPath: vol.rootPath,
      source: vol.source, // 'auto' | 'manual' | 'simulated'
      detectedAt: vol.detectedAt,
      fileCount: vol.files.length,
      totalSize,
      files: vol.files.map((f) => ({
        id: f.id,
        volumeId: f.volumeId,
        name: f.name,
        relativePath: f.relativePath,
        ext: f.ext,
        size: f.size,
        lastModified: f.lastModified,
        isSimulated: Boolean(f.isSimulated),
        cameraTag: f.cameraTag || '',
        resolution: f.resolution || '',
        durationSec: f.durationSec || null,
        uploadedStatus: f.uploadedStatus || null,
      })),
    });
  }
  return {
    activeVolumeId: state.activeVolumeId,
    volumes: list,
  };
}

function serializeQueue() {
  return state.queue.map((j) => ({
    jobId: j.jobId,
    batchId: j.batchId,
    fileId: j.fileId,
    name: j.name,
    relativePath: j.relativePath,
    ext: j.ext,
    size: j.size,
    destinationPath: j.destinationPath,
    destMode: j.destMode,
    volumeName: j.volumeName,
    status: j.status,
    progress: j.progress,
    loadedBytes: j.loadedBytes,
    speedBps: j.speedBps,
    sha256: j.sha256 || '',
    errorMessage: j.errorMessage || '',
    startedAt: j.startedAt,
    completedAt: j.completedAt,
  }));
}

function logActivity(category, title, detail, tone = 'info', extra = {}) {
  const entry = {
    id: uid('log'),
    timestamp: Date.now(),
    category,
    title,
    detail,
    tone,
    ...extra,
  };
  state.activityLogs.unshift(entry);
  if (state.activityLogs.length > 250) state.activityLogs.length = 250;
  console.log(`[${new Date(entry.timestamp).toISOString()}] [${category.toUpperCase()}] ${title} — ${detail}`);
  broadcastSSE('activity', {
    activityLogs: state.activityLogs,
    sentEmails: state.sentEmails,
  });
}

// ============================================================================
// 4. CROSS-PLATFORM SD CARD / REMOVABLE MEDIA WATCHER
// ============================================================================

async function scanDirectoryForVideos(rootDir, volumeId, maxDepth = 6) {
  const results = [];

  async function walk(currentDir, depth) {
    if (depth > maxDepth) return;
    let entries;
    try {
      entries = await fsp.readdir(currentDir, { withFileTypes: true });
    } catch (_) {
      return;
    }

    for (const entry of entries) {
      if (entry.name.startsWith('.') || IGNORED_DIRS.has(entry.name)) continue;
      const fullPath = path.join(currentDir, entry.name);

      if (entry.isDirectory()) {
        await walk(fullPath, depth + 1);
      } else if (entry.isFile()) {
        const ext = getExtension(entry.name);
        if (!VIDEO_EXTENSIONS.has(ext)) continue;
        try {
          const st = await fsp.stat(fullPath);
          const relPath = path.relative(rootDir, fullPath).replace(/\\/g, '/');
          results.push({
            id: uid('vid'),
            volumeId,
            name: entry.name,
            relativePath: relPath,
            fullPath,
            ext: ext.toUpperCase(),
            size: st.size,
            lastModified: st.mtimeMs || Date.now(),
            isSimulated: false,
            uploadedStatus: null,
          });
        } catch (_) {}
      }
    }
  }

  await walk(rootDir, 0);
  results.sort((a, b) => a.name.localeCompare(b.name));
  return results;
}

class SDCardWatcher extends EventEmitter {
  constructor(intervalMs = 3000) {
    super();
    this.intervalMs = intervalMs;
    this.knownMounts = new Map(); // rootPath -> volumeId
    this.timer = null;
    this.scanning = false;
  }

  async discoverMountRoots() {
    const roots = [];
    const platform = process.platform;

    if (config.customWatchDir) {
      try {
        const st = await fsp.stat(config.customWatchDir);
        if (st.isDirectory()) {
          roots.push({
            name: path.basename(config.customWatchDir) || 'WATCH_MEDIA',
            rootPath: path.resolve(config.customWatchDir),
          });
        }
      } catch (_) {}
    }

    if (platform === 'darwin') {
      try {
        const entries = await fsp.readdir('/Volumes', { withFileTypes: true });
        for (const entry of entries) {
          if (entry.name.startsWith('.') || IGNORED_MAC_VOLUMES.has(entry.name)) continue;
          const full = path.join('/Volumes', entry.name);
          try {
            // Skip symlink to root filesystem '/'
            const real = await fsp.realpath(full);
            if (real === '/') continue;
            const st = await fsp.stat(full);
            if (st.isDirectory()) {
              roots.push({ name: entry.name, rootPath: full });
            }
          } catch (_) {}
        }
      } catch (_) {}
    } else if (platform === 'linux') {
      // OpenShift runs pods with an arbitrary UID not present in /etc/passwd,
      // which causes os.userInfo() to throw ERR_SYSTEM_ERROR if unguarded.
      let user = process.env.USER || '';
      try {
        user = os.userInfo().username || user;
      } catch (_) {
        // Safely fall back when running under an arbitrary container UID
      }
      const candidateParents = [
        ...(user ? [`/media/${user}`, `/run/media/${user}`] : []),
        '/media',
        '/mnt',
        '/share/external', // QNAP USB / SD Card Reader mount directory
      ];
      const seen = new Set();
      for (const parent of candidateParents) {
        try {
          const entries = await fsp.readdir(parent, { withFileTypes: true });
          for (const entry of entries) {
            if (entry.name.startsWith('.') || entry.name === user) continue;
            const full = path.join(parent, entry.name);
            if (seen.has(full)) continue;
            try {
              const st = await fsp.stat(full);
              if (st.isDirectory()) {
                seen.add(full);
                roots.push({ name: entry.name, rootPath: full });
              }
            } catch (_) {}
          }
        } catch (_) {}
      }
    } else if (platform === 'win32') {
      // Check D:\ through Z:\ (skipping C:\ system drive)
      const letters = 'DEFGHIJKLMNOPQRSTUVWXYZ'.split('');
      await Promise.all(
        letters.map(async (letter) => {
          const driveRoot = `${letter}:\\`;
          try {
            await fsp.access(driveRoot, fs.constants.R_OK);
            // Check if typical camera folders or video files exist on the drive
            const entries = await fsp.readdir(driveRoot);
            const hasCameraFolder = entries.some((e) =>
              ['DCIM', 'PRIVATE', 'MP_ROOT', 'AVCHD', 'MISC'].includes(e.toUpperCase())
            );
            const hasRootVideo = entries.some((e) => VIDEO_EXTENSIONS.has(getExtension(e)));
            if (hasCameraFolder || hasRootVideo) {
              roots.push({ name: `Drive ${letter}:`, rootPath: driveRoot });
            }
          } catch (_) {}
        })
      );
    }

    return roots;
  }

  async pollOnce() {
    if (this.scanning) return;
    this.scanning = true;
    try {
      const currentRoots = await this.discoverMountRoots();
      const currentPathSet = new Set(currentRoots.map((r) => r.rootPath));

      // Detect newly inserted SD cards / removable volumes
      for (const root of currentRoots) {
        if (!this.knownMounts.has(root.rootPath)) {
          const volumeId = uid('vol');
          const files = await scanDirectoryForVideos(root.rootPath, volumeId);
          // Only auto-register volumes that contain video files or camera DCIM folders
          let hasDcim = false;
          try {
            const top = await fsp.readdir(root.rootPath);
            hasDcim = top.some((n) => ['DCIM', 'PRIVATE', 'AVCHD'].includes(n.toUpperCase()));
          } catch (_) {}

          if (files.length > 0 || hasDcim || config.customWatchDir === root.rootPath) {
            this.knownMounts.set(root.rootPath, volumeId);
            registerVolume({
              id: volumeId,
              name: root.name,
              rootPath: root.rootPath,
              source: 'auto',
              detectedAt: Date.now(),
              files,
            });
            logActivity(
              'system',
              `SD Card Inserted: ${root.name}`,
              `Auto-detected ${files.length} video file(s) at ${root.rootPath}`,
              'success'
            );
          }
        }
      }

      // Detect removed / ejected SD cards
      for (const [mountPath, volumeId] of Array.from(this.knownMounts.entries())) {
        if (!currentPathSet.has(mountPath)) {
          this.knownMounts.delete(mountPath);
          const vol = state.volumes.get(volumeId);
          removeVolume(volumeId);
          if (vol) {
            logActivity('system', `SD Card Removed: ${vol.name}`, `Unmounted ${mountPath}`, 'warning');
          }
        }
      }
    } catch (err) {
      console.error('[SDCardWatcher Error]', err.message);
    } finally {
      this.scanning = false;
    }
  }

  start() {
    this.pollOnce();
    this.timer = setInterval(() => this.pollOnce(), this.intervalMs);
  }

  stop() {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
  }
}

function registerVolume(volume) {
  state.volumes.set(volume.id, volume);
  for (const f of volume.files) {
    state.filesById.set(f.id, f);
  }
  state.activeVolumeId = volume.id;
  broadcastSSE('volumes', serializeVolumes());
}

function removeVolume(volumeId) {
  const vol = state.volumes.get(volumeId);
  if (!vol) return;
  for (const f of vol.files) {
    state.filesById.delete(f.id);
  }
  state.volumes.delete(volumeId);
  if (state.activeVolumeId === volumeId) {
    const remaining = Array.from(state.volumes.keys());
    state.activeVolumeId = remaining.length ? remaining[remaining.length - 1] : null;
  }
  broadcastSSE('volumes', serializeVolumes());
}

async function mountManualDirectory(dirPath) {
  const resolved = path.resolve(String(dirPath || '').trim());
  const st = await fsp.stat(resolved);
  if (!st.isDirectory()) {
    throw new Error(`Path is not a directory: ${resolved}`);
  }
  // If already mounted, refresh it
  for (const vol of state.volumes.values()) {
    if (vol.rootPath === resolved) {
      removeVolume(vol.id);
      break;
    }
  }
  const volumeId = uid('vol');
  const files = await scanDirectoryForVideos(resolved, volumeId);
  const volName = path.basename(resolved) || resolved;
  registerVolume({
    id: volumeId,
    name: volName,
    rootPath: resolved,
    source: 'manual',
    detectedAt: Date.now(),
    files,
  });
  logActivity(
    'system',
    `Mounted Folder: ${volName}`,
    `Found ${files.length} video file(s) in ${resolved}`,
    'success'
  );
  return state.volumes.get(volumeId);
}

function mountSimulatedSDCard() {
  // Remove any previous simulated SD card first
  for (const vol of state.volumes.values()) {
    if (vol.source === 'simulated') {
      removeVolume(vol.id);
    }
  }
  const volumeId = uid('vol_sim');
  const now = Date.now();
  const sampleClips = [
    {
      name: 'DJI_0412_4K60.MP4',
      relativePath: 'DCIM/100MEDIA/DJI_0412_4K60.MP4',
      ext: 'MP4',
      size: Math.round(1.42 * 1024 * 1024 * 1024),
      durationSec: 134,
      resolution: '3840x2160 60fps',
      cameraTag: 'MAVIC 3 PRO',
      lastModified: now - 35 * 60 * 1000,
    },
    {
      name: 'FX3_C0019.MOV',
      relativePath: 'PRIVATE/M4ROOT/CLIP/FX3_C0019.MOV',
      ext: 'MOV',
      size: Math.round(2.86 * 1024 * 1024 * 1024),
      durationSec: 288,
      resolution: '3840x2160 24fps',
      cameraTag: 'SONY FX3',
      lastModified: now - 80 * 60 * 1000,
    },
    {
      name: 'GOPR2108.MP4',
      relativePath: 'DCIM/101GOPRO/GOPR2108.MP4',
      ext: 'MP4',
      size: Math.round(684 * 1024 * 1024),
      durationSec: 92,
      resolution: '2704x1520 120fps',
      cameraTag: 'HERO13 BLK',
      lastModified: now - 140 * 60 * 1000,
    },
    {
      name: 'B_CAM_INTERVIEW.MOV',
      relativePath: 'DCIM/B_CAM/B_CAM_INTERVIEW.MOV',
      ext: 'MOV',
      size: Math.round(1.94 * 1024 * 1024 * 1024),
      durationSec: 725,
      resolution: '1920x1080 30fps',
      cameraTag: 'CANON C70',
      lastModified: now - 210 * 60 * 1000,
    },
    {
      name: 'TIMELAPSE_SUNSET.MP4',
      relativePath: 'DCIM/102TIMELAPSE/TIMELAPSE_SUNSET.MP4',
      ext: 'MP4',
      size: Math.round(412 * 1024 * 1024),
      durationSec: 45,
      resolution: '3840x2160 30fps',
      cameraTag: 'A7S III',
      lastModified: now - 310 * 60 * 1000,
    },
    {
      name: 'DRONE_COASTLINE.MKV',
      relativePath: 'DCIM/100MEDIA/DRONE_COASTLINE.MKV',
      ext: 'MKV',
      size: Math.round(2.18 * 1024 * 1024 * 1024),
      durationSec: 201,
      resolution: '3840x2160 60fps',
      cameraTag: 'INSPIRE 3',
      lastModified: now - 420 * 60 * 1000,
    },
  ].map((clip) => ({
    id: uid('sim'),
    volumeId,
    ...clip,
    fullPath: null,
    isSimulated: true,
    uploadedStatus: null,
  }));

  registerVolume({
    id: volumeId,
    name: 'SONY_SDXC_256GB (Demo)',
    rootPath: '/Volumes/SONY_SDXC_256GB',
    source: 'simulated',
    detectedAt: now,
    files: sampleClips,
  });

  logActivity(
    'system',
    'Simulated SD Card Inserted',
    'Mounted SONY_SDXC_256GB (Demo) with 6 camera/drone video clips.',
    'info'
  );
  return state.volumes.get(volumeId);
}

// ============================================================================
// 5. ZERO-DEPENDENCY SMTP EMAIL CLIENT (net + tls, STARTTLS & SMTPS)
// ============================================================================

function sendSmtpEmail({ host, port, secure, user, pass, from, toList, subject, textBody, htmlBody }) {
  return new Promise((resolve, reject) => {
    const boundary = `----QNAPIngest_${crypto.randomBytes(8).toString('hex')}`;
    const recipients = toList.filter(Boolean);
    if (!recipients.length) return reject(new Error('No email recipients provided.'));

    const extractAddr = (addr) => {
      const m = String(addr).match(/<([^>]+)>/);
      return m ? m[1].trim() : String(addr).trim();
    };

    const fromAddr = extractAddr(from);
    const mimeMessage = [
      `From: ${from}`,
      `To: ${recipients.join(', ')}`,
      `Subject: ${subject}`,
      `Date: ${new Date().toUTCString()}`,
      `Message-ID: <${uid('msg')}@qnap-ingest.local>`,
      'MIME-Version: 1.0',
      `Content-Type: multipart/alternative; boundary="${boundary}"`,
      '',
      `--${boundary}`,
      'Content-Type: text/plain; charset="utf-8"',
      'Content-Transfer-Encoding: 7bit',
      '',
      textBody,
      '',
      `--${boundary}`,
      'Content-Type: text/html; charset="utf-8"',
      'Content-Transfer-Encoding: 7bit',
      '',
      htmlBody,
      '',
      `--${boundary}--`,
      '',
    ]
      .join('\r\n')
      .replace(/^\./gm, '..'); // Dot-stuffing per RFC 5321

    let socket = null;
    let buffer = '';
    let pendingRead = null;
    let settled = false;

    const fail = (err) => {
      if (settled) return;
      settled = true;
      try { if (socket) socket.destroy(); } catch (_) {}
      reject(err);
    };

    const succeed = (info) => {
      if (settled) return;
      settled = true;
      try { if (socket) socket.end(); } catch (_) {}
      resolve(info);
    };

    const attachSocketHandlers = (sock) => {
      sock.setEncoding('utf8');
      sock.setTimeout(15000, () => fail(new Error('SMTP connection timed out.')));
      sock.on('error', fail);
      sock.on('data', (chunk) => {
        buffer += chunk;
        processBuffer();
      });
    };

    const processBuffer = () => {
      if (!pendingRead) return;
      const lines = buffer.split('\r\n');
      // Last element is incomplete unless buffer ended with \r\n
      let completeCount = 0;
      let code = 0;
      for (let i = 0; i < lines.length - 1; i++) {
        const line = lines[i];
        completeCount++;
        if (/^\d{3} /.test(line)) {
          code = Number(line.slice(0, 3));
          const fullReply = lines.slice(0, completeCount).join('\n');
          buffer = lines.slice(completeCount).join('\r\n');
          const cb = pendingRead;
          pendingRead = null;
          cb({ code, reply: fullReply });
          return;
        }
      }
    };

    const readResponse = () =>
      new Promise((res) => {
        pendingRead = res;
        processBuffer();
      });

    const sendCommand = async (cmd, expectedCodes) => {
      if (cmd !== null) socket.write(`${cmd}\r\n`);
      const resp = await readResponse();
      if (!expectedCodes.includes(resp.code)) {
        throw new Error(`SMTP error (${resp.code}): ${resp.reply}`);
      }
      return resp;
    };

    const runSmtpSession = async () => {
      try {
        await sendCommand(null, [220]);
        let ehlo = await sendCommand(`EHLO ${os.hostname() || 'qnap-ingest.local'}`, [250]);

        // Upgrade to TLS via STARTTLS when not already secure
        if (!secure && /STARTTLS/i.test(ehlo.reply)) {
          await sendCommand('STARTTLS', [220]);
          const upgraded = await new Promise((res, rej) => {
            const tlsSock = tls.connect(
              { socket, servername: host, rejectUnauthorized: false },
              () => res(tlsSock)
            );
            tlsSock.once('error', rej);
          });
          socket = upgraded;
          buffer = '';
          attachSocketHandlers(socket);
          ehlo = await sendCommand(`EHLO ${os.hostname() || 'qnap-ingest.local'}`, [250]);
        }

        // Authenticate if credentials are supplied
        if (user && pass) {
          if (/AUTH[^\n]*PLAIN/i.test(ehlo.reply)) {
            const authToken = Buffer.from(`\u0000${user}\u0000${pass}`, 'utf8').toString('base64');
            await sendCommand(`AUTH PLAIN ${authToken}`, [235]);
          } else {
            await sendCommand('AUTH LOGIN', [334]);
            await sendCommand(Buffer.from(user, 'utf8').toString('base64'), [334]);
            await sendCommand(Buffer.from(pass, 'utf8').toString('base64'), [235]);
          }
        }

        await sendCommand(`MAIL FROM:<${fromAddr}>`, [250]);
        for (const rcpt of recipients) {
          await sendCommand(`RCPT TO:<${extractAddr(rcpt)}>`, [250, 251]);
        }
        await sendCommand('DATA', [354]);
        socket.write(`${mimeMessage}\r\n.\r\n`);
        const dataResp = await readResponse();
        if (dataResp.code !== 250) {
          throw new Error(`SMTP DATA rejected (${dataResp.code}): ${dataResp.reply}`);
        }
        await sendCommand('QUIT', [221, 250]);
        succeed({ accepted: recipients, response: dataResp.reply });
      } catch (err) {
        fail(err);
      }
    };

    if (secure) {
      socket = tls.connect({ host, port, servername: host, rejectUnauthorized: false }, () => {
        runSmtpSession();
      });
    } else {
      socket = net.connect({ host, port }, () => {
        runSmtpSession();
      });
    }
    attachSocketHandlers(socket);
  });
}

async function dispatchEmailNotification(uploadedJobs, destinationPath, volumeName, isTest = false) {
  const recipients = String(config.emailRecipients || '')
    .split(',')
    .map((s) => s.trim())
    .filter(Boolean);

  if (!recipients.length) {
    throw new Error('No notification recipients configured.');
  }

  const totalSize = uploadedJobs.reduce((sum, j) => sum + (j.size || 0), 0);
  const folderShort = destinationPath.split(/[\\/]/).filter(Boolean).pop() || destinationPath;
  const firstFilename = uploadedJobs[0] ? uploadedJobs[0].name : 'test_clip.mp4';

  const subject = isTest
    ? '[QNAP Ingest] Test SMTP Email Notification'
    : (config.emailSubjectTemplate || '[QNAP Ingest] {count} new video(s) uploaded to {folder}')
        .replace(/\{count\}/g, String(uploadedJobs.length))
        .replace(/\{folder\}/g, folderShort)
        .replace(/\{volume\}/g, volumeName)
        .replace(/\{filename\}/g, firstFilename);

  const fileStationUrl = buildFileStationUrl(destinationPath);

  const textLines = [
    'SD-to-QNAP Media Ingest Notification',
    '====================================',
    `Volume: ${volumeName}`,
    `QNAP Destination: ${destinationPath}`,
    config.includeFileStation ? `QNAP File Station: ${fileStationUrl}` : '',
    `Files Uploaded: ${uploadedJobs.length} (${formatBytes(totalSize)})`,
    '',
    ...uploadedJobs.map(
      (f) =>
        `- ${f.name} (${formatBytes(f.size)})${config.includeSha256 && f.sha256 ? ` | SHA-256: ${f.sha256}` : ''}`
    ),
  ].filter(Boolean);

  const tableRowsHtml = uploadedJobs
    .map(
      (f) => `
      <tr>
        <td style="padding:8px 10px;border-bottom:1px solid #334155;color:#f8fafc;font-weight:600;">${escapeHtml(f.name)}</td>
        <td style="padding:8px 10px;border-bottom:1px solid #334155;color:#38bdf8;font-family:monospace;">${escapeHtml(formatBytes(f.size))}</td>
        ${
          config.includeSha256
            ? `<td style="padding:8px 10px;border-bottom:1px solid #334155;color:#34d399;font-family:monospace;font-size:11px;">${escapeHtml((f.sha256 || '').slice(0, 16))}...</td>`
            : ''
        }
      </tr>`
    )
    .join('');

  const htmlBody = `
  <div style="font-family:Inter,Segoe UI,Arial,sans-serif;background:#0f172a;color:#e2e8f0;padding:24px;border-radius:12px;max-width:680px;">
    <h2 style="margin:0 0 8px 0;color:#38bdf8;">New Video Media Uploaded to QNAP NAS</h2>
    <p style="margin:0 0 16px 0;font-size:14px;color:#cbd5e1;">
      <strong>${uploadedJobs.length}</strong> video file(s) totaling <strong>${escapeHtml(formatBytes(totalSize))}</strong>
      have been uploaded from <code>${escapeHtml(volumeName)}</code>.
    </p>
    <div style="background:#1e293b;padding:12px 16px;border-radius:8px;margin-bottom:16px;font-size:13px;">
      <div><strong>QNAP Path:</strong> <code style="color:#34d399;">${escapeHtml(destinationPath)}</code></div>
      ${
        config.includeFileStation
          ? `<div style="margin-top:6px;"><a href="${escapeHtml(fileStationUrl)}" style="color:#38bdf8;">Open Folder in QNAP File Station &rarr;</a></div>`
          : ''
      }
    </div>
    <table style="width:100%;border-collapse:collapse;background:#0b1220;border-radius:8px;overflow:hidden;font-size:13px;">
      <thead>
        <tr style="background:#1e293b;color:#94a3b8;text-align:left;">
          <th style="padding:8px 10px;">Filename</th>
          <th style="padding:8px 10px;">Size</th>
          ${config.includeSha256 ? '<th style="padding:8px 10px;">SHA-256</th>' : ''}
        </tr>
      </thead>
      <tbody>${tableRowsHtml}</tbody>
    </table>
    <p style="margin:16px 0 0 0;font-size:11px;color:#64748b;">Sent by SD-to-QNAP Node.js Media Ingest Utility</p>
  </div>`;

  let deliveryStatus = 'Dry-Run Preview (Configure SMTP Host to deliver live)';

  if (config.smtpHost && config.smtpHost.trim()) {
    try {
      await sendSmtpEmail({
        host: config.smtpHost.trim(),
        port: Number(config.smtpPort || 587),
        secure: Boolean(config.smtpSecure),
        user: config.smtpUser,
        pass: config.smtpPass,
        from: config.smtpFrom || 'qnap-ingest@studio-nas.local',
        toList: recipients,
        subject,
        textBody: textLines.join('\n'),
        htmlBody,
      });
      deliveryStatus = `Delivered via SMTP (${config.smtpHost}:${config.smtpPort})`;
    } catch (err) {
      deliveryStatus = `SMTP Error: ${err.message} (Preview logged)`;
      logActivity('email', `SMTP Delivery Failed: ${subject}`, err.message, 'error');
    }
  }

  const emailRecord = {
    id: uid('email'),
    timestamp: Date.now(),
    from: config.smtpFrom || 'qnap-ingest@studio-nas.local',
    to: recipients,
    subject,
    destinationPath,
    fileStationUrl,
    includeFileStation: config.includeFileStation,
    includeSha256: config.includeSha256,
    volumeName,
    totalSize,
    deliveryStatus,
    files: uploadedJobs.map((j) => ({
      name: j.name,
      size: j.size,
      sha256: j.sha256 || '',
    })),
  };

  state.sentEmails.unshift(emailRecord);
  if (state.sentEmails.length > 100) state.sentEmails.length = 100;

  logActivity(
    'email',
    `Email Dispatched: ${subject}`,
    `To: ${recipients.join(', ')} • ${deliveryStatus}`,
    deliveryStatus.startsWith('SMTP Error') ? 'warning' : 'success',
    { emailId: emailRecord.id }
  );

  return emailRecord;
}

// ============================================================================
// 6. QNAP TRANSFER ENGINE (MOUNTED SHARE, WEBDAV PUT, & SIMULATION)
// ============================================================================

function makeWebdavRequest(method, targetUrl, headers = {}) {
  return new Promise((resolve, reject) => {
    const parsed = new URL(targetUrl);
    const transport = parsed.protocol === 'https:' ? https : http;
    const req = transport.request(
      {
        method,
        hostname: parsed.hostname,
        port: parsed.port || (parsed.protocol === 'https:' ? 443 : 80),
        path: parsed.pathname + parsed.search,
        headers,
        rejectUnauthorized: config.webdavRejectUnauthorized,
      },
      (res) => {
        res.resume();
        res.on('end', () => resolve({ statusCode: res.statusCode }));
      }
    );
    req.on('error', reject);
    req.end();
  });
}

async function ensureWebdavFolders(baseUrl, authHeader) {
  const parsed = new URL(baseUrl);
  const parts = parsed.pathname.split('/').filter(Boolean);
  let builtPath = '';
  for (const seg of parts) {
    builtPath += `/${seg}`;
    const mkUrl = `${parsed.protocol}//${parsed.host}${builtPath}`;
    const res = await makeWebdavRequest('MKCOL', mkUrl, authHeader ? { Authorization: authHeader } : {});
    // 201 Created, 405 Already Exists, 301/302/409 parent exists
    if (![200, 201, 204, 301, 302, 405, 409].includes(res.statusCode)) {
      throw new Error(`WebDAV MKCOL failed (${res.statusCode}) on ${builtPath}`);
    }
  }
}

function runMountedShareTransfer(job) {
  return new Promise(async (resolve) => {
    if (!job.fullPath) {
      job.status = 'failed';
      job.errorMessage = 'Simulated demo clip has no real source file on disk. Use Simulation Mode or mount a real SD folder.';
      broadcastSSE('queue', serializeQueue());
      return resolve();
    }

    job.status = 'uploading';
    job.startedAt = Date.now();
    job.errorMessage = '';
    broadcastSSE('queue', serializeQueue());

    let readStream = null;
    let writeStream = null;
    const targetDir = job.destinationPath;
    const finalPath = path.join(targetDir, sanitizeFilename(job.name));
    const partPath = `${finalPath}.part`;

    try {
      await fsp.mkdir(targetDir, { recursive: true });
    } catch (err) {
      job.status = 'failed';
      job.errorMessage = `Cannot create QNAP directory "${targetDir}": ${err.message}`;
      logActivity('transfer', `Upload Failed: ${job.name}`, job.errorMessage, 'error');
      broadcastSSE('queue', serializeQueue());
      return resolve();
    }

    const hash = crypto.createHash('sha256');
    let loaded = 0;
    let lastEmit = Date.now();
    let lastLoaded = 0;
    let aborted = false;

    readStream = fs.createReadStream(job.fullPath, { highWaterMark: 1024 * 1024 });
    writeStream = fs.createWriteStream(partPath);

    job.abortHandle = () => {
      aborted = true;
      job.status = 'cancelled';
      job.speedBps = 0;
      if (readStream) readStream.destroy();
      if (writeStream) writeStream.destroy();
      fsp.unlink(partPath).catch(() => {});
      logActivity('transfer', `Cancelled: ${job.name}`, 'Transfer aborted by user.', 'warning');
      broadcastSSE('queue', serializeQueue());
      resolve();
    };

    readStream.on('data', (chunk) => {
      hash.update(chunk);
      loaded += chunk.length;
      const now = Date.now();
      if (now - lastEmit >= 160) {
        const dt = Math.max(0.05, (now - lastEmit) / 1000);
        job.speedBps = (loaded - lastLoaded) / dt;
        job.loadedBytes = loaded;
        job.progress = job.size > 0 ? Math.min(99, Math.round((loaded / job.size) * 100)) : 50;
        lastEmit = now;
        lastLoaded = loaded;
        broadcastSSE('queue', serializeQueue());
      }
    });

    const handleErr = (err) => {
      if (aborted) return;
      aborted = true;
      try { readStream.destroy(); } catch (_) {}
      try { writeStream.destroy(); } catch (_) {}
      fsp.unlink(partPath).catch(() => {});
      job.status = 'failed';
      job.speedBps = 0;
      job.errorMessage = err.message || 'I/O stream error during QNAP write.';
      logActivity('transfer', `Upload Failed: ${job.name}`, job.errorMessage, 'error');
      broadcastSSE('queue', serializeQueue());
      resolve();
    };

    readStream.on('error', handleErr);
    writeStream.on('error', handleErr);

    writeStream.on('finish', async () => {
      if (aborted) return;
      try {
        await fsp.rename(partPath, finalPath);
        job.sha256 = hash.digest('hex');
        job.status = 'uploaded';
        job.progress = 100;
        job.loadedBytes = job.size;
        job.speedBps = 0;
        job.completedAt = Date.now();
        const fileRef = state.filesById.get(job.fileId);
        if (fileRef) fileRef.uploadedStatus = 'uploaded';
        logActivity(
          'transfer',
          `Uploaded ${job.name}`,
          `Saved ${formatBytes(job.size)} to ${finalPath} (SHA-256: ${job.sha256.slice(0, 12)}...)`,
          'success'
        );
        broadcastSSE('volumes', serializeVolumes());
        broadcastSSE('queue', serializeQueue());
        resolve();
      } catch (err) {
        handleErr(err);
      }
    });

    readStream.pipe(writeStream);
  });
}

function runWebdavTransfer(job) {
  return new Promise(async (resolve) => {
    if (!job.fullPath) {
      job.status = 'failed';
      job.errorMessage = 'Simulated demo clip has no real source file on disk. Use Simulation Mode or mount a real SD folder.';
      broadcastSSE('queue', serializeQueue());
      return resolve();
    }

    job.status = 'uploading';
    job.startedAt = Date.now();
    job.errorMessage = '';
    broadcastSSE('queue', serializeQueue());

    const authHeader =
      config.webdavUser || config.webdavPass
        ? `Basic ${Buffer.from(`${config.webdavUser}:${config.webdavPass}`, 'utf8').toString('base64')}`
        : '';

    try {
      await ensureWebdavFolders(job.destinationPath, authHeader);
    } catch (err) {
      job.status = 'failed';
      job.errorMessage = err.message;
      logActivity('transfer', `WebDAV Prep Failed: ${job.name}`, err.message, 'error');
      broadcastSSE('queue', serializeQueue());
      return resolve();
    }

    const remoteFileUrl = `${job.destinationPath.replace(/\/+$/, '')}/${encodeURIComponent(sanitizeFilename(job.name))}`;
    const parsed = new URL(remoteFileUrl);
    const transport = parsed.protocol === 'https:' ? https : http;
    const hash = crypto.createHash('sha256');
    const readStream = fs.createReadStream(job.fullPath, { highWaterMark: 512 * 1024 });

    let loaded = 0;
    let lastEmit = Date.now();
    let lastLoaded = 0;
    let aborted = false;

    const headers = {
      'Content-Length': job.size,
      'Content-Type': MIME_TYPES[job.ext.toLowerCase()] || 'application/octet-stream',
    };
    if (authHeader) headers.Authorization = authHeader;

    const req = transport.request(
      {
        method: 'PUT',
        hostname: parsed.hostname,
        port: parsed.port || (parsed.protocol === 'https:' ? 443 : 80),
        path: parsed.pathname + parsed.search,
        headers,
        rejectUnauthorized: config.webdavRejectUnauthorized,
      },
      (res) => {
        res.resume();
        res.on('end', () => {
          if (aborted) return;
          if (res.statusCode >= 200 && res.statusCode < 300) {
            job.sha256 = hash.digest('hex');
            job.status = 'uploaded';
            job.progress = 100;
            job.loadedBytes = job.size;
            job.speedBps = 0;
            job.completedAt = Date.now();
            const fileRef = state.filesById.get(job.fileId);
            if (fileRef) fileRef.uploadedStatus = 'uploaded';
            logActivity(
              'transfer',
              `Uploaded ${job.name} via QNAP WebDAV`,
              `HTTP ${res.statusCode} → ${remoteFileUrl}`,
              'success'
            );
            broadcastSSE('volumes', serializeVolumes());
          } else {
            job.status = 'failed';
            job.speedBps = 0;
            job.errorMessage = `QNAP WebDAV returned HTTP ${res.statusCode}`;
            logActivity('transfer', `WebDAV Failed: ${job.name}`, job.errorMessage, 'error');
          }
          broadcastSSE('queue', serializeQueue());
          resolve();
        });
      }
    );

    job.abortHandle = () => {
      aborted = true;
      job.status = 'cancelled';
      job.speedBps = 0;
      readStream.destroy();
      req.destroy();
      logActivity('transfer', `Cancelled: ${job.name}`, 'WebDAV upload aborted.', 'warning');
      broadcastSSE('queue', serializeQueue());
      resolve();
    };

    const handleErr = (err) => {
      if (aborted) return;
      aborted = true;
      readStream.destroy();
      job.status = 'failed';
      job.speedBps = 0;
      job.errorMessage = `WebDAV error: ${err.message}`;
      logActivity('transfer', `WebDAV Failed: ${job.name}`, job.errorMessage, 'error');
      broadcastSSE('queue', serializeQueue());
      resolve();
    };

    req.on('error', handleErr);
    readStream.on('error', handleErr);

    readStream.on('data', (chunk) => {
      hash.update(chunk);
      loaded += chunk.length;
      const now = Date.now();
      if (now - lastEmit >= 160) {
        const dt = Math.max(0.05, (now - lastEmit) / 1000);
        job.speedBps = (loaded - lastLoaded) / dt;
        job.loadedBytes = loaded;
        job.progress = job.size > 0 ? Math.min(99, Math.round((loaded / job.size) * 100)) : 50;
        lastEmit = now;
        lastLoaded = loaded;
        broadcastSSE('queue', serializeQueue());
      }
    });

    readStream.pipe(req);
  });
}

function runSimulatedTransfer(job) {
  return new Promise((resolve) => {
    job.status = 'uploading';
    job.startedAt = Date.now();
    job.errorMessage = '';
    broadcastSSE('queue', serializeQueue());

    const durationMs = Math.min(4800, Math.max(1800, 1400 + (job.size / (1024 * 1024 * 1024)) * 1100));
    const tickMs = 110;
    const totalTicks = Math.max(12, Math.round(durationMs / tickMs));
    let tick = 0;

    const interval = setInterval(() => {
      if (job.status === 'cancelled') {
        clearInterval(interval);
        return resolve();
      }
      tick++;
      const ratio = Math.min(1, tick / totalTicks);
      job.progress = Math.round(ratio * 100);
      job.loadedBytes = Math.round(job.size * ratio);
      job.speedBps = (112 + Math.sin(tick * 0.7) * 26 + Math.random() * 14) * 1024 * 1024;

      if (tick >= totalTicks) {
        clearInterval(interval);
        job.status = 'uploaded';
        job.progress = 100;
        job.loadedBytes = job.size;
        job.speedBps = 0;
        job.completedAt = Date.now();
        job.sha256 = crypto
          .createHash('sha256')
          .update(`${job.name}:${job.size}:${job.destinationPath}`)
          .digest('hex');
        const fileRef = state.filesById.get(job.fileId);
        if (fileRef) fileRef.uploadedStatus = 'uploaded';
        logActivity(
          'transfer',
          `Uploaded ${job.name} (Simulation)`,
          `Simulated ${formatBytes(job.size)} → ${job.destinationPath}`,
          'success'
        );
        broadcastSSE('volumes', serializeVolumes());
        broadcastSSE('queue', serializeQueue());
        resolve();
      } else {
        broadcastSSE('queue', serializeQueue());
      }
    }, tickMs);

    job.abortHandle = () => {
      clearInterval(interval);
      job.status = 'cancelled';
      job.speedBps = 0;
      logActivity('transfer', `Cancelled: ${job.name}`, 'Simulated transfer aborted.', 'warning');
      broadcastSSE('queue', serializeQueue());
      resolve();
    };
  });
}

async function processQueueLoop() {
  if (state.isUploading) return;
  state.isUploading = true;

  try {
    while (true) {
      const nextJob = state.queue.find((j) => j.status === 'queued');
      if (!nextJob) break;

      if (nextJob.destMode === 'share') {
        await runMountedShareTransfer(nextJob);
      } else if (nextJob.destMode === 'webdav') {
        await runWebdavTransfer(nextJob);
      } else {
        await runSimulatedTransfer(nextJob);
      }

      // Per-video email dispatch
      if (nextJob.status === 'uploaded' && config.emailEnabled && config.emailFrequency === 'per-video' && !nextJob.emailSent) {
        nextJob.emailSent = true;
        await dispatchEmailNotification([nextJob], nextJob.destinationPath, nextJob.volumeName).catch((err) => {
          logActivity('email', 'Email Dispatch Error', err.message, 'error');
        });
      }

      // Batch summary email dispatch once all jobs in the batch finish
      const batchJobs = state.queue.filter((j) => j.batchId === nextJob.batchId);
      const stillPending = batchJobs.some((j) => j.status === 'queued' || j.status === 'uploading');
      if (!stillPending && config.emailEnabled && config.emailFrequency === 'batch') {
        const unsentDone = batchJobs.filter((j) => j.status === 'uploaded' && !j.emailSent);
        if (unsentDone.length > 0) {
          unsentDone.forEach((j) => { j.emailSent = true; });
          await dispatchEmailNotification(unsentDone, nextJob.destinationPath, nextJob.volumeName).catch((err) => {
            logActivity('email', 'Email Dispatch Error', err.message, 'error');
          });
        }
      }
    }
  } finally {
    state.isUploading = false;
    broadcastSSE('queue', serializeQueue());
  }
}

// Stream raw video bytes uploaded directly from a user's browser (ideal for OpenShift / remote clients)
async function handleBrowserStreamUpload(req, res, parsedUrl) {
  // Pause immediately so no request bytes are missed while preparing target directories
  req.pause();

  const rawFilename = parsedUrl.searchParams.get('filename') || 'video.mp4';
  const safeName = sanitizeFilename(rawFilename);
  const relativePath = parsedUrl.searchParams.get('relativePath') || safeName;
  const volumeName = parsedUrl.searchParams.get('volumeName') || 'BROWSER_SD_CARD';
  const batchId = parsedUrl.searchParams.get('batchId') || uid('bbatch');
  const jobId = parsedUrl.searchParams.get('jobId') || uid('bjob');
  const expectedSize = Number(req.headers['content-length']) || Number(parsedUrl.searchParams.get('size')) || 0;
  const destPath = resolveDestinationPath();

  const existingIdx = state.queue.findIndex((j) => j.jobId === jobId);
  if (existingIdx !== -1) state.queue.splice(existingIdx, 1);

  const job = {
    jobId,
    batchId,
    fileId: jobId,
    name: safeName,
    relativePath,
    fullPath: null,
    ext: (getExtension(safeName) || 'MP4').toUpperCase(),
    size: expectedSize,
    volumeName,
    destinationPath: destPath,
    destMode: config.destMode,
    status: 'uploading',
    progress: 0,
    loadedBytes: 0,
    speedBps: 0,
    sha256: '',
    errorMessage: '',
    startedAt: Date.now(),
    completedAt: null,
    abortHandle: null,
    emailSent: false,
  };

  state.queue.unshift(job);
  broadcastSSE('queue', serializeQueue());

  const hash = crypto.createHash('sha256');
  let loaded = 0;
  let lastEmit = Date.now();
  let lastLoaded = 0;
  let finished = false;
  let aborted = false;

  const updateProgress = (chunkLen) => {
    loaded += chunkLen;
    const now = Date.now();
    if (now - lastEmit >= 160) {
      const dt = Math.max(0.05, (now - lastEmit) / 1000);
      job.speedBps = (loaded - lastLoaded) / dt;
      job.loadedBytes = loaded;
      job.size = Math.max(job.size, loaded);
      job.progress = job.size > 0 ? Math.min(99, Math.round((loaded / job.size) * 100)) : 50;
      lastEmit = now;
      lastLoaded = loaded;
      broadcastSSE('queue', serializeQueue());
    }
  };

  const finalizeSuccess = async (logDetail) => {
    if (finished || aborted) return;
    finished = true;
    job.sha256 = hash.digest('hex');
    job.status = 'uploaded';
    job.progress = 100;
    job.size = Math.max(job.size, loaded);
    job.loadedBytes = job.size;
    job.speedBps = 0;
    job.completedAt = Date.now();

    logActivity('transfer', `Uploaded ${job.name} (Browser)`, logDetail, 'success');
    broadcastSSE('queue', serializeQueue());

    if (config.emailEnabled && config.emailFrequency === 'per-video' && !job.emailSent) {
      job.emailSent = true;
      await dispatchEmailNotification([job], job.destinationPath, job.volumeName).catch((err) => {
        logActivity('email', 'Email Dispatch Error', err.message, 'error');
      });
    }

    if (!res.writableEnded) {
      sendJson(res, 200, {
        ok: true,
        job: {
          jobId: job.jobId,
          name: job.name,
          size: job.size,
          sha256: job.sha256,
          destinationPath: job.destinationPath,
          status: job.status,
        },
      });
    }
  };

  const finalizeFailure = (statusCode, msg, isCancel = false) => {
    if (finished || aborted) return;
    aborted = true;
    job.status = isCancel ? 'cancelled' : 'failed';
    job.speedBps = 0;
    job.errorMessage = isCancel ? '' : msg;
    logActivity(
      'transfer',
      isCancel ? `Cancelled: ${job.name}` : `Browser Upload Failed: ${job.name}`,
      isCancel ? 'Browser upload aborted by client.' : msg,
      isCancel ? 'warning' : 'error'
    );
    broadcastSSE('queue', serializeQueue());
    if (!res.writableEnded) {
      sendJson(res, statusCode, { ok: false, error: msg });
    }
  };

  // Mode A: Mounted QNAP Share / OpenShift PVC / Local Filesystem
  if (config.destMode === 'share') {
    const finalPath = path.join(destPath, safeName);
    const partPath = `${finalPath}.part`;

    try {
      await fsp.mkdir(destPath, { recursive: true });
    } catch (err) {
      req.resume();
      return finalizeFailure(500, `Cannot create QNAP directory "${destPath}": ${err.message}`);
    }

    const writeStream = fs.createWriteStream(partPath);
    const cleanupPart = () => {
      try { writeStream.destroy(); } catch (_) {}
      fsp.unlink(partPath).catch(() => {});
    };

    job.abortHandle = () => {
      cleanupPart();
      finalizeFailure(499, 'Transfer aborted by user.', true);
    };

    req.on('data', (chunk) => {
      hash.update(chunk);
      updateProgress(chunk.length);
    });

    req.on('close', () => {
      if (!req.complete && !finished && !aborted) {
        cleanupPart();
        finalizeFailure(499, 'Client disconnected before upload completed.', true);
      }
    });

    req.on('error', (err) => {
      cleanupPart();
      finalizeFailure(500, `Upload stream error: ${err.message}`);
    });

    writeStream.on('error', (err) => {
      cleanupPart();
      finalizeFailure(500, `QNAP disk write error: ${err.message}`);
    });

    writeStream.on('finish', async () => {
      if (aborted) return;
      try {
        await fsp.rename(partPath, finalPath);
        await finalizeSuccess(`Saved ${formatBytes(loaded)} to ${finalPath} (SHA-256: ${hash.copy ? '' : ''}${job.sha256 ? '' : ''})`);
      } catch (err) {
        cleanupPart();
        finalizeFailure(500, `Failed to finalize file on QNAP share: ${err.message}`);
      }
    });

    req.pipe(writeStream);
    req.resume();
    return;
  }

  // Mode B: QNAP WebDAV Streaming PUT
  if (config.destMode === 'webdav') {
    const authHeader =
      config.webdavUser || config.webdavPass
        ? `Basic ${Buffer.from(`${config.webdavUser}:${config.webdavPass}`, 'utf8').toString('base64')}`
        : '';

    try {
      await ensureWebdavFolders(destPath, authHeader);
    } catch (err) {
      req.resume();
      return finalizeFailure(502, err.message);
    }

    const remoteFileUrl = `${destPath.replace(/\/+$/, '')}/${encodeURIComponent(safeName)}`;
    const parsedRemote = new URL(remoteFileUrl);
    const transport = parsedRemote.protocol === 'https:' ? https : http;

    const headers = {
      'Content-Type': MIME_TYPES[job.ext.toLowerCase()] || 'application/octet-stream',
    };
    if (expectedSize > 0) headers['Content-Length'] = expectedSize;
    if (authHeader) headers.Authorization = authHeader;

    const davReq = transport.request(
      {
        method: 'PUT',
        hostname: parsedRemote.hostname,
        port: parsedRemote.port || (parsedRemote.protocol === 'https:' ? 443 : 80),
        path: parsedRemote.pathname + parsedRemote.search,
        headers,
        rejectUnauthorized: config.webdavRejectUnauthorized,
      },
      (davRes) => {
        davRes.resume();
        davRes.on('end', () => {
          if (aborted) return;
          if (davRes.statusCode >= 200 && davRes.statusCode < 300) {
            finalizeSuccess(`HTTP ${davRes.statusCode} → ${remoteFileUrl} (${formatBytes(loaded)})`);
          } else {
            finalizeFailure(502, `QNAP WebDAV returned HTTP ${davRes.statusCode}`);
          }
        });
      }
    );

    job.abortHandle = () => {
      try { davReq.destroy(); } catch (_) {}
      finalizeFailure(499, 'WebDAV upload cancelled.', true);
    };

    davReq.on('error', (err) => finalizeFailure(502, `QNAP WebDAV error: ${err.message}`));

    req.on('data', (chunk) => {
      hash.update(chunk);
      updateProgress(chunk.length);
    });

    req.on('close', () => {
      if (!req.complete && !finished && !aborted) {
        try { davReq.destroy(); } catch (_) {}
        finalizeFailure(499, 'Browser upload disconnected.', true);
      }
    });

    req.on('error', (err) => {
      try { davReq.destroy(); } catch (_) {}
      finalizeFailure(500, `Upload stream error: ${err.message}`);
    });

    req.pipe(davReq);
    req.resume();
    return;
  }

  // Mode C: Simulation Mode (streams & hashes real browser bytes without writing to disk)
  job.abortHandle = () => {
    try { req.destroy(); } catch (_) {}
    finalizeFailure(499, 'Simulated browser upload cancelled.', true);
  };

  req.on('data', (chunk) => {
    hash.update(chunk);
    updateProgress(chunk.length);
  });

  req.on('close', () => {
    if (!req.complete && !finished && !aborted) {
      finalizeFailure(499, 'Browser upload cancelled.', true);
    }
  });

  req.on('error', (err) => finalizeFailure(500, `Upload stream error: ${err.message}`));

  req.on('end', () => {
    if (aborted) return;
    finalizeSuccess(`Simulated ${formatBytes(loaded)} → ${destPath}`);
  });

  req.resume();
}

// ============================================================================
// 7. EMBEDDED WEB UI (SINGLE-FILE STUDIO FRONTEND)
// ============================================================================

const WEB_UI_HTML = `<!DOCTYPE html>
<html lang="en" class="dark">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>SD-to-QNAP Media Ingest (Node.js)</title>
  <link rel="preconnect" href="https://fonts.googleapis.com" />
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin />
  <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=JetBrains+Mono:wght@400;500;600&display=swap" rel="stylesheet" />
  <script src="https://cdn.tailwindcss.com"></script>
  <script>
    tailwind.config = {
      darkMode: 'class',
      theme: {
        extend: {
          fontFamily: {
            sans: ['Inter', 'system-ui', 'sans-serif'],
            mono: ['JetBrains Mono', 'ui-monospace', 'monospace'],
          }
        }
      }
    };
  </script>
  <style>
    html, body { background-color: #070b14; color: #f1f5f9; overflow-x: hidden; }
    ::-webkit-scrollbar { width: 8px; height: 8px; }
    ::-webkit-scrollbar-track { background: #0f172a; }
    ::-webkit-scrollbar-thumb { background: #334155; border-radius: 9999px; }
    @keyframes pulseRing {
      0% { transform: scale(0.85); opacity: 0.9; }
      75%, 100% { transform: scale(1.75); opacity: 0; }
    }
    .pulse-dot::after {
      content: ''; position: absolute; inset: 0; border-radius: 9999px;
      background: currentColor; animation: pulseRing 1.8s ease-out infinite;
    }
  </style>
</head>
<body class="bg-slate-950 text-slate-100 font-sans antialiased min-h-screen flex flex-col">

  <!-- Hidden Browser File Inputs for Local SD Card Folder & Video Selection -->
  <input id="browserFolderInput" type="file" webkitdirectory directory multiple class="hidden" />
  <input id="browserFilesInput" type="file" multiple accept="video/*,.mp4,.mov,.mkv,.avi,.webm,.mts,.mxf,.m4v" class="hidden" />

  <!-- Top Header -->
  <header class="sticky top-0 z-30 bg-slate-900/95 backdrop-blur border-b border-slate-800 shadow-lg shadow-black/25">
    <div class="max-w-[1600px] mx-auto px-4 sm:px-6 py-3 flex flex-wrap items-center justify-between gap-3">
      <div class="flex items-center gap-3 min-w-0">
        <div class="w-10 h-10 rounded-xl bg-gradient-to-br from-emerald-500 via-cyan-500 to-sky-600 flex items-center justify-center shadow-lg shadow-cyan-500/20 shrink-0">
          <svg class="w-5 h-5 text-white" fill="none" viewBox="0 0 24 24" stroke="currentColor" stroke-width="2">
            <path stroke-linecap="round" stroke-linejoin="round" d="M7 3h7l5 5v11a2 2 0 0 1-2 2H7a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2z" />
            <path stroke-linecap="round" stroke-linejoin="round" d="M9 7v3m3-3v3m3-2v2M9 15h6" />
          </svg>
        </div>
        <div class="min-w-0">
          <div class="flex items-center gap-2">
            <h1 class="text-base sm:text-lg font-bold tracking-tight text-white truncate">SD-to-QNAP Media Ingest</h1>
            <span class="px-2 py-0.5 rounded-md text-[10px] font-mono font-semibold uppercase bg-emerald-500/15 text-emerald-300 border border-emerald-500/30">Node.js</span>
          </div>
          <p class="text-xs text-slate-400 truncate hidden sm:block">Native SD Card Watcher • QNAP Share & WebDAV Streaming • Built-in SMTP</p>
        </div>
      </div>

      <!-- Live Telemetry Status Pill -->
      <div class="flex flex-wrap items-center gap-3 px-3.5 py-2 rounded-xl bg-slate-800/80 border border-slate-700/80 text-xs">
        <div class="flex items-center gap-2">
          <span id="sseDot" class="relative inline-block w-2.5 h-2.5 rounded-full bg-amber-400 text-amber-400"></span>
          <span id="sseStatus" class="font-semibold text-slate-300">Connecting...</span>
        </div>
        <span class="text-slate-600">|</span>
        <div class="font-mono text-[11px] text-slate-300 flex items-center gap-2">
          <span id="headerVolumeLabel" class="text-cyan-300 font-semibold">Waiting for SD Card</span>
          <span class="text-slate-600">•</span>
          <span><strong id="headerFileCount">0</strong> videos</span>
          <span class="text-slate-600">•</span>
          <span id="headerTotalSize" class="text-emerald-300">0 B</span>
        </div>
      </div>
    </div>
  </header>

  <!-- Main Workspace -->
  <main class="flex-1 max-w-[1600px] w-full mx-auto px-4 sm:px-6 py-5 grid grid-cols-1 lg:grid-cols-12 gap-6 items-start">

    <!-- LEFT COLUMN: SD Watcher, Media Browser, Queue, Activity -->
    <section class="lg:col-span-8 flex flex-col gap-5 min-w-0">

      <!-- SD Card Detection & Volume Control Deck -->
      <div class="bg-slate-900 border border-slate-800 rounded-2xl p-4 shadow-xl shadow-black/20 space-y-3">
        <div class="flex flex-wrap items-center justify-between gap-2.5">
          <div class="flex flex-wrap items-center gap-2">
            <button id="btnSelectLocalFolder" type="button" class="inline-flex items-center gap-2 px-3.5 py-2 rounded-xl text-xs sm:text-sm font-semibold bg-emerald-600 hover:bg-emerald-500 text-white shadow-md shadow-emerald-600/20 transition cursor-pointer">
              Select Local SD Folder
            </button>
            <button id="btnSelectLocalFiles" type="button" class="inline-flex items-center gap-2 px-3.5 py-2 rounded-xl text-xs sm:text-sm font-semibold bg-slate-800 hover:bg-slate-700 text-slate-100 border border-slate-700 transition cursor-pointer">
              Select Local Videos
            </button>
            <button id="btnScanNow" type="button" class="inline-flex items-center gap-2 px-3.5 py-2 rounded-xl text-xs sm:text-sm font-semibold bg-indigo-600 hover:bg-indigo-500 text-white transition cursor-pointer">
              Scan Server SD
            </button>
            <button id="btnSimulateSD" type="button" class="inline-flex items-center gap-2 px-3.5 py-2 rounded-xl text-xs sm:text-sm font-semibold bg-cyan-500/15 hover:bg-cyan-500/25 text-cyan-300 border border-cyan-500/30 transition cursor-pointer">
              Simulate SD Insert
            </button>
          </div>

          <!-- Manual Local Path Mount -->
          <form id="manualMountForm" class="flex items-center gap-2 flex-1 sm:flex-initial min-w-[240px]">
            <input id="manualPathInput" type="text" placeholder="Server path (e.g. /Volumes/SD_CARD)" class="flex-1 sm:w-56 px-3 py-2 rounded-xl bg-slate-950 border border-slate-700 text-xs font-mono text-slate-100 placeholder-slate-500 focus:outline-none focus:border-cyan-500" />
            <button type="submit" class="px-3 py-2 rounded-xl text-xs font-semibold bg-slate-800 hover:bg-slate-700 text-slate-200 border border-slate-700 transition cursor-pointer">
              Mount
            </button>
          </form>
        </div>

        <!-- Detected Volumes Strip -->
        <div id="volumesBar" class="flex flex-wrap items-center gap-2 pt-2 border-t border-slate-800/80 text-xs">
          <span class="text-slate-500">Select your local SD card folder in the browser, or wait for server auto-detection.</span>
        </div>
      </div>

      <!-- Primary Workspace Tabs -->
      <div class="bg-slate-900 border border-slate-800 rounded-2xl shadow-xl shadow-black/20 overflow-hidden flex flex-col">
        <div class="flex items-center gap-1 p-2 bg-slate-900/90 border-b border-slate-800 overflow-x-auto">
          <button data-tab="media" class="ws-tab px-4 py-2 rounded-xl text-xs sm:text-sm font-semibold bg-slate-800 text-white transition cursor-pointer whitespace-nowrap">
            Video Media <span id="badgeMedia" class="ml-1 px-1.5 py-0.5 rounded text-[11px] font-mono bg-slate-700 text-slate-200">0</span>
          </button>
          <button data-tab="queue" class="ws-tab px-4 py-2 rounded-xl text-xs sm:text-sm font-semibold text-slate-400 hover:text-slate-200 transition cursor-pointer whitespace-nowrap">
            Upload Queue <span id="badgeQueue" class="ml-1 px-1.5 py-0.5 rounded text-[11px] font-mono bg-slate-800 text-slate-400">0</span>
          </button>
          <button data-tab="activity" class="ws-tab px-4 py-2 rounded-xl text-xs sm:text-sm font-semibold text-slate-400 hover:text-slate-200 transition cursor-pointer whitespace-nowrap">
            Activity & Emails <span id="badgeEmails" class="ml-1 px-1.5 py-0.5 rounded text-[11px] font-mono bg-slate-800 text-slate-400">0</span>
          </button>
        </div>

        <!-- TAB 1: MEDIA LIST -->
        <div id="panel-media" class="ws-panel flex flex-col">
          <div class="p-4 border-b border-slate-800 space-y-3 bg-slate-900/60">
            <div class="flex flex-col sm:flex-row gap-3">
              <input id="searchInput" type="text" placeholder="Filter videos by name or folder..." class="flex-1 px-3.5 py-2 rounded-xl bg-slate-950 border border-slate-700 text-sm text-slate-100 placeholder-slate-500 focus:outline-none focus:border-indigo-500" />
              <div class="flex items-center gap-2">
                <select id="sortSelect" class="px-3 py-2 rounded-xl bg-slate-950 border border-slate-700 text-xs sm:text-sm text-slate-200">
                  <option value="name-asc">Name (A-Z)</option>
                  <option value="size-desc">Size (Largest)</option>
                  <option value="date-desc">Date (Newest)</option>
                </select>
                <button id="btnSelectAll" type="button" class="px-3 py-2 rounded-xl text-xs font-semibold bg-slate-800 hover:bg-slate-700 text-slate-200 border border-slate-700 cursor-pointer">Select All</button>
                <button id="btnClearSel" type="button" class="px-3 py-2 rounded-xl text-xs font-semibold bg-slate-800/60 hover:bg-slate-700 text-slate-400 border border-slate-700/70 cursor-pointer">Clear</button>
              </div>
            </div>
            <div id="extFilterBar" class="flex flex-wrap items-center gap-1.5"></div>
          </div>

          <div id="mediaList" class="p-4 min-h-[340px]"></div>

          <!-- Sticky Bottom Upload Bar -->
          <div class="sticky bottom-0 px-4 py-3 bg-slate-900/95 backdrop-blur border-t border-slate-800 flex flex-wrap items-center justify-between gap-3">
            <div class="text-xs sm:text-sm">
              <span id="selSummary" class="font-semibold text-white">0 files selected</span>
              <span id="selSize" class="ml-2 font-mono text-cyan-300">0 B</span>
            </div>
            <button id="btnUploadSelected" type="button" disabled class="px-4 py-2.5 rounded-xl text-xs sm:text-sm font-bold bg-gradient-to-r from-indigo-600 to-cyan-600 hover:from-indigo-500 hover:to-cyan-500 text-white disabled:opacity-40 disabled:pointer-events-none transition cursor-pointer">
              Upload Selected to QNAP NAS
            </button>
          </div>
        </div>

        <!-- TAB 2: UPLOAD QUEUE -->
        <div id="panel-queue" class="ws-panel hidden flex-col">
          <div class="p-4 border-b border-slate-800 space-y-3 bg-slate-900/70">
            <div class="flex flex-wrap items-center justify-between gap-2">
              <div>
                <h2 class="text-sm font-bold text-white">QNAP Transfer Queue</h2>
                <p id="queueSubtitle" class="text-xs text-slate-400">No active transfers.</p>
              </div>
              <div class="flex items-center gap-2">
                <button id="btnRetryFailed" type="button" class="hidden px-3 py-1.5 rounded-lg text-xs font-semibold bg-amber-500/20 hover:bg-amber-500/30 text-amber-300 border border-amber-500/30 cursor-pointer">Retry Failed</button>
                <button id="btnClearDone" type="button" class="px-3 py-1.5 rounded-lg text-xs font-medium bg-slate-800 hover:bg-slate-700 text-slate-300 border border-slate-700 cursor-pointer">Clear Completed</button>
              </div>
            </div>
            <div class="p-3 rounded-xl bg-slate-950 border border-slate-800 space-y-2">
              <div class="flex flex-wrap items-center justify-between gap-2 text-xs font-mono">
                <span class="text-slate-300">Overall: <strong id="overallPct" class="text-white">0%</strong></span>
                <span class="text-cyan-400" id="overallSpeed">0.0 MB/s</span>
                <span class="text-slate-400" id="overallBytes">0 B / 0 B</span>
              </div>
              <div class="w-full h-2 bg-slate-800 rounded-full overflow-hidden">
                <div id="overallBar" class="h-full w-0 bg-gradient-to-r from-indigo-500 via-cyan-400 to-emerald-400 transition-all duration-150"></div>
              </div>
            </div>
          </div>
          <div id="queueList" class="p-4 space-y-3 min-h-[340px]"></div>
        </div>

        <!-- TAB 3: ACTIVITY & SENT EMAILS -->
        <div id="panel-activity" class="ws-panel hidden flex-col">
          <div class="p-4 border-b border-slate-800 flex items-center justify-between gap-2 bg-slate-900/70">
            <span class="text-xs font-semibold uppercase tracking-wider text-slate-400">System Events & Email Dispatch Log</span>
            <button id="btnClearActivity" type="button" class="px-3 py-1.5 rounded-lg text-xs font-medium bg-slate-800 hover:bg-slate-700 text-slate-300 border border-slate-700 cursor-pointer">Clear Log</button>
          </div>
          <div id="activityList" class="p-4 space-y-2.5 min-h-[340px]"></div>
        </div>
      </div>
    </section>

    <!-- RIGHT COLUMN: QNAP DESTINATION & SMTP EMAIL SETTINGS -->
    <aside class="lg:col-span-4 flex flex-col gap-5 min-w-0">

      <!-- Card 1: QNAP Destination -->
      <form id="configForm" class="space-y-5">
        <div class="bg-slate-900 border border-slate-800 rounded-2xl p-5 shadow-xl shadow-black/20 space-y-4">
          <div class="flex items-center justify-between">
            <h2 class="text-sm font-bold uppercase tracking-wide text-white">QNAP NAS Target</h2>
            <span class="text-[11px] font-mono text-cyan-400">QTS / QuTS hero</span>
          </div>

          <div class="space-y-1.5">
            <label for="cfgDestMode" class="text-xs font-medium text-slate-300">Transfer Backend</label>
            <select id="cfgDestMode" class="w-full px-3 py-2.5 rounded-xl bg-slate-950 border border-slate-700 text-xs sm:text-sm text-slate-100">
              <option value="simulation">Simulation Mode (Safe Dry-Run)</option>
              <option value="share">Mounted QNAP Share / Local Path</option>
              <option value="webdav">QNAP WebDAV (HTTP / HTTPS PUT)</option>
            </select>
          </div>

          <!-- Share Path Settings -->
          <div id="shareConfigGroup" class="space-y-2">
            <label for="cfgSharePath" class="text-xs font-medium text-slate-300">QNAP Shared Folder Path</label>
            <div class="flex flex-wrap gap-1.5">
              <button type="button" data-preset="/share/Multimedia/SD_Ingest" class="preset-btn px-2 py-0.5 rounded bg-slate-800 hover:bg-slate-700 text-[10px] font-mono text-cyan-300 border border-slate-700 cursor-pointer">/share/Multimedia</button>
              <button type="button" data-preset="/share/Public/Video_Ingest" class="preset-btn px-2 py-0.5 rounded bg-slate-800 hover:bg-slate-700 text-[10px] font-mono text-slate-300 border border-slate-700 cursor-pointer">/share/Public</button>
              <button type="button" data-preset="/Volumes/Multimedia/SD_Ingest" class="preset-btn px-2 py-0.5 rounded bg-slate-800 hover:bg-slate-700 text-[10px] font-mono text-slate-300 border border-slate-700 cursor-pointer">/Volumes/Multimedia</button>
            </div>
            <input id="cfgSharePath" type="text" class="w-full px-3 py-2 rounded-xl bg-slate-950 border border-slate-700 text-xs font-mono text-slate-100" />
          </div>

          <!-- WebDAV Settings -->
          <div id="webdavConfigGroup" class="hidden space-y-2.5 p-3 rounded-xl bg-sky-950/30 border border-sky-500/30">
            <div>
              <label for="cfgWebdavUrl" class="text-xs font-medium text-sky-200">QNAP WebDAV Base URL</label>
              <input id="cfgWebdavUrl" type="url" placeholder="https://192.168.1.50:8081/Multimedia/SD_Ingest" class="mt-1 w-full px-3 py-2 rounded-lg bg-slate-950 border border-slate-700 text-xs font-mono text-slate-100" />
            </div>
            <div class="grid grid-cols-2 gap-2">
              <div>
                <label for="cfgWebdavUser" class="text-xs text-slate-300">Username</label>
                <input id="cfgWebdavUser" type="text" class="mt-1 w-full px-2.5 py-2 rounded-lg bg-slate-950 border border-slate-700 text-xs text-slate-100" />
              </div>
              <div>
                <label for="cfgWebdavPass" class="text-xs text-slate-300">Password</label>
                <input id="cfgWebdavPass" type="password" placeholder="(unchanged)" class="mt-1 w-full px-2.5 py-2 rounded-lg bg-slate-950 border border-slate-700 text-xs text-slate-100" />
              </div>
            </div>
          </div>

          <label class="flex items-center justify-between gap-2 p-2.5 rounded-xl bg-slate-950 border border-slate-800 cursor-pointer">
            <div>
              <div class="text-xs font-semibold text-slate-200">Auto-organize by Date (YYYY-MM-DD)</div>
              <div class="text-[11px] text-slate-400">Creates a dated subfolder automatically</div>
            </div>
            <input id="cfgAutoDate" type="checkbox" class="w-4 h-4 accent-cyan-500" />
          </label>

          <div class="grid grid-cols-1 sm:grid-cols-2 gap-3">
            <div>
              <label for="cfgProjectTag" class="text-xs font-medium text-slate-300">Project Subfolder</label>
              <input id="cfgProjectTag" type="text" placeholder="e.g. Shoot_Day1" class="mt-1 w-full px-3 py-2 rounded-xl bg-slate-950 border border-slate-700 text-xs font-mono text-slate-100" />
            </div>
            <div>
              <label for="cfgQnapWebUrl" class="text-xs font-medium text-slate-300">QTS Web UI URL</label>
              <input id="cfgQnapWebUrl" type="url" placeholder="http://192.168.1.50:8080" class="mt-1 w-full px-3 py-2 rounded-xl bg-slate-950 border border-slate-700 text-xs font-mono text-slate-100" />
            </div>
          </div>

          <div class="px-3 py-2 rounded-xl bg-slate-950 border border-slate-800">
            <div class="text-[10px] uppercase tracking-wider text-slate-500 font-semibold">Resolved Destination</div>
            <div id="resolvedDestLabel" class="text-xs font-mono text-emerald-300 break-all mt-0.5">/share/Multimedia/SD_Ingest</div>
          </div>
        </div>

        <!-- Card 2: Email Notification & SMTP Settings -->
        <div class="bg-slate-900 border border-slate-800 rounded-2xl p-5 shadow-xl shadow-black/20 space-y-4">
          <div class="flex items-center justify-between">
            <h2 class="text-sm font-bold uppercase tracking-wide text-white">Email Notification</h2>
            <label class="inline-flex items-center gap-2 text-xs text-slate-300 cursor-pointer">
              <input id="cfgEmailEnabled" type="checkbox" class="w-4 h-4 accent-emerald-500" />
              <span>Enabled</span>
            </label>
          </div>

          <div class="space-y-3">
            <div>
              <label for="cfgEmailRecipients" class="text-xs font-medium text-slate-300">Recipient Email(s)</label>
              <input id="cfgEmailRecipients" type="text" placeholder="editor@example.com, team@example.com" class="mt-1 w-full px-3 py-2 rounded-xl bg-slate-950 border border-slate-700 text-xs text-slate-100" />
            </div>
            <div>
              <label for="cfgEmailSubject" class="text-xs font-medium text-slate-300">Subject Template</label>
              <input id="cfgEmailSubject" type="text" class="mt-1 w-full px-3 py-2 rounded-xl bg-slate-950 border border-slate-700 text-xs text-slate-100" />
            </div>
            <div class="grid grid-cols-2 gap-2 text-xs">
              <label class="flex items-center gap-2 p-2 rounded-lg bg-slate-950 border border-slate-800 cursor-pointer">
                <input type="radio" name="emailFreq" value="batch" class="accent-indigo-500" /> Batch Summary
              </label>
              <label class="flex items-center gap-2 p-2 rounded-lg bg-slate-950 border border-slate-800 cursor-pointer">
                <input type="radio" name="emailFreq" value="per-video" class="accent-indigo-500" /> Per Video
              </label>
            </div>
            <div class="space-y-1.5 text-xs text-slate-300">
              <label class="flex items-center gap-2 cursor-pointer">
                <input id="cfgIncludeFS" type="checkbox" class="accent-cyan-500" /> Include QNAP File Station link
              </label>
              <label class="flex items-center gap-2 cursor-pointer">
                <input id="cfgIncludeSha" type="checkbox" class="accent-cyan-500" /> Include SHA-256 verification checksums
              </label>
            </div>

            <!-- Collapsible SMTP Server Settings -->
            <details class="rounded-xl bg-slate-950 border border-slate-800 p-3">
              <summary class="text-xs font-semibold text-cyan-300 cursor-pointer select-none">SMTP Server Settings (Optional — blank = Dry-Run)</summary>
              <div class="mt-3 space-y-2.5 text-xs">
                <div class="grid grid-cols-3 gap-2">
                  <div class="col-span-2">
                    <label for="cfgSmtpHost" class="text-slate-400">SMTP Host</label>
                    <input id="cfgSmtpHost" type="text" placeholder="smtp.gmail.com" class="mt-1 w-full px-2.5 py-1.5 rounded-lg bg-slate-900 border border-slate-700 font-mono text-slate-100" />
                  </div>
                  <div>
                    <label for="cfgSmtpPort" class="text-slate-400">Port</label>
                    <input id="cfgSmtpPort" type="number" placeholder="587" class="mt-1 w-full px-2.5 py-1.5 rounded-lg bg-slate-900 border border-slate-700 font-mono text-slate-100" />
                  </div>
                </div>
                <div class="grid grid-cols-2 gap-2">
                  <div>
                    <label for="cfgSmtpUser" class="text-slate-400">SMTP User</label>
                    <input id="cfgSmtpUser" type="text" class="mt-1 w-full px-2.5 py-1.5 rounded-lg bg-slate-900 border border-slate-700 text-slate-100" />
                  </div>
                  <div>
                    <label for="cfgSmtpPass" class="text-slate-400">SMTP Password</label>
                    <input id="cfgSmtpPass" type="password" placeholder="(unchanged)" class="mt-1 w-full px-2.5 py-1.5 rounded-lg bg-slate-900 border border-slate-700 text-slate-100" />
                  </div>
                </div>
                <div class="flex items-center justify-between gap-2">
                  <input id="cfgSmtpFrom" type="text" placeholder="From address" class="flex-1 px-2.5 py-1.5 rounded-lg bg-slate-900 border border-slate-700 text-slate-100" />
                  <label class="inline-flex items-center gap-1.5 text-slate-300 whitespace-nowrap cursor-pointer">
                    <input id="cfgSmtpSecure" type="checkbox" class="accent-cyan-500" /> SSL (465)
                  </label>
                </div>
              </div>
            </details>

            <div class="flex items-center gap-2 pt-1">
              <button type="submit" class="flex-1 py-2.5 px-3 rounded-xl text-xs font-bold bg-indigo-600 hover:bg-indigo-500 text-white transition cursor-pointer">
                Save Settings
              </button>
              <button id="btnTestEmail" type="button" class="py-2.5 px-3 rounded-xl text-xs font-semibold bg-slate-800 hover:bg-slate-700 text-emerald-300 border border-slate-700 transition cursor-pointer">
                Send Test Email
              </button>
            </div>
          </div>
        </div>
      </form>
    </aside>
  </main>

  <!-- Video Preview Modal -->
  <div id="videoModal" class="fixed inset-0 z-50 hidden items-center justify-center p-4 bg-black/80 backdrop-blur-sm">
    <div class="bg-slate-900 border border-slate-700 rounded-2xl max-w-4xl w-full overflow-hidden shadow-2xl">
      <div class="px-5 py-3.5 border-b border-slate-800 flex items-center justify-between gap-3">
        <div class="min-w-0">
          <h3 id="videoModalTitle" class="text-sm font-bold text-white truncate">Preview</h3>
          <p id="videoModalSub" class="text-xs font-mono text-slate-400 truncate"></p>
        </div>
        <button id="btnCloseVideo" type="button" class="px-3 py-1.5 rounded-lg bg-slate-800 hover:bg-slate-700 text-xs text-slate-200 cursor-pointer">Close</button>
      </div>
      <div class="bg-black aspect-video flex items-center justify-center">
        <video id="videoPlayer" controls playsinline class="hidden w-full h-full object-contain"></video>
        <div id="videoSimNotice" class="hidden text-center p-6 max-w-md space-y-2">
          <div class="text-sm font-bold text-cyan-300">Simulated Demo Video Clip</div>
          <p class="text-xs text-slate-400">Real video clips on inserted SD cards stream directly from Node.js using HTTP 206 Partial Content Range requests.</p>
        </div>
      </div>
    </div>
  </div>

  <!-- Email Preview Modal -->
  <div id="emailModal" class="fixed inset-0 z-50 hidden items-center justify-center p-4 bg-black/80 backdrop-blur-sm">
    <div class="bg-slate-900 border border-slate-700 rounded-2xl max-w-2xl w-full overflow-hidden shadow-2xl max-h-[88vh] flex flex-col">
      <div class="px-5 py-3.5 border-b border-slate-800 flex items-center justify-between gap-3">
        <div>
          <h3 class="text-sm font-bold text-white">Dispatched Notification Email</h3>
          <p id="emailModalStatus" class="text-xs font-mono text-emerald-400"></p>
        </div>
        <button id="btnCloseEmail" type="button" class="px-3 py-1.5 rounded-lg bg-slate-800 hover:bg-slate-700 text-xs text-slate-200 cursor-pointer">Close</button>
      </div>
      <div id="emailModalContent" class="p-5 overflow-y-auto space-y-3 text-xs"></div>
    </div>
  </div>

  <!-- Toast Stack -->
  <div id="toastStack" class="fixed bottom-4 right-4 z-50 flex flex-col gap-2 max-w-sm w-[calc(100%-2rem)] pointer-events-none"></div>

  <script>
    (function () {
      'use strict';

      var VIDEO_EXTS = { mp4: 1, mov: 1, mkv: 1, avi: 1, webm: 1, mts: 1, mxf: 1, m4v: 1 };

      var ui = {
        serverVolumes: [],
        browserVolumes: [],
        activeVolumeId: null,
        selectedIds: {},
        serverQueue: [],
        browserJobs: [],
        browserUploading: false,
        browserNotifiedBatches: {},
        activityLogs: [],
        sentEmails: [],
        config: null,
        search: '',
        extFilter: 'ALL',
        sortBy: 'name-asc',
        activeTab: 'media',
        objectUrls: [],
      };

      function $(id) { return document.getElementById(id); }

      function esc(s) {
        return String(s == null ? '' : s)
          .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
          .replace(/"/g, '&quot;').replace(/'/g, '&#39;');
      }

      function getExt(name) {
        var i = String(name || '').lastIndexOf('.');
        return i > 0 ? name.slice(i + 1).toLowerCase() : '';
      }

      function fmtBytes(b) {
        if (!b || b <= 0) return '0 B';
        var u = ['B', 'KB', 'MB', 'GB', 'TB'];
        var i = Math.min(u.length - 1, Math.floor(Math.log(b) / Math.log(1024)));
        return (i === 0 ? Math.round(b) : (b / Math.pow(1024, i)).toFixed(2)) + ' ' + u[i];
      }

      function fmtTime(ts) {
        return new Date(ts).toLocaleTimeString();
      }

      function toast(msg, tone) {
        var colors = {
          info: 'border-indigo-500/40 text-slate-100',
          success: 'border-emerald-500/50 text-emerald-100',
          warning: 'border-amber-500/50 text-amber-100',
          error: 'border-rose-500/50 text-rose-100',
        };
        var el = document.createElement('div');
        el.className = 'pointer-events-auto px-4 py-3 rounded-xl bg-slate-900 border shadow-xl text-xs sm:text-sm font-medium ' + (colors[tone] || colors.info);
        el.textContent = msg;
        $('toastStack').appendChild(el);
        setTimeout(function () { el.remove(); }, 3600);
      }

      function apiJson(url, method, body) {
        return fetch(url, {
          method: method || 'GET',
          headers: body ? { 'Content-Type': 'application/json' } : {},
          body: body ? JSON.stringify(body) : undefined,
        }).then(function (r) {
          return r.json().then(function (data) {
            if (!r.ok) throw new Error(data.error || ('HTTP ' + r.status));
            return data;
          });
        });
      }

      function getAllVolumes() {
        return ui.browserVolumes.concat(ui.serverVolumes);
      }

      function getActiveVolume() {
        var all = getAllVolumes();
        for (var i = 0; i < all.length; i++) {
          if (all[i].id === ui.activeVolumeId) return all[i];
        }
        return all[0] || null;
      }

      function getMergedQueue() {
        var byId = {};
        var merged = [];
        ui.browserJobs.forEach(function (bj) {
          byId[bj.jobId] = bj;
          merged.push(bj);
        });
        ui.serverQueue.forEach(function (sj) {
          if (byId[sj.jobId]) {
            var local = byId[sj.jobId];
            // Sync SHA-256 and final server error messages onto the local browser job
            if (sj.sha256) local.sha256 = sj.sha256;
            if (local.status !== 'uploading' && local.status !== 'queued' && sj.errorMessage && !local.errorMessage) {
              local.errorMessage = sj.errorMessage;
            }
          } else {
            merged.push(sj);
          }
        });
        return merged;
      }

      function getFilteredFiles() {
        var vol = getActiveVolume();
        if (!vol) return [];
        var q = ui.search.trim().toLowerCase();
        var list = vol.files.filter(function (f) {
          if (ui.extFilter !== 'ALL' && f.ext !== ui.extFilter) return false;
          if (q && f.name.toLowerCase().indexOf(q) === -1 && f.relativePath.toLowerCase().indexOf(q) === -1) return false;
          return true;
        });
        list.sort(function (a, b) {
          if (ui.sortBy === 'size-desc') return b.size - a.size;
          if (ui.sortBy === 'date-desc') return b.lastModified - a.lastModified;
          return a.name.localeCompare(b.name);
        });
        return list;
      }

      function renderVolumesAndMedia() {
        var allVols = getAllVolumes();
        var vol = getActiveVolume();
        if (vol) {
          ui.activeVolumeId = vol.id;
          $('headerVolumeLabel').textContent = vol.name;
          $('headerFileCount').textContent = String(vol.fileCount);
          $('headerTotalSize').textContent = fmtBytes(vol.totalSize);
          $('badgeMedia').textContent = String(vol.fileCount);
        } else {
          $('headerVolumeLabel').textContent = 'Waiting for SD Card';
          $('headerFileCount').textContent = '0';
          $('headerTotalSize').textContent = '0 B';
          $('badgeMedia').textContent = '0';
        }

        // Volumes strip
        if (!allVols.length) {
          $('volumesBar').innerHTML = '<span class="text-slate-500">Click <strong class="text-emerald-300">Select Local SD Folder</strong> to pick files from your computer, or wait for server auto-detection.</span>';
        } else {
          $('volumesBar').innerHTML = allVols.map(function (v) {
            var active = vol && v.id === vol.id;
            var sourceTag = v.source === 'browser' ? '<span class="px-1.5 py-0.5 rounded text-[9px] font-mono uppercase bg-emerald-500/20 text-emerald-300">Local</span>' : '';
            return '<div class="inline-flex items-center gap-1.5 rounded-xl border px-2.5 py-1.5 ' +
              (active ? 'bg-cyan-500/15 border-cyan-500/40 text-cyan-200' : 'bg-slate-800/70 border-slate-700 text-slate-300') + '">' +
              sourceTag +
              '<button type="button" data-vol-id="' + esc(v.id) + '" class="font-semibold cursor-pointer">' + esc(v.name) + ' (' + v.fileCount + ')</button>' +
              '<button type="button" data-eject-id="' + esc(v.id) + '" data-eject-source="' + esc(v.source || 'server') + '" title="Eject from UI" class="ml-1 text-slate-400 hover:text-rose-300 cursor-pointer">&times;</button>' +
              '</div>';
          }).join('');
        }

        // Extension chips
        var counts = { ALL: vol ? vol.files.length : 0 };
        if (vol) {
          vol.files.forEach(function (f) { counts[f.ext] = (counts[f.ext] || 0) + 1; });
        }
        if (!counts[ui.extFilter]) ui.extFilter = 'ALL';
        var keys = ['ALL'].concat(Object.keys(counts).filter(function (k) { return k !== 'ALL'; }).sort());
        $('extFilterBar').innerHTML = keys.map(function (k) {
          var on = ui.extFilter === k;
          return '<button type="button" data-ext="' + esc(k) + '" class="px-2.5 py-1 rounded-lg text-xs font-medium cursor-pointer ' +
            (on ? 'bg-indigo-600 text-white' : 'bg-slate-800 text-slate-400 hover:text-slate-200 border border-slate-700') + '">' +
            (k === 'ALL' ? 'All' : '.' + esc(k)) + ' <span class="font-mono text-[10px] opacity-75">' + counts[k] + '</span></button>';
        }).join('');

        // Media list
        if (!vol || !vol.files.length) {
          $('mediaList').innerHTML = '<div class="text-center py-14 border-2 border-dashed border-slate-800 rounded-2xl text-slate-400 text-sm px-4">' +
            'No video files loaded yet. Click <strong class="text-emerald-300">Select Local SD Folder</strong> or <strong class="text-slate-200">Select Local Videos</strong> to upload directly from your browser, or click <strong class="text-cyan-300">Simulate SD Insert</strong>.</div>';
        } else {
          var items = getFilteredFiles();
          if (!items.length) {
            $('mediaList').innerHTML = '<div class="text-center py-10 text-slate-400 text-sm">No videos match your filter.</div>';
          } else {
            $('mediaList').innerHTML = '<div class="space-y-2">' + items.map(function (f) {
              var checked = Boolean(ui.selectedIds[f.id]);
              return '<div class="flex flex-wrap sm:flex-nowrap items-center justify-between gap-3 p-3 rounded-xl border transition ' +
                (checked ? 'bg-indigo-950/35 border-indigo-500/80' : 'bg-slate-800/40 border-slate-800 hover:border-slate-700') + '">' +
                '<div class="flex items-center gap-3 min-w-0 flex-1">' +
                '<input type="checkbox" data-check-id="' + esc(f.id) + '" ' + (checked ? 'checked' : '') + ' class="w-4 h-4 accent-indigo-500 cursor-pointer shrink-0" />' +
                '<div class="min-w-0 flex-1">' +
                '<div class="flex items-center gap-2">' +
                '<span class="text-xs sm:text-sm font-semibold text-white truncate">' + esc(f.name) + '</span>' +
                '<span class="px-1.5 py-0.5 rounded text-[10px] font-mono bg-slate-900 text-cyan-300 border border-slate-700">' + esc(f.ext) + '</span>' +
                (f.isBrowserLocal ? '<span class="px-1.5 py-0.5 rounded text-[10px] font-mono bg-emerald-500/15 text-emerald-300">Browser</span>' : '') +
                (f.uploadedStatus === 'uploaded' ? '<span class="px-1.5 py-0.5 rounded text-[10px] font-semibold bg-emerald-500/20 text-emerald-300">Archived</span>' : '') +
                '</div>' +
                '<div class="text-[11px] font-mono text-slate-400 truncate">' + esc(f.relativePath) + (f.resolution ? ' • ' + esc(f.resolution) : '') + '</div>' +
                '</div></div>' +
                '<div class="flex items-center gap-3 shrink-0 ml-auto">' +
                '<span class="text-xs font-mono text-cyan-300 font-semibold">' + fmtBytes(f.size) + '</span>' +
                '<button type="button" data-preview-id="' + esc(f.id) + '" class="px-2.5 py-1.5 rounded-lg text-xs font-medium bg-slate-800 hover:bg-slate-700 text-slate-200 border border-slate-700 cursor-pointer">Preview</button>' +
                '</div></div>';
            }).join('') + '</div>';
          }
        }

        renderSelectionFooter();
      }

      function renderSelectionFooter() {
        var vol = getActiveVolume();
        var count = 0;
        var bytes = 0;
        if (vol) {
          vol.files.forEach(function (f) {
            if (ui.selectedIds[f.id]) { count++; bytes += f.size; }
          });
        }
        $('selSummary').textContent = count + ' ' + (count === 1 ? 'file' : 'files') + ' selected';
        $('selSize').textContent = fmtBytes(bytes);
        $('btnUploadSelected').disabled = count === 0;
      }

      function renderQueue() {
        var queue = getMergedQueue();
        $('badgeQueue').textContent = String(queue.length);
        var active = queue.filter(function (j) { return j.status !== 'cancelled'; });
        var total = active.reduce(function (s, j) { return s + j.size; }, 0);
        var loaded = active.reduce(function (s, j) { return s + (j.status === 'uploaded' ? j.size : j.loadedBytes); }, 0);
        var pct = total > 0 ? Math.min(100, Math.round((loaded / total) * 100)) : 0;
        var uploading = queue.find(function (j) { return j.status === 'uploading'; });
        var failed = queue.filter(function (j) { return j.status === 'failed'; });

        $('overallPct').textContent = pct + '%';
        $('overallBar').style.width = pct + '%';
        $('overallSpeed').textContent = uploading ? (uploading.speedBps / (1024 * 1024)).toFixed(1) + ' MB/s' : '0.0 MB/s';
        $('overallBytes').textContent = fmtBytes(loaded) + ' / ' + fmtBytes(total);
        $('btnRetryFailed').classList.toggle('hidden', failed.length === 0);
        $('queueSubtitle').textContent = uploading
          ? 'Transferring ' + uploading.name + ' → ' + uploading.destinationPath
          : (queue.length ? queue.filter(function (j) { return j.status === 'uploaded'; }).length + ' of ' + queue.length + ' completed.' : 'No active transfers.');

        if (!queue.length) {
          $('queueList').innerHTML = '<div class="text-center py-14 border-2 border-dashed border-slate-800 rounded-2xl text-slate-400 text-xs sm:text-sm">Transfer queue is empty.</div>';
          return;
        }

        var badgeMap = {
          queued: 'bg-slate-700 text-slate-200',
          uploading: 'bg-cyan-500/20 text-cyan-300',
          uploaded: 'bg-emerald-500/20 text-emerald-300',
          failed: 'bg-rose-500/20 text-rose-300',
          cancelled: 'bg-amber-500/20 text-amber-300',
        };

        $('queueList').innerHTML = queue.map(function (j) {
          return '<div class="p-3.5 rounded-xl bg-slate-800/45 border border-slate-800 space-y-2">' +
            '<div class="flex items-center justify-between gap-2">' +
            '<div class="min-w-0">' +
            '<div class="flex items-center gap-2">' +
            '<span class="text-xs sm:text-sm font-semibold text-white truncate">' + esc(j.name) + '</span>' +
            '<span class="px-2 py-0.5 rounded text-[10px] font-semibold uppercase ' + (badgeMap[j.status] || '') + '">' + esc(j.status) + '</span>' +
            (j.isBrowserJob ? '<span class="px-1.5 py-0.5 rounded text-[9px] font-mono bg-emerald-500/15 text-emerald-300">Browser Stream</span>' : '') +
            '</div>' +
            '<div class="text-[11px] font-mono text-slate-400 truncate">→ ' + esc(j.destinationPath) + ' • ' + fmtBytes(j.size) + '</div>' +
            '</div>' +
            '<div class="flex items-center gap-1.5 shrink-0">' +
            ((j.status === 'queued' || j.status === 'uploading')
              ? '<button type="button" data-cancel-job="' + esc(j.jobId) + '" class="px-2.5 py-1 rounded-lg text-[11px] bg-slate-800 hover:bg-rose-500/20 text-rose-300 border border-slate-700 cursor-pointer">Cancel</button>' : '') +
            ((j.status === 'failed' || j.status === 'cancelled')
              ? '<button type="button" data-retry-job="' + esc(j.jobId) + '" class="px-2.5 py-1 rounded-lg text-[11px] bg-indigo-600 hover:bg-indigo-500 text-white cursor-pointer">Retry</button>' : '') +
            '</div></div>' +
            '<div class="w-full h-1.5 bg-slate-900 rounded-full overflow-hidden">' +
            '<div class="h-full bg-gradient-to-r from-indigo-500 to-cyan-400 transition-all" style="width:' + j.progress + '%"></div></div>' +
            '<div class="flex items-center justify-between text-[11px] font-mono text-slate-400">' +
            '<span>' + (j.errorMessage ? '<span class="text-rose-400">' + esc(j.errorMessage) + '</span>' : (j.sha256 ? 'SHA-256: ' + esc(j.sha256.slice(0, 14)) + '...' : fmtBytes(j.loadedBytes) + ' / ' + fmtBytes(j.size))) + '</span>' +
            '<span class="text-slate-200 font-semibold">' + j.progress + '%</span>' +
            '</div></div>';
        }).join('');
      }

      function renderActivity() {
        $('badgeEmails').textContent = String(ui.sentEmails.length);
        if (!ui.activityLogs.length) {
          $('activityList').innerHTML = '<div class="text-center py-14 border-2 border-dashed border-slate-800 rounded-2xl text-slate-400 text-xs sm:text-sm">No events logged yet.</div>';
          return;
        }
        var dotMap = { info: 'bg-indigo-400', success: 'bg-emerald-400', warning: 'bg-amber-400', error: 'bg-rose-400' };
        $('activityList').innerHTML = ui.activityLogs.map(function (a) {
          return '<div class="p-3 rounded-xl border flex items-center justify-between gap-3 ' +
            (a.emailId ? 'bg-emerald-950/20 border-emerald-500/30' : 'bg-slate-800/40 border-slate-800') + '">' +
            '<div class="flex items-start gap-2.5 min-w-0">' +
            '<span class="w-2 h-2 rounded-full mt-1.5 shrink-0 ' + (dotMap[a.tone] || 'bg-slate-400') + '"></span>' +
            '<div class="min-w-0">' +
            '<div class="text-xs sm:text-sm font-semibold text-white">' + esc(a.title) + ' <span class="text-[10px] font-mono text-slate-500 ml-1">' + fmtTime(a.timestamp) + '</span></div>' +
            '<div class="text-xs text-slate-400 break-words">' + esc(a.detail) + '</div>' +
            '</div></div>' +
            (a.emailId ? '<button type="button" data-email-id="' + esc(a.emailId) + '" class="px-3 py-1.5 rounded-lg text-xs font-semibold bg-emerald-500/20 hover:bg-emerald-500/30 text-emerald-300 border border-emerald-500/30 shrink-0 cursor-pointer">Preview Email</button>' : '') +
            '</div>';
        }).join('');
      }

      // ---- Browser-Side Local SD Card Scanning & Streaming Upload ----

      function walkBrowserDir(dirHandle, basePath) {
        var collected = [];
        var iter = dirHandle.values();
        function next() {
          return iter.next().then(function (step) {
            if (step.done) return collected;
            var entry = step.value;
            var rel = basePath ? (basePath + '/' + entry.name) : entry.name;
            if (entry.kind === 'file') {
              var ext = getExt(entry.name);
              if (VIDEO_EXTS[ext]) {
                return entry.getFile().then(function (file) {
                  collected.push({ file: file, relativePath: rel, ext: ext });
                  return next();
                }).catch(function () { return next(); });
              }
              return next();
            } else if (entry.kind === 'directory') {
              if (entry.name.charAt(0) === '.' || entry.name === '$RECYCLE.BIN' || entry.name === 'System Volume Information') {
                return next();
              }
              return walkBrowserDir(entry, rel).then(function (nested) {
                collected = collected.concat(nested);
                return next();
              });
            }
            return next();
          });
        }
        return next();
      }

      function mountBrowserEntries(entries, volumeName) {
        if (!entries.length) {
          toast('No supported video files (.mp4, .mov, .mkv, .avi, .webm, .mts, .mxf) found in "' + volumeName + '".', 'warning');
          return;
        }
        var volId = 'bvol_' + Date.now() + '_' + Math.random().toString(36).slice(2, 6);
        var files = entries.map(function (e, idx) {
          return {
            id: 'bvid_' + Date.now() + '_' + idx + '_' + Math.random().toString(36).slice(2, 5),
            volumeId: volId,
            name: e.file.name,
            relativePath: e.relativePath || e.file.name,
            ext: e.ext.toUpperCase(),
            size: e.file.size,
            lastModified: e.file.lastModified || Date.now(),
            isSimulated: false,
            isBrowserLocal: true,
            fileObj: e.file,
            uploadedStatus: null,
          };
        });
        files.sort(function (a, b) { return a.name.localeCompare(b.name); });
        var totalSize = files.reduce(function (s, f) { return s + f.size; }, 0);

        ui.browserVolumes.unshift({
          id: volId,
          name: volumeName,
          rootPath: 'Browser Local (' + volumeName + ')',
          source: 'browser',
          detectedAt: Date.now(),
          fileCount: files.length,
          totalSize: totalSize,
          files: files,
        });
        ui.activeVolumeId = volId;
        ui.selectedIds = {};
        files.forEach(function (f) { ui.selectedIds[f.id] = true; });
        switchTab('media');
        renderVolumesAndMedia();
        toast('Loaded ' + files.length + ' local video(s) from "' + volumeName + '".', 'success');
      }

      function handleBrowserFileInputList(fileList, fallbackLabel) {
        var arr = Array.prototype.slice.call(fileList || []);
        if (!arr.length) return;
        var volumeName = fallbackLabel || 'LOCAL_SD_CARD';
        if (arr[0].webkitRelativePath && arr[0].webkitRelativePath.indexOf('/') !== -1) {
          volumeName = arr[0].webkitRelativePath.split('/')[0];
        }
        var entries = [];
        for (var i = 0; i < arr.length; i++) {
          var f = arr[i];
          var ext = getExt(f.name);
          if (VIDEO_EXTS[ext]) {
            entries.push({ file: f, relativePath: f.webkitRelativePath || f.name, ext: ext });
          }
        }
        mountBrowserEntries(entries, volumeName);
      }

      function selectLocalSDFolder() {
        if (typeof window.showDirectoryPicker === 'function') {
          window.showDirectoryPicker({ mode: 'read' }).then(function (dirHandle) {
            toast('Scanning local folder "' + dirHandle.name + '"...', 'info');
            return walkBrowserDir(dirHandle, '').then(function (entries) {
              mountBrowserEntries(entries, dirHandle.name);
            });
          }).catch(function (err) {
            if (err && err.name === 'AbortError') return;
            $('browserFolderInput').value = '';
            $('browserFolderInput').click();
          });
          return;
        }
        $('browserFolderInput').value = '';
        $('browserFolderInput').click();
      }

      function enqueueBrowserUploads(selectedFiles, vol) {
        var batchId = 'bbatch_' + Date.now() + '_' + Math.random().toString(36).slice(2, 6);
        var destPath = (ui.config && ui.config.resolvedDestination) || '/share/Multimedia/SD_Ingest';
        var newJobs = selectedFiles.map(function (f, idx) {
          return {
            jobId: 'bjob_' + Date.now() + '_' + idx + '_' + Math.random().toString(36).slice(2, 6),
            batchId: batchId,
            fileId: f.id,
            fileRef: f,
            fileObj: f.fileObj,
            name: f.name,
            relativePath: f.relativePath,
            ext: f.ext,
            size: f.size,
            volumeName: vol.name,
            destinationPath: destPath,
            status: 'queued',
            progress: 0,
            loadedBytes: 0,
            speedBps: 0,
            sha256: '',
            errorMessage: '',
            isBrowserJob: true,
            xhr: null,
          };
        });
        ui.browserJobs = newJobs.concat(ui.browserJobs);
        switchTab('queue');
        renderQueue();
        toast('Uploading ' + newJobs.length + ' local video(s) to QNAP NAS...', 'info');
        processBrowserUploadQueue();
      }

      function uploadSingleBrowserJob(job) {
        return new Promise(function (resolve) {
          job.status = 'uploading';
          job.errorMessage = '';
          job.progress = 0;
          job.loadedBytes = 0;
          renderQueue();

          var qs = 'jobId=' + encodeURIComponent(job.jobId) +
            '&batchId=' + encodeURIComponent(job.batchId) +
            '&filename=' + encodeURIComponent(job.name) +
            '&relativePath=' + encodeURIComponent(job.relativePath) +
            '&volumeName=' + encodeURIComponent(job.volumeName) +
            '&size=' + encodeURIComponent(String(job.size));

          var xhr = new XMLHttpRequest();
          job.xhr = xhr;
          var lastLoaded = 0;
          var lastTs = Date.now();

          xhr.upload.onprogress = function (ev) {
            if (!ev.lengthComputable) return;
            var now = Date.now();
            var dt = Math.max(0.05, (now - lastTs) / 1000);
            job.speedBps = Math.max(0, ev.loaded - lastLoaded) / dt;
            job.loadedBytes = ev.loaded;
            job.progress = Math.min(99, Math.round((ev.loaded / ev.total) * 100));
            lastLoaded = ev.loaded;
            lastTs = now;
            renderQueue();
          };

          xhr.onload = function () {
            job.xhr = null;
            job.speedBps = 0;
            if (xhr.status >= 200 && xhr.status < 300) {
              try {
                var resp = JSON.parse(xhr.responseText || '{}');
                if (resp.job && resp.job.sha256) job.sha256 = resp.job.sha256;
                if (resp.job && resp.job.destinationPath) job.destinationPath = resp.job.destinationPath;
              } catch (_) {}
              job.status = 'uploaded';
              job.progress = 100;
              job.loadedBytes = job.size;
              if (job.fileRef) job.fileRef.uploadedStatus = 'uploaded';
              renderVolumesAndMedia();
            } else {
              job.status = 'failed';
              var msg = 'HTTP ' + xhr.status;
              try {
                var errJson = JSON.parse(xhr.responseText || '{}');
                if (errJson.error) msg = errJson.error;
              } catch (_) {}
              job.errorMessage = msg;
              toast('Upload failed for ' + job.name + ': ' + msg, 'error');
            }
            renderQueue();
            resolve();
          };

          xhr.onerror = function () {
            job.xhr = null;
            job.speedBps = 0;
            job.status = 'failed';
            job.errorMessage = 'Network connection lost while streaming to server.';
            renderQueue();
            resolve();
          };

          xhr.onabort = function () {
            job.xhr = null;
            job.speedBps = 0;
            job.status = 'cancelled';
            renderQueue();
            resolve();
          };

          xhr.open('POST', '/api/upload/stream?' + qs, true);
          xhr.setRequestHeader('Content-Type', 'application/octet-stream');
          xhr.send(job.fileObj);
        });
      }

      function processBrowserUploadQueue() {
        if (ui.browserUploading) return;
        ui.browserUploading = true;

        function nextJob() {
          var job = null;
          // Process oldest queued browser job first so batch order matches user selection
          for (var i = ui.browserJobs.length - 1; i >= 0; i--) {
            if (ui.browserJobs[i].status === 'queued') { job = ui.browserJobs[i]; break; }
          }
          if (!job) {
            ui.browserUploading = false;
            renderQueue();
            return;
          }

          uploadSingleBrowserJob(job).then(function () {
            // Check if this batch finished and trigger consolidated batch summary email
            var batchJobs = ui.browserJobs.filter(function (j) { return j.batchId === job.batchId; });
            var stillPending = batchJobs.some(function (j) { return j.status === 'queued' || j.status === 'uploading'; });
            var anyUploaded = batchJobs.some(function (j) { return j.status === 'uploaded'; });
            if (!stillPending && anyUploaded && !ui.browserNotifiedBatches[job.batchId]) {
              ui.browserNotifiedBatches[job.batchId] = true;
              apiJson('/api/upload/batch-complete', 'POST', { batchId: job.batchId }).catch(function () {});
            }
            nextJob();
          });
        }

        nextJob();
      }

      function populateConfigForm(cfg) {
        ui.config = cfg;
        $('cfgDestMode').value = cfg.destMode;
        $('cfgSharePath').value = cfg.qnapSharePath;
        $('cfgWebdavUrl').value = cfg.webdavUrl;
        $('cfgWebdavUser').value = cfg.webdavUser;
        $('cfgWebdavPass').value = '';
        $('cfgWebdavPass').placeholder = cfg.hasWebdavPass ? '(saved — leave blank to keep)' : 'Enter password';
        $('cfgAutoDate').checked = Boolean(cfg.autoDateFolder);
        $('cfgProjectTag').value = cfg.projectTag || '';
        $('cfgQnapWebUrl').value = cfg.qnapWebUrl || '';
        $('resolvedDestLabel').textContent = cfg.resolvedDestination || cfg.qnapSharePath;

        $('cfgEmailEnabled').checked = Boolean(cfg.emailEnabled);
        $('cfgEmailRecipients').value = cfg.emailRecipients || '';
        $('cfgEmailSubject').value = cfg.emailSubjectTemplate || '';
        var radios = document.querySelectorAll('input[name="emailFreq"]');
        for (var i = 0; i < radios.length; i++) {
          radios[i].checked = radios[i].value === cfg.emailFrequency;
        }
        $('cfgIncludeFS').checked = Boolean(cfg.includeFileStation);
        $('cfgIncludeSha').checked = Boolean(cfg.includeSha256);
        $('cfgSmtpHost').value = cfg.smtpHost || '';
        $('cfgSmtpPort').value = cfg.smtpPort || 587;
        $('cfgSmtpUser').value = cfg.smtpUser || '';
        $('cfgSmtpPass').value = '';
        $('cfgSmtpPass').placeholder = cfg.hasSmtpPass ? '(saved — leave blank to keep)' : 'App password';
        $('cfgSmtpFrom').value = cfg.smtpFrom || '';
        $('cfgSmtpSecure').checked = Boolean(cfg.smtpSecure);

        toggleModeFields();
      }

      function toggleModeFields() {
        var mode = $('cfgDestMode').value;
        $('shareConfigGroup').classList.toggle('hidden', mode === 'webdav');
        $('webdavConfigGroup').classList.toggle('hidden', mode !== 'webdav');
      }

      function switchTab(name) {
        ui.activeTab = name;
        document.querySelectorAll('.ws-tab').forEach(function (b) {
          var on = b.dataset.tab === name;
          b.className = 'ws-tab px-4 py-2 rounded-xl text-xs sm:text-sm font-semibold transition cursor-pointer whitespace-nowrap ' +
            (on ? 'bg-slate-800 text-white' : 'text-slate-400 hover:text-slate-200');
        });
        document.querySelectorAll('.ws-panel').forEach(function (p) {
          p.classList.add('hidden'); p.classList.remove('flex');
        });
        var t = $('panel-' + name);
        if (t) { t.classList.remove('hidden'); t.classList.add('flex'); }
      }

      function openVideoPreview(fileId) {
        var vol = getActiveVolume();
        if (!vol) return;
        var f = vol.files.find(function (x) { return x.id === fileId; });
        if (!f) return;
        $('videoModalTitle').textContent = f.name;
        $('videoModalSub').textContent = f.relativePath + ' • ' + fmtBytes(f.size);
        var player = $('videoPlayer');
        player.pause();
        player.removeAttribute('src');
        if (f.isSimulated) {
          player.classList.add('hidden');
          $('videoSimNotice').classList.remove('hidden');
        } else if (f.isBrowserLocal && f.fileObj) {
          $('videoSimNotice').classList.add('hidden');
          player.classList.remove('hidden');
          if (!f.previewUrl) {
            f.previewUrl = URL.createObjectURL(f.fileObj);
            ui.objectUrls.push(f.previewUrl);
          }
          player.src = f.previewUrl;
          player.play().catch(function () {});
        } else {
          $('videoSimNotice').classList.add('hidden');
          player.classList.remove('hidden');
          player.src = '/api/preview/' + encodeURIComponent(f.id);
          player.play().catch(function () {});
        }
        $('videoModal').classList.remove('hidden');
        $('videoModal').classList.add('flex');
      }

      function openEmailModal(emailId) {
        var m = ui.sentEmails.find(function (e) { return e.id === emailId; });
        if (!m) return;
        $('emailModalStatus').textContent = m.deliveryStatus + ' • ' + new Date(m.timestamp).toLocaleString();
        var rows = m.files.map(function (f) {
          return '<tr><td class="py-1.5 pr-3 text-white font-medium">' + esc(f.name) + '</td>' +
            '<td class="py-1.5 pr-3 font-mono text-cyan-300">' + fmtBytes(f.size) + '</td>' +
            (m.includeSha256 ? '<td class="py-1.5 font-mono text-emerald-300">' + esc((f.sha256 || '').slice(0, 16)) + '...</td>' : '') + '</tr>';
        }).join('');
        $('emailModalContent').innerHTML =
          '<div class="p-3 rounded-xl bg-slate-950 border border-slate-800 space-y-1.5">' +
          '<div><span class="text-slate-500">From:</span> <span class="font-mono text-slate-200">' + esc(m.from) + '</span></div>' +
          '<div><span class="text-slate-500">To:</span> <span class="font-mono text-slate-200">' + esc(m.to.join(', ')) + '</span></div>' +
          '<div><span class="text-slate-500">Subject:</span> <strong class="text-white">' + esc(m.subject) + '</strong></div>' +
          '<div><span class="text-slate-500">QNAP Path:</span> <span class="font-mono text-emerald-300">' + esc(m.destinationPath) + '</span></div>' +
          (m.includeFileStation ? '<div><a href="' + esc(m.fileStationUrl) + '" target="_blank" rel="noopener" class="text-cyan-300 underline font-mono">Open in QNAP File Station &nearr;</a></div>' : '') +
          '</div>' +
          '<div class="p-3 rounded-xl bg-slate-800/50 border border-slate-700 overflow-x-auto">' +
          '<table class="w-full text-left border-collapse"><thead><tr class="border-b border-slate-700 text-slate-400">' +
          '<th class="pb-1.5">Filename</th><th class="pb-1.5">Size</th>' + (m.includeSha256 ? '<th class="pb-1.5">SHA-256</th>' : '') +
          '</tr></thead><tbody class="divide-y divide-slate-800">' + rows + '</tbody></table></div>';
        $('emailModal').classList.remove('hidden');
        $('emailModal').classList.add('flex');
      }

      function saveConfigFromForm() {
        var freqEl = document.querySelector('input[name="emailFreq"]:checked');
        var payload = {
          destMode: $('cfgDestMode').value,
          qnapSharePath: $('cfgSharePath').value.trim(),
          webdavUrl: $('cfgWebdavUrl').value.trim(),
          webdavUser: $('cfgWebdavUser').value.trim(),
          webdavPass: $('cfgWebdavPass').value,
          autoDateFolder: $('cfgAutoDate').checked,
          projectTag: $('cfgProjectTag').value.trim(),
          qnapWebUrl: $('cfgQnapWebUrl').value.trim(),
          emailEnabled: $('cfgEmailEnabled').checked,
          emailRecipients: $('cfgEmailRecipients').value.trim(),
          emailSubjectTemplate: $('cfgEmailSubject').value.trim(),
          emailFrequency: freqEl ? freqEl.value : 'batch',
          includeFileStation: $('cfgIncludeFS').checked,
          includeSha256: $('cfgIncludeSha').checked,
          smtpHost: $('cfgSmtpHost').value.trim(),
          smtpPort: Number($('cfgSmtpPort').value || 587),
          smtpUser: $('cfgSmtpUser').value.trim(),
          smtpPass: $('cfgSmtpPass').value,
          smtpFrom: $('cfgSmtpFrom').value.trim(),
          smtpSecure: $('cfgSmtpSecure').checked,
        };
        return apiJson('/api/config', 'POST', payload).then(function (res) {
          populateConfigForm(res.config);
          return res.config;
        });
      }

      // Bind DOM Events
      document.querySelectorAll('.ws-tab').forEach(function (btn) {
        btn.addEventListener('click', function () { switchTab(btn.dataset.tab); });
      });

      $('btnSelectLocalFolder').addEventListener('click', selectLocalSDFolder);
      $('btnSelectLocalFiles').addEventListener('click', function () {
        $('browserFilesInput').value = '';
        $('browserFilesInput').click();
      });
      $('browserFolderInput').addEventListener('change', function (e) {
        handleBrowserFileInputList(e.target.files, 'LOCAL_SD_CARD');
      });
      $('browserFilesInput').addEventListener('change', function (e) {
        handleBrowserFileInputList(e.target.files, 'SELECTED_VIDEOS');
      });

      $('btnScanNow').addEventListener('click', function () {
        apiJson('/api/volumes/scan', 'POST').then(function () {
          toast('Scanned server mount points for SD cards.', 'info');
        }).catch(function (e) { toast(e.message, 'error'); });
      });

      $('btnSimulateSD').addEventListener('click', function () {
        apiJson('/api/volumes/simulate', 'POST').then(function (res) {
          ui.activeVolumeId = res.volumeId;
          toast('Mounted simulated SD card with 6 sample clips.', 'success');
          switchTab('media');
        }).catch(function (e) { toast(e.message, 'error'); });
      });

      $('manualMountForm').addEventListener('submit', function (e) {
        e.preventDefault();
        var p = $('manualPathInput').value.trim();
        if (!p) return toast('Enter a server folder or SD card path to mount.', 'warning');
        apiJson('/api/volumes/mount', 'POST', { path: p }).then(function (res) {
          $('manualPathInput').value = '';
          ui.activeVolumeId = res.volumeId;
          toast('Mounted directory: ' + p, 'success');
          switchTab('media');
        }).catch(function (err) { toast(err.message, 'error'); });
      });

      $('volumesBar').addEventListener('click', function (e) {
        var ejectBtn = e.target.closest('[data-eject-id]');
        if (ejectBtn) {
          var eid = ejectBtn.dataset.ejectId;
          if (ejectBtn.dataset.ejectSource === 'browser') {
            ui.browserVolumes = ui.browserVolumes.filter(function (v) { return v.id !== eid; });
            if (ui.activeVolumeId === eid) ui.activeVolumeId = null;
            ui.selectedIds = {};
            renderVolumesAndMedia();
            toast('Local browser volume removed.', 'info');
          } else {
            apiJson('/api/volumes/' + encodeURIComponent(eid), 'DELETE')
              .then(function () { toast('Volume removed from workspace.', 'info'); });
          }
          return;
        }
        var volBtn = e.target.closest('[data-vol-id]');
        if (volBtn) {
          ui.activeVolumeId = volBtn.dataset.volId;
          ui.selectedIds = {};
          renderVolumesAndMedia();
        }
      });

      $('searchInput').addEventListener('input', function (e) { ui.search = e.target.value; renderVolumesAndMedia(); });
      $('sortSelect').addEventListener('change', function (e) { ui.sortBy = e.target.value; renderVolumesAndMedia(); });

      $('extFilterBar').addEventListener('click', function (e) {
        var b = e.target.closest('[data-ext]');
        if (b) { ui.extFilter = b.dataset.ext; renderVolumesAndMedia(); }
      });

      $('btnSelectAll').addEventListener('click', function () {
        getFilteredFiles().forEach(function (f) { ui.selectedIds[f.id] = true; });
        renderVolumesAndMedia();
      });

      $('btnClearSel').addEventListener('click', function () {
        ui.selectedIds = {};
        renderVolumesAndMedia();
      });

      $('mediaList').addEventListener('click', function (e) {
        var chk = e.target.closest('[data-check-id]');
        if (chk) {
          if (chk.checked) ui.selectedIds[chk.dataset.checkId] = true;
          else delete ui.selectedIds[chk.dataset.checkId];
          renderVolumesAndMedia();
          return;
        }
        var prev = e.target.closest('[data-preview-id]');
        if (prev) openVideoPreview(prev.dataset.previewId);
      });

      $('btnUploadSelected').addEventListener('click', function () {
        var vol = getActiveVolume();
        if (!vol) return;
        var selectedFiles = vol.files.filter(function (f) { return Boolean(ui.selectedIds[f.id]); });
        if (!selectedFiles.length) return;

        saveConfigFromForm().then(function () {
          if (vol.source === 'browser') {
            enqueueBrowserUploads(selectedFiles, vol);
            return;
          }
          var ids = selectedFiles.map(function (f) { return f.id; });
          return apiJson('/api/upload', 'POST', { fileIds: ids }).then(function (res) {
            toast('Queued ' + res.queued + ' video(s) for QNAP upload.', 'success');
            switchTab('queue');
          });
        }).catch(function (err) { toast(err.message, 'error'); });
      });

      $('queueList').addEventListener('click', function (e) {
        var c = e.target.closest('[data-cancel-job]');
        if (c) {
          var cid = c.dataset.cancelJob;
          var bJob = ui.browserJobs.find(function (j) { return j.jobId === cid; });
          if (bJob) {
            if (bJob.xhr) bJob.xhr.abort();
            else { bJob.status = 'cancelled'; renderQueue(); }
            return;
          }
          apiJson('/api/queue/' + encodeURIComponent(cid) + '/cancel', 'POST');
          return;
        }
        var r = e.target.closest('[data-retry-job]');
        if (r) {
          var rid = r.dataset.retryJob;
          var rbJob = ui.browserJobs.find(function (j) { return j.jobId === rid; });
          if (rbJob) {
            rbJob.status = 'queued';
            rbJob.progress = 0;
            rbJob.loadedBytes = 0;
            rbJob.errorMessage = '';
            delete ui.browserNotifiedBatches[rbJob.batchId];
            renderQueue();
            processBrowserUploadQueue();
            return;
          }
          apiJson('/api/queue/' + encodeURIComponent(rid) + '/retry', 'POST');
        }
      });

      $('btnRetryFailed').addEventListener('click', function () {
        var hasBrowserFailed = false;
        ui.browserJobs.forEach(function (j) {
          if (j.status === 'failed') {
            j.status = 'queued';
            j.progress = 0;
            j.loadedBytes = 0;
            j.errorMessage = '';
            delete ui.browserNotifiedBatches[j.batchId];
            hasBrowserFailed = true;
          }
        });
        if (hasBrowserFailed) {
          renderQueue();
          processBrowserUploadQueue();
        }
        apiJson('/api/queue/retry-failed', 'POST').then(function () { toast('Retrying failed uploads...', 'info'); });
      });

      $('btnClearDone').addEventListener('click', function () {
        ui.browserJobs = ui.browserJobs.filter(function (j) {
          return j.status === 'queued' || j.status === 'uploading' || j.status === 'failed';
        });
        renderQueue();
        apiJson('/api/queue/clear-done', 'POST');
      });

      $('activityList').addEventListener('click', function (e) {
        var btn = e.target.closest('[data-email-id]');
        if (btn) openEmailModal(btn.dataset.emailId);
      });

      $('btnClearActivity').addEventListener('click', function () {
        apiJson('/api/activity', 'DELETE');
      });

      $('cfgDestMode').addEventListener('change', toggleModeFields);
      document.querySelectorAll('.preset-btn').forEach(function (b) {
        b.addEventListener('click', function () { $('cfgSharePath').value = b.dataset.preset; });
      });

      $('configForm').addEventListener('submit', function (e) {
        e.preventDefault();
        saveConfigFromForm().then(function () {
          toast('QNAP & Email settings saved.', 'success');
        }).catch(function (err) { toast(err.message, 'error'); });
      });

      $('btnTestEmail').addEventListener('click', function () {
        saveConfigFromForm().then(function () {
          return apiJson('/api/test-email', 'POST');
        }).then(function (res) {
          toast('Test email processed: ' + res.email.deliveryStatus, 'success');
          switchTab('activity');
        }).catch(function (err) { toast(err.message, 'error'); });
      });

      $('btnCloseVideo').addEventListener('click', function () {
        $('videoPlayer').pause();
        $('videoPlayer').removeAttribute('src');
        $('videoModal').classList.add('hidden');
        $('videoModal').classList.remove('flex');
      });

      $('btnCloseEmail').addEventListener('click', function () {
        $('emailModal').classList.add('hidden');
        $('emailModal').classList.remove('flex');
      });

      // Hydrate Initial State + Live SSE Stream
      function connectSSE() {
        var es = new EventSource('/api/events');
        es.onopen = function () {
          $('sseDot').className = 'relative inline-block w-2.5 h-2.5 rounded-full bg-emerald-400 text-emerald-400 pulse-dot';
          $('sseStatus').textContent = 'Node Watcher Online';
        };
        es.onerror = function () {
          $('sseDot').className = 'relative inline-block w-2.5 h-2.5 rounded-full bg-rose-400 text-rose-400';
          $('sseStatus').textContent = 'Reconnecting...';
        };
        es.addEventListener('volumes', function (ev) {
          var data = JSON.parse(ev.data);
          ui.serverVolumes = data.volumes || [];
          if (!ui.activeVolumeId && data.activeVolumeId) {
            ui.activeVolumeId = data.activeVolumeId;
          }
          renderVolumesAndMedia();
        });
        es.addEventListener('queue', function (ev) {
          ui.serverQueue = JSON.parse(ev.data) || [];
          renderQueue();
        });
        es.addEventListener('activity', function (ev) {
          var data = JSON.parse(ev.data);
          ui.activityLogs = data.activityLogs || [];
          ui.sentEmails = data.sentEmails || [];
          renderActivity();
        });
        es.addEventListener('config', function (ev) {
          populateConfigForm(JSON.parse(ev.data));
        });
      }

      apiJson('/api/state').then(function (data) {
        ui.serverVolumes = data.volumes.volumes || [];
        ui.activeVolumeId = data.volumes.activeVolumeId;
        ui.serverQueue = data.queue || [];
        ui.activityLogs = data.activityLogs || [];
        ui.sentEmails = data.sentEmails || [];
        populateConfigForm(data.config);
        renderVolumesAndMedia();
        renderQueue();
        renderActivity();
        connectSSE();
      }).catch(function (err) {
        toast('Failed to initialize app: ' + err.message, 'error');
      });
    })();
  </script>
</body>
</html>`;

// ============================================================================
// 8. HTTP SERVER & REST / SSE / RANGE STREAMING ROUTES
// ============================================================================

function readJsonBody(req) {
  return new Promise((resolve, reject) => {
    let raw = '';
    req.on('data', (chunk) => {
      raw += chunk;
      if (raw.length > 2 * 1024 * 1024) {
        reject(new Error('Request payload too large.'));
        req.destroy();
      }
    });
    req.on('end', () => {
      if (!raw.trim()) return resolve({});
      try {
        resolve(JSON.parse(raw));
      } catch (_) {
        reject(new Error('Invalid JSON payload.'));
      }
    });
    req.on('error', reject);
  });
}

function sendJson(res, statusCode, payload) {
  const body = JSON.stringify(payload);
  res.writeHead(statusCode, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(body),
    'Cache-Control': 'no-store',
  });
  res.end(body);
}

async function handleVideoRangePreview(req, res, fileId) {
  const fileRecord = state.filesById.get(fileId);
  if (!fileRecord || !fileRecord.fullPath) {
    return sendJson(res, 404, { error: 'Video file not found on mounted media.' });
  }

  try {
    const stat = await fsp.stat(fileRecord.fullPath);
    const fileSize = stat.size;
    const contentType = MIME_TYPES[fileRecord.ext.toLowerCase()] || 'application/octet-stream';
    const range = req.headers.range;

    if (range) {
      const parts = range.replace(/bytes=/, '').split('-');
      const start = parseInt(parts[0], 10);
      const end = parts[1] ? Math.min(fileSize - 1, parseInt(parts[1], 10)) : Math.min(fileSize - 1, start + 4 * 1024 * 1024);

      if (Number.isNaN(start) || start >= fileSize || end < start) {
        res.writeHead(416, { 'Content-Range': `bytes */${fileSize}` });
        return res.end();
      }

      res.writeHead(206, {
        'Content-Range': `bytes ${start}-${end}/${fileSize}`,
        'Accept-Ranges': 'bytes',
        'Content-Length': end - start + 1,
        'Content-Type': contentType,
      });
      fs.createReadStream(fileRecord.fullPath, { start, end }).pipe(res);
    } else {
      res.writeHead(200, {
        'Content-Length': fileSize,
        'Content-Type': contentType,
        'Accept-Ranges': 'bytes',
      });
      fs.createReadStream(fileRecord.fullPath).pipe(res);
    }
  } catch (err) {
    sendJson(res, 500, { error: `Preview failed: ${err.message}` });
  }
}

const sdWatcher = new SDCardWatcher(config.watchIntervalMs);

const server = http.createServer(async (req, res) => {
  const parsedUrl = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  const pathname = parsedUrl.pathname;
  const method = req.method;

  try {
    // 1. Embedded Web UI
    if (method === 'GET' && pathname === '/') {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      return res.end(WEB_UI_HTML);
    }

    // 2. Health Endpoint
    if (method === 'GET' && pathname === '/api/health') {
      return sendJson(res, 200, {
        ok: true,
        service: 'SD-to-QNAP Node.js Utility',
        platform: process.platform,
        volumesDetected: state.volumes.size,
      });
    }

    // 3. Initial Snapshot State
    if (method === 'GET' && pathname === '/api/state') {
      return sendJson(res, 200, {
        config: getPublicConfig(),
        volumes: serializeVolumes(),
        queue: serializeQueue(),
        activityLogs: state.activityLogs,
        sentEmails: state.sentEmails,
      });
    }

    // 4. Server-Sent Events (SSE) Stream
    if (method === 'GET' && pathname === '/api/events') {
      res.writeHead(200, {
        'Content-Type': 'text/event-stream',
        'Cache-Control': 'no-cache, no-transform',
        Connection: 'keep-alive',
      });
      res.write(': connected\n\n');
      sseClients.add(res);
      req.on('close', () => sseClients.delete(res));
      return;
    }

    // 5. Video Stream Preview (HTTP 206 Partial Content)
    if (method === 'GET' && pathname.startsWith('/api/preview/')) {
      const fileId = decodeURIComponent(pathname.slice('/api/preview/'.length));
      return await handleVideoRangePreview(req, res, fileId);
    }

    // 6. Trigger Immediate SD Card Scan
    if (method === 'POST' && pathname === '/api/volumes/scan') {
      await sdWatcher.pollOnce();
      return sendJson(res, 200, { ok: true, volumes: serializeVolumes() });
    }

    // 7. Mount Manual Directory Path
    if (method === 'POST' && pathname === '/api/volumes/mount') {
      const body = await readJsonBody(req);
      if (!body.path) return sendJson(res, 400, { error: 'Missing directory path.' });
      const vol = await mountManualDirectory(body.path);
      return sendJson(res, 200, { ok: true, volumeId: vol.id, fileCount: vol.files.length });
    }

    // 8. Mount Simulated Demo SD Card
    if (method === 'POST' && pathname === '/api/volumes/simulate') {
      const vol = mountSimulatedSDCard();
      return sendJson(res, 200, { ok: true, volumeId: vol.id, fileCount: vol.files.length });
    }

    // 9. Remove / Eject Volume from UI
    if (method === 'DELETE' && pathname.startsWith('/api/volumes/')) {
      const volumeId = decodeURIComponent(pathname.slice('/api/volumes/'.length));
      removeVolume(volumeId);
      return sendJson(res, 200, { ok: true });
    }

    // 10. Update QNAP & SMTP Configuration
    if (method === 'POST' && pathname === '/api/config') {
      const body = await readJsonBody(req);
      if (['share', 'webdav', 'simulation'].includes(body.destMode)) config.destMode = body.destMode;
      if (typeof body.qnapSharePath === 'string' && body.qnapSharePath.trim()) config.qnapSharePath = body.qnapSharePath.trim();
      if (typeof body.webdavUrl === 'string' && body.webdavUrl.trim()) config.webdavUrl = body.webdavUrl.trim().replace(/\/+$/, '');
      if (typeof body.webdavUser === 'string') config.webdavUser = body.webdavUser.trim();
      if (typeof body.webdavPass === 'string' && body.webdavPass.length > 0) config.webdavPass = body.webdavPass;
      if (typeof body.autoDateFolder === 'boolean') config.autoDateFolder = body.autoDateFolder;
      if (typeof body.projectTag === 'string') config.projectTag = body.projectTag.trim();
      if (typeof body.qnapWebUrl === 'string' && body.qnapWebUrl.trim()) config.qnapWebUrl = body.qnapWebUrl.trim().replace(/\/+$/, '');

      if (typeof body.emailEnabled === 'boolean') config.emailEnabled = body.emailEnabled;
      if (typeof body.emailRecipients === 'string') config.emailRecipients = body.emailRecipients.trim();
      if (typeof body.emailSubjectTemplate === 'string' && body.emailSubjectTemplate.trim()) config.emailSubjectTemplate = body.emailSubjectTemplate.trim();
      if (['batch', 'per-video'].includes(body.emailFrequency)) config.emailFrequency = body.emailFrequency;
      if (typeof body.includeFileStation === 'boolean') config.includeFileStation = body.includeFileStation;
      if (typeof body.includeSha256 === 'boolean') config.includeSha256 = body.includeSha256;

      if (typeof body.smtpHost === 'string') config.smtpHost = body.smtpHost.trim();
      if (body.smtpPort) config.smtpPort = Number(body.smtpPort);
      if (typeof body.smtpSecure === 'boolean') config.smtpSecure = body.smtpSecure;
      if (typeof body.smtpUser === 'string') config.smtpUser = body.smtpUser.trim();
      if (typeof body.smtpPass === 'string' && body.smtpPass.length > 0) config.smtpPass = body.smtpPass;
      if (typeof body.smtpFrom === 'string' && body.smtpFrom.trim()) config.smtpFrom = body.smtpFrom.trim();

      const pubCfg = getPublicConfig();
      broadcastSSE('config', pubCfg);
      return sendJson(res, 200, { ok: true, config: pubCfg });
    }

    // 10b. Direct Browser-to-Server Binary Stream Upload (for OpenShift / remote clients)
    if (method === 'POST' && pathname === '/api/upload/stream') {
      return await handleBrowserStreamUpload(req, res, parsedUrl);
    }

    // 10c. Trigger Consolidated Batch Email After Browser Finishes Uploading a Batch
    if (method === 'POST' && pathname === '/api/upload/batch-complete') {
      const body = await readJsonBody(req);
      const batchId = body.batchId;
      if (!batchId) return sendJson(res, 400, { error: 'Missing batchId.' });

      if (config.emailEnabled && config.emailFrequency === 'batch') {
        const unsentDone = state.queue.filter(
          (j) => j.batchId === batchId && j.status === 'uploaded' && !j.emailSent
        );
        if (unsentDone.length > 0) {
          unsentDone.forEach((j) => { j.emailSent = true; });
          await dispatchEmailNotification(
            unsentDone,
            unsentDone[0].destinationPath,
            unsentDone[0].volumeName
          ).catch((err) => {
            logActivity('email', 'Email Dispatch Error', err.message, 'error');
          });
          return sendJson(res, 200, { ok: true, emailed: unsentDone.length });
        }
      }
      return sendJson(res, 200, { ok: true, emailed: 0 });
    }

    // 11. Enqueue Selected Video Files for Upload
    if (method === 'POST' && pathname === '/api/upload') {
      const body = await readJsonBody(req);
      const fileIds = Array.isArray(body.fileIds) ? body.fileIds : [];
      if (!fileIds.length) return sendJson(res, 400, { error: 'No video files selected.' });

      const destPath = resolveDestinationPath();
      const batchId = uid('batch');
      const newJobs = [];

      for (const fid of fileIds) {
        const f = state.filesById.get(fid);
        if (!f) continue;
        const vol = state.volumes.get(f.volumeId);
        newJobs.push({
          jobId: uid('job'),
          batchId,
          fileId: f.id,
          name: f.name,
          relativePath: f.relativePath,
          fullPath: f.fullPath,
          ext: f.ext,
          size: f.size,
          volumeName: vol ? vol.name : 'SD_CARD',
          destinationPath: destPath,
          destMode: config.destMode,
          status: 'queued',
          progress: 0,
          loadedBytes: 0,
          speedBps: 0,
          sha256: '',
          errorMessage: '',
          startedAt: null,
          completedAt: null,
          abortHandle: null,
          emailSent: false,
        });
      }

      if (!newJobs.length) return sendJson(res, 404, { error: 'Selected files are no longer mounted.' });

      state.queue.unshift(...newJobs);
      logActivity(
        'transfer',
        `Queued ${newJobs.length} video(s) for QNAP upload`,
        `Mode: ${config.destMode} → ${destPath}`,
        'info'
      );
      broadcastSSE('queue', serializeQueue());
      processQueueLoop();

      return sendJson(res, 200, { ok: true, queued: newJobs.length, batchId });
    }

    // 12. Queue Management (Cancel, Retry, Clear)
    if (method === 'POST' && pathname === '/api/queue/retry-failed') {
      for (const j of state.queue) {
        if (j.status === 'failed') {
          j.status = 'queued';
          j.progress = 0;
          j.loadedBytes = 0;
          j.errorMessage = '';
          j.destMode = config.destMode;
          j.destinationPath = resolveDestinationPath();
        }
      }
      broadcastSSE('queue', serializeQueue());
      processQueueLoop();
      return sendJson(res, 200, { ok: true });
    }

    if (method === 'POST' && pathname === '/api/queue/clear-done') {
      state.queue = state.queue.filter((j) => j.status === 'queued' || j.status === 'uploading' || j.status === 'failed');
      broadcastSSE('queue', serializeQueue());
      return sendJson(res, 200, { ok: true });
    }

    if (method === 'POST' && pathname.startsWith('/api/queue/') && pathname.endsWith('/cancel')) {
      const jobId = decodeURIComponent(pathname.slice('/api/queue/'.length, -'/cancel'.length));
      const job = state.queue.find((j) => j.jobId === jobId);
      if (job) {
        if (job.status === 'uploading' && typeof job.abortHandle === 'function') {
          job.abortHandle();
        } else if (job.status === 'queued') {
          job.status = 'cancelled';
          broadcastSSE('queue', serializeQueue());
        }
      }
      return sendJson(res, 200, { ok: true });
    }

    if (method === 'POST' && pathname.startsWith('/api/queue/') && pathname.endsWith('/retry')) {
      const jobId = decodeURIComponent(pathname.slice('/api/queue/'.length, -'/retry'.length));
      const job = state.queue.find((j) => j.jobId === jobId);
      if (job && (job.status === 'failed' || job.status === 'cancelled')) {
        job.status = 'queued';
        job.progress = 0;
        job.loadedBytes = 0;
        job.errorMessage = '';
        job.destMode = config.destMode;
        job.destinationPath = resolveDestinationPath();
        broadcastSSE('queue', serializeQueue());
        processQueueLoop();
      }
      return sendJson(res, 200, { ok: true });
    }

    // 13. Send Test Email
    if (method === 'POST' && pathname === '/api/test-email') {
      const sampleJob = {
        name: 'TEST_CLIP_4K.MP4',
        size: 128 * 1024 * 1024,
        sha256: crypto.createHash('sha256').update('qnap-test-clip').digest('hex'),
      };
      const email = await dispatchEmailNotification([sampleJob], resolveDestinationPath(), 'TEST_SD_VOLUME', true);
      return sendJson(res, 200, { ok: true, email });
    }

    // 14. Clear Activity Log
    if (method === 'DELETE' && pathname === '/api/activity') {
      state.activityLogs = [];
      state.sentEmails = [];
      broadcastSSE('activity', { activityLogs: [], sentEmails: [] });
      return sendJson(res, 200, { ok: true });
    }

    sendJson(res, 404, { error: 'Route not found' });
  } catch (err) {
    console.error('[HTTP Error]', method, pathname, err);
    sendJson(res, 500, { error: err.message || 'Internal server error' });
  }
});

// ============================================================================
// 9. SERVER STARTUP & GRACEFUL SHUTDOWN
// ============================================================================

// Disable Node's default 5-minute request timeout so multi-GB 4K uploads never abort mid-stream
server.requestTimeout = 0;

server.listen(config.port, config.host, () => {
  console.log('================================================================');
  console.log(' SD-to-QNAP Media Ingest Utility (Node.js)');
  console.log('================================================================');
  console.log(` Web UI:       http://localhost:${config.port}`);
  console.log(` Transfer Mode:${config.destMode}`);
  console.log(` QNAP Target:  ${resolveDestinationPath()}`);
  console.log(` SMTP Host:    ${config.smtpHost || '(Dry-Run preview mode — configure in UI or env)'}`);
  console.log(` SD Watcher:   Active (${process.platform}, polling every ${config.watchIntervalMs}ms)`);
  console.log('================================================================');

  logActivity(
    'system',
    'Node.js Ingest Server Started',
    `Listening on port ${config.port}. Watching removable media on ${process.platform}.`,
    'info'
  );
  sdWatcher.start();
});

function shutdown(signal) {
  console.log(`\nReceived ${signal}. Shutting down SD-to-QNAP utility...`);
  sdWatcher.stop();
  for (const client of sseClients) {
    try { client.end(); } catch (_) {}
  }
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 2000);
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));