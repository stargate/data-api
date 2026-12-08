#!/usr/bin/env node
// Serve the live presentation and optionally capture the browser into an MP4.
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { constants } from 'node:fs';
import fs from 'node:fs/promises';
import http from 'node:http';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';

const args = parseArgs({
  options: {
    events: { type: 'string' },
    record: { type: 'string' },
    slide: { type: 'string' },
    port: { type: 'string', default: '18184' },
    chrome: { type: 'string' },
    help: { type: 'boolean' },
  },
}).values;
if (args.help || !args.events) {
  console.log(
    'node stage.mjs --events FILE [--record NEW.mp4] [--slide NEW.png] [--port 18184] [--chrome EXECUTABLE]',
  );
  process.exit(args.help ? 0 : 2);
}
const root = path.dirname(fileURLToPath(import.meta.url));
const port = Number(args.port);
const origin = 'http://127.0.0.1:' + port;
const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const signals = new AbortController();
let browser, ffmpeg, profile;
function stop() {
  signals.abort();
  browser?.kill();
  ffmpeg?.stdin.end();
  ffmpeg?.kill();
}
process.once('SIGTERM', stop);
process.once('SIGINT', stop);

const assets = new Map([
  ['/', ['stage.html', 'text/html']],
  ['/stage.html', ['stage.html', 'text/html']],
  ['/stage.js', ['stage.js', 'text/javascript']],
  ['/stage.css', ['stage.css', 'text/css']],
]);
async function eventPage(after) {
  let handle;
  try {
    handle = await fs.open(args.events, 'r');
    const stat = await handle.stat();
    if (after < 0 || after > stat.size || !Number.isSafeInteger(after))
      throw Error('Invalid offset');
    const buf = Buffer.alloc(stat.size - after);
    const { bytesRead } = await handle.read(buf, 0, buf.length, after);
    const end = buf.subarray(0, bytesRead).lastIndexOf(10) + 1;
    const lines = buf.subarray(0, end).toString('utf8').split('\n').filter(Boolean);
    return { next: after + end, events: lines.map((line) => JSON.parse(line)) };
  } catch (e) {
    if (e.code === 'ENOENT') return { next: 0, events: [] };
    throw e;
  } finally {
    await handle?.close();
  }
}
const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url, origin);
    if (req.method !== 'GET') {
      res.writeHead(405).end();
      return;
    }
    if (url.pathname === '/events') {
      const page = await eventPage(Number(url.searchParams.get('after') || 0));
      res
        .writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' })
        .end(JSON.stringify(page));
      return;
    }
    const asset = assets.get(url.pathname);
    if (!asset) {
      res.writeHead(404).end();
      return;
    }
    const body = await fs.readFile(path.join(root, asset[0]));
    res
      .writeHead(200, { 'content-type': asset[1] + '; charset=utf-8', 'cache-control': 'no-store' })
      .end(body);
  } catch (e) {
    console.error(e.message);
    res.writeHead(500).end('Unable to read the local presentation.');
  }
});
signals.signal.addEventListener('abort', () => server.close());
async function chromeExecutable() {
  const candidates = [
    args.chrome,
    process.env.CHROME_PATH,
    '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
    '/usr/bin/google-chrome',
    '/usr/bin/chromium',
  ].filter(Boolean);
  for (const name of candidates) {
    try {
      await fs.access(name, constants.X_OK);
      return name;
    } catch {}
  }
  throw Error('Chrome executable missing. Pass --chrome /path/to/chrome.');
}
async function ensureNew(file) {
  if (!file) return;
  try {
    await fs.access(file);
    throw Error('Output exists: ' + file);
  } catch (e) {
    if (e.code !== 'ENOENT') throw e;
  }
  await fs.access(path.dirname(path.resolve(file)), constants.W_OK);
}
function devtools(proc) {
  let buffer = Buffer.alloc(0),
    counter = 0;
  const pending = new Map();
  proc.stdio[4].on('data', (part) => {
    buffer = Buffer.concat([buffer, part]);
    for (let end; (end = buffer.indexOf(0)) >= 0; ) {
      const message = JSON.parse(buffer.subarray(0, end).toString('utf8'));
      buffer = buffer.subarray(end + 1);
      const wait = pending.get(message.id);
      if (!wait) continue;
      pending.delete(message.id);
      clearTimeout(wait.timer);
      if (message.error) wait.reject(Error(message.error.message));
      else wait.resolve(message.result);
    }
  });
  const fail = (e) => {
    for (const item of pending.values()) {
      clearTimeout(item.timer);
      item.reject(e);
    }
    pending.clear();
  };
  proc.once('error', fail);
  proc.once('exit', (code, signal) => fail(Error('Chrome exited ' + (signal || code))));
  proc.stdio[3].on('error', fail);
  return (method, params = {}, sessionId) =>
    new Promise((resolve, reject) => {
      if (proc.exitCode !== null || proc.signalCode)
        return reject(Error('Chrome is no longer running'));
      const id = ++counter;
      const timer = setTimeout(() => {
        pending.delete(id);
        reject(Error('Chrome timed out on ' + method));
      }, 20000);
      pending.set(id, { resolve, reject, timer });
      proc.stdio[3].write(JSON.stringify({ id, method, params, sessionId }) + '\0');
    });
}
async function record() {
  await ensureNew(args.record);
  await ensureNew(args.slide);
  if (args.record) {
    const current = await eventPage(0);
    if (current.events.length)
      throw Error('Start recording with an empty event file before launching the live run.');
  }
  profile = await fs.mkdtemp(path.join(os.tmpdir(), 'data-api-mcp-capture-'));
  browser = spawn(
    await chromeExecutable(),
    [
      '--headless',
      '--remote-debugging-pipe',
      '--disable-background-networking',
      '--disable-background-timer-throttling',
      '--disable-renderer-backgrounding',
      '--disable-sync',
      '--disable-extensions',
      '--no-first-run',
      '--no-default-browser-check',
      '--mute-audio',
      '--user-data-dir=' + profile,
      'about:blank',
    ],
    { stdio: ['ignore', 'ignore', 'pipe', 'pipe', 'pipe'] },
  );
  let diagnostic = '';
  browser.stderr.on('data', (b) => {
    diagnostic = (diagnostic + b).slice(-1400);
  });
  try {
    const cmd = devtools(browser);
    const { targetId } = await cmd('Target.createTarget', { url: 'about:blank' });
    const { sessionId } = await cmd('Target.attachToTarget', { targetId, flatten: true });
    const send = (method, params = {}) => cmd(method, params, sessionId);
    await send('Page.enable');
    await send('Emulation.setDeviceMetricsOverride', {
      width: 1920,
      height: 1080,
      deviceScaleFactor: 1,
      mobile: false,
    });
    await send('Page.navigate', { url: origin + '/?pace=record' });
    const status = async () => {
      const val = await send('Runtime.evaluate', {
        expression: 'window.captureState?.()',
        returnByValue: true,
      });
      return val.result.value;
    };
    let state;
    for (let i = 0; i < 100 && !state; i++) {
      await delay(100);
      state = await status();
    }
    if (!state || state.scene !== 'opening') throw Error('Opening slide did not load.');
    const snap = async (format) =>
      Buffer.from(
        (
          await send('Page.captureScreenshot', {
            format,
            ...(format === 'jpeg' ? { quality: 90 } : {}),
            fromSurface: true,
          })
        ).data,
        'base64',
      );
    if (args.slide) await fs.writeFile(args.slide, await snap('png'), { flag: 'wx' });
    if (!args.record) return;
    // The browser presents at a reading pace. Record the rendered surface on a wall clock.
    const fps = 3;
    ffmpeg = spawn(
      'ffmpeg',
      [
        '-hide_banner',
        '-loglevel',
        'error',
        '-nostdin',
        '-n',
        '-f',
        'image2pipe',
        '-framerate',
        String(fps),
        '-vcodec',
        'mjpeg',
        '-i',
        'pipe:0',
        '-an',
        '-c:v',
        'libx264',
        '-preset',
        'veryfast',
        '-crf',
        '17',
        '-pix_fmt',
        'yuv420p',
        '-r',
        '24',
        '-movflags',
        '+faststart',
        '-metadata',
        'title=Did every order make it in?',
        '-metadata',
        'comment=Captured from a live local MCP run. The trace is paced for reading.',
        args.record,
      ],
      { stdio: ['pipe', 'ignore', 'inherit'] },
    );
    let encoderError;
    ffmpeg.once('error', (e) => {
      encoderError = e;
    });
    ffmpeg.stdin.on('error', (e) => {
      encoderError = e;
    });
    const finished = once(ffmpeg, 'close');
    let frame = 0;
    let lastCue = '';
    const start = performance.now();
    while (!signals.signal.aborted) {
      if (encoderError) throw encoderError;
      if (ffmpeg.exitCode !== null) throw Error('Video encoder stopped with ' + ffmpeg.exitCode);
      const bytes = await snap('jpeg');
      if (!ffmpeg.stdin.write(bytes)) await once(ffmpeg.stdin, 'drain');
      frame++;
      if (frame === 1) console.log('CAPTURE READY · 1920 × 1080 · ' + args.record);
      state = await status();
      const cue = state?.scene === 'session' ? state.cue : state?.scene;
      if (cue && cue !== lastCue) {
        console.log('Frame ' + (frame / fps).toFixed(1) + 's · ' + cue);
        lastCue = cue;
      }
      if (state?.done) break;
      await delay(Math.max(0, start + (frame * 1000) / fps - performance.now()));
    }
    if (signals.signal.aborted) throw Error('Capture interrupted');
    ffmpeg.stdin.end();
    const [code] = await finished;
    if (code !== 0) throw Error('ffmpeg exited ' + code);
    console.log(
      'CAPTURE COMPLETE · ' +
        frame +
        ' browser frames · ' +
        (frame / fps).toFixed(1) +
        ' s · ' +
        args.record,
    );
  } catch (e) {
    if (diagnostic) console.error(diagnostic);
    throw e;
  }
}
try {
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, '127.0.0.1', resolve);
  });
  console.log('LIVE STAGE ' + origin + '/?pace=live');
  if (args.record || args.slide) await record();
  else await once(server, 'close');
} catch (e) {
  console.error(e.message);
  process.exitCode = 1;
} finally {
  server.close();
  server.closeAllConnections();
  if (browser && browser.exitCode === null && !browser.signalCode) {
    const exited = once(browser, 'close');
    browser.kill();
    await Promise.race([exited, delay(1200)]);
  }
  if (ffmpeg && ffmpeg.exitCode === null && !ffmpeg.signalCode) {
    ffmpeg.stdin.destroy();
    ffmpeg.kill();
  }
  if (profile)
    await fs
      .rm(profile, { recursive: true, force: true, maxRetries: 3, retryDelay: 150 })
      .catch(() => {});
}
