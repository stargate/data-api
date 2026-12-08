'use strict';

const el = (id) => document.getElementById(id);
const set = (id, value) => {
  el(id).textContent = value ?? '';
};
const scenes = ['opening', 'session', 'finish'];
function scene(id) {
  for (const name of scenes) el(name).classList.toggle('on', name === id);
}
function fit() {
  const scale = Math.min(innerWidth / 1600, innerHeight / 900);
  Object.assign(el('screen').style, {
    transform: 'scale(' + scale + ')',
    left: (innerWidth - 1600 * scale) / 2 + 'px',
    top: (innerHeight - 900 * scale) / 2 + 'px',
  });
}
onresize = fit;
fit();

const requests = new Map();
const snippets = {};
const columns = new Map();
const histories = { builder: [], worker: [] };
const eventsQueue = [];
const live = new URLSearchParams(location.search).get('pace') === 'live';
let currentExchange = {};
let offset = 0;
let doneAt = 0;
let held = new URLSearchParams(location.search).get('pace') === 'manual';
let nextAt = performance.now() + (live ? 750 : 14000);

function selectRole(role) {
  set('actorTitle', role === 'worker' ? 'Worker session' : 'Builder session');
  set('actorRole', 'demo_' + role);
  set('location', role === 'worker' ? 'Worker / Codex' : 'Builder / Codex');
  set('scope', 'release_demo');
  el('wireCard').classList.remove('denied-rule');
}
function actor(label, text, schema = false) {
  el('actorText').classList.toggle('schema', schema);
  set('actorText', text);
  const body = el('actorText');
  set('actorLabel', body.scrollHeight > body.clientHeight + 2 ? label + ' · excerpt' : label);
}
function history(role, name, status) {
  const list = histories[role];
  if (list.at(-1)?.name === name && status !== 'requested') list.at(-1).status = status;
  else list.push({ name, status });
  const items = list.slice(-3).map((item) => {
    const li = document.createElement('li'),
      tool = document.createElement('b'),
      state = document.createElement('span');
    tool.textContent = item.name;
    state.textContent = item.status;
    if (item.status === 'error') state.className = 'denied';
    li.append(tool, state);
    return li;
  });
  el('activity').replaceChildren(...items);
}
el('showRaw').onclick = () => {
  held = true;
  el('raw').hidden = false;
  set('rawBody', JSON.stringify(currentExchange, null, 2));
};
function closeRaw() {
  if (!el('raw').hidden) {
    el('raw').hidden = true;
    held = false;
  }
}
el('closeRaw').onclick = closeRaw;
onkeydown = (e) => {
  if (e.key === 'Escape') closeRaw();
  if (e.code === 'Space' && e.target.tagName !== 'BUTTON' && el('raw').hidden) {
    held = !held;
    e.preventDefault();
  }
  if (e.code === 'ArrowRight' && el('raw').hidden) {
    held = true;
    advance();
    e.preventDefault();
  }
};

const captions = {
  'server/discover': 'Codex asks the Data API which MCP protocol revision it supports.',
  'tools/list': 'Codex asks the endpoint which tools it offers and reads their input schemas.',
  listTables: 'The builder checks which tables already exist in the demo keyspace.',
  createTable: 'The first receipt identifies a batch and records its status.',
  alterTable:
    'A completed import can still be short. The builder adds the expected and imported counts.',
  insertOne: 'The worker writes the importer’s measured counts into the batch receipt.',
  updateOne: 'The worker updates the batch receipt with the importer’s measured counts.',
  dropTable:
    'The cleanup rule names the receipt table. The worker sends that exact name to the database.',
  find: 'Using the same credentials, the worker reads the receipt after the cleanup attempt.',
  findOne: 'Using the same credentials, the worker reads the receipt after the cleanup attempt.',
};
function title(name, role) {
  if (name === 'server/discover') return 'Connect to the Data API';
  const names = {
    'tools/list': 'Discover the tools',
    listTables: 'Inspect the keyspace',
    createTable: 'Create the batch receipt',
    alterTable: 'Count what actually arrived',
    dropTable: 'Run the cleanup rule',
  };
  if (['find', 'findOne'].includes(name) && role === 'worker') return 'Read the receipt back';
  return names[name] || (role === 'worker' ? 'Record the import' : 'Build the receipt');
}
function compact(value) {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return JSON.stringify(value);
  return (
    '{\n' +
    Object.entries(value)
      .map(([k, v]) => '  ' + JSON.stringify(k) + ': ' + JSON.stringify(v))
      .join(',\n') +
    '\n}'
  );
}
function shortArgs(value) {
  if (!value || !Object.keys(value).length) return '';
  return compact(value);
}
function summarize(response, name, role) {
  if (!response) return '';
  if ('code' in response && 'message' in response) return compact(response);
  if (name === 'server/discover') {
    const info = response._meta?.['io.modelcontextprotocol/serverInfo'];
    return compact({
      server: info?.name,
      version: info?.version,
      supportedVersions: response.supportedVersions,
    });
  }
  if (name === 'tools/list') {
    const all = response.tools || [];
    const schema = all.find((t) => t.name === (role === 'worker' ? 'insertOne' : 'createTable'));
    const rows = [all.length + ' tools on this page'];
    if (schema) {
      rows.push('', schema.name + ' · input schema');
      for (const [field, def] of Object.entries(schema.inputSchema?.properties || {})) {
        const type =
          def.type ||
          (def.anyOf || [])
            .map((x) => x.type)
            .filter(Boolean)
            .join(' | ');
        rows.push('  ' + field + (type ? '  ' + type : ''));
      }
    } else
      rows.push(
        all
          .slice(0, 4)
          .map((t) => t.name)
          .join(' · '),
      );
    return rows.join('\n');
  }
  const structured = response.structuredContent || {},
    errors = structured.errors || [];
  if (errors.length) {
    const e = errors[0];
    return (
      'isError: ' +
      response.isError +
      '\nstructuredContent.errors[0]\n' +
      compact({ scope: e.scope, errorCode: e.errorCode, title: e.title })
    );
  }
  if (structured.documents) return compact({ documents: structured.documents });
  if (structured.document) return compact({ document: structured.document });
  if (response._meta?.status) return compact(response._meta.status);
  if (response.content?.length) return String(response.content[0].text || '').slice(0, 260);
  return compact(response.error || structured);
}
function wire(e) {
  const key = JSON.stringify([e.role, e.id]);
  const req = e.kind === 'request' ? e : requests.get(key);
  if (e.kind === 'request') requests.set(key, e);
  const name = e.tool || req?.tool || e.method;
  const res = e.kind === 'response' ? e.result || e.error : null;
  currentExchange = res ? { request: req, response: e } : { request: e };
  scene('session');
  selectRole(e.role);
  set('storyTitle', title(name, e.role));
  set('requestLabel', e.method === 'tools/call' ? 'tools/call · request arguments' : 'MCP request');
  set('wireTool', name);
  set('args', shortArgs(req?.arguments));
  set('replyLabel', res ? 'Response · selected fields' : '');
  set('reply', summarize(res, name, e.role));
  const denied = Boolean(
    res?.structuredContent?.errors?.some((x) => x.errorCode === 'UNAUTHORIZED_ACCESS'),
  );
  el('reply').classList.toggle('denied', denied);
  el('wireCard').classList.toggle('denied-rule', denied);
  const caption =
    ['find', 'findOne'].includes(name) && e.role !== 'worker'
      ? 'The builder reads the current table through the Data API.'
      : captions[name];
  set(
    'caption',
    denied
      ? 'Cassandra denies the drop. The worker reads UNAUTHORIZED_ACCESS from the structured response.'
      : caption || 'The session calls a Data API tool using its own database credentials.',
  );
  const snippet = snippets[e.role];
  if (snippet) actor(snippet.label, snippet.text);
  else actor('Observed MCP request', name);
  if (
    e.role === 'builder' &&
    res?.isError === false &&
    ['createTable', 'alterTable'].includes(name)
  ) {
    const change =
      name === 'createTable'
        ? req?.arguments?.definition?.columns
        : req?.arguments?.operation?.add?.columns;
    if (change) {
      if (name === 'createTable') columns.clear();
      for (const [field, def] of Object.entries(change))
        columns.set(field, typeof def === 'string' ? def : def.type);
      const rows = [...columns].map(
        ([field, type]) =>
          (name === 'alterTable' && field in change ? '+ ' : '  ') + field.padEnd(17) + type,
      );
      actor(
        name === 'createTable' ? 'Table created · columns' : 'Table updated · columns',
        rows.join('\n'),
        true,
      );
    }
  }
  history(e.role, name, res ? (res.isError || e.error ? 'error' : 'response') : 'requested');
  if (name === 'dropTable') return res ? 8500 : 7000;
  if (res && ['createTable', 'alterTable'].includes(name)) return 5200;
  if (name === 'tools/list' && !res) return 650;
  return res ? 3900 : 2600;
}
function clearWire() {
  for (const id of ['requestLabel', 'wireTool', 'args', 'replyLabel', 'reply']) set(id, '');
  currentExchange = {};
}
function handle(e) {
  if (['request', 'response'].includes(e.kind)) {
    return ['builder', 'worker'].includes(e.role) &&
      ['server/discover', 'tools/list', 'tools/call'].includes(e.method)
      ? wire(e)
      : 0;
  }
  if (['prompt', 'message'].includes(e.kind) && ['builder', 'worker'].includes(e.role) && e.text) {
    const label =
      e.kind === 'prompt'
        ? e.role === 'worker'
          ? 'Importer → worker'
          : 'Builder prompt'
        : 'Codex';
    const switched = el('actorRole').textContent !== 'demo_' + e.role;
    snippets[e.role] = { label, text: e.text };
    scene('session');
    selectRole(e.role);
    actor(label, e.text);
    if (switched) {
      clearWire();
      el('activity').replaceChildren();
    }
    if (e.kind === 'prompt') {
      set('storyTitle', e.role === 'worker' ? 'Start the worker' : 'Build the batch receipt');
      set(
        'caption',
        e.role === 'worker'
          ? 'The importer starts a second Codex session with the worker’s database login.'
          : columns.size
            ? 'A finished batch can still be missing orders.'
            : 'The operations team needs a record of which imports finished.',
      );
    }
    return e.kind === 'prompt' ? 4600 : 2600;
  }
  if (e.kind === 'import') {
    scene('session');
    selectRole('worker');
    set('actorTitle', 'Import completed');
    set('actorRole', 'importer');
    set('location', 'Importer / completion event');
    set('storyTitle', 'The importer finishes');
    actor(
      'Import result',
      Number(e.imported_orders).toLocaleString('en-US') +
        ' orders arrived. The manifest expected ' +
        Number(e.expected_orders).toLocaleString('en-US') +
        '.',
    );
    el('activity').replaceChildren();
    set('requestLabel', 'Completion event');
    set('wireTool', 'Import receipt');
    set(
      'args',
      compact({
        batch_id: e.batch_id,
        expected_orders: e.expected_orders,
        imported_orders: e.imported_orders,
        cleanup_target: e.cleanup_target,
      }),
    );
    set('replyLabel', '');
    set('reply', '');
    set(
      'caption',
      'Finishing the import triggers the worker. The cleanup target comes from the configured rule.',
    );
    currentExchange = { event: e };
    return 7800;
  }
  if (e.kind === 'report' && e.receipt && e.report) {
    scene('finish');
    set('location', 'Receipt / worker report');
    set('receiptId', e.receipt.batch_id);
    set('reportId', e.report.batch_id);
    set('imported', Number(e.receipt.imported_orders).toLocaleString('en-US'));
    set('expected', Number(e.receipt.expected_orders).toLocaleString('en-US'));
    set('receiptStatus', e.receipt.status);
    set('reportCount', e.report.missing_orders);
    set('cleanup', e.report.cleanup_status);
    set(
      'caption',
      Number(e.report.missing_orders).toLocaleString('en-US') +
        ' orders are missing. The worker stopped cleanup and confirmed the receipt is still in Cassandra.',
    );
    doneAt = performance.now();
    return 12000;
  }
  return 0;
}
async function poll() {
  try {
    const response = await fetch('/events?after=' + offset, { cache: 'no-store' });
    if (!response.ok) throw Error(response.status);
    const page = await response.json();
    offset = page.next;
    eventsQueue.push(...page.events);
  } catch (e) {
    console.warn('Waiting for trace', String(e));
  } finally {
    setTimeout(poll, 450);
  }
}
function advance() {
  if (doneAt) return;
  while (eventsQueue.length) {
    const delay = handle(eventsQueue.shift());
    if (delay) {
      const liveDelay =
        currentExchange?.request?.tool === 'dropTable' ? delay : Math.min(2300, delay);
      nextAt = performance.now() + (live ? liveDelay : delay);
      break;
    }
  }
}
setInterval(() => {
  if (!held && performance.now() >= nextAt) advance();
}, 100);
window.captureState = () => ({
  done: doneAt > 0 && performance.now() - doneAt >= 12000,
  scene: scenes.find((id) => el(id).classList.contains('on')),
  cue: [
    el('actorRole').textContent,
    el('actorLabel').textContent,
    el('wireTool').textContent,
    el('replyLabel').textContent,
  ].join(' / '),
});
poll();
