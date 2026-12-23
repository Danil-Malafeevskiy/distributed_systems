'use strict';

const $ = id => document.getElementById(id);
const names = {unicast: 'Singlecast', multicast: 'Multicast', flooding: 'Broadcast / flooding',
  gossip_push: 'Gossip push', gossip_push_pull: 'Gossip push-pull'};
const colors = {unicast: '#748398', multicast: '#8b6ac8', flooding: '#eda83f',
  gossip_push: '#12a997', gossip_push_pull: '#4d8cdb'};
const statuses = {queued: 'В очереди', preparing: 'Подготовка', running: 'Распространение',
  completed: 'Завершён', cancelled: 'Остановлен', error: 'Ошибка'};
const hints = {unicast: 'Источник отправляет каждому участнику отдельно, с общей скоростью отправки.',
  multicast: 'Обновление идёт по фиксированному дереву. У каждого узла до четырёх потомков.',
  flooding: 'Первое обновление пересылается соседям. Повторные сообщения не пересылаются.',
  gossip_push: 'Обновлённые узлы периодически выбирают случайных адресатов.',
  gossip_push_pull: 'Все узлы инициируют обмены. Обе стороны сохраняют более новую версию.'};
const app = {state: null, run: null, series: null, live: true, replayMs: 0, playing: false,
  receivedAt: 0, elapsedBase: 0, countEdited: false, positions: [], lastPlot: 0, summaryKey: '',
  chartKey: '', lastFrame: performance.now(), noticeTimer: null};
const fmt = (n, digits = 0) => new Intl.NumberFormat('ru-RU', {maximumFractionDigits: digits}).format(n);
const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));

function notice(text) {
  $('notice').textContent = text; $('notice').hidden = false;
  clearTimeout(app.noticeTimer); app.noticeTimer = setTimeout(() => {$('notice').hidden = true;}, 12000);
}
async function api(path, payload) {
  const response = await fetch('/api' + path, payload === undefined ? {} : {
    method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload)});
  const data = await response.json();
  if (!response.ok) {
    const detail = typeof data.detail === 'string' ? data.detail : JSON.stringify(data.detail);
    throw new Error(detail || `HTTP ${response.status}`);
  }
  return data;
}
function tab(name) {
  document.querySelectorAll('.tab-panel').forEach(el => {el.hidden = el.id !== `tab-${name}`;});
  document.querySelectorAll('.nav-tab').forEach(el => el.classList.toggle('active', el.dataset.tab === name));
  if (name === 'history') loadHistory().catch(e => notice(e.message));
  if (name === 'comparison') renderSeries(true);
  if (name === 'experiment') renderCoverage(true);
  setTimeout(() => document.querySelectorAll('.js-plotly-plot').forEach(el => Plotly.Plots.resize(el)), 50);
}
document.querySelectorAll('.nav-tab').forEach(el => el.addEventListener('click', () => tab(el.dataset.tab)));

function config() {
  const value = id => Number($(id).value);
  const result = {algorithm: $('algorithm').value, node_count: value('node-count'),
    loss_rate: value('loss') / 100, failure_rate: value('failure') / 100, duration_s: value('duration'),
    seed: value('seed'), delay_min_ms: value('delay-min'), delay_max_ms: value('delay-max'),
    send_rate: value('send-rate'), gossip_interval_ms: value('interval'), fanout: value('fanout')};
  const recipients = $('recipients').value.trim();
  if (result.algorithm === 'multicast' && recipients) {
    if (!/^\d+(\s*,\s*\d+)*$/.test(recipients)) throw new Error('Укажите ID получателей через запятую.');
    result.recipient_ids = recipients.split(',').map(Number);
  }
  return result;
}
function updateForm() {
  $('algorithm-hint').textContent = hints[$('algorithm').value];
  $('group-field').hidden = $('algorithm').value !== 'multicast';
  const n = Number($('node-count').value);
  const conditions = 5 + new Set([Math.max(2, Math.floor(n / 2)), Math.max(2, Math.floor(3 * n / 4))]
    .filter(x => x !== n)).size;
  const repetitions = $('profile').value === 'quick' ? 3 : 30;
  $('series-estimate').textContent = `${conditions * 5 * repetitions} прогонов по ${$('duration').value} с + подготовка. Базовые потери и отказы: 0%.`;
}
$('node-count').addEventListener('input', () => {app.countEdited = true; updateForm();});
['algorithm', 'duration', 'profile'].forEach(id => $(id).addEventListener('change', updateForm));
$('run-form').addEventListener('submit', async e => {
  e.preventDefault();
  try {
    app.run = await api('/runs', config()); app.live = true; app.playing = false;
    app.elapsedBase = 0; app.receivedAt = performance.now(); app.summaryKey = '';
    renderRun(); tab('experiment');
  } catch (error) {notice(error.message);}
});
$('start-series').addEventListener('click', async () => {
  if (!$('run-form').reportValidity()) return;
  try {
    const base = config(); base.recipient_ids = null;
    app.series = await api('/series', {profile: $('profile').value, base});
    app.live = true; app.playing = false; app.summaryKey = ''; tab('comparison'); renderSeries(true);
  } catch (error) {notice(error.message);}
});
$('stop').addEventListener('click', async () => {
  try {
    const state = app.state;
    const path = state.series?.status === 'running' || state.series?.status === 'queued'
      ? `/series/${state.series.id}/stop` : `/runs/${state.current.id}/stop`;
    await api(path, {}); $('stop').textContent = 'Завершение и восстановление…';
  } catch (error) {notice(error.message);}
});

function connect() {
  const socket = new WebSocket(`${location.protocol === 'https:' ? 'wss:' : 'ws:'}//${location.host}/api/events`);
  socket.onmessage = event => {
    const state = JSON.parse(event.data); app.state = state;
    $('live-view').hidden = app.live || !state.current;
    $('connection-dot').classList.add('online');
    const connected = state.nodes.filter(n => n.connected).length;
    $('connection-label').textContent = `${connected} / ${state.nodes.length} узлов`;
    $('pool-count').textContent = `пул: ${state.nodes.length}`;
    if (!app.countEdited && state.nodes.length >= 2) $('node-count').value = Math.min(200, state.nodes.length);
    $('node-count').max = Math.max(2, state.nodes.length);
    const enough = state.nodes.length >= Number($('node-count').value) && state.nodes.length >= 2;
    $('start-run').disabled = state.busy || !enough;
    $('start-series').disabled = state.busy || !enough;
    $('profile').disabled = state.busy;
    $('stop').hidden = !state.busy;
    if (!state.busy) $('stop').textContent = 'Остановить';
    $('run-form').querySelectorAll('input, select').forEach(el => {el.disabled = state.busy;});
    updateForm();
    if (app.live && state.current) {
      const previousStatus = app.run?.status;
      const previousId = app.run?.id;
      app.run = state.current;
      app.receivedAt = performance.now();
      app.elapsedBase = app.run.elapsed_ms ?? app.run.timeline.at(-1)?.elapsed_ms ?? 0;
      if (previousId !== app.run.id || previousStatus !== app.run.status) {
        if (app.run.status === 'error') notice(app.run.error || 'Ошибка эксперимента');
        if (app.run.status !== 'running') app.playing = false;
      }
      renderRun();
    }
    if (state.series && (app.live || app.series?.id === state.series.id)) {
      app.series = state.series; renderSeries();
    }
  };
  socket.onclose = () => {
    $('connection-dot').classList.remove('online'); $('connection-label').textContent = 'Переподключение…';
    $('start-run').disabled = $('start-series').disabled = true;
    setTimeout(connect, 1500);
  };
  socket.onerror = () => socket.close();
}

function renderRun() {
  const run = app.run; if (!run) return;
  const m = run.metrics; const counters = m.counters;
  $('run-status').textContent = (app.live ? '' : 'Повтор · ') + (statuses[run.status] || run.status);
  $('run-status').dataset.runId = run.id;
  $('run-status').className = 'status-pill ' + (run.status === 'running' ? 'running' : run.status === 'error' ? 'error' : '');
  $('metric-coverage').innerHTML = `${fmt(m.coverage * 100, 1)}<small>%</small>`;
  $('metric-delivered').textContent = `${m.delivered} из ${m.eligible} работающих получателей`;
  $('coverage-bar').style.width = `${m.coverage * 100}%`;
  for (const threshold of ['90', '99']) {
    const value = m[`t${threshold}_ms`];
    $(`metric-t${threshold}`).innerHTML = value == null ? `<small>${['completed','cancelled'].includes(run.status) ? 'не достигнут' : '—'}</small>` : `${fmt(value)}<small>мс</small>`;
  }
  $('metric-messages').textContent = fmt(counters.attempted);
  $('metric-loss').textContent = `Отправлено ${fmt(counters.sent)} · потеряно ${fmt(counters.dropped)}`;
  $('network-subtitle').textContent = `${names[run.config.algorithm]} · seed ${run.config.seed} · потери ${fmt(run.config.loss_rate * 100)}% · отказов ${run.failed_node_ids.length}`;
  $('network-counter').textContent = `${run.config.node_count} узлов`;
  $('replay-controls').hidden = ['running', 'queued', 'preparing'].includes(run.status);
  if (app.live && !['running','queued','preparing'].includes(run.status)) app.replayMs = run.config.duration_s * 1000;
  renderCoverage();
}

const chartConfig = {responsive: true, displaylogo: false, modeBarButtonsToRemove: ['lasso2d','select2d'],
  toImageButtonOptions: {format:'svg', filename:'spreadlab'}};
const chartFont = {family:'Inter, system-ui, sans-serif', color:'#8090a6', size:10};
function renderCoverage(force = false) {
  if ($('tab-experiment').hidden) return;
  if (!force && performance.now() - app.lastPlot < 450) return;
  app.lastPlot = performance.now();
  const run = app.run; const receipts = run?.metrics.receipts || [];
  const duration = run?.config.duration_s || Number($('duration').value);
  const end = run?.status === 'running' ? Math.min(duration, app.elapsedBase / 1000) : duration;
  const x = [0, ...receipts.map(r => r.elapsed_ms / 1000), Math.max(end, receipts.at(-1)?.elapsed_ms / 1000 || 0)];
  const eligible = run?.metrics.eligible || 1;
  const y = [0, ...receipts.map((_, i) => (i + 1) / eligible * 100), receipts.length / eligible * 100];
  Plotly.react('coverage-chart', [{x, y, type:'scatter', mode:'lines', line:{color:'#12a997',width:2.5,shape:'hv'},
    fill:'tozeroy', fillcolor:'rgba(18,169,151,0.06)', hovertemplate:'%{x:.3f} с · %{y:.1f}%<extra></extra>'}], {
    margin:{l:42,r:14,t:12,b:38}, paper_bgcolor:'transparent', plot_bgcolor:'transparent', font:chartFont,
    xaxis:{range:[0,duration],title:{text:'Время, с',font:{size:10}},gridcolor:'#f0f3f8',zeroline:false},
    yaxis:{range:[0,105],ticksuffix:'%',gridcolor:'#edf1f6',zeroline:false,dtick:25},
    shapes:[{type:'line',x0:0,x1:duration,y0:90,y1:90,line:{color:'#c6d9d4',width:1,dash:'dot'}}],
    showlegend:false}, chartConfig);
}

function renderSeries(force = false) {
  const series = app.series; if (!series) return;
  $('series-title').textContent = `Серия ${series.id.slice(0,8)} · ${statuses[series.status] || series.status}`;
  $('series-progress-text').textContent = `${series.done} из ${series.total} прогонов · база: ${series.request.base.node_count} узлов · окно ${series.request.base.duration_s} с${series.error ? ' · ' + series.error : ''}`;
  $('series-progress-bar').style.width = `${series.done / series.total * 100}%`;
  $('series-downloads').hidden = false;
  $('series-downloads').innerHTML = `<a href="/api/series/${esc(series.id)}/export?format=csv">CSV ↓</a><a href="/api/series/${esc(series.id)}/export?format=json">JSON ↓</a><a href="/api/series/${esc(series.id)}/report">Отчёт HTML ↓</a>`;
  const key = `${series.id}/${series.done}/${series.status}`;
  if ((!force && app.summaryKey === key) || $('tab-comparison').hidden) return;
  app.summaryKey = key;
  $('comparison-empty').hidden = series.summary.length > 0;
  $('comparison-results').hidden = !series.summary.length;
  if (!series.summary.length) return;
  const plots = [['compare-coverage','coverage',100,'Охват, %'],['compare-latency','t90_ms',1,'Время, мс'],
    ['compare-success','t90_ms',1,'Достигли порога, %',true],['compare-traffic','attempted',1,'Сообщения']];
  for (const [id, field, scale, label, success] of plots) {
    const traces = Object.entries(names).map(([algorithm, name]) => {
      const rows = series.summary.filter(r => r.algorithm === algorithm);
      return {type:'bar',name,marker:{color:colors[algorithm]}, x:rows.map(r => r.condition),
        y:rows.map(r => success ? (r[field].total ? r[field].reached / r[field].total * 100 : null)
          : r[field].median === null ? null : r[field].median * scale),
        error_y:success ? undefined : {type:'data',symmetric:false,color:'#718097',thickness:1,
          array:rows.map(r => r[field].median === null ? 0 : (r[field].q3 - r[field].median) * scale),
          arrayminus:rows.map(r => r[field].median === null ? 0 : (r[field].median - r[field].q1) * scale)}};
    });
    Plotly.react(id, traces, {barmode:'group',margin:{l:55,r:10,t:50,b:75},font:chartFont,
      legend:{orientation:'h',y:1.2,font:{size:8}},xaxis:{tickangle:-25,gridcolor:'#f0f3f8'},
      yaxis:{title:{text:label,font:{size:10}},gridcolor:'#edf1f6',rangemode:'tozero'}},chartConfig);
  }
  $('summary-rows').replaceChildren();
  for (const row of series.summary) {
    const tr = document.createElement('tr'); const t = row.t90_ms;
    const latency = t.median === null ? 'не достигнут' : `${fmt(t.median)} [${fmt(t.q1)}–${fmt(t.q3)}]`;
    for (const text of [row.condition,names[row.algorithm],row.coverage.median === null ? '—' : `${fmt(row.coverage.median*100,1)}%`,
      latency,`${t.reached}/${t.total}`,row.attempted.median === null ? '—' : fmt(row.attempted.median),`${row.errors} / ${row.cancelled || 0}`]) {
      const td = document.createElement('td'); td.textContent = text; tr.append(td);
    }
    $('summary-rows').append(tr);
  }
}

async function loadHistory() {
  const [runs, series] = await Promise.all([api('/runs'), api('/series')]);
  $('run-history').innerHTML = runs.length ? runs.map(r => `<div class="history-item"><div><strong>${esc(names[r.config.algorithm])} · ${r.config.node_count} узлов · ${fmt(r.metrics.coverage*100,1)}%</strong><p>${esc(new Date(r.created_at).toLocaleString('ru-RU'))} · ${esc(statuses[r.status])} · seed ${r.config.seed}${r.series_id ? ' · серия '+esc(r.series_id.slice(0,8)) : ''}</p></div><button class="button secondary" data-run="${esc(r.id)}">Открыть ↗</button></div>`).join('') : '<p class="history-empty">Здесь появятся завершённые эксперименты.</p>';
  $('series-history').innerHTML = series.length ? series.map(s => `<div class="history-item"><div><strong>Серия ${esc(s.id.slice(0,8))} · ${s.done}/${s.total} прогонов</strong><p>${esc(new Date(s.created_at).toLocaleString('ru-RU'))} · ${esc(statuses[s.status])}</p></div><button class="button secondary" data-series="${esc(s.id)}">Сравнить ↗</button></div>`).join('') : '<p class="history-empty">Пока нет сохранённых серий.</p>';
}
$('refresh-history').addEventListener('click', () => loadHistory().catch(e => notice(e.message)));
$('run-history').addEventListener('click', async event => {
  const id = event.target.closest('[data-run]')?.dataset.run; if (!id) return;
  try {app.run = await api(`/runs/${id}`); app.live = false; app.playing = false;
    app.replayMs = app.run.config.duration_s*1000; renderRun(); tab('experiment');} catch(e) {notice(e.message);}
});
$('series-history').addEventListener('click', async event => {
  const id = event.target.closest('[data-series]')?.dataset.series; if (!id) return;
  try {app.series = await api(`/series/${id}`); app.live = false; app.summaryKey = ''; tab('comparison');}
  catch(e) {notice(e.message);}
});

$('replay-play').addEventListener('click', () => {
  if (!app.run) return; app.live = false;
  if (app.replayMs >= app.run.config.duration_s*1000) app.replayMs = 0;
  app.playing = !app.playing;
});
$('replay-seek').addEventListener('input', () => {
  if (!app.run) return; app.live = false; app.playing = false;
  app.replayMs = Number($('replay-seek').value)/1000 * app.run.config.duration_s*1000;
});
$('live-view').addEventListener('click', () => {
  app.live = true; app.playing = false;
  if (app.state?.current) {app.run = app.state.current; renderRun();}
  $('live-view').hidden = true;
});

const canvas = $('network'), ctx = canvas.getContext('2d');
let canvasWidth = 0, canvasHeight = 0;
new ResizeObserver(() => {
  const rect = canvas.getBoundingClientRect(); canvasWidth = rect.width; canvasHeight = rect.height;
  canvas.width = Math.round(rect.width * devicePixelRatio); canvas.height = Math.round(rect.height * devicePixelRatio);
  ctx.setTransform(devicePixelRatio,0,0,devicePixelRatio,0,0);
}).observe(canvas);
function elapsed() {
  if (!app.run) return 0;
  if (!app.live) return app.replayMs;
  if (app.run.status === 'running') return Math.min(app.run.config.duration_s*1000,
    app.elapsedBase + performance.now() - app.receivedAt);
  return ['completed','cancelled','error'].includes(app.run.status) ? app.run.config.duration_s*1000 : 0;
}
function draw(timestamp) {
  const delta = Math.min(100,timestamp - app.lastFrame); app.lastFrame = timestamp;
  if (app.playing && app.run) {
    app.replayMs = Math.min(app.run.config.duration_s*1000, app.replayMs + delta*Number($('replay-speed').value));
    if (app.replayMs >= app.run.config.duration_s*1000) app.playing = false;
  }
  if (!$('tab-experiment').hidden && canvasWidth) {
    const run = app.run, count = run?.config.node_count || Math.min(500,Math.max(2,Number($('node-count').value)||200));
    const time = elapsed(), failed = new Set(run?.failed_node_ids || []);
    const receipts = new Map((run?.metrics.receipts || []).map(r => [r.node_id,r]));
    const targets = run?.config.recipient_ids ? new Set(run.config.recipient_ids) : null;
    const columns = Math.ceil(Math.sqrt(count*canvasWidth/canvasHeight));
    const rows = Math.ceil(count/columns), pad = 30;
    const dx = (canvasWidth-2*pad)/columns, dy = (canvasHeight-2*pad)/rows;
    const radius = Math.max(2.4,Math.min(7,dx/5,dy/5));
    const positions = Array.from({length:count},(_,i) => ({x:pad+dx*(i%columns+.5),y:pad+dy*(Math.floor(i/columns)+.5)}));
    app.positions = positions; ctx.clearRect(0,0,canvasWidth,canvasHeight);
    for (const receipt of receipts.values()) {
      const age = time - receipt.elapsed_ms;
      if (age >= 0 && age < 500 && positions[receipt.from_id]) {
        const from = positions[receipt.from_id], to = positions[receipt.node_id];
        ctx.strokeStyle = `rgba(18,169,151,${(1-age/500)*.23})`; ctx.lineWidth = 1;
        ctx.beginPath(); ctx.moveTo(from.x,from.y); ctx.lineTo(to.x,to.y); ctx.stroke();
      }
    }
    positions.forEach((point,id) => {
      const receipt = receipts.get(id), updated = receipt && receipt.elapsed_ms <= time;
      const source = run && id === run.config.source_id;
      const outside = targets && !targets.has(id) && !source;
      ctx.fillStyle = failed.has(id) ? '#e98377' : source ? '#8165c7' : outside ? '#edf1f6' : updated ? '#16ac99' : '#c9d4e3';
      if (updated && time-receipt.elapsed_ms<600) {
        ctx.beginPath(); ctx.arc(point.x,point.y,radius+4,0,Math.PI*2); ctx.fillStyle = '#16ac9920';ctx.fill();ctx.fillStyle = '#16ac99';
      }
      ctx.beginPath();ctx.arc(point.x,point.y,radius,0,Math.PI*2);ctx.fill();
      if (source || outside) {ctx.strokeStyle=source?'#8165c755':'#cbd5e1';ctx.lineWidth=1;ctx.beginPath();ctx.arc(point.x,point.y,source?radius+3:radius,0,Math.PI*2);ctx.stroke();}
      if (count<=36) {ctx.font='9px system-ui';ctx.textAlign='center';ctx.fillStyle='#8493a8';ctx.fillText(String(id),point.x,point.y+radius+14);}
    });
    $('clock').textContent = `${(time/1000).toFixed(2)} с`;
    $('replay-play').textContent = app.playing ? 'Ⅱ' : '▶';
    if (run) $('replay-seek').value = Math.round(time/(run.config.duration_s*1000)*1000);
  }
  requestAnimationFrame(draw);
}
canvas.addEventListener('mousemove', event => {
  const rect = canvas.getBoundingClientRect(), x = event.clientX-rect.left, y = event.clientY-rect.top;
  const index = app.positions.findIndex(p => Math.hypot(p.x-x,p.y-y)<12);
  const tooltip = $('node-tooltip'); tooltip.hidden = index<0; if (index<0) return;
  const r = app.run?.metrics.receipts.find(r => r.node_id===index);
  const isFailed = app.run?.failed_node_ids.includes(index);
  const text = isFailed ? 'отказал' : index===app.run?.config.source_id ? 'источник' : r && r.elapsed_ms<=elapsed() ? `получил за ${fmt(r.elapsed_ms,1)} мс` : 'ожидает';
  tooltip.textContent = `Узел ${index} · ${text}`;
  tooltip.style.left = `${Math.max(5,Math.min(x+15,canvasWidth-220))}px`;
  tooltip.style.top = `${Math.max(5,y-35)}px`;
});
canvas.addEventListener('mouseleave', () => {$('node-tooltip').hidden = true;});

updateForm(); renderCoverage(true); connect(); requestAnimationFrame(draw);
