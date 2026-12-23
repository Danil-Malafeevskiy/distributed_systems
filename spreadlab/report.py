"""Self-contained, offline HTML reports for sharing experimental results."""

import html
import json
from pathlib import Path


def render_report(series: dict, vendor: Path) -> str:
    data = json.dumps(series, ensure_ascii=False).replace("<", "\\u003c")
    plotly = vendor.read_text(encoding="utf-8")
    title = f"SpreadLab — серия {series['id'][:8]}"
    return (
        """<!doctype html><html lang="ru"><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>__TITLE__</title><style>
body{font:15px system-ui;color:#17233b;background:#f4f6fb;margin:0;padding:40px}
main{max-width:1200px;margin:auto}h1{font-size:32px;letter-spacing:-1px}
.card{background:white;border:1px solid #e0e6f0;border-radius:16px;padding:24px;margin:18px 0}
.chart{height:400px}table{border-collapse:collapse;width:100%;font-size:13px}
th,td{text-align:left;padding:10px;border-bottom:1px solid #e6ebf2}p{line-height:1.7}
code{background:#edf1f8;padding:3px 6px;border-radius:5px}.muted{color:#66758c}
@media print{body{padding:0;background:white}.card{break-inside:avoid}}
</style><main><p class="muted">ЛАБОРАТОРИЯ РАСПРЕДЕЛЁННЫХ СИСТЕМ</p>
<h1>Распространение информации: результаты</h1><p id="meta"></p>
<div class="card"><h2>Методика</h2><p>Реальные UDP-сообщения между Docker-контейнерами на одном
компьютере. Потери и добавленные задержки моделируются приложением. Отказы происходят до старта;
источник исправен. Получатели за отказавшим узлом остаются в знаменателе, если сами исправны.
Метрики времени отсчитываются от установки обновления источником по монотонным часам узлов.</p>
<p>Показаны медианы и межквартильные интервалы. Время рассчитывается только для запусков,
достигших порога; вероятность его достижения показана отдельно. Прогоны с ошибками инфраструктуры
исключены из численных оценок и перечислены в таблице. Количество сообщений измерено за полное
окно эксперимента, включая служебный обмен gossip.</p><pre id="environment"></pre></div>
<div class="card"><h2>Итоговый охват</h2><div id="coverage" class="chart"></div></div>
<div class="card"><h2>Время достижения 90% получателей</h2><div id="latency" class="chart"></div></div>
<div class="card"><h2>Вероятность достижения 90%</h2><div id="success" class="chart"></div></div>
<div class="card"><h2>Попытки передачи за окно эксперимента</h2><div id="traffic" class="chart"></div></div>
<div class="card"><h2>Сводная таблица</h2><table><thead><tr><th>Условие</th><th>Алгоритм</th>
<th>Охват</th><th>t90</th><th>Достигли t90</th><th>Попытки</th><th>Ошибки / отмены</th></tr></thead>
<tbody id="rows"></tbody></table></div>
<div class="card"><h2>Границы выводов</h2><p>Контейнеры делят CPU, память и сеть одного хоста.
Измерения описывают этот стенд и выбранные реализации алгоритмов. Дерево multicast имеет
фиксированную структуру, broadcast реализован через flooding. Статический список участников
сохраняет отказавшие узлы. Seed задаёт псевдослучайные решения; планировщик ОС вносит разброс
между повторами.</p><p>Кнопка камеры на графике сохраняет изображение в SVG.</p></div></main>
<script>__PLOTLY__</script><script>
const series=__DATA__;
const names={unicast:'Singlecast',multicast:'Multicast',flooding:'Broadcast / flooding',
gossip_push:'Gossip push',gossip_push_pull:'Gossip push-pull'};
const colors=['#64748b','#8b5cf6','#f59e0b','#14b8a6','#3b82f6'];
document.getElementById('meta').textContent=
`Серия ${series.id} · ${series.status} · ${series.done}/${series.total} прогонов`;
document.getElementById('environment').textContent=JSON.stringify({environment:series.environment,
settings:series.request},null,2);
function chart(id,field,scale,label,success=false){
const traces=Object.entries(names).map(([key,name],i)=>{
const rows=series.summary.filter(r=>r.algorithm===key);
return {type:'bar',name,x:rows.map(r=>r.condition),y:rows.map(r=>success?(r[field].total?
r[field].reached/r[field].total*100:null):r[field].median===null?null:r[field].median*scale),
marker:{color:colors[i]},error_y:success?undefined:{type:'data',symmetric:false,
array:rows.map(r=>(r[field].q3-r[field].median)*scale),
arrayminus:rows.map(r=>(r[field].median-r[field].q1)*scale)}}});
Plotly.newPlot(id,traces,{barmode:'group',margin:{t:20,b:80,l:65,r:15},
yaxis:{title:{text:label}},legend:{orientation:'h',y:1.18},font:{family:'system-ui'}},
{responsive:true,toImageButtonOptions:{format:'svg',filename:'spreadlab-'+id},displaylogo:false});}
chart('coverage','coverage',100,'Охват, %');chart('latency','t90_ms',1,'Время, мс');
chart('success','t90_ms',1,'Достигли порога, %',true);chart('traffic','attempted',1,'Сообщения');
const fmt=(x,suffix='')=>x===null?'не достигнут':new Intl.NumberFormat('ru-RU',
{maximumFractionDigits:1}).format(x)+suffix;
for(const r of series.summary){const tr=document.createElement('tr');
const coverage=fmt(r.coverage.median===null?null:r.coverage.median*100,'%');
for(const text of [r.condition,names[r.algorithm],coverage,
fmt(r.t90_ms.median,' мс'),`${r.t90_ms.reached}/${r.t90_ms.total}`,fmt(r.attempted.median),
`${r.errors} / ${r.cancelled||0}`]){
const td=document.createElement('td');td.textContent=text;tr.append(td)}
document.getElementById('rows').append(tr)}
</script></html>""".replace("__TITLE__", html.escape(title))
        .replace("__PLOTLY__", plotly)
        .replace("__DATA__", data)
    )
