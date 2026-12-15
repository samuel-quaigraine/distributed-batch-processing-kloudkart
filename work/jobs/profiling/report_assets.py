"""CSS and the tooltip script for the profile report.

Colours are the dataviz skill's validated reference palette (slots 1-3, light and
dark steps, checked with validate_palette.js on 2026-12-15: all checks pass; light
orange and aqua sit below 3:1 on white, so every chart ships a table view).
Status colours mark severity and always come with a text label.
"""

CSS = """
:root{color-scheme:light;--page:#f9f9f9;--surface:#fff;--ink:#191919;--ink2:#666;
--grid:#e7e7e7;--axis:#c2c2c2;--ring:rgba(11,11,11,.10);--s1:#257de0;--s2:#f47230;--s3:#00b894;
--critical:#dc3c3d;--serious:#f18a59;--warning:#fbb315;--good:#0aac23;--accent:#1757ac}
@media (prefers-color-scheme:dark){:root{color-scheme:dark;--page:#0b0b0b;--surface:#191919;
--ink:#efefef;--ink2:#9c9c9c;--grid:#303030;--axis:#474747;--ring:rgba(255,255,255,.10);
--s1:#338ced;--s2:#e76624;--s3:#00a888;--accent:#84b9f3}}
*{box-sizing:border-box}
body{margin:0;background:var(--page);color:var(--ink);
font:15px/1.55 system-ui,-apple-system,"Segoe UI",sans-serif}
header{background:linear-gradient(135deg,#0e3d7e,#257de0);color:#fff;padding:36px 6vw 28px}
header h1{margin:0 0 6px;font-size:28px}header p{margin:4px 0;opacity:.92;max-width:900px}
nav{position:sticky;top:0;z-index:5;background:var(--surface);border-bottom:1px solid var(--ring);
padding:8px 6vw;display:flex;gap:18px;flex-wrap:wrap;font-size:13px}
nav a{color:var(--ink2);text-decoration:none}nav a:hover{color:var(--accent)}
main{padding:8px 6vw 60px;max-width:1240px}
section{margin-top:34px}h2{font-size:21px;margin:0 0 4px}
.lede{color:var(--ink2);margin:0 0 16px;max-width:900px}
.card{background:var(--surface);border:1px solid var(--ring);border-radius:12px;padding:18px 20px;
margin:14px 0}
.tiles{display:grid;grid-template-columns:repeat(auto-fit,minmax(140px,1fr));gap:12px}
.tile{background:var(--surface);border:1px solid var(--ring);border-radius:12px;padding:14px 16px}
.tile b{display:block;font-size:26px}.tile span{color:var(--ink2);font-size:13px}
.three{display:grid;grid-template-columns:repeat(auto-fit,minmax(280px,1fr));gap:14px}
.callout{border-left:5px solid var(--critical)}.callout.high{border-left-color:var(--serious)}
.callout h3{margin:4px 0 6px;font-size:17px}.big{font-size:30px;font-weight:700;margin:4px 0}
.badge{display:inline-block;font-size:12px;font-weight:600;padding:2px 9px;border-radius:999px;
color:#fff;background:var(--critical)}.badge.high{background:var(--serious);color:#0b0b0b}
.badge.medium{background:var(--warning);color:#0b0b0b}.badge.low{background:var(--good)}
.lean{display:inline-block;font-size:12px;padding:2px 9px;border-radius:999px;
border:1px solid var(--ring);color:var(--ink2);margin-left:6px}
.finding{display:grid;grid-template-columns:150px 1fr;gap:6px 18px}
.finding dt{color:var(--ink2);font-size:13px;padding-top:2px}.finding dd{margin:0}
.chart h3{margin:0 0 2px;font-size:17px}.chart .sub{color:var(--ink2);font-size:13px;margin:0 0 10px}
.chart .how{font-size:13px;color:var(--ink2);border-top:1px solid var(--grid);margin-top:10px;
padding-top:8px}
svg{width:100%;height:auto;display:block}
svg .grid{stroke:var(--grid);stroke-width:1}svg .axis{stroke:var(--axis);stroke-width:1}
svg .tick{fill:var(--ink2);font-size:11px;font-variant-numeric:tabular-nums}
svg .rowlabel,svg .val{fill:var(--ink);font-size:13px}svg .val{font-weight:600}
svg .ref{stroke:var(--ink2);stroke-width:1.5;stroke-dasharray:6 4}
svg .reflabel{fill:var(--ink2);font-size:11px}
svg path.s1{fill:var(--s1)}svg path.s2{fill:var(--s2)}svg path.s3{fill:var(--s3)}
svg .line{fill:none;stroke-width:2;stroke-linejoin:round;stroke-linecap:round}
svg .line.s1{stroke:var(--s1)}svg .line.s2{stroke:var(--s2)}
svg .hit{fill:transparent;cursor:crosshair}svg .hit:hover,svg .hit:focus{fill:var(--ink);
fill-opacity:.05;outline:none}
.legend{display:flex;gap:16px;font-size:13px;color:var(--ink2);margin:6px 0 0 64px}
.key{display:inline-block;width:12px;height:12px;border-radius:3px;margin-right:6px;
vertical-align:-1px}.key.s1{background:var(--s1)}.key.s2{background:var(--s2)}
.key.s3{background:var(--s3)}
.key.line{height:3px;width:16px;border-radius:2px;vertical-align:3px}
table{border-collapse:collapse;width:100%;font-size:14px}
td,th{border-bottom:1px solid var(--grid);padding:7px 10px;text-align:left;vertical-align:top}
th{color:var(--ink2);font-weight:600;font-size:13px}
td.num{text-align:right;font-variant-numeric:tabular-nums}td.neg{color:var(--critical)}
details.tv{margin-top:8px;font-size:13px}details.tv summary{cursor:pointer;color:var(--accent)}
details.tv table{margin-top:6px;font-variant-numeric:tabular-nums}
.verdict{font-weight:600}.verdict.Confirmed{color:var(--critical)}
.verdict.Ruled{color:var(--good)}.verdict.Mixed{color:var(--serious)}
#tip{position:fixed;pointer-events:none;background:var(--surface);color:var(--ink);
border:1px solid var(--ring);border-radius:8px;padding:7px 10px;font-size:13px;
white-space:pre-line;box-shadow:0 4px 16px rgba(0,0,0,.15);z-index:10;max-width:320px}
#tip::first-line{font-weight:700}
footer{color:var(--ink2);font-size:13px;margin-top:40px}code{font-size:13px}
"""

# Tooltip text is inserted with textContent, never innerHTML (labels are data).
JS = """
const tip=document.getElementById('tip');
function show(el,x,y){tip.textContent=el.dataset.tip;tip.hidden=false;
const w=tip.offsetWidth;tip.style.left=Math.min(x+14,innerWidth-w-8)+'px';tip.style.top=(y+14)+'px';}
document.querySelectorAll('[data-tip]').forEach(el=>{el.setAttribute('tabindex','0');
el.addEventListener('pointermove',e=>show(el,e.clientX,e.clientY));
el.addEventListener('pointerleave',()=>tip.hidden=true);
el.addEventListener('focus',()=>{const r=el.getBoundingClientRect();show(el,r.left,r.top);});
el.addEventListener('blur',()=>tip.hidden=true);});
"""
