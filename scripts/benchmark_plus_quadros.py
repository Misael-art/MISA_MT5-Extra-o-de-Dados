"""Tempo de quadro do Laboratório › Analisar do MT5 Plus num Chromium headless, via Chrome DevTools Protocol.

QA de desenvolvimento, nunca contra conta real: abra a prévia com configuração e base sintéticas próprias
(run.sh --plus --config <qa.ini> --new --no-browser), salve um estudo cujo título comece com "QA final" e
suba um Chromium com perfil temporário próprio::

    <chromium> --headless=new --remote-debugging-port=9333 --user-data-dir=<perfil-temporario> about:blank
    python scripts/benchmark_plus_quadros.py <url de entrada com a chave> 9333 <saida.json>

Interações reais pelo Input.dispatchMouseEvent (roda, arrasto, clique); quadros por requestAnimationFrame.
Headless não é o navegador da mesa nem hardware de referência: registre navegador, máquina e modo com o número.
Usa só websockets (já dependência do Uvicorn).
"""
import asyncio
import json
import sys
import urllib.request

import websockets

ENTRY, PORT, OUT = sys.argv[1], int(sys.argv[2]), sys.argv[3]
BASE = ENTRY.split("/entrar")[0]


class Cdp:
    def __init__(self, ws):
        self.ws, self.n, self.pending = ws, 0, {}

    async def call(self, method, **params):
        self.n += 1
        ident = self.n
        await self.ws.send(json.dumps({"id": ident, "method": method, "params": params}))
        while True:
            msg = json.loads(await self.ws.recv())
            if msg.get("id") == ident:
                if "error" in msg:
                    raise RuntimeError(msg["error"])
                return msg.get("result", {})

    async def js(self, expr):
        r = await self.call("Runtime.evaluate", expression=expr, awaitPromise=True, returnByValue=True)
        if "exceptionDetails" in r:
            raise RuntimeError(r["exceptionDetails"])
        return r["result"].get("value")


FRAMES = """window.__f=[];window.__rec=true;(function loop(t){if(window.__rec){window.__f.push(t);requestAnimationFrame(loop);}})(performance.now());'ok'"""
STATS = """(()=>{window.__rec=false;const f=window.__f;const d=[];for(let i=1;i<f.length;i++)d.push(f[i]-f[i-1]);
d.sort((a,b)=>a-b);const q=(p)=>d.length?+d[Math.min(d.length-1,Math.floor(p*d.length))].toFixed(2):null;
return {frames:f.length,median_ms:q(.5),p95_ms:q(.95),p99_ms:q(.99),max_ms:d.length?+d[d.length-1].toFixed(2):null,
dropped_gt_25ms:d.filter(x=>x>25).length,dropped_gt_50ms:d.filter(x=>x>50).length};})()"""


async def mouse(cdp, kind, x, y, **extra):
    await cdp.call("Input.dispatchMouseEvent", type=kind, x=x, y=y, **extra)


async def main():
    targets = json.load(urllib.request.urlopen(f"http://127.0.0.1:{PORT}/json/list"))
    page = next(t for t in targets if t["type"] == "page")
    async with websockets.connect(page["webSocketDebuggerUrl"], max_size=2 ** 26) as ws:
        cdp = Cdp(ws)
        await cdp.call("Page.enable")
        await cdp.call("Runtime.enable")
        await cdp.call("Emulation.setDeviceMetricsOverride", width=1600, height=1000, deviceScaleFactor=1, mobile=False)
        await cdp.call("Page.navigate", url=ENTRY)
        await asyncio.sleep(2.5)
        await cdp.call("Page.navigate", url=BASE + "/#/laboratorio")
        await asyncio.sleep(4)
        result = {"browser": (await cdp.call("Browser.getVersion"))["product"], "viewport": "1600x1000",
                  "mode": "Chromium headless (--headless=new), perfil temporário, sem GPU dedicada declarada"}
        # Reabre o estudo multi-TF com anotações (estado gravado na base de QA).
        opened = await cdp.js("""(async()=>{const b=[...document.querySelectorAll('button')].find(x=>(x.getAttribute('aria-label')||'').startsWith('Reabrir QA final'));
          const t=performance.now(); b.click(); while(!/reaberto/.test(document.querySelector('p[role=status]').textContent)&&performance.now()-t<15000) await new Promise(r=>setTimeout(r,10));
          await new Promise(r=>requestAnimationFrame(()=>requestAnimationFrame(r)));
          return {reopen_to_painted_ms:+(performance.now()-t).toFixed(1), status:document.querySelector('[data-status]')?.dataset.status,
                  notes:document.querySelectorAll('.notes-layer > div').length, channels:document.querySelectorAll('.chart-box canvas').length};})()""")
        result["reabrir"] = opened
        box = await cdp.js("""(()=>{const b=document.querySelector('.chart-box');b.scrollIntoView({block:'start'});const r=b.getBoundingClientRect();return [r.x,r.y,r.width,r.height];})()""")
        cx, cy = box[0] + box[2] * 0.45, box[1] + 200
        # A: repouso
        await cdp.js(FRAMES); await asyncio.sleep(3); result["repouso_3s"] = await cdp.js(STATS)
        # B: zoom pela roda do mouse sobre o gráfico (60 passos)
        await cdp.js(FRAMES)
        for i in range(60):
            await mouse(cdp, "mouseWheel", cx, cy, deltaX=0, deltaY=(-120 if i < 30 else 120))
            await asyncio.sleep(0.03)
        await asyncio.sleep(0.3); result["zoom_roda_60_passos"] = await cdp.js(STATS)
        # C: arrasto horizontal (pan)
        await cdp.js(FRAMES)
        await mouse(cdp, "mousePressed", cx, cy, button="left", clickCount=1)
        for i in range(60):
            await mouse(cdp, "mouseMoved", cx - i * 6, cy, button="left", buttons=1)
            await asyncio.sleep(0.016)
        await mouse(cdp, "mouseReleased", cx - 360, cy, button="left", clickCount=1)
        await asyncio.sleep(0.3); result["arrasto_pan_60_passos"] = await cdp.js(STATS)
        # D: clique → próximo quadro (botão Calcular estudo), clique real; mede do evento ao quadro seguinte.
        await cdp.js("""(()=>{const b=[...document.querySelectorAll('button')].find(x=>x.textContent==='Calcular estudo');b.scrollIntoView({block:'center'});
          window.__click=null;b.addEventListener('click',(e)=>{const t0=e.timeStamp;requestAnimationFrame((t1)=>{window.__click={event_to_frame_ms:+(t1-t0).toFixed(2), feedback:document.querySelector('p[role=status]').textContent};});},{once:true});})()""")
        rect = await cdp.js("""(()=>{const r=[...document.querySelectorAll('button')].find(x=>x.textContent==='Calcular estudo').getBoundingClientRect();return [r.x+r.width/2,r.y+r.height/2];})()""")
        await cdp.js(FRAMES)
        await mouse(cdp, "mousePressed", rect[0], rect[1], button="left", clickCount=1)
        await mouse(cdp, "mouseReleased", rect[0], rect[1], button="left", clickCount=1)
        done = await cdp.js("""(async()=>{const t=performance.now();while(!/Calculado|não calculado/.test(document.querySelector('p[role=status]').textContent)&&performance.now()-t<30000) await new Promise(r=>setTimeout(r,10));
          return {click_to_result_ms:+(performance.now()-t).toFixed(0), result:document.querySelector('p[role=status]').textContent};})()""")
        result["clique_calcular"] = {**(await cdp.js("window.__click")), **done, "quadros_durante_calculo": await cdp.js(STATS)}
        # E: troca de série (prévia da base) — quadros durante o carregamento e o desenho
        await cdp.js(FRAMES)
        switch = await cdp.js("""(async()=>{const s=document.querySelector('select[aria-label="Série gravada"]');const t=performance.now();s.value='QADOL|M5';s.dispatchEvent(new Event('change'));
          while(document.querySelector('.chart-box').dataset.loaded!=='preview|QADOL|M5'&&performance.now()-t<10000) await new Promise(r=>setTimeout(r,5));
          await new Promise(r=>requestAnimationFrame(()=>requestAnimationFrame(r)));return {switch_to_painted_ms:+(performance.now()-t).toFixed(1)};})()""")
        result["troca_de_serie"] = {**switch, "quadros": await cdp.js(STATS)}
        long_tasks = await cdp.js("""(()=>performance.getEntriesByType('longtask').map(e=>+e.duration.toFixed(1)))()""")
        result["long_tasks_ms"] = long_tasks
        json.dump(result, open(OUT, "w"), ensure_ascii=False, indent=1)
        print(json.dumps(result, ensure_ascii=False, indent=1))


asyncio.run(main())
