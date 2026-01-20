# cliente_universal_v3.py
# Universal Dashboard: Modbus TCP/RTU (pyModbusTCP + pymodbus 2.5.3), MQTT, OPC UA,
# IA (Groq), Gauges coloridos, 2 casas decimais, PDF/TXT, Setup, RUN_ID para troca segura de protocolo.

import json, os, io, time, threading, traceback
from datetime import datetime
from typing import Dict, Any, List
from flask import Flask, jsonify, request, send_file, render_template_string
import requests
from fpdf import FPDF  # fpdf2

# ---- Modbus ----
from pymodbus.client.sync import ModbusTcpClient as PymodbusTcpClient
from pymodbus.client.sync import ModbusSerialClient
from pyModbusTCP.client import ModbusClient as PyModbusTCPClient
# ---- MQTT / OPC UA ----
from paho.mqtt import client as mqtt
from opcua import Client as OPCUAClient

APP = Flask(__name__)
CFG_PATH = "config.json"
DEBUG_LOG = True
RUN_ID = 0  # incrementado a cada mudança de config

STORE_LOCK = threading.Lock()
STORE: Dict[str, Dict[str, Any]] = {}
HIST: List[Dict[str, Any]] = []
ULTIMA_RESPOSTA = ""

# ====================== CONFIG ======================

DEFAULT_CFG = {
    "refresh_ms": 1000,
    "active_protocol": "modbus_tcp",  # modbus_tcp | modbus_rtu | mqtt | opcua
    "ia": {
        "provider": "groq",
        "api_key": "",
        "model": "llama-3.1-8b-instant",
        "endpoint_chat": "https://api.groq.com/openai/v1/chat/completions",
        "endpoint_models": "https://api.groq.com/openai/v1/models"
    },
    "modbus_tcp": {
        "backend": "pyModbusTCP",   # "pyModbusTCP" (padrão) | "pymodbus"
        "host": "127.0.0.1",
        "port": 5020,
        "unit_id": 1,
        "tags": [
            {"label":"voltage","addr":0,"fc":"hr","count":1,"scale":0.1,"unit":"V","max":300,"color":"#f6c431","decimals":2},
            {"label":"current","addr":1,"fc":"hr","count":1,"scale":0.01,"unit":"A","max":50,"color":"#1e88e5","decimals":2},
            {"label":"pf","addr":2,"fc":"hr","count":1,"scale":0.01,"unit":"","max":1,"color":"#7e7e7e","decimals":2},
            {"label":"temperature","addr":3,"fc":"hr","count":1,"scale":1.0,"unit":"°C","max":120,"color":"#e53935","decimals":2},
            {"label":"flow","addr":4,"fc":"hr","count":1,"scale":0.1,"unit":"L/min","max":100,"color":"#43a047","decimals":2},
            {"label":"level","addr":5,"fc":"hr","count":1,"scale":0.1,"unit":"%","max":100,"color":"#3949ab","decimals":2},
            {"label":"ph","addr":6,"fc":"hr","count":1,"scale":0.01,"unit":"","max":14,"color":"#8e24aa","decimals":2},
            {"label":"humidity","addr":7,"fc":"hr","count":1,"scale":0.1,"unit":"%","max":100,"color":"#00897b","decimals":2}
        ]
    },
    "modbus_rtu": {
        "method": "rtu",
        "port": "/dev/ttyUSB0",
        "baudrate": 9600,
        "parity": "N",
        "stopbits": 1,
        "bytesize": 8,
        "timeout": 1,
        "unit_id": 1,
        "tags": [
            {"label":"voltage","addr":0,"fc":"hr","count":1,"scale":0.1,"unit":"V","max":300,"color":"#f6c431","decimals":2},
            {"label":"current","addr":1,"fc":"hr","count":1,"scale":0.01,"unit":"A","max":50,"color":"#1e88e5","decimals":2},
            {"label":"pf","addr":2,"fc":"hr","count":1,"scale":0.01,"unit":"","max":1,"color":"#7e7e7e","decimals":2},
            {"label":"temperature","addr":3,"fc":"hr","count":1,"scale":1.0,"unit":"°C","max":120,"color":"#e53935","decimals":2},
            {"label":"flow","addr":4,"fc":"hr","count":1,"scale":0.1,"unit":"L/min","max":100,"color":"#43a047","decimals":2},
            {"label":"level","addr":5,"fc":"hr","count":1,"scale":0.1,"unit":"%","max":100,"color":"#3949ab","decimals":2},
            {"label":"ph","addr":6,"fc":"hr","count":1,"scale":0.01,"unit":"","max":14,"color":"#8e24aa","decimals":2},
            {"label":"humidity","addr":7,"fc":"hr","count":1,"scale":0.1,"unit":"%","max":100,"color":"#00897b","decimals":2}
        ]
    },
    "mqtt": {
        "broker": "127.0.0.1",
        "port": 1883,
        "topics": [
            {"label":"voltage","topic":"planta/sensor/tensão","unit":"V","max":300,"color":"#f6c431","decimals":2},
            {"label":"current","topic":"planta/sensor/corrente","unit":"A","max":50,"color":"#1e88e5","decimals":2},
            {"label":"pf","topic":"planta/sensor/fp","unit":"","max":1,"color":"#7e7e7e","decimals":2},
            {"label":"temperature","topic":"planta/sensor/temperatura","unit":"°C","max":120,"color":"#e53935","decimals":2},
            {"label":"vazao","topic":"planta/sensor/vazao","unit":"L/min","max":100,"color":"#43a047","decimals":2},
            {"label":"level","topic":"planta/sensor/nível","unit":"%","max":100,"color":"#3949ab","decimals":2},
            {"label":"ph","topic":"planta/sensor/ph","unit":"","max":14,"color":"#8e24aa","decimals":2},
            {"label":"humidity","topic":"planta/sensor/umidade","unit":"%","max":100,"color":"#00897b","decimals":2}
        ]
    },
    "opcua": {
        "endpoint": "opc.tcp://127.0.0.1:4840/freeopcua/server/",
        "nodes": [
            {"label":"level","nodeid":"ns=2;i=3","unit":"%","max":100,"color":"#3949ab","decimals":2},
            {"label":"pressao","nodeid":"ns=2;i=2","unit":"psi","max":200,"color":"#6d4c41","decimals":2},
            {"label":"ph","nodeid":"ns=2;i=6","unit":"","max":14,"color":"#8e24aa","decimals":2},
            {"label":"humidity","nodeid":"ns=2;i=7","unit":"%","max":100,"color":"#00897b","decimals":2}
        ]
    }
}

def load_cfg() -> dict:
    if not os.path.exists(CFG_PATH):
        save_cfg(DEFAULT_CFG)
        return json.loads(json.dumps(DEFAULT_CFG))
    with open(CFG_PATH, "r", encoding="utf-8") as f:
        return json.load(f)

def save_cfg(cfg: dict):
    with open(CFG_PATH, "w", encoding="utf-8") as f:
        json.dump(cfg, f, ensure_ascii=False, indent=2)

CFG = load_cfg()

# ====================== UTIL ======================

def log(msg: str):
    if DEBUG_LOG:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}")

def set_value(label, value, unit, src, status="OK", err=None):
    with STORE_LOCK:
        STORE[label] = {
            "value": value, "unit": unit, "src": src, "status": status,
            "error": err, "ts": datetime.now().isoformat(timespec="seconds")
        }

def set_error(label, unit, src, err):
    set_value(label, None, unit, src, status="ERR", err=err)

def hist_push(snapshot: Dict[str, Any]):
    HIST.append(snapshot)
    if len(HIST) > 300:
        HIST.pop(0)

def get_decimals_for_label(label: str) -> int:
    ap = CFG.get("active_protocol")
    items = []
    if ap == "modbus_tcp": items = CFG["modbus_tcp"].get("tags", [])
    elif ap == "modbus_rtu": items = CFG["modbus_rtu"].get("tags", [])
    elif ap == "mqtt": items = CFG["mqtt"].get("topics", [])
    elif ap == "opcua": items = CFG["opcua"].get("nodes", [])
    for t in items:
        if t.get("label") == label:
            return int(t.get("decimals", 2))
    return 2

# ====================== RUNNER (RUN_ID) ======================

def start_workers():
    """Inicia o worker do protocolo ativo e invalida os anteriores."""
    global RUN_ID
    RUN_ID += 1
    my_id = RUN_ID
    ap = CFG.get("active_protocol")
    log(f"start_workers -> run_id={my_id}, protocol={ap}")

    def guard(fn):
        def _run():
            fn(my_id)
        threading.Thread(target=_run, daemon=True).start()

    if ap == "modbus_tcp": guard(worker_modbus_tcp)
    elif ap == "modbus_rtu": guard(worker_modbus_rtu)
    elif ap == "mqtt": guard(worker_mqtt)
    elif ap == "opcua": guard(worker_opcua)

def still_alive(my_id): return my_id == RUN_ID

# ====================== WORKERS ======================

def worker_modbus_tcp(my_id):
    c = CFG["modbus_tcp"]; host=c["host"]; port=int(c["port"]); unit=int(c["unit_id"])
    backend = (c.get("backend") or "pyModbusTCP").strip()
    interval = max(0.1, CFG.get("refresh_ms",1000)/1000.0)

    for t in c["tags"]:
        set_value(t["label"], None, t.get("unit",""), "modbus_tcp", "CONNECTING")

    back = 1.0
    log(f"Modbus TCP worker iniciado (backend={backend}, run_id={my_id})")
    while still_alive(my_id) and CFG.get("active_protocol") == "modbus_tcp":
        cli = None
        try:
            if backend == "pymodbus":
                cli = PymodbusTcpClient(host=host, port=port)
                if not cli.connect(): raise Exception("conexão (pymodbus) falhou")
                log("Connected (pymodbus)")
                while still_alive(my_id) and CFG.get("active_protocol") == "modbus_tcp":
                    snap={"tempo": time.strftime("%H:%M:%S")}
                    for t in c["tags"]:
                        lab=t["label"]; unit_=t.get("unit",""); fc=t.get("fc","hr").lower()
                        addr=int(t.get("addr",0)); count=int(t.get("count",1)); scale=float(t.get("scale",1))
                        dec=int(t.get("decimals",2))
                        try:
                            if fc=="hr": rr=cli.read_holding_registers(addr,count,unit=unit)
                            elif fc=="ir": rr=cli.read_input_registers(addr,count,unit=unit)
                            else: raise Exception(f"FC não suportada: {fc}")
                            if rr.isError(): raise Exception(str(rr))
                            raw=rr.registers[0] if rr.registers else 0
                            val=round(raw*scale, dec)
                            set_value(lab,val,unit_,"modbus_tcp"); snap[lab]=val
                        except Exception as e:
                            set_error(lab,unit_,"modbus_tcp",f"{type(e).__name__}: {e}")
                    hist_push(snap); time.sleep(interval)
            else:
                cli = PyModbusTCPClient(host=host, port=port, auto_open=True, auto_close=False, timeout=3)
                if not cli.open(): log("Aviso: pyModbusTCP ainda não abriu; tentando leitura…")
                log("Connected (pyModbusTCP)")
                while still_alive(my_id) and CFG.get("active_protocol") == "modbus_tcp":
                    snap={"tempo": time.strftime("%H:%M:%S")}
                    for t in c["tags"]:
                        lab=t["label"]; unit_=t.get("unit",""); fc=t.get("fc","hr").lower()
                        addr=int(t.get("addr",0)); count=int(t.get("count",1)); scale=float(t.get("scale",1))
                        dec=int(t.get("decimals",2))
                        try:
                            if fc=="hr": regs=cli.read_holding_registers(addr, count)
                            elif fc=="ir": regs=cli.read_input_registers(addr, count)
                            else: raise Exception(f"FC não suportada: {fc}")
                            if not regs: raise Exception("leitura vazia/None")
                            raw=regs[0]
                            val=round(raw*scale, dec)
                            set_value(lab,val,unit_,"modbus_tcp"); snap[lab]=val
                        except Exception as e:
                            set_error(lab,unit_,"modbus_tcp",f"{type(e).__name__}: {e}")
                    hist_push(snap); time.sleep(interval)
            back = 1.0
        except Exception as e:
            err=f"ModbusTCPConnect: {e}"
            log(err); log(traceback.format_exc())
            for t in c["tags"]: set_error(t["label"], t.get("unit",""), "modbus_tcp", err)
            time.sleep(back); back=min(back*2, 10)
        finally:
            try:
                if isinstance(cli, PymodbusTcpClient) or isinstance(cli, PyModbusTCPClient):
                    cli.close()
            except Exception: pass

def worker_modbus_rtu(my_id):
    c=CFG["modbus_rtu"]
    interval=max(0.1, CFG.get("refresh_ms",1000)/1000.0)
    for t in c["tags"]:
        set_value(t["label"], None, t.get("unit",""), "modbus_rtu", "CONNECTING")
    back=1.0
    log(f"Modbus RTU worker iniciado (run_id={my_id})")
    while still_alive(my_id) and CFG.get("active_protocol")=="modbus_rtu":
        cli=None
        try:
            cli=ModbusSerialClient(method=c.get("method","rtu"), port=c["port"], baudrate=int(c["baudrate"]),
                                   parity=c.get("parity","N"), stopbits=int(c.get("stopbits",1)),
                                   bytesize=int(c.get("bytesize",8)), timeout=float(c.get("timeout",1)))
            if not cli.connect(): raise Exception("conexão serial falhou")
            log("Connected (RTU)")
            back=1.0
            while still_alive(my_id) and CFG.get("active_protocol")=="modbus_rtu":
                snap={"tempo": time.strftime("%H:%M:%S")}
                for t in c["tags"]:
                    lab=t["label"]; unit_=t.get("unit",""); fc=t.get("fc","hr").lower()
                    addr=int(t.get("addr",0)); count=int(t.get("count",1)); scale=float(t.get("scale",1))
                    dec=int(t.get("decimals",2))
                    try:
                        if fc=="hr": rr=cli.read_holding_registers(addr,count,unit=int(c["unit_id"]))
                        elif fc=="ir": rr=cli.read_input_registers(addr,count,unit=int(c["unit_id"]))
                        else: raise Exception(f"FC não suportada: {fc}")
                        if rr.isError(): raise Exception(str(rr))
                        raw=rr.registers[0] if rr.registers else 0
                        val=round(raw*scale, dec)
                        set_value(lab,val,unit_,"modbus_rtu"); snap[lab]=val
                    except Exception as e:
                        set_error(lab,unit_,"modbus_rtu",f"{type(e).__name__}: {e}")
                hist_push(snap); time.sleep(interval)
        except Exception as e:
            err=f"ModbusRTUConnect: {e}"
            log(err); log(traceback.format_exc())
            for t in c["tags"]: set_error(t["label"], t.get("unit",""), "modbus_rtu", err)
            time.sleep(back); back=min(back*2,10)
        finally:
            try:
                if cli: cli.close()
            except: pass

def worker_mqtt(my_id):
    c=CFG["mqtt"]; broker=c["broker"]; port=int(c["port"])
    topics={t["topic"]:(t["label"], t.get("unit",""), int(t.get("decimals",2))) for t in c.get("topics",[])}
    for t in c.get("topics",[]): set_value(t["label"], None, t.get("unit",""), "mqtt", "CONNECTING")

    cli=mqtt.Client()
    def on_connect(client,userdata,flags,rc):
        ok=(rc==0); log(f"MQTT connect rc={rc} (run_id={my_id})")
        for topic,(lab,unit_,_) in topics.items():
            if ok: client.subscribe(topic); set_value(lab,None,unit_,"mqtt","WAITING")
            else:  set_error(lab,unit_,"mqtt",f"rc={rc}")

    def on_message(client,userdata,msg):
        if not still_alive(my_id) or CFG.get("active_protocol")!="mqtt":
            return
        try:
            raw=msg.payload.decode("utf-8").strip()
            try: v=float(raw.replace(",", "."))
            except: v=raw
            lab,unit_,dec=topics.get(msg.topic,(msg.topic,"",2))
            if isinstance(v,(int,float)): v=round(float(v), dec)
            set_value(lab,v,unit_,"mqtt")
        except Exception as e:
            lab,unit_,_ = topics.get(msg.topic,(msg.topic,"",2))
            set_error(lab,unit_,"mqtt",f"MQTTMessage: {e}")

    cli.on_connect=on_connect; cli.on_message=on_message

    back=1.0
    log(f"MQTT worker iniciado (run_id={my_id})")
    while still_alive(my_id) and CFG.get("active_protocol")=="mqtt":
        try:
            cli.connect(broker,port,60); cli.loop_start()
            while still_alive(my_id) and CFG.get("active_protocol")=="mqtt":
                snap={"tempo": time.strftime("%H:%M:%S")}
                for t in c.get("topics", []):
                    lab=t["label"]; snap[lab]=STORE.get(lab, {}).get("value", None)
                hist_push(snap)
                time.sleep(max(0.5, CFG.get("refresh_ms",1000)/1000.0))
            cli.loop_stop(); back=1.0
        except Exception as e:
            err=f"MQTTConnect: {e}"
            log(err); log(traceback.format_exc())
            for _,(lab,unit_,_) in topics.items(): set_error(lab,unit_,"mqtt",err)
            time.sleep(back); back=min(back*2,10)

def worker_opcua(my_id):
    c=CFG["opcua"]; endpoint=c["endpoint"]
    interval=max(0.1, CFG.get("refresh_ms",1000)/1000.0)
    for n in c.get("nodes",[]): set_value(n["label"], None, n.get("unit",""), "opcua", "CONNECTING")
    back=1.0; cli=None
    log(f"OPC UA worker iniciado (run_id={my_id})")
    while still_alive(my_id) and CFG.get("active_protocol")=="opcua":
        try:
            cli=OPCUAClient(endpoint); cli.connect(); back=1.0
            log("Connected (OPC UA)")
            nodes=[(n["label"],n["nodeid"],n.get("unit",""),int(n.get("decimals",2))) for n in c.get("nodes",[])]
            while still_alive(my_id) and CFG.get("active_protocol")=="opcua":
                snap={"tempo": time.strftime("%H:%M:%S")}
                for (lab,nodeid,unit_,dec) in nodes:
                    try:
                        v=cli.get_node(nodeid).get_value()
                        if isinstance(v,(int,float)): v=round(float(v), dec)
                        set_value(lab,v,unit_,"opcua"); snap[lab]=v
                    except Exception as e:
                        set_error(lab,unit_,"opcua",f"OPCUARead: {e}")
                hist_push(snap); time.sleep(interval)
        except Exception as e:
            err=f"OPCUAConnect: {e}"
            log(err); log(traceback.format_exc())
            for n in c.get("nodes",[]): set_error(n["label"], n.get("unit",""), "opcua", err)
            time.sleep(back); back=min(back*2,10)
        finally:
            try:
                if cli: cli.disconnect()
            except: pass

# ====================== IA / PDF / TXT ======================

def ia_headers():
    return {"Authorization": f"Bearer {CFG['ia'].get('api_key','')}",
            "Content-Type": "application/json"}

def ia_perguntar(pergunta: str) -> str:
    snap = {"tempo": datetime.now().strftime("%H:%M:%S")}
    # snapshot atual
    with STORE_LOCK:
        for k,v in STORE.items():
            snap[k] = v.get("value")
    payload = {
        "model": CFG["ia"].get("model",""),
        "messages": [
            {"role":"system","content":"Você é uma IA técnica de automação industrial. Responda de forma objetiva."},
            {"role":"user","content": f"PROTOCOLO_ATIVO: {CFG.get('active_protocol')}\nDADOS(JSON): {json.dumps(snap, ensure_ascii=False)}\nPERGUNTA: {pergunta}"}
        ],
        "temperature": 0.2, "max_tokens": 700
    }
    r = requests.post(CFG["ia"]["endpoint_chat"], headers=ia_headers(), json=payload, timeout=90)
    r.raise_for_status()
    j = r.json()
    return j.get("choices",[{}])[0].get("message",{}).get("content","").strip() or "No answer."

def _try_set_unicode_font(pdf: FPDF) -> bool:
    candidates = ["/system/fonts/Roboto-Regular.ttf",
                  "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
                  "C:\\Windows\\Fonts\\arial.ttf"]
    for path in candidates:
        if os.path.exists(path):
            try:
                pdf.add_font("UX","",path,uni=True)
                pdf.set_font("UX", size=11)
                return True
            except Exception: pass
    return False

def gerar_pdf(texto: str) -> bytes:
    try:
        pdf=FPDF(); pdf.set_auto_page_break(auto=True, margin=15); pdf.add_page()
        pdf.set_font("Helvetica","B",14); pdf.cell(0,10,"AI Response", ln=True)
        if not _try_set_unicode_font(pdf):
            pdf.set_font("Helvetica", size=11)
            texto = (texto or "").encode("latin-1","ignore").decode("latin-1")
        pdf.multi_cell(0,6, texto or "No answer.")
        pdf.ln(4); pdf.set_font(pdf.font_family if pdf.font_family=="UX" else "Helvetica", size=9)
        pdf.multi_cell(0,5, f"Generated on {time.strftime('%d/%m/%Y %H:%M:%S')}")
        out = pdf.output(dest="S")
        return out.encode("latin-1","ignore") if isinstance(out,str) else out
    except Exception as e:
        pdf=FPDF(); pdf.add_page(); pdf.set_font("Helvetica", size=12)
        pdf.multi_cell(0,6, f"Failed to generate PDF: {e}")
        out = pdf.output(dest="S")
        return out.encode("latin-1","ignore") if isinstance(out,str) else out

# ====================== HTML UI ======================

HTML_INDEX = """
<!doctype html><html><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Cliente Universal – Gauges</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js">
function atualizarBotoes(){
  const container = document.getElementById('filtros_variaveis');
  container.innerHTML = '';
  graf.data.datasets.forEach((ds, i) => {
    const btn = document.createElement('button');
    btn.textContent = ds.label;
    btn.onclick = () => {
      const allHidden = graf.data.datasets.every((d, idx) => graf.getDatasetMeta(idx).hidden || idx === i);
      graf.data.datasets.forEach((d, idx) => {
        graf.getDatasetMeta(idx).hidden = allHidden ? null : (idx !== i);
      });
      graf.update();
    };
    container.appendChild(btn);
  });
}
function capturar(){
  const canvas = document.getElementById('graf');
  const link = document.createElement('a');
  link.download = 'grafico.png';
  link.href = canvas.toDataURL('image/png');
  link.click();
}
</script>
<style>
body{font-family:system-ui,Arial,sans-serif;margin:10px;background:#f5f7fb}
.top{display:flex;gap:8px;flex-wrap:wrap;align-items:center}
select,button{padding:8px;border-radius:8px;border:1px solid #ccc}
.grid{display:grid;grid-template-columns:repeat(2, 1fr);gap:12px;margin-top:10px}
.card{background:#fff;border-radius:12px;box-shadow:0 1px 4px rgba(0,0,0,.1);padding:10px;width:170px;text-align:center}
small{color:#555}
</style>
</head><body>
<div class="top">
  <b>Active protocol:</b>
  <select id="proto" onchange="trocarProto()"></select>
  <a href="/grafico"><button>📈 Chart</button></a>
  <a href="/log.txt"><button>📝 Download LOG</button></a>
  <a href="/ia"><button>🤖 IA</button></a>
  <a href="/setup"><button>⚙️ Setup</button></a>
</div>
<div id="grid" class="grid"></div>
<script>
let tags = [];
function carregarUI(){
  fetch('/ui-config').then(r=>r.json()).then(j=>{
    document.getElementById('proto').innerHTML = ['modbus_tcp','modbus_rtu','mqtt','opcua']
      .map(p=>`<option value="${p}" ${p===j.active_protocol?'selected':''}>${p}</option>`).join('');
    tags = j.tags || [];
    const grid = document.getElementById('grid'); grid.innerHTML='';
    tags.forEach(t=>{
      const key = (t.label||t.topic||t.nodeid);
      const id = 'g_'+key;
      const max = t.max || 100;
      const unit = t.unit||'';
      const color = t.color || '#4285F4';
      const decimals = (typeof t.decimals==='number')?t.decimals:2;

      const div = document.createElement('div'); div.className='card';
      div.innerHTML = `<canvas id="${id}" width="150" height="150"></canvas>
      <div><b>${key}</b><br><small>${unit}</small><br><span id="v_${id}">—</span></div>`;
      grid.appendChild(div);

      const ctx = document.getElementById(id).getContext('2d');
      const chart = new Chart(ctx,{type:'doughnut',data:{datasets:[{data:[0,max],backgroundColor:[color,'#eaeaea']}]},options:{cutout:'70%',plugins:{legend:{display:false}}}});
      div.chart = chart; div.max=max; div.unit=unit; div.key=key; div.vid='v_'+id; div.decimals=decimals;
    });
  });
}
function atualizar(){
  fetch('/dados').then(r=>r.json()).then(d=>{
    const data = d.data || {};
    document.querySelectorAll('.card').forEach(div=>{
      const k = div.key; let v = data[k]?.value ?? null;
      const mx = div.max; const chart = div.chart; const dec = div.decimals;
      const a = (typeof v==='number')?Math.max(0,Math.min(mx,v)):0;
      chart.data.datasets[0].data = [a, mx-a]; chart.update();
      if (typeof v==='number') v = v.toFixed(dec);
      document.getElementById(div.vid).textContent = (v===null ? "—" : div.key + " = " + v + " " + (div.unit||""));
    });
  });
}
function trocarProto(){
  const p = document.getElementById('proto').value;
  fetch('/api/config', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({active_protocol:p})})
    .then(_=>setTimeout(carregarUI,500));
}
carregarUI();
setInterval(atualizar, 1500);

function atualizarBotoes(){
  const container = document.getElementById('filtros_variaveis');
  container.innerHTML = '';
  graf.data.datasets.forEach((ds, i) => {
    const btn = document.createElement('button');
    btn.textContent = ds.label;
    btn.onclick = () => {
      const allHidden = graf.data.datasets.every((d, idx) => graf.getDatasetMeta(idx).hidden || idx === i);
      graf.data.datasets.forEach((d, idx) => {
        graf.getDatasetMeta(idx).hidden = allHidden ? null : (idx !== i);
      });
      graf.update();
    };
    container.appendChild(btn);
  });
}
function capturar(){
  const canvas = document.getElementById('graf');
  const link = document.createElement('a');
  link.download = 'grafico.png';
  link.href = canvas.toDataURL('image/png');
  link.click();
}
</script>
</body></html>
"""

HTML_GRAFICO = """
<!DOCTYPE html>
<html><head>
<meta charset="utf-8"/><meta content="width=device-width, initial-scale=1" name="viewport"/>
<title>Chart + IA</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js">
function capturar(){
  const canvas = document.getElementById('graf');
  const link = document.createElement('a');
  link.download = 'grafico.png';
  link.href = canvas.toDataURL('image/png');
  link.click();
}

function atualizarBotoes(){
  const container = document.getElementById('filtros_variaveis');
  container.innerHTML = '';
  graf.data.datasets.forEach((ds, i) => {
    const btn = document.createElement('button');
    btn.textContent = ds.label;
    btn.onclick = () => {
      const allHidden = graf.data.datasets.every((d, idx) => graf.getDatasetMeta(idx).hidden || idx === i);
      graf.data.datasets.forEach((d, idx) => {
        graf.getDatasetMeta(idx).hidden = allHidden ? null : (idx !== i);
      });
      graf.update();
    };
    container.appendChild(btn);
  });
}
function capturar(){
  const canvas = document.getElementById('graf');
  const link = document.createElement('a');
  link.download = 'grafico.png';
  link.href = canvas.toDataURL('image/png');
  link.click();
}

function capturar() {
  const canvas = document.getElementById('graf');
  const link = document.createElement('a');
  link.download = 'chart_capture.png';
  link.href = canvas.toDataURL('image/png');
  link.click();
}
</script>
<style>
body{font-family:system-ui,Arial;margin:10px;background:#f5f7fb}
.wrap{display:flex;gap:10px;flex-direction:column}
.card{background:#fff;padding:10px;border-radius:12px;box-shadow:0 1px 4px rgba(0,0,0,.1)}
input,button,textarea{padding:8px;border-radius:8px;border:1px solid #ccc;width:100%}
.btns{display:flex;gap:8px;flex-wrap:wrap}
#graf{width:100%;height:58vh}
small{color:#555}
</style>
</head><body>
<div class="wrap">
<div class="btns"><button onclick="capturar()">📸 Capture chart</button></div>
<div class="card">
<canvas id="graf"></canvas>
<div class="btns" id="filtros"></div>
<script>
function atualizarBotoes(){
  const container = document.getElementById('filtros');
  container.innerHTML = '';
  graf.data.datasets.forEach((ds, i) => {
    const btn = document.createElement('button');
    btn.textContent = ds.label;
    btn.onclick = () => {
      const allHidden = graf.data.datasets.every((d, idx) => graf.getDatasetMeta(idx).hidden || idx === i);
      graf.data.datasets.forEach((d, idx) => {
        graf.getDatasetMeta(idx).hidden = allHidden ? null : (idx !== i);
      });
      graf.update();
    };
    container.appendChild(btn);
  });
}

function atualizarBotoes(){
  const container = document.getElementById('filtros_variaveis');
  container.innerHTML = '';
  graf.data.datasets.forEach((ds, i) => {
    const btn = document.createElement('button');
    btn.textContent = ds.label;
    btn.onclick = () => {
      const allHidden = graf.data.datasets.every((d, idx) => graf.getDatasetMeta(idx).hidden || idx === i);
      graf.data.datasets.forEach((d, idx) => {
        graf.getDatasetMeta(idx).hidden = allHidden ? null : (idx !== i);
      });
      graf.update();
    };
    container.appendChild(btn);
  });
}
function capturar(){
  const canvas = document.getElementById('graf');
  const link = document.createElement('a');
  link.download = 'grafico.png';
  link.href = canvas.toDataURL('image/png');
  link.click();
}
</script>
</div>
</div>
<script>
let graf=null, tagList=[], meta=[];
function loadTags(){ return fetch('/ui-config').then(r=>r.json()).then(j=>{
  const ts = (j.tags||[]);
  tagList = ts.map(t=>(t.label||t.topic||t.nodeid));
  meta = ts.map(t=>({color:t.color||undefined, dec:(typeof t.decimals==='number')?t.decimals:2}));
});}
function initGraf(){
  const ctx=document.getElementById('graf').getContext('2d');
  graf=new Chart(ctx,{type:'line',data:{labels:[],datasets:[]},options:{
  responsive:true, maintainAspectRatio:false, animation:false,
  scales:{x:{title:{display:true,text:'Time'}}, y:{beginAtZero:true}},
  plugins:{legend:{display:true,onClick:(e,legendItem,legend)=>{
    const index = legendItem.datasetIndex;
    const ci = legend.chart;
    const vis = ci.data.datasets.map(d=>d.hidden);
    const onlyThis = vis.filter((v,i)=>i!==index).every(v=>v===true);
    ci.data.datasets.forEach((ds,i)=>{ds.hidden = onlyThis ? false : i !== index});
    ci.update();
  }}}
}});
}
function step(){
  fetch('/historico').then(r=>r.json()).then(h=>{
    if(!h.length) return; const latest=h.slice(-80);
    graf.data.labels=[...new Set(latest.map(x=>x.tempo))];
    const ds={};
    tagList.forEach((t,i)=>{ ds[t]={label:t,data:[],hidden:(activeTag && activeTag !== t),borderWidth:2,fill:false}; if(meta[i].color) ds[t].borderColor = meta[i].color; });
    latest.forEach(s=>{ tagList.forEach((t,i)=>{ let v = (t in s)?s[t]:null; if(typeof v==='number') v = Number(v.toFixed(meta[i].dec)); ds[t].data.push(v); }); });
    graf.data.datasets=Object.values(ds); graf.update();
  });
}
function perguntar(){
  const p=(document.getElementById('pergunta').value||'').trim();
  if(!p){ alert('Enter your question'); return; }
  document.getElementById('resposta').value='⏳ Contacting AI...';
  fetch('/ia/perguntar',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({pergunta:p})})
    .then(r=>r.json()).then(j=>{ document.getElementById('resposta').value=j.resposta||''; })
    .catch(_=> document.getElementById('resposta').value='⛔ Network error.');
}



loadTags().then(() => {
  initGraf();
  step();
  setInterval(step, 1000);
});

function atualizarBotoes(){
  const container = document.getElementById('filtros_variaveis');
  container.innerHTML = '';
  graf.data.datasets.forEach((ds, i) => {
    const btn = document.createElement('button');
    btn.textContent = ds.label;
    btn.onclick = () => {
      const allHidden = graf.data.datasets.every((d, idx) => graf.getDatasetMeta(idx).hidden || idx === i);
      graf.data.datasets.forEach((d, idx) => {
        graf.getDatasetMeta(idx).hidden = allHidden ? null : (idx !== i);
      });
      graf.update();
    };
    container.appendChild(btn);
  });
}
function capturar(){
  const canvas = document.getElementById('graf');
  const link = document.createElement('a');
  link.download = 'grafico.png';
  link.href = canvas.toDataURL('image/png');
  link.click();
}
</script>
</body></html>
"""

HTML_SETUP = """
<!doctype html><html><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Setup</title>
<style>
body{font-family:system-ui,Arial;margin:10px;background:#f5f7fb}
.card{background:#fff;padding:12px;border-radius:12px;box-shadow:0 1px 4px rgba(0,0,0,.1);margin-bottom:10px}
input,textarea,select,button{padding:8px;border-radius:8px;border:1px solid #ccc;width:100%}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:10px}
small{color:#555} h3{margin:8px 0}
</style>
</head><body>
<a href="/"><button>⬅️ Back</button></a>

<div class="card">
  <h3>🎛️ Active protocol</h3>
  <select id="active">
    <option value="modbus_tcp">modbus_tcp</option>
    <option value="modbus_rtu">modbus_rtu</option>
    <option value="mqtt">mqtt</option>
    <option value="opcua">opcua</option>
  </select>
  <label>Backend Modbus TCP</label>
  <select id="mt_backend">
    <option value="pyModbusTCP">pyModbusTCP</option>
    <option value="pymodbus">pymodbus</option>
  </select>
  
  <label>Refresh interval (ms)</label>
  <input id="refresh_ms" type="number" placeholder="1000">
  <button onclick="salvarActive()">💾 Save protocol/backend</button>
</div>

<div class="card">
  <h3>🤖 IA</h3>
  <div class="grid">
    <div><label>Model</label><input id="ia_model" placeholder="llama-3.1-8b-instant"></div>
    <div><label>API Key</label><input id="ia_key" placeholder="gsk_..." type="password"></div>
  </div>
  <small>Provider: Groq. Salve o model e cole sua chave.</small><br><br>
  <button onclick="salvarIA()">💾 Save AI</button>
  <button onclick="testarIA()">🔍 Test key</button>
  <p id="ia_msg"></p>
</div>

<div class="card">
  <h3>⚙️ Modbus TCP</h3>
  <div class="grid">
    <div><label>Host</label><input id="mt_host"></div>
    <div><label>Porta</label><input id="mt_port" type="number"></div>
    <div><label>Unit ID</label><input id="mt_uid" type="number"></div>
  </div>
  <label>Tags (JSON)</label>
  <textarea id="mt_tags" rows="7"></textarea>
  <button onclick="salvarModbusTCP()">💾 Save Modbus TCP</button>
</div>

<div class="card">
  <h3>⚙️ Modbus RTU</h3>
  <div class="grid">
    <div><label>Porta Serial</label><input id="mr_port" placeholder="/dev/ttyUSB0"></div>
    <div><label>Baudrate</label><input id="mr_baud" type="number" value="9600"></div>
    <div><label>Parity (N/E/O)</label><input id="mr_parity" value="N"></div>
    <div><label>Stopbits</label><input id="mr_stop" type="number" value="1"></div>
    <div><label>Bytesize</label><input id="mr_bytes" type="number" value="8"></div>
    <div><label>Timeout (s)</label><input id="mr_to" type="number" value="1"></div>
    <div><label>Unit ID</label><input id="mr_uid" type="number" value="1"></div>
  </div>
  <label>Tags (JSON)</label>
  <textarea id="mr_tags" rows="7"></textarea>
  <button onclick="salvarModbusRTU()">💾 Save Modbus RTU</button>
</div>

<div class="card">
  <h3>⚙️ MQTT</h3>
  <div class="grid">
    <div><label>Broker</label><input id="mq_host" value="127.0.0.1"></div>
    <div><label>Porta</label><input id="mq_port" type="number" value="1883"></div>
  </div>
  <label>Tópicos (JSON)</label>
  <textarea id="mq_topics" rows="7"></textarea>
  <button onclick="salvarMQTT()">💾 Save MQTT</button>
</div>

<div class="card">
  <h3>⚙️ OPC UA</h3>
  <label>Endpoint</label>
  <input id="op_endpoint" value="opc.tcp://127.0.0.1:4840/freeopcua/server/">
  <label>Nodes (JSON)</label>
  <textarea id="op_nodes" rows="7"></textarea>
  <button onclick="salvarOPCUA()">💾 Save OPC UA</button>
</div>

<script>
function loadAll(){
  fetch('/api/config').then(r=>r.json()).then(c=>{
    document.getElementById('active').value = c.active_protocol || 'modbus_tcp';
    document.getElementById('mt_backend').value = c.modbus_tcp?.backend || 'pyModbusTCP';
    document.getElementById('refresh_ms').value = c.refresh_ms || 1000;
    document.getElementById('ia_model').value = c.ia?.model || '';
    document.getElementById('mt_host').value = c.modbus_tcp?.host || '127.0.0.1';
    document.getElementById('mt_port').value = c.modbus_tcp?.port || 5020;
    document.getElementById('mt_uid').value  = c.modbus_tcp?.unit_id || 1;
    document.getElementById('mt_tags').value = JSON.stringify(c.modbus_tcp?.tags||[], null, 2);

    document.getElementById('mr_port').value = c.modbus_rtu?.port || '/dev/ttyUSB0';
    document.getElementById('mr_baud').value = c.modbus_rtu?.baudrate || 9600;
    document.getElementById('mr_parity').value = c.modbus_rtu?.parity || 'N';
    document.getElementById('mr_stop').value = c.modbus_rtu?.stopbits || 1;
    document.getElementById('mr_bytes').value = c.modbus_rtu?.bytesize || 8;
    document.getElementById('mr_to').value = c.modbus_rtu?.timeout || 1;
    document.getElementById('mr_uid').value = c.modbus_rtu?.unit_id || 1;
    document.getElementById('mr_tags').value = JSON.stringify(c.modbus_rtu?.tags||[], null, 2);

    document.getElementById('mq_host').value = c.mqtt?.broker || '127.0.0.1';
    document.getElementById('mq_port').value = c.mqtt?.port || 1883;
    document.getElementById('mq_topics').value = JSON.stringify(c.mqtt?.topics||[], null, 2);

    document.getElementById('op_endpoint').value = c.opcua?.endpoint || 'opc.tcp://127.0.0.1:4840';
    document.getElementById('op_nodes').value = JSON.stringify(c.opcua?.nodes||[], null, 2);
  });
}
function salvarActive(){
  const p=document.getElementById('active').value;
  const backend=document.getElementById('mt_backend').value;
  fetch('/api/config', {
      method:'POST',
      headers:{'Content-Type':'application/json'},
      body:JSON.stringify({
        active_protocol:p,
        refresh_ms: parseInt(document.getElementById('refresh_ms').value || "1000"),
        modbus_tcp:{backend}
      })
    })
    .then(_=>alert('✅ Protocolo/Backend salvos e reiniciados.'));
}
function salvarIA(){
  const model=document.getElementById('ia_model').value.trim();
  const key=document.getElementById('ia_key').value.trim();
  fetch('/api/config',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({ia:{model,api_key:key}})})
    .then(_=>document.getElementById('ia_msg').innerText='✅ IA salva.');
}
function testarIA(){ fetch('/ia/testar').then(r=>r.json()).then(j=>alert(j.mensagem||JSON.stringify(j))); }
function salvarModbusTCP(){
  const host=document.getElementById('mt_host').value.trim();
  const port=parseInt(document.getElementById('mt_port').value)||5020;
  const uid=parseInt(document.getElementById('mt_uid').value)||1;
  let tags=[]; try{ tags=JSON.parse(document.getElementById('mt_tags').value||"[]"); }catch(e){ return alert('JSON inválido: tags Modbus TCP'); }
  fetch('/api/config',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({modbus_tcp:{host,port,unit_id:uid,tags}})})
    .then(_=>alert('✅ Modbus TCP salvo e reiniciado.'));
}
function salvarModbusRTU(){
  const port=document.getElementById('mr_port').value.trim();
  const baud=parseInt(document.getElementById('mr_baud').value)||9600;
  const parity=document.getElementById('mr_parity').value.trim()||'N';
  const stop=parseInt(document.getElementById('mr_stop').value)||1;
  const bytes=parseInt(document.getElementById('mr_bytes').value)||8;
  const to=parseFloat(document.getElementById('mr_to').value)||1;
  const uid=parseInt(document.getElementById('mr_uid').value)||1;
  let tags=[]; try{ tags=JSON.parse(document.getElementById('mr_tags').value||"[]"); }catch(e){ return alert('JSON inválido: tags Modbus RTU'); }
  fetch('/api/config',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({modbus_rtu:{port,baudrate:baud,parity,stopbits:stop,bytesize:bytes,timeout:to,unit_id:uid,tags}})})
    .then(_=>alert('✅ Modbus RTU salvo e reiniciado.'));
}
function salvarMQTT(){
  const broker=document.getElementById('mq_host').value.trim();
  const port=parseInt(document.getElementById('mq_port').value)||1883;
  let topics=[]; try{ topics=JSON.parse(document.getElementById('mq_topics').value||"[]"); }catch(e){ return alert('JSON inválido: tópicos MQTT'); }
  fetch('/api/config',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({mqtt:{broker,port,topics}})})
    .then(_=>alert('✅ MQTT salvo e reiniciado.'));
}
function salvarOPCUA(){
  const endpoint=document.getElementById('op_endpoint').value.trim();
  let nodes=[]; try{ nodes=JSON.parse(document.getElementById('op_nodes').value||"[]"); }catch(e){ return alert('JSON inválido: nodes OPC UA'); }
  fetch('/api/config',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({opcua:{endpoint,nodes}})})
    .then(_=>alert('✅ OPC UA salvo e reiniciado.'));
}
loadAll();

function atualizarBotoes(){
  const container = document.getElementById('filtros_variaveis');
  container.innerHTML = '';
  graf.data.datasets.forEach((ds, i) => {
    const btn = document.createElement('button');
    btn.textContent = ds.label;
    btn.onclick = () => {
      const allHidden = graf.data.datasets.every((d, idx) => graf.getDatasetMeta(idx).hidden || idx === i);
      graf.data.datasets.forEach((d, idx) => {
        graf.getDatasetMeta(idx).hidden = allHidden ? null : (idx !== i);
      });
      graf.update();
    };
    container.appendChild(btn);
  });
}
function capturar(){
  const canvas = document.getElementById('graf');
  const link = document.createElement('a');
  link.download = 'grafico.png';
  link.href = canvas.toDataURL('image/png');
  link.click();
}
</script>
</body></html>
"""

# ====================== ROUTES: DATA ======================

@APP.route("/ui-config")
def ui_config():
    ap=CFG.get("active_protocol")
    if ap=="modbus_tcp": tags=CFG["modbus_tcp"].get("tags",[])
    elif ap=="modbus_rtu": tags=CFG["modbus_rtu"].get("tags",[])
    elif ap=="mqtt": tags=CFG["mqtt"].get("topics",[])
    elif ap=="opcua": tags=CFG["opcua"].get("nodes",[])
    else: tags=[]
    # devolve tags completas (inclui color/decimals para a UI)
    return jsonify({"active_protocol": ap, "tags": tags})

@APP.route("/dados")
def dados():
    ap=CFG.get("active_protocol")
    snap={"tempo": time.strftime("%H:%M:%S")}
    if ap=="modbus_tcp":
        for t in CFG["modbus_tcp"].get("tags",[]): snap[t["label"]]=STORE.get(t["label"],{}).get("value",None)
    elif ap=="modbus_rtu":
        for t in CFG["modbus_rtu"].get("tags",[]): snap[t["label"]]=STORE.get(t["label"],{}).get("value",None)
    elif ap=="mqtt":
        for t in CFG["mqtt"].get("topics",[]): snap[t["label"]]=STORE.get(t["label"],{}).get("value",None)
    elif ap=="opcua":
        for n in CFG["opcua"].get("nodes",[]): snap[n["label"]]=STORE.get(n["label"],{}).get("value",None)
    hist_push(snap)
    with STORE_LOCK: cur=dict(STORE)
    return jsonify({"updated": snap["tempo"], "data": cur})

@APP.route("/historico")
def historico(): return jsonify(HIST)

# ====================== IA ROUTES ======================

@APP.route("/ia/perguntar", methods=["POST"])
def ia_ask():
    global ULTIMA_RESPOSTA
    j = request.get_json(silent=True) or {}
    p = (j.get("pergunta") or "").strip()
    if not p: return jsonify({"resposta":"⛔ Pergunta vazia."})
    try:
        ULTIMA_RESPOSTA = ia_perguntar(p)
    except requests.Timeout:
        ULTIMA_RESPOSTA = "⛔ Timeout (90s) ao consultar a IA."
    except Exception as e:
        ULTIMA_RESPOSTA = f"⛔ Erro ao consultar a IA: {e}"
    return jsonify({"resposta": ULTIMA_RESPOSTA})

@APP.route("/ia/clear")
def ia_clear():
    global ULTIMA_RESPOSTA
    ULTIMA_RESPOSTA = ""
    return jsonify({"ok": True})

@APP.route("/ia/pdf")
def ia_pdf():
    texto=ULTIMA_RESPOSTA or "No answer available. Faça uma pergunta à IA primeiro."
    binario=gerar_pdf(texto)
    return send_file(io.BytesIO(binario), mimetype="application/pdf", as_attachment=True, download_name="resposta_IA.pdf")

@APP.route("/ia/txt")
def ia_txt():
    txt=(ULTIMA_RESPOSTA or "No answer available.").encode("utf-8")
    return send_file(io.BytesIO(txt), as_attachment=True, download_name="resposta_IA.txt")


@APP.route("/log.txt")
def baixar_log_txt():
    linhas = []
    for s in HIST:
        linha = s.get("tempo", "") + " | " + " | ".join(
            f"{k}={v}" for k, v in s.items() if k != "tempo"
        )
        linhas.append(linha)
    txt = "\n".join(linhas).encode("utf-8")
    return send_file(io.BytesIO(txt), as_attachment=True, download_name="log.txt", mimetype="text/plain")


@APP.route("/ia/testar")
def ia_testar():
    try:
        r=requests.get(CFG["ia"]["endpoint_models"], headers=ia_headers(), timeout=15)
        if r.status_code==200: return jsonify({"ok":True,"mensagem":"✅ Chave válida (models list OK)."})
        return jsonify({"ok":False,"mensagem":f"⛔ Failed ({r.status_code}): {r.text[:180]}..."})
    except requests.Timeout:
        return jsonify({"ok":False,"mensagem":"⛔ Timeout ao validar a chave (15s)."})
    except Exception as e:
        return jsonify({"ok":False,"mensagem":f"⛔ Erro: {e}"})

# ====================== CONFIG / SETUP ======================

@APP.route("/api/config", methods=["GET","POST"])
def api_config():
    global CFG
    if request.method=="POST":
        data=request.get_json(force=True, silent=True) or {}
        def merge(dst, src):
            for k,v in src.items():
                if isinstance(v, dict) and isinstance(dst.get(k), dict):
                    merge(dst[k], v)
                else:
                    dst[k]=v
        merge(CFG, data); save_cfg(CFG)
        with STORE_LOCK: STORE.clear()
        start_workers()  # -> incrementa RUN_ID e sobe o worker do protocolo atual
        return jsonify({"ok":True})
    safe=json.loads(json.dumps(CFG))
    if safe.get("ia",{}).get("api_key"): safe["ia"]["api_key"]="***"
    return jsonify(safe)

@APP.route("/")
def page_index(): return render_template_string(HTML_INDEX)

@APP.route("/grafico")
def page_graph(): return render_template_string(HTML_GRAFICO)

@APP.route("/setup")
def page_setup(): return render_template_string(HTML_SETUP)

@APP.route("/__diag")
def diag():
    info={}
    try:
        import pymodbus, pyModbusTCP
        info["pymodbus_version"]=getattr(pymodbus,"__version__", "unknown")
        info["pyModbusTCP_version"]=getattr(pyModbusTCP,"__version__", "unknown")
    except Exception as e:
        info["modbus_versions_error"]=str(e)
    info["config_active_protocol"]=CFG.get("active_protocol")
    info["modbus_tcp_backend"]=CFG.get("modbus_tcp",{}).get("backend")
    info["refresh_ms"]=CFG.get("refresh_ms")
    info["ts"]=datetime.now().isoformat(timespec="seconds")
    return jsonify(info)

# ====================== MAIN ======================


HTML_IA = """
<!doctype html><html><head>
<meta charset='utf-8'><meta name='viewport' content='width=device-width, initial-scale=1'>
<title>Painel IA</title>
<style>
body{font-family:sans-serif;margin:10px;background:#f5f7fb}
.wrap{max-width:600px;margin:auto;display:flex;flex-direction:column;gap:12px}
.card{background:#fff;padding:12px;border-radius:12px;box-shadow:0 1px 4px rgba(0,0,0,.1)}
textarea,input,button{padding:8px;border-radius:8px;border:1px solid #ccc;width:100%}
.btns{display:flex;gap:8px;flex-wrap:wrap}
</style>
</head><body>
<div class='wrap'>
  <div class='btns'>
    <button onclick=\"capturar()\">📸 Capture chart</button>
    <a href='/'><button>⬅️ Gauges</button></a>
    <a href='/grafico'><button>📈 Chart</button></a>
    <a href='/setup'><button>⚙️ Setup</button></a>
  </div>
  <div class='card'>
    <label>Technical question for AI</label>
    <textarea id='pergunta' rows='3' placeholder='Ex: O que causa o pico de corrente?'></textarea>
    <div class='btns'>
    <button onclick=\"capturar()\">📸 Capture chart</button><button onclick='perguntar()'>🤖 Perguntar</button></div>
    <label>Answer</label>
    <textarea id='resposta' style="height:45vh" readonly></textarea>
  </div>
  <div class='btns'>
    <button onclick=\"capturar()\">📸 Capture chart</button>
    <button onclick='baixarTXT()'>📝 Download TXT</button>
    <button onclick='baixarPDF()'>📄 Download PDF</button>
    <button onclick='limparIA()'>🧹 Clear</button>
  </div>
</div>
<script>
function perguntar(){
  const p=document.getElementById('pergunta').value.trim();
  if(!p){alert('Enter your question');return;}
  document.getElementById('resposta').value='⏳ Contacting AI...';
  fetch('/ia/perguntar',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({pergunta:p})})
    .then(r=>r.json()).then(j=>{document.getElementById('resposta').value=j.resposta||'';})
    .catch(_=>document.getElementById('resposta').value='⛔ Network error.');
}
function limparIA(){
  document.getElementById('pergunta').value='';
  document.getElementById('resposta').value='';
  fetch('/ia/clear').catch(_=>{});
}
function baixarPDF(){window.location='/ia/pdf?t='+Date.now();}
function baixarTXT(){window.location='/ia/txt?t='+Date.now();}

function atualizarBotoes(){
  const container = document.getElementById('filtros_variaveis');
  container.innerHTML = '';
  graf.data.datasets.forEach((ds, i) => {
    const btn = document.createElement('button');
    btn.textContent = ds.label;
    btn.onclick = () => {
      const allHidden = graf.data.datasets.every((d, idx) => graf.getDatasetMeta(idx).hidden || idx === i);
      graf.data.datasets.forEach((d, idx) => {
        graf.getDatasetMeta(idx).hidden = allHidden ? null : (idx !== i);
      });
      graf.update();
    };
    container.appendChild(btn);
  });
}
function capturar(){
  const canvas = document.getElementById('graf');
  const link = document.createElement('a');
  link.download = 'grafico.png';
  link.href = canvas.toDataURL('image/png');
  link.click();
}
</script>
</body></html>
"""



@APP.route("/ia")
def page_ia():
    return render_template_string(HTML_IA)


if __name__=="__main__":
    start_workers()
    APP.run(host="0.0.0.0", port=5000, debug=False)
