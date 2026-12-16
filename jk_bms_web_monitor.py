import argparse
import json
import queue
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

import serial
from serial.tools import list_ports

ALARM_NAMES = {
    0: "Wire resistance",
    1: "MOS overtemperature",
    2: "Cell quantity mismatch",
    3: "Current sensor error",
    4: "Cell overvoltage",
    5: "Battery overvoltage",
    6: "Charge overcurrent",
    7: "Charge short circuit",
    8: "Charge overtemperature",
    9: "Charge undertemperature",
    10: "CPU/AUX communication",
    11: "Cell undervoltage",
    12: "Battery undervoltage",
    13: "Discharge overcurrent",
    14: "Discharge short circuit",
    15: "Discharge overtemperature",
    16: "Charge MOS alarm",
    17: "Discharge MOS alarm",
    18: "GPS disconnected",
    19: "Password change reminder",
    20: "Discharge-on failed",
    21: "Battery overtemperature",
    22: "Temperature sensor anomaly",
    23: "PLC module anomaly",
    27: "Discharge undertemperature",
}

FLAG_FRESH = 1
FLAG_CHG = 2
FLAG_DSG = 4
FLAG_BAL = 8
FLAG_ALARM = 16
TEMP_NA = -32768
MAX_HISTORY = 120

state_lock = threading.Lock()
raw_lines_queue = queue.Queue(maxsize=500)

app_state = {
    "port": None,
    "baud": 115200,
    "connected": False,
    "last_rx_ts": 0.0,
    "last_info": "",
    "header": None,
    "slaves": {},
    "recent_raw": [],
}


def decode_temp(raw_val):
    if raw_val == TEMP_NA or raw_val is None:
        return None
    return round(raw_val / 10.0, 1)


def decode_alarms(mask):
    active = []
    for bit in range(32):
        if mask & (1 << bit):
            active.append({
                "bit": bit,
                "name": ALARM_NAMES.get(bit, f"Unnamed bit {bit}"),
            })
    return active


def get_or_create_slave(slave_id):
    slaves = app_state["slaves"]
    key = str(slave_id)
    if key not in slaves:
        slaves[key] = {
            "id": slave_id,
            "status": "NO_DATA",
            "flags": 0,
            "fresh": False,
            "chg": False,
            "dsg": False,
            "bal": False,
            "alarm_flag": False,
            "age_s": None,
            "last_seen_ts": 0.0,
            "voltage_mv": 0,
            "voltage_v": 0.0,
            "current_ma": 0,
            "current_a": 0.0,
            "power_w": 0.0,
            "soc": 0,
            "temps_c": [None, None, None],
            "diff_mv": 0,
            "alarm_mask": 0,
            "alarms": [],
            "cell_count": 0,
            "cells_mv": [],
            "history": [],
        }
    return slaves[key]


def process_line(line):
    line = line.strip()
    if not line:
        return
    now = time.time()
    with state_lock:
        app_state["last_rx_ts"] = now
        app_state["recent_raw"].append({"ts": now, "line": line})
        if len(app_state["recent_raw"]) > 100:
            app_state["recent_raw"] = app_state["recent_raw"][-100:]

        if line.startswith("#"):
            app_state["last_info"] = line[1:].strip()
            return

        parts = line.split(",")
        kind = parts[0]

        try:
            if kind == "H" and len(parts) == 3:
                first_id = int(parts[1])
                count = int(parts[2])
                app_state["header"] = {"first_id": first_id, "count": count, "ts": now}
                for idx in range(max(0, min(count, 32))):
                    get_or_create_slave(first_id + idx)

            elif kind == "X" and len(parts) == 2:
                sid = int(parts[1])
                s = get_or_create_slave(sid)
                s["status"] = "NO_LORA_REPLY"
                s["fresh"] = False
                s["last_seen_ts"] = now

            elif kind == "D" and len(parts) >= 13:
                sid = int(parts[1])
                flags = int(parts[2])
                age_s = int(parts[3])
                voltage_mv = int(parts[4])
                current_ma = int(parts[5])
                soc = int(parts[6])
                t0 = decode_temp(int(parts[7]))
                t1 = decode_temp(int(parts[8]))
                t2 = decode_temp(int(parts[9]))
                diff_mv = int(parts[10])
                alarm_mask = int(parts[11])
                n_cells = int(parts[12])
                expected_len = 13 + n_cells
                if n_cells < 0 or n_cells > 32 or len(parts) != expected_len:
                    return
                cells_mv = [int(x) for x in parts[13:]]

                s = get_or_create_slave(sid)
                fresh = bool(flags & FLAG_FRESH)
                volt_v = voltage_mv / 1000.0
                curr_a = current_ma / 1000.0
                power_w = round(volt_v * curr_a, 2)

                s["status"] = "ONLINE" if fresh else "BMS_NOT_ANSWERING"
                s["flags"] = flags
                s["fresh"] = fresh
                s["chg"] = bool(flags & FLAG_CHG)
                s["dsg"] = bool(flags & FLAG_DSG)
                s["bal"] = bool(flags & FLAG_BAL)
                s["alarm_flag"] = bool(flags & FLAG_ALARM)
                s["age_s"] = None if age_s == 65535 else age_s
                s["last_seen_ts"] = now
                s["voltage_mv"] = voltage_mv
                s["voltage_v"] = round(volt_v, 3)
                s["current_ma"] = current_ma
                s["current_a"] = round(curr_a, 3)
                s["power_w"] = power_w
                s["soc"] = soc
                s["temps_c"] = [t0, t1, t2]
                s["diff_mv"] = diff_mv
                s["alarm_mask"] = alarm_mask
                s["alarms"] = decode_alarms(alarm_mask)
                s["cell_count"] = n_cells
                s["cells_mv"] = cells_mv

                if age_s != 65535:
                    s["history"].append({
                        "ts": now,
                        "v": round(volt_v, 3),
                        "a": round(curr_a, 3),
                        "w": power_w,
                        "soc": soc,
                    })
                    if len(s["history"]) > MAX_HISTORY:
                        s["history"] = s["history"][-MAX_HISTORY:]
        except ValueError:
            pass


def serial_reader_thread(port_name, baud, stop_event):
    while not stop_event.is_set():
        ser = None
        try:
            ser = serial.Serial(port_name, baudrate=baud, timeout=0.2)
            with state_lock:
                app_state["port"] = port_name
                app_state["baud"] = baud
                app_state["connected"] = True
                app_state["last_info"] = f"Connected to {port_name} @ {baud}"
            buf = bytearray()
            while not stop_event.is_set():
                chunk = ser.read(256)
                if chunk:
                    buf.extend(chunk)
                    while b"\n" in buf:
                        idx = buf.index(b"\n")
                        raw = bytes(buf[:idx]).decode("utf-8", errors="replace")
                        del buf[: idx + 1]
                        process_line(raw)
        except Exception as exc:
            with state_lock:
                app_state["connected"] = False
                app_state["last_info"] = f"Serial error ({port_name}): {exc}"
            time.sleep(1.5)
        finally:
            if ser is not None and ser.is_open:
                try:
                    ser.close()
                except Exception:
                    pass


HTML_PAGE = """<!DOCTYPE html>
<html lang="ru">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>JK BMS LoRa Monitor</title>
  <style>
    :root {
      --bg: #0f141c;
      --panel: #171e2b;
      --panel2: #1e2738;
      --border: #2b364b;
      --text: #e7ecf5;
      --muted: #8f9bb0;
      --green: #34d399;
      --amber: #fbbf24;
      --red: #f87171;
      --blue: #60a5fa;
      --teal: #2dd4bf;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: system-ui, -apple-system, Segoe UI, Roboto, sans-serif;
      background: var(--bg);
      color: var(--text);
    }
    header {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
      padding: 12px 18px;
      background: #0b0f15;
      border-bottom: 1px solid var(--border);
    }
    .brand { font-weight: 700; font-size: 16px; }
    .meta { display: flex; flex-wrap: wrap; gap: 10px; align-items: center; font-size: 13px; color: var(--muted); }
    .badge {
      padding: 4px 10px;
      border-radius: 999px;
      font-size: 12px;
      font-weight: 600;
      border: 1px solid var(--border);
      background: var(--panel);
    }
    .ok { color: var(--green); border-color: rgba(52,211,153,0.35); }
    .warn { color: var(--amber); border-color: rgba(251,191,36,0.35); }
    .err { color: var(--red); border-color: rgba(248,113,113,0.35); }
    .tabs {
      display: flex;
      gap: 6px;
      padding: 10px 18px 0;
      background: #0d1219;
      border-bottom: 1px solid var(--border);
      flex-wrap: wrap;
    }
    .tab {
      padding: 8px 14px;
      border: 1px solid var(--border);
      border-bottom: none;
      border-radius: 8px 8px 0 0;
      background: var(--panel);
      color: var(--muted);
      cursor: pointer;
      font-size: 13px;
      font-weight: 600;
    }
    .tab.active { background: var(--panel2); color: var(--text); }
    main { padding: 16px 18px 28px; max-width: 1400px; margin: 0 auto; }
    .grid4 { display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: 12px; margin-bottom: 14px; }
    .grid2 { display: grid; grid-template-columns: 1.5fr 1fr; gap: 14px; }
    @media (max-width: 960px) { .grid2 { grid-template-columns: 1fr; } }
    .card {
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 14px;
      margin-bottom: 14px;
    }
    .card-title { font-size: 12px; text-transform: uppercase; letter-spacing: 0.05em; color: var(--muted); margin-bottom: 8px; }
    .big-val { font-size: 28px; font-weight: 700; }
    .sub-val { font-size: 12px; color: var(--muted); margin-top: 4px; }
    .chips { display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 14px; }
    .chip { padding: 5px 10px; border-radius: 8px; font-size: 12px; font-weight: 600; background: var(--panel2); border: 1px solid var(--border); }
    .cells-wrap {
      display: grid;
      grid-template-columns: repeat(auto-fill, minmax(68px, 1fr));
      gap: 8px;
    }
    .cell-box {
      background: var(--panel2);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 8px 6px;
      text-align: center;
    }
    .cell-num { font-size: 11px; color: var(--muted); }
    .cell-v { font-size: 13px; font-weight: 700; margin-top: 2px; }
    .cell-min { border-color: var(--blue); color: var(--blue); }
    .cell-max { border-color: var(--amber); color: var(--amber); }
    canvas { width: 100%; height: 180px; background: var(--panel2); border-radius: 8px; display: block; }
    pre {
      margin: 0;
      background: #0b0f15;
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 10px;
      font-size: 12px;
      max-height: 170px;
      overflow: auto;
      color: #b7c2d6;
    }
    .empty { text-align: center; padding: 60px 20px; color: var(--muted); }
  </style>
</head>
<body>
  <header>
    <div class="brand">JK BMS LoRa Web Monitor</div>
    <div class="meta">
      <span id="connBadge" class="badge">Подключение...</span>
      <span id="infoText"></span>
    </div>
  </header>
  <div class="tabs" id="tabsBar"></div>
  <main id="mainContent">
    <div class="empty">Ожидание данных от мастера LoRa по Serial...</div>
  </main>

  <script>
    let selectedId = null;
    let latestState = null;

    function statusBadge(st) {
      if (st === "ONLINE") return '<span class="badge ok">ONLINE</span>';
      if (st === "BMS_NOT_ANSWERING") return '<span class="badge warn">BMS НЕ ОТВЕЧАЕТ</span>';
      if (st === "NO_LORA_REPLY") return '<span class="badge err">НЕТ ОТВЕТА LORA</span>';
      return '<span class="badge">НЕТ ДАННЫХ</span>';
    }

    function fmtTemp(t) {
      return (t === null || t === undefined) ? "—" : t.toFixed(1) + " °C";
    }

    function drawChart(canvasId, hist, key, strokeColor, label) {
      const c = document.getElementById(canvasId);
      if (!c) return;
      const dpr = window.devicePixelRatio || 1;
      const rect = c.getBoundingClientRect();
      c.width = Math.max(200, Math.floor(rect.width * dpr));
      c.height = Math.max(120, Math.floor(rect.height * dpr));
      const ctx = c.getContext("2d");
      ctx.scale(dpr, dpr);
      const w = rect.width, h = rect.height;
      ctx.clearRect(0, 0, w, h);

      if (!hist || hist.length < 2) {
        ctx.fillStyle = "#8f9bb0";
        ctx.font = "12px system-ui";
        ctx.fillText(label + ": накопление точек...", 12, 24);
        return;
      }

      const vals = hist.map(p => p[key]);
      let mn = Math.min(...vals), mx = Math.max(...vals);
      if (Math.abs(mx - mn) < 0.05) { mn -= 0.1; mx += 0.1; }
      const padY = 24, padX = 10;
      const plotW = w - padX * 2, plotH = h - padY - 12;

      ctx.strokeStyle = "#2b364b";
      ctx.lineWidth = 1;
      ctx.strokeRect(padX, padY, plotW, plotH);

      ctx.strokeStyle = strokeColor;
      ctx.lineWidth = 2;
      ctx.beginPath();
      vals.forEach((v, idx) => {
        const x = padX + (idx / (vals.length - 1)) * plotW;
        const y = padY + plotH - ((v - mn) / (mx - mn)) * plotH;
        if (idx === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
      });
      ctx.stroke();

      ctx.fillStyle = "#e7ecf5";
      ctx.font = "12px system-ui";
      ctx.fillText(`${label}: ${vals[vals.length - 1]} (min ${mn.toFixed(2)} / max ${mx.toFixed(2)})`, 12, 16);
    }

    function render() {
      if (!latestState) return;
      const st = latestState;
      const badge = document.getElementById("connBadge");
      if (st.connected) {
        badge.className = "badge ok";
        badge.textContent = `Порт ${st.port} @ ${st.baud}`;
      } else {
        badge.className = "badge err";
        badge.textContent = "Порт не подключён";
      }
      document.getElementById("infoText").textContent = st.last_info || "";

      const ids = Object.keys(st.slaves).sort((a, b) => Number(a) - Number(b));
      if (ids.length > 0 && (selectedId === null || !st.slaves[selectedId])) {
        selectedId = ids[0];
      }

      const tabsBar = document.getElementById("tabsBar");
      tabsBar.innerHTML = ids.map(id => {
        const s = st.slaves[id];
        const cls = id === selectedId ? "tab active" : "tab";
        return `<div class="${cls}" onclick="selectSlave('${id}')">Слейв #${id} · ${s.status}</div>`;
      }).join("");

      const main = document.getElementById("mainContent");
      if (!selectedId || !st.slaves[selectedId]) {
        main.innerHTML = `<div class="empty">Ожидание пакетов от мастера...<br><br><pre>${(st.recent_raw || []).slice(-12).map(x => x.line).join("\\n")}</pre></div>`;
        return;
      }

      const s = st.slaves[selectedId];
      const minMv = s.cells_mv.length ? Math.min(...s.cells_mv) : null;
      const maxMv = s.cells_mv.length ? Math.max(...s.cells_mv) : null;
      const ageText = (s.age_s === null || s.age_s === undefined)
        ? "нет данных BMS"
        : `${s.age_s + Math.max(0, Math.floor(Date.now()/1000 - s.last_seen_ts))} с назад`;

      main.innerHTML = `
        <div class="chips">
          ${statusBadge(s.status)}
          <span class="chip">Возраст данных: ${ageText}</span>
          <span class="chip" style="color:${s.chg ? 'var(--green)' : 'var(--muted)'}">CHG MOS: ${s.chg ? 'ON' : 'OFF'}</span>
          <span class="chip" style="color:${s.dsg ? 'var(--amber)' : 'var(--muted)'}">DSG MOS: ${s.dsg ? 'ON' : 'OFF'}</span>
          <span class="chip" style="color:${s.bal ? 'var(--blue)' : 'var(--muted)'}">BAL: ${s.bal ? 'ON' : 'OFF'}</span>
          <span class="chip" style="color:${s.alarm_flag ? 'var(--red)' : 'var(--green)'}">ALARM: ${s.alarm_flag ? 'ACTIVE' : 'OK'}</span>
        </div>

        <div class="grid4">
          <div class="card">
            <div class="card-title">Напряжение</div>
            <div class="big-val">${s.voltage_v.toFixed(3)} В</div>
            <div class="sub-val">${s.cell_count} ячеек · разброс ${s.diff_mv} мВ</div>
          </div>
          <div class="card">
            <div class="card-title">Ток</div>
            <div class="big-val">${s.current_a.toFixed(3)} А</div>
            <div class="sub-val">${s.current_ma < 0 ? 'Разряд' : s.current_ma > 0 ? 'Заряд' : 'Покой'}</div>
          </div>
          <div class="card">
            <div class="card-title">Мощность</div>
            <div class="big-val">${s.power_w.toFixed(1)} Вт</div>
            <div class="sub-val">${s.voltage_mv} мВ · ${s.current_ma} мА</div>
          </div>
          <div class="card">
            <div class="card-title">SOC</div>
            <div class="big-val">${s.soc} %</div>
            <div class="sub-val">Флаги: ${s.flags}</div>
          </div>
        </div>

        <div class="grid2">
          <div class="card">
            <div class="card-title">Напряжения ячеек (мВ)</div>
            <div class="cells-wrap">
              ${s.cells_mv.map((mv, idx) => {
                const extra = (mv === minMv && minMv !== maxMv) ? "cell-min" : (mv === maxMv && minMv !== maxMv) ? "cell-max" : "";
                return `<div class="cell-box ${extra}"><div class="cell-num">#${idx + 1}</div><div class="cell-v">${mv}</div></div>`;
              }).join("") || '<div class="sub-val">Нет данных по ячейкам</div>'}
            </div>
          </div>

          <div>
            <div class="card">
              <div class="card-title">Температуры</div>
              <div class="chips">
                <span class="chip">MOS: ${fmtTemp(s.temps_c[0])}</span>
                <span class="chip">T1: ${fmtTemp(s.temps_c[1])}</span>
                <span class="chip">T2: ${fmtTemp(s.temps_c[2])}</span>
              </div>
            </div>
            <div class="card">
              <div class="card-title">Активные аварии (mask: ${s.alarm_mask})</div>
              ${s.alarms.length
                ? s.alarms.map(a => `<div style="color:var(--red);font-size:13px;margin-bottom:4px;">• [${a.bit}] ${a.name}</div>`).join("")
                : '<div style="color:var(--green);font-size:13px;">Аварий нет</div>'}
            </div>
          </div>
        </div>

        <div class="grid2">
          <div class="card"><canvas id="chartVolt"></canvas></div>
          <div class="card"><canvas id="chartCurr"></canvas></div>
        </div>

        <div class="card">
          <div class="card-title">Последние строки из Serial</div>
          <pre>${(st.recent_raw || []).slice(-15).map(x => x.line).join("\\n")}</pre>
        </div>
      `;

      drawChart("chartVolt", s.history, "v", "#60a5fa", "Напряжение, В");
      drawChart("chartCurr", s.history, "a", "#fbbf24", "Ток, А");
    }

    function selectSlave(id) {
      selectedId = id;
      render();
    }

    async function pollApi() {
      try {
        const res = await fetch("/api/state", { cache: "no-store" });
        latestState = await res.json();
        render();
      } catch (e) {}
    }

    setInterval(pollApi, 1000);
    pollApi();
  </script>
</body>
</html>
"""


def make_handler():
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            parsed = urlparse(self.path)
            if parsed.path == "/api/state":
                with state_lock:
                    payload = json.dumps(app_state, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
            elif parsed.path == "/api/ports":
                ports = [{"device": p.device, "description": p.description} for p in list_ports.comports()]
                payload = json.dumps(ports, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
            else:
                body = HTML_PAGE.encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        def log_message(self, format, *args):
            return

    return Handler


def choose_port_interactive():
    ports = list(list_ports.comports())
    if not ports:
        print("COM/tty порты не найдены.", file=sys.stderr)
        return None
    if len(ports) == 1:
        print(f"Выбран единственный порт: {ports[0].device} ({ports[0].description})")
        return ports[0].device
    print("Доступные порты:")
    for idx, p in enumerate(ports):
        print(f"  [{idx}] {p.device} — {p.description}")
    while True:
        choice = input("Введите номер порта (или имя порта): ").strip()
        if choice.isdigit() and 0 <= int(choice) < len(ports):
            return ports[int(choice)].device
        if choice:
            return choice


def main():
    parser = argparse.ArgumentParser(description="Локальный веб-монитор для JK BMS LoRa мастера")
    parser.add_argument("--port", help="COM-порт или /dev/tty..., например COM5 или /dev/ttyACM0")
    parser.add_argument("--baud", type=int, default=115200, help="Скорость порта (по умолчанию 115200)")
    parser.add_argument("--host", default="127.0.0.1", help="Хост веб-сервера (по умолчанию 127.0.0.1)")
    parser.add_argument("--web-port", type=int, default=8080, help="Порт веб-сервера (по умолчанию 8080)")
    args = parser.parse_args()

    port_name = args.port or choose_port_interactive()
    if not port_name:
        sys.exit(1)

    stop_event = threading.Event()
    reader = threading.Thread(
        target=serial_reader_thread,
        args=(port_name, args.baud, stop_event),
        daemon=True,
    )
    reader.start()

    server = ThreadingHTTPServer((args.host, args.web_port), make_handler())
    url = f"http://{args.host}:{args.web_port}"
    print(f"Веб-интерфейс запущен: {url}")
    print("Для остановки нажмите Ctrl+C.")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nОстановка...")
    finally:
        stop_event.set()
        server.server_close()


if __name__ == "__main__":
    main()
