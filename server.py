import asyncio
import functools
import http.server
import json
import os
import threading
from pathlib import Path
from pynput import keyboard, mouse
import websockets

BASE_DIR = Path(__file__).resolve().parent
CONFIG_PATH = BASE_DIR / "overlay_config.json"
HTTP_HOST = "127.0.0.1"
HTTP_PORT = 8080
WS_HOST = "localhost"
WS_PORT = 8765

connected_clients = set()
loop = None


def load_config():
    if not CONFIG_PATH.exists():
        return {}
    try:
        with CONFIG_PATH.open("r", encoding="utf-8") as f:
            data = json.load(f)
            return data if isinstance(data, dict) else {}
    except Exception as exc:
        print(f"[Config] 讀取失敗: {exc}")
        return {}


def save_config(data):
    if not isinstance(data, dict):
        raise ValueError("Config data must be a JSON object")
    tmp_path = CONFIG_PATH.with_suffix(".json.tmp")
    with tmp_path.open("w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    os.replace(tmp_path, CONFIG_PATH)
    return data


async def broadcast(message):
    if not connected_clients:
        return
    data = json.dumps(message, ensure_ascii=False)
    clients = list(connected_clients)
    results = await asyncio.gather(
        *(client.send(data) for client in clients),
        return_exceptions=True,
    )
    for client, res in zip(clients, results):
        if isinstance(res, Exception):
            connected_clients.discard(client)


def send_event(event_data):
    if loop and connected_clients:
        asyncio.run_coroutine_threadsafe(broadcast(event_data), loop)


# 鍵盤監聽
def on_press(key):
    try:
        key_name = key.char
    except AttributeError:
        key_name = str(key).replace("Key.", "")
    send_event({"type": "key", "action": "down", "key": key_name.lower() if key_name else ""})


def on_release(key):
    try:
        key_name = key.char
    except AttributeError:
        key_name = str(key).replace("Key.", "")
    send_event({"type": "key", "action": "up", "key": key_name.lower() if key_name else ""})


# 滑鼠監聽（按鍵）
def on_click(x, y, button, pressed):
    btn_name = str(button).replace("Button.", "")
    send_event({"type": "mouse", "action": "down" if pressed else "up", "button": btn_name})


class OverlayHTTPHandler(http.server.SimpleHTTPRequestHandler):
    def end_headers(self):
        self.send_header("Cache-Control", "no-store, no-cache, must-revalidate, max-age=0")
        self.send_header("Pragma", "no-cache")
        super().end_headers()

    def log_message(self, format, *args):
        # 避免大量靜態請求刷屏
        pass

    def _send_json(self, status, payload):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = self.path.split("?", 1)[0]
        if path == "/":
            self.path = "/obs_input_overlay.html"
            return super().do_GET()
        if path == "/api/config":
            return self._send_json(200, load_config())
        return super().do_GET()

    def do_POST(self):
        path = self.path.split("?", 1)[0]
        if path != "/api/config":
            return self._send_json(404, {"ok": False, "error": "Not found"})
        try:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length).decode("utf-8")
            data = json.loads(raw)
            saved = save_config(data)
            send_event({"type": "config", "data": saved})
            return self._send_json(200, {"ok": True, "data": saved})
        except Exception as exc:
            return self._send_json(400, {"ok": False, "error": str(exc)})


def start_http_server():
    handler_cls = functools.partial(OverlayHTTPHandler, directory=str(BASE_DIR))
    httpd = http.server.ThreadingHTTPServer((HTTP_HOST, HTTP_PORT), handler_cls)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    return httpd


async def handler(websocket):
    connected_clients.add(websocket)
    try:
        # 連線時立即同步目前 overlay_config.json
        cfg = load_config()
        if cfg:
            await websocket.send(json.dumps({"type": "config", "data": cfg}, ensure_ascii=False))

        async for raw_msg in websocket:
            try:
                msg = json.loads(raw_msg)
            except Exception:
                continue
            msg_type = msg.get("type")
            if msg_type == "save_config":
                try:
                    saved = save_config(msg.get("data"))
                    await broadcast({"type": "config", "data": saved})
                except Exception as exc:
                    await websocket.send(
                        json.dumps({"type": "config_error", "error": str(exc)}, ensure_ascii=False)
                    )
            elif msg_type == "get_config":
                await websocket.send(
                    json.dumps({"type": "config", "data": load_config()}, ensure_ascii=False)
                )
    finally:
        connected_clients.discard(websocket)


async def main():
    global loop
    loop = asyncio.get_running_loop()

    httpd = start_http_server()

    # 啟動監聽 threads
    kb_listener = keyboard.Listener(on_press=on_press, on_release=on_release)
    ms_listener = mouse.Listener(on_click=on_click)
    kb_listener.start()
    ms_listener.start()

    try:
        async with websockets.serve(handler, WS_HOST, WS_PORT):
            print("==========================================")
            print(" OBS Input Overlay Server 已啟動")
            print(f" WebSocket        : ws://{WS_HOST}:{WS_PORT}")
            print(f" 設定頁面 (瀏覽器) : http://localhost:{HTTP_PORT}/")
            print(f" OBS Browser URL  : http://localhost:{HTTP_PORT}/?obs=1")
            print(f" 設定檔路徑       : {CONFIG_PATH}")
            print("==========================================")
            await asyncio.Future()  # run forever
    finally:
        kb_listener.stop()
        ms_listener.stop()
        httpd.shutdown()
        httpd.server_close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nServer 已停止。")