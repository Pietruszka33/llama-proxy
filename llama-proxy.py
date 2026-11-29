#!/usr/bin/env python3
"""pi2-llama-gateway — on-demand lifecycle dla llama-server + streaming proxy.
Open WebUI wskazuje tutaj (http://HOST:8083/v1).
- Pierwszy request: systemctl start pi2-llama, czekanie na /health
- Wszystkie requesty proxy do :8081 (wraz z SSE/streaming)
- Po IDLE_TIMEOUT s bez requestów: stop (VRAM się zwalnia)
- GET /health i GET /v1/models odpowiadane statycznie (nie budzą modelu)
- Logind inhibitor "sleep": dopóki model jest załadowany, Plasma nie uśpi komputera
- PrepareForSuspend: przy ręcznym uśpieniu ładnie wyładowuje model

Zależności (Arch):  sudo pacman -S python-dbus python-gobject
                    (Debian/Ubuntu: python3-dbus python3-gi)
"""
import http.client
import json
import os
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

LISTEN_HOST = os.environ.get("PI2_GW_HOST", "0.0.0.0")
LISTEN_PORT = int(os.environ.get("PI2_GW_PORT", "8083"))
BACKEND_HOST = os.environ.get("PI2_BACKEND_HOST", "127.0.0.1")
BACKEND_PORT = int(os.environ.get("PI2_BACKEND_PORT", "8081"))
SERVICE = os.environ.get("PI2_LLAMA_SERVICE", "pi2-llama")
IDLE_TIMEOUT = int(os.environ.get("PI2_IDLE_TIMEOUT", "600"))     # 10 min
START_TIMEOUT = int(os.environ.get("PI2_START_TIMEOUT", "300"))  # max. czas ładowania
MODEL_ID = os.environ.get("PI2_MODEL_ID",
    "huihui-qwen3.8-27b-abliterated-gsq-rco-iq3-s")

_lc_lock = threading.Lock()
_status = "down"            # down | starting | up
_stop_requested = False
_active = 0                 # requesty w toku (proxy)
_last_active = time.monotonic()

# Inhibitor logind: otwarte fd = aktywna blokada uśpienia
_INHIBITOR_FDS = []


def _extract_fd(result):
    """Wyciąga numer fd z wyniku Inhibit (zgodnie z API dbus-python)."""
    if isinstance(result, int):
        return result
    for name in ("take", "take_unix_fd", "get_unix_fd"):
        cand = getattr(result, name, None)
        if callable(cand):
            cand = cand()
            if isinstance(cand, int):
                return cand
    for name in ("fd", "unix_fd", "_fd"):
        cand = getattr(result, name, None)
        if isinstance(cand, int):
            return cand
    return None


def _acquire_inhibitor():
    """Blokada autosuspendu (logind) — dbus-python."""
    global _INHIBITOR_FDS
    if _INHIBITOR_FDS:
        return
    try:
        import dbus
    except ImportError:
        print("[gateway] brak python3-dbus — bez blokady uśpienia",
              file=sys.stderr, flush=True)
        return
    try:
        bus = dbus.SystemBus()
        proxy = bus.get_object("org.freedesktop.login1",
                               "/org/freedesktop/login1")
        iface = dbus.Interface(proxy, "org.freedesktop.login1.Manager")
        result = iface.Inhibit("sleep", "llama-proxy",
                               "pi2 model loaded", "delay")
        fd = _extract_fd(result)
        if fd is None:
            print(f"[gateway] Inhibit: nieoczekiwany typ wyniku: "
                  f"{type(result)!r}; atrybuty: {dir(result)}",
                  file=sys.stderr, flush=True)
            return
        _INHIBITOR_FDS.append(fd)   # trzymamy otwarte — tak działa lock
        print(f"[gateway] logind inhibitor AKTYWNY (fd {fd}) — "
              f"auto-suspend zablokowany",
              file=sys.stderr, flush=True)
    except Exception as e:
        print(f"[gateway] inhibitor failed: {e}", file=sys.stderr, flush=True)


def _release_inhibitor():
    """Zwolnienie blokady uśpienia (przy stopie modelu)."""
    global _INHIBITOR_FDS
    if not _INHIBITOR_FDS:
        return
    for fd in _INHIBITOR_FDS:
        try:
            os.close(fd)
        except OSError:
            pass
    _INHIBITOR_FDS = []
    print("[gateway] logind inhibitor zwolniony", file=sys.stderr, flush=True)


def _on_prepare_for_suspend(*_):
    """Ręczne uśpienie (menu zasilania / systemctl suspend) —
    ładnie wyładuj model przed snem."""
    print("[gateway] PrepareForSuspend — wyładowuję model",
          file=sys.stderr, flush=True)
    threading.Thread(target=_safe_stop, daemon=True).start()


def _dbus_thread():
    """Osobny wątek z GLib main loop — D-Bus sygnały tego wymagają."""
    try:
        import gi
        gi.require_version("GLib", "2.0")
        from gi.repository import GLib
        import dbus
        import dbus.mainloop.glib
    except Exception as e:
        print(f"[gateway] brak GLib — hook PrepareForSuspend wyłączony: {e}",
              file=sys.stderr, flush=True)
        return
    try:
        dbus.mainloop.glib.DBusGMainLoop(set_as_default=True)
        bus = dbus.SystemBus()
        proxy = bus.get_object("org.freedesktop.login1",
                               "/org/freedesktop/login1")
        iface = dbus.Interface(proxy, "org.freedesktop.login1.Manager")
        iface.connect_to_signal("PrepareForSuspend",
                                _on_prepare_for_suspend)
        print("[gateway] hook PrepareForSuspend aktywny",
              file=sys.stderr, flush=True)
        GLib.MainLoop().run()
    except Exception as e:
        print(f"[gateway] PrepareForSuspend hook failed: {e}",
              file=sys.stderr, flush=True)


def _connect_suspend_signal():
    threading.Thread(target=_dbus_thread, daemon=True).start()


def _backend_ok() -> bool:
    try:
        c = http.client.HTTPConnection(BACKEND_HOST, BACKEND_PORT, timeout=2)
        c.request("GET", "/health")
        r = c.getresponse()
        r.read()
        return r.status == 200
    except Exception:
        return False


def _systemctl(*args):
    subprocess.run(["systemctl", *args], check=True)


def ensure_server():
    """Wzbudza serwer, jeśli trzeba; zwraca, gdy /health odpowiada."""
    global _status, _stop_requested
    with _lc_lock:
        if _status == "up":
            if _stop_requested:
                _stop_requested = False      # anuluj zaplanowany stop
            return
        if _status != "starting":
            _status = "starting"
            _stop_requested = False
            try:
                _systemctl("start", SERVICE)
            except subprocess.CalledProcessError as e:
                _status = "down"
                raise TimeoutError(f"{SERVICE} start failed: {e}")
            _acquire_inhibitor()             # blokada już od ładowania
    deadline = time.monotonic() + START_TIMEOUT
    while time.monotonic() < deadline:
        if _backend_ok():
            with _lc_lock:
                _status = "up"
            return
        time.sleep(1.5)
    with _lc_lock:
        if _status == "starting":
            _status = "down"
    _release_inhibitor()
    raise TimeoutError(f"{SERVICE} nie gotowe w {START_TIMEOUT}s")


def _safe_stop():
    try:
        stop_server()
    except Exception as e:
        print(f"[gateway] stop failed: {e}", file=sys.stderr, flush=True)


def stop_server():
    """Wywoływane z watchdoga po przekroczeniu bezczynności."""
    global _status, _stop_requested
    with _lc_lock:
        if _status != "up":
            return
        _stop_requested = True
    # krótka łaska dla requestów w toku
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        with _lc_lock:
            if not _stop_requested:
                return                        # nowy request anulował stop
            if _active == 0:
                break
        time.sleep(0.5)
    with _lc_lock:
        if not _stop_requested:
            return
        _systemctl("stop", SERVICE)
        _status = "down"
        _stop_requested = False
    _release_inhibitor()
    print(f"[gateway] {SERVICE} zatrzymany (idle > {IDLE_TIMEOUT}s), VRAM zwolniony",
          file=sys.stderr, flush=True)


def _watchdog():
    while True:
        time.sleep(15)
        if time.monotonic() - _last_active >= IDLE_TIMEOUT and _active == 0:
            _safe_stop()


def _read_chunked(rfile) -> bytes:
    parts = []
    while True:
        size = int(rfile.readline(1024).strip().split(b";")[0] or 0, 16)
        if size == 0:
            while True:
                line = rfile.readline(1024)
                if line in (b"\r\n", b"\n", b""):
                    break
            return b"".join(parts)
        parts.append(rfile.read(size))
        rfile.read(2)


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        print(f"[gateway] {self.address_string()} {fmt % args}",
              file=sys.stderr, flush=True)

    def _static(self, code: int, payload):
        body = json.dumps(payload).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def _read_body(self) -> bytes:
        length = int(self.headers.get("Content-Length") or 0)
        if length:
            return self.rfile.read(length)
        if (self.headers.get("Transfer-Encoding") or "").lower() == "chunked":
            return _read_chunked(self.rfile)
        return b""

    def do_GET(self):
        if self.path == "/health":
            return self._static(200, {"status": "ok" if _backend_ok() else "down"})
        if self.path == "/v1/models":
            return self._static(200, {"object": "list", "data": [{
                "id": MODEL_ID, "object": "model", "owned_by": "llama.cpp",
            }]})
        self._proxy()

    def do_POST(self):
        self._proxy()

    def do_PUT(self):
        self._proxy()

    def do_DELETE(self):
        self._proxy()

    def _proxy(self):
        global _active, _last_active
        body = self._read_body()
        _active += 1
        _last_active = time.monotonic()
        try:
            ensure_server()
            conn = http.client.HTTPConnection(BACKEND_HOST, BACKEND_PORT,
                                             timeout=3600)
            headers = {k: v for k, v in self.headers.items()
                       if k.lower() not in ("host", "connection",
                                            "transfer-encoding",
                                            "content-length")}
            if body:
                headers["Content-Length"] = str(len(body))
            conn.request(self.command, self.path, body=body, headers=headers)
            resp = conn.getresponse()
            self.send_response(resp.status)
            for k, v in resp.getheaders():
                if k.lower() in ("transfer-encoding", "connection",
                                 "content-length"):
                    continue
                self.send_header(k, v)
            self.send_header("Connection", "close")
            self.end_headers()
            while True:
                chunk = resp.read(65536)
                if not chunk:
                    break
                self.wfile.write(chunk)
                self.wfile.flush()
                _last_active = time.monotonic()
            conn.close()
        except (BrokenPipeError, ConnectionResetError):
            pass
        except TimeoutError as e:
            try:
                self._static(503, {"error": {"message": str(e)}})
            except Exception:
                pass
        finally:
            _active -= 1
            _last_active = time.monotonic()


def main():
    _connect_suspend_signal()
    threading.Thread(target=_watchdog, daemon=True).start()
    server = ThreadingHTTPServer((LISTEN_HOST, LISTEN_PORT), Handler)
    server.daemon_threads = True
    print(f"[gateway] listen :{LISTEN_PORT}, backend {BACKEND_HOST}:{BACKEND_PORT}, "
          f"idle={IDLE_TIMEOUT}s, service={SERVICE}", file=sys.stderr, flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
