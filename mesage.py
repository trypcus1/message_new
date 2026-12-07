#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Графический многопользовательский сетевой мессенджер.
Технологии: Tkinter, TCP, UDP, Multicast, JSON, HTTP, FTP, SMTP.
"""

import json
import os
import queue
import socket
import struct
import threading
import time
import tkinter as tk
from tkinter import filedialog, messagebox, ttk
from urllib.request import urlopen

# ----------------------------------------------------------------- настройки
SETTINGS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "settings.json")

DEFAULT_SETTINGS = {
    "http_url": "https://wttr.in/Barnaul?format=3",
    "ftp":  {"host": "", "port": 21,  "user": "", "password": "", "dir": ""},
    "smtp": {"host": "", "port": 587, "user": "", "password": "", "to": ""},
}

MCAST_GRP = "224.0.0.250"   # группа автообнаружения серверов
MCAST_PORT = 50000
ALIVE_INTERVAL = 5          # период UDP-сигналов присутствия
ALIVE_TIMEOUT = 15          # через сколько секунд ник считается офлайн
PING_TIMEOUT = 2.0
RECV_SIZE = 4096


def load_settings():
    """Читает settings.json, дополняя отсутствующие ключи значениями по умолчанию."""
    data = {}
    try:
        with open(SETTINGS_FILE, encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError):
        pass
    result = json.loads(json.dumps(DEFAULT_SETTINGS))
    for key, value in data.items():
        if isinstance(value, dict) and isinstance(result.get(key), dict):
            result[key].update(value)
        else:
            result[key] = value
    return result


def save_settings(settings):
    with open(SETTINGS_FILE, "w", encoding="utf-8") as f:
        json.dump(settings, f, ensure_ascii=False, indent=2)


# ------------------------------------------------------------------ протокол
def send_json(sock, obj):
    """Отправляет JSON-объект с завершающим '\\n' (граница сообщения)."""
    sock.sendall((json.dumps(obj, ensure_ascii=False) + "\n").encode("utf-8"))


class LineReader:
    """Собирает JSON-объекты из TCP-потока: recv() не гарантирует целое сообщение."""

    def __init__(self, sock):
        self.sock = sock
        self.buf = b""

    def read(self):
        while True:
            while b"\n" not in self.buf:
                chunk = self.sock.recv(RECV_SIZE)
                if not chunk:
                    return None
                self.buf += chunk
            line, self.buf = self.buf.split(b"\n", 1)
            line = line.strip()
            if line:
                return json.loads(line.decode("utf-8"))


# =============================================================== СЕРВЕР
class ChatServer:
    """TCP-рассылка сообщений + UDP (ping, ALIVE) + Multicast-анонс."""

    def __init__(self, port, emit):
        self.port = port
        self.emit = emit                 # emit(dict) -> очередь событий GUI
        self.clients = {}                # socket -> {"nick": str, "addr": tuple}
        self.alive = {}                  # nick -> время последнего ALIVE
        self.lock = threading.Lock()
        self.running = False
        self.tcp = None
        self.udp = None

    # ----------------------------------------------------------- запуск/стоп
    def start(self):
        self.tcp = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.tcp.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.tcp.bind(("", self.port))
        self.tcp.listen(16)

        # UDP использует тот же номер порта (TCP и UDP — разные пространства)
        self.udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.udp.bind(("", self.port))

        self.running = True
        for target in (self._accept_loop, self._udp_loop,
                       self._announce_loop, self._cleanup_loop):
            threading.Thread(target=target, daemon=True).start()
        self.emit({"kind": "system", "text": f"Сервер запущен на порту {self.port}"})

    def stop(self):
        self.running = False
        with self.lock:
            socks = list(self.clients)
            self.clients.clear()
            self.alive.clear()
        for s in socks:
            try:
                s.close()
            except OSError:
                pass
        for s in (self.tcp, self.udp):
            if s:
                try:
                    s.close()
                except OSError:
                    pass
        self.tcp = self.udp = None
        self.emit({"kind": "system", "text": "Сервер остановлен"})
        self.emit({"kind": "users", "users": []})

    # ----------------------------------------------------------- TCP
    def _accept_loop(self):
        while self.running:
            try:
                conn, addr = self.tcp.accept()
            except OSError:
                break
            threading.Thread(target=self._client_loop, args=(conn, addr), daemon=True).start()

    def _client_loop(self, conn, addr):
        reader = LineReader(conn)
        nick = None
        try:
            while self.running:
                msg = reader.read()
                if msg is None:
                    break
                mtype = msg.get("type")

                if mtype == "join" and nick is None:
                    nick = self._register(conn, str(msg.get("nick", "user")), addr)
                    send_json(conn, {"type": "joined", "nick": nick})
                    self._broadcast({"type": "system", "text": f"{nick} подключился"})
                    self._send_users()

                elif mtype == "chat":
                    text = str(msg.get("text", ""))[:4000]
                    self._broadcast({"type": "chat", "nick": nick, "text": text})

                elif mtype == "file":
                    name = str(msg.get("filename", "файл"))
                    self._broadcast({"type": "chat", "nick": nick, "text": f"загрузил файл {name}"})
                    self._broadcast({"type": "system", "text": f"Файл {name} успешно передан на FTP-сервер."})

                elif mtype == "command" and msg.get("name") == "bot":
                    threading.Thread(target=self._handle_bot, daemon=True).start()
        except (OSError, ValueError):
            pass
        finally:
            try:
                conn.close()
            except OSError:
                pass
            if nick:
                self._unregister(conn, nick)

    def _register(self, conn, nick, addr):
        nick = nick.strip() or "user"
        with self.lock:
            used = {c["nick"] for c in self.clients.values()}
            base, i = nick, 2
            while nick in used:
                nick = f"{base}{i}"
                i += 1
            self.clients[conn] = {"nick": nick, "addr": addr}
        return nick

    def _unregister(self, conn, nick):
        with self.lock:
            self.clients.pop(conn, None)
            self.alive.pop(nick, None)
        self._broadcast({"type": "system", "text": f"{nick} отключился"})
        self._send_users()

    def _broadcast(self, obj):
        with self.lock:
            targets = list(self.clients)
        dead = []
        for s in targets:
            try:
                send_json(s, obj)
            except OSError:
                dead.append(s)
        for s in dead:
            with self.lock:
                info = self.clients.pop(s, None)
            try:
                s.close()
            except OSError:
                pass
            if info:
                self.alive.pop(info["nick"], None)

    def _send_users(self):
        now = time.time()
        with self.lock:
            by_alive = {n for n, t in self.alive.items() if now - t < ALIVE_TIMEOUT}
            by_tcp = {c["nick"] for c in self.clients.values()}
        users = sorted(by_alive | by_tcp)
        self._broadcast({"type": "users", "users": users})

    # ----------------------------------------------------------- UDP
    def _udp_loop(self):
        while self.running:
            try:
                data, addr = self.udp.recvfrom(1024)
            except OSError:
                break
            text = data.decode("utf-8", "ignore").strip()
            if text == "PING":
                try:
                    self.udp.sendto(b"PONG", addr)
                except OSError:
                    pass
            elif text.startswith("ALIVE:"):
                nick = text[6:].strip()
                if nick:
                    with self.lock:
                        self.alive[nick] = time.time()

    def _cleanup_loop(self):
        while self.running:
            time.sleep(3)
            if not self.running:
                break
            now = time.time()
            with self.lock:
                for n in [n for n, t in self.alive.items() if now - t >= ALIVE_TIMEOUT]:
                    del self.alive[n]
            self._send_users()

    # ----------------------------------------------------------- Multicast
    def _announce_loop(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 1)
        try:
            sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)
        except OSError:
            pass
        payload = f"CHAT_SERVER|{self._local_ip()}|{self.port}".encode("utf-8")
        try:
            while self.running:
                try:
                    sock.sendto(payload, (MCAST_GRP, MCAST_PORT))
                except OSError:
                    pass
                time.sleep(3)
        finally:
            sock.close()

    @staticmethod
    def _local_ip():
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            s.connect(("8.8.8.8", 80))
            return s.getsockname()[0]
        except OSError:
            return "127.0.0.1"
        finally:
            s.close()

    # ----------------------------------------------------------- HTTP /bot
    def _handle_bot(self):
        url = load_settings().get("http_url", "")
        try:
            with urlopen(url, timeout=6) as resp:
                text = resp.read(4000).decode("utf-8", "ignore").strip()
        except Exception as exc:                      # сеть/HTTP/таймаут
            text = f"не удалось получить данные ({exc})"
        self._broadcast({"type": "bot", "nick": "Бот", "text": text or "пустой ответ API"})


# =============================================================== КЛИЕНТ
class ChatClient:
    """TCP-клиент + поток UDP ALIVE. Входящие сообщения кладёт в emit()."""

    def __init__(self, host, port, nick, emit):
        self.host = host
        self.port = port
        self.nick = nick
        self.emit = emit
        self.sock = None
        self.reader = None
        self.connected = False
        self._stop = threading.Event()

    def connect(self):
        self.sock = socket.create_connection((self.host, self.port), timeout=5)
        self.sock.settimeout(None)
        send_json(self.sock, {"type": "join", "nick": self.nick})
        self.reader = LineReader(self.sock)
        self.connected = True
        threading.Thread(target=self._reader_loop, daemon=True).start()
        threading.Thread(target=self._alive_loop, daemon=True).start()
        self.emit({"kind": "status", "connected": True,
                   "text": f"Подключено к {self.host}:{self.port}"})

    def _reader_loop(self):
        try:
            while not self._stop.is_set():
                msg = self.reader.read()
                if msg is None:
                    break
                kind = msg.pop("type", "chat")
                if kind == "joined":
                    self.nick = msg.get("nick", self.nick)
                    self.emit({"kind": "self_nick", "nick": self.nick})
                    continue
                msg["kind"] = kind
                self.emit(msg)
        except (OSError, ValueError):
            pass
        finally:
            was_connected = self.connected
            self.connected = False
            self._stop.set()
            try:
                self.sock.close()
            except (OSError, AttributeError):
                pass
            if was_connected:
                self.emit({"kind": "status", "connected": False,
                           "text": "Соединение потеряно"})

    def _alive_loop(self):
        """Каждые 5 с отправляем на UDP-порт сервера ALIVE:<ник>."""
        while not self._stop.is_set():
            try:
                s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                s.sendto(f"ALIVE:{self.nick}".encode("utf-8"), (self.host, self.port))
                s.close()
            except OSError:
                pass
            self._stop.wait(ALIVE_INTERVAL)

    def send(self, obj):
        if not self.connected:
            raise ConnectionError("нет подключения к серверу")
        send_json(self.sock, obj)

    def disconnect(self):
        self._stop.set()
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except (OSError, AttributeError):
            pass
        try:
            self.sock.close()
        except (OSError, AttributeError):
            pass
        self.connected = False


# =============================================================== GUI
class MessengerApp:
    def __init__(self, root):
        self.root = root
        root.title("Сетевой мессенджер — TCP/UDP/Multicast/JSON/HTTP/FTP/SMTP")
        root.geometry("1020x660")

        self.events = queue.Queue()     # события от всех потоков -> GUI
        self.client = None
        self.server = None
        self.my_nick = None
        self.history = []               # для /save
        self.discovered = {}            # (ip, port) -> время последнего анонса

        self._build_ui()
        threading.Thread(target=self._mcast_loop, daemon=True).start()
        self.root.after(100, self._poll_events)
        self.root.protocol("WM_DELETE_WINDOW", self.on_close)

    # ----------------------------------------------------------- интерфейс
    def _build_ui(self):
        self.nick_var = tk.StringVar(value="User")
        self.host_var = tk.StringVar(value="127.0.0.1")
        self.port_var = tk.StringVar(value="5000")
        self.srv_port_var = tk.StringVar(value="5000")

        top = ttk.Frame(self.root, padding=6)
        top.pack(fill="x")
        ttk.Label(top, text="Ник:").pack(side="left")
        ttk.Entry(top, textvariable=self.nick_var, width=12).pack(side="left", padx=(2, 8))
        ttk.Label(top, text="IP:").pack(side="left")
        ttk.Entry(top, textvariable=self.host_var, width=14).pack(side="left", padx=(2, 8))
        ttk.Label(top, text="Порт:").pack(side="left")
        ttk.Entry(top, textvariable=self.port_var, width=6).pack(side="left", padx=(2, 8))
        self.btn_connect = ttk.Button(top, text="Подключиться", command=self.connect)
        self.btn_connect.pack(side="left", padx=2)
        self.btn_disconnect = ttk.Button(top, text="Отключиться",
                                         command=self.disconnect, state="disabled")
        self.btn_disconnect.pack(side="left", padx=2)
        self.status_lbl = tk.Label(top, text="● Не подключено", fg="red")
        self.status_lbl.pack(side="right")

        main = ttk.Frame(self.root, padding=6)
        main.pack(fill="both", expand=True)
        main.columnconfigure(0, weight=1)
        main.rowconfigure(0, weight=1)

        # --- чат
        chat_frame = ttk.Frame(main)
        chat_frame.grid(row=0, column=0, sticky="nsew", padx=(0, 6))
        chat_frame.rowconfigure(0, weight=1)
        chat_frame.columnconfigure(0, weight=1)

        self.chat = tk.Text(chat_frame, state="disabled", wrap="word")
        self.chat.grid(row=0, column=0, sticky="nsew")
        scroll = ttk.Scrollbar(chat_frame, command=self.chat.yview)
        scroll.grid(row=0, column=1, sticky="ns")
        self.chat.config(yscrollcommand=scroll.set)
        self.chat.tag_config("nick", foreground="#1f6feb", font=("TkDefaultFont", 10, "bold"))
        self.chat.tag_config("own", foreground="#2da44e", font=("TkDefaultFont", 10, "bold"))
        self.chat.tag_config("system", foreground="#8b949e", font=("TkDefaultFont", 9, "italic"))
        self.chat.tag_config("bot", foreground="#a371f7")

        entry_frame = ttk.Frame(chat_frame)
        entry_frame.grid(row=1, column=0, columnspan=2, sticky="ew", pady=(6, 0))
        entry_frame.columnconfigure(0, weight=1)
        self.entry = ttk.Entry(entry_frame)
        self.entry.grid(row=0, column=0, sticky="ew")
        self.entry.bind("<Return>", self.send_message)
        self.entry.focus_set()
        ttk.Button(entry_frame, text="Отправить",
                   command=self.send_message).grid(row=0, column=1, padx=(4, 0))

        # --- правая панель
        side = ttk.Frame(main)
        side.grid(row=0, column=1, sticky="ns")

        ttk.Label(side, text="Пользователи онлайн").pack(anchor="w")
        self.users_lb = tk.Listbox(side, height=8)
        self.users_lb.pack(fill="x", pady=(2, 8))

        ttk.Label(side, text="Найденные серверы (Multicast)").pack(anchor="w")
        self.servers_lb = tk.Listbox(side, height=5)
        self.servers_lb.pack(fill="x", pady=(2, 4))
        ttk.Button(side, text="Подключиться к выбранному",
                   command=self.connect_selected).pack(fill="x")

        srv_box = ttk.LabelFrame(side, text="Свой сервер", padding=6)
        srv_box.pack(fill="x", pady=(8, 0))
        row = ttk.Frame(srv_box)
        row.pack(fill="x")
        ttk.Label(row, text="Порт:").pack(side="left")
        ttk.Entry(row, textvariable=self.srv_port_var, width=6).pack(side="left", padx=4)
        self.btn_srv_start = ttk.Button(srv_box, text="Запустить", command=self.start_server)
        self.btn_srv_start.pack(fill="x", pady=2)
        self.btn_srv_stop = ttk.Button(srv_box, text="Остановить",
                                       command=self.stop_server, state="disabled")
        self.btn_srv_stop.pack(fill="x")

        ttk.Button(side, text="Настройки (HTTP/FTP/SMTP)",
                   command=self.open_settings).pack(fill="x", pady=(10, 0))
        ttk.Button(side, text="Помощь по командам",
                   command=self.show_help).pack(fill="x", pady=(4, 0))

    # ----------------------------------------------------------- события
    def _poll_events(self):
        try:
            while True:
                self._handle_event(self.events.get_nowait())
        except queue.Empty:
            pass
        self.root.after(100, self._poll_events)

    def _handle_event(self, ev):
        kind = ev.get("kind")
        if kind == "chat":
            self._append("chat", ev.get("text", ""), ev.get("nick", "?"))
        elif kind == "bot":
            self._append("bot", ev.get("text", ""), ev.get("nick", "Бот"))
        elif kind == "system":
            self._append("system", ev.get("text", ""))
        elif kind == "users":
            self._update_listbox(self.users_lb, ev.get("users", []))
        elif kind == "servers":
            self._update_listbox(self.servers_lb, ev.get("servers", []))
        elif kind == "self_nick":
            self.my_nick = ev["nick"]
            self.nick_var.set(ev["nick"])
        elif kind == "status":
            connected = bool(ev.get("connected"))
            self._set_status(connected, ev.get("text", ""))
            if not connected and self.client:
                self.client = None
                self.btn_connect.config(state="normal")
                self.btn_disconnect.config(state="disabled")
                self._update_listbox(self.users_lb, [])

    def _append(self, kind, text, nick=None):
        self.chat.config(state="normal")
        if kind == "system":
            self.chat.insert(tk.END, f"Система: {text}\n", "system")
            self.history.append(f"Система: {text}")
        elif kind == "bot":
            self.chat.insert(tk.END, f"{nick}: ", "bot")
            self.chat.insert(tk.END, f"{text}\n", "bot")
            self.history.append(f"{nick}: {text}")
        else:
            tag = "own" if nick == self.my_nick else "nick"
            self.chat.insert(tk.END, f"{nick}: ", tag)
            self.chat.insert(tk.END, f"{text}\n")
            self.history.append(f"{nick}: {text}")
        self.chat.see(tk.END)
        self.chat.config(state="disabled")

    @staticmethod
    def _update_listbox(lb, items):
        items = list(items)
        if tuple(items) == tuple(lb.get(0, tk.END)):
            return
        lb.delete(0, tk.END)
        for item in items:
            lb.insert(tk.END, item)

    def _set_status(self, connected, text):
        self.status_lbl.config(text=f"● {text}", fg="green" if connected else "red")

    # ----------------------------------------------------------- подключение
    def connect(self):
        if self.client and self.client.connected:
            messagebox.showinfo("Подключение", "Уже подключено.")
            return
        nick = self.nick_var.get().strip()
        host = self.host_var.get().strip()
        try:
            port = int(self.port_var.get())
        except ValueError:
            messagebox.showerror("Ошибка", "Порт должен быть числом.")
            return
        if not nick or not host:
            messagebox.showerror("Ошибка", "Укажите ник и IP-адрес сервера.")
            return
        try:
            client = ChatClient(host, port, nick, self.events.put)
            client.connect()
        except OSError as exc:
            self._set_status(False, "Не подключено")
            messagebox.showerror("Ошибка подключения",
                                 f"Не удалось подключиться к {host}:{port}\n{exc}")
            return
        self.client = client
        self.my_nick = nick
        self.btn_connect.config(state="disabled")
        self.btn_disconnect.config(state="normal")

    def disconnect(self):
        if self.client:
            self.client.disconnect()
            self.client = None
        self.my_nick = None
        self.btn_connect.config(state="normal")
        self.btn_disconnect.config(state="disabled")
        self._set_status(False, "Отключено")
        self._update_listbox(self.users_lb, [])

    # ----------------------------------------------------------- сервер
    def start_server(self):
        if self.server:
            messagebox.showinfo("Сервер", "Сервер уже запущен.")
            return
        try:
            port = int(self.srv_port_var.get())
        except ValueError:
            messagebox.showerror("Ошибка", "Порт сервера должен быть числом.")
            return
        server = ChatServer(port, self.events.put)
        try:
            server.start()
        except OSError as exc:
            messagebox.showerror("Ошибка", f"Не удалось запустить сервер: {exc}")
            return
        self.server = server
        self.btn_srv_start.config(state="disabled")
        self.btn_srv_stop.config(state="normal")

    def stop_server(self):
        if self.server:
            self.server.stop()
            self.server = None
        self.btn_srv_start.config(state="normal")
        self.btn_srv_stop.config(state="disabled")

    # ----------------------------------------------------------- отправка
    def send_message(self, event=None):
        text = self.entry.get().strip()
        if not text:
            return
        self.entry.delete(0, tk.END)

        if text == "/ping":
            self.do_ping()
        elif text == "/bot":
            if self._require_client():
                try:
                    self.client.send({"type": "command", "name": "bot"})
                    self._append("system", "Запрос к HTTP API отправлен...")
                except (OSError, ConnectionError) as exc:
                    self._append("system", f"Ошибка отправки: {exc}")
        elif text == "/upload":
            self.do_upload()
        elif text == "/save":
            self.do_save()
        elif text == "/help":
            self.show_help()
        elif text.startswith("/"):
            self._append("system", f"Неизвестная команда: {text}")
        elif self._require_client():
            try:
                self.client.send({"type": "chat", "text": text})
            except (OSError, ConnectionError) as exc:
                self._append("system", f"Ошибка отправки: {exc}")

    def _require_client(self):
        if not self.client or not self.client.connected:
            self._append("system", "Нет подключения к серверу.")
            return False
        return True

    # ----------------------------------------------------------- /ping (UDP)
    def do_ping(self):
        if not self._require_client():
            return
        threading.Thread(target=self._ping_worker,
                         args=(self.client.host, self.client.port), daemon=True).start()

    def _ping_worker(self, host, port):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.settimeout(PING_TIMEOUT)
        try:
            start = time.perf_counter()
            sock.sendto(b"PING", (host, port))
            sock.recvfrom(64)
            delay = (time.perf_counter() - start) * 1000
            self.events.put({"kind": "system",
                             "text": f"Ответ получен. Пинг: {delay:.0f} мс."})
        except socket.timeout:
            self.events.put({"kind": "system", "text": "Сервер не ответил (таймаут UDP)."})
        except OSError as exc:
            self.events.put({"kind": "system", "text": f"Ошибка ping: {exc}"})
        finally:
            sock.close()

    # ----------------------------------------------------------- /upload (FTP)
    def do_upload(self):
        if not self._require_client():
            return
        path = filedialog.askopenfilename(title="Выберите файл для загрузки на FTP")
        if not path:
            return
        threading.Thread(target=self._upload_worker, args=(path,), daemon=True).start()

    def _upload_worker(self, path):
        from ftplib import FTP
        cfg = load_settings()["ftp"]
        if not cfg.get("host"):
            self.events.put({"kind": "system",
                             "text": "FTP не настроен: откройте «Настройки»."})
            return
        name = os.path.basename(path)
        ftp = None
        try:
            ftp = FTP()
            ftp.connect(cfg["host"], int(cfg.get("port") or 21), timeout=10)
            ftp.login(cfg.get("user", ""), cfg.get("password", ""))
            if cfg.get("dir"):
                ftp.cwd(cfg["dir"])
            with open(path, "rb") as f:
                ftp.storbinary(f"STOR {name}", f)
            ftp.quit()
            self.client.send({"type": "file", "filename": name})
        except Exception as exc:               # ftplib/all_errors + OSError + ConnectionError
            self.events.put({"kind": "system", "text": f"Ошибка FTP: {exc}"})
        finally:
            if ftp is not None:
                try:
                    ftp.close()
                except Exception:
                    pass

    # ----------------------------------------------------------- /save (SMTP)
    def do_save(self):
        if not self.history:
            self._append("system", "История переписки пуста.")
            return
        threading.Thread(target=self._save_worker, daemon=True).start()

    def _save_worker(self):
        import smtplib
        from email.message import EmailMessage
        cfg = load_settings()["smtp"]
        if not cfg.get("host") or not cfg.get("to"):
            self.events.put({"kind": "system",
                             "text": "SMTP не настроен: откройте «Настройки»."})
            return
        msg = EmailMessage()
        msg["Subject"] = "История переписки (мессенджер)"
        msg["From"] = cfg.get("user") or "messenger@localhost"
        msg["To"] = cfg["to"]
        msg.set_content("\n".join(self.history))
        server = None
        try:
            port = int(cfg.get("port") or 587)
            if port == 465:
                server = smtplib.SMTP_SSL(cfg["host"], port, timeout=15)
            else:
                server = smtplib.SMTP(cfg["host"], port, timeout=15)
                server.starttls()
            if cfg.get("user"):
                server.login(cfg["user"], cfg.get("password", ""))
            server.send_message(msg)
            server.quit()
            self.events.put({"kind": "system", "text": "История переписки успешно отправлена."})
        except Exception as exc:
            self.events.put({"kind": "system", "text": f"Ошибка SMTP: {exc}"})
        finally:
            if server is not None:
                try:
                    server.close()
                except Exception:
                    pass

    # ----------------------------------------------------------- Multicast-обнаружение
    def _mcast_loop(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind(("", MCAST_PORT))
            mreq = struct.pack("4s4s", socket.inet_aton(MCAST_GRP),
                               socket.inet_aton("0.0.0.0"))
            sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
        except OSError:
            sock.close()
            return
        while True:
            try:
                data, _ = sock.recvfrom(1024)
            except OSError:
                break
            text = data.decode("utf-8", "ignore").strip()
            if not text.startswith("CHAT_SERVER|"):
                continue
            parts = text.split("|")
            if len(parts) != 3:
                continue
            try:
                port = int(parts[2])
            except ValueError:
                continue
            self.discovered[(parts[1], port)] = time.time()
            self._push_servers()

    def _push_servers(self):
        now = time.time()
        self.discovered = {k: v for k, v in self.discovered.items() if now - v < 10}
        servers = sorted(f"{ip}:{port}" for ip, port in self.discovered)
        self.events.put({"kind": "servers", "servers": servers})

    def connect_selected(self):
        selection = self.servers_lb.curselection()
        if not selection:
            messagebox.showinfo("Подключение", "Выберите сервер из списка.")
            return
        ip, port = self.servers_lb.get(selection[0]).rsplit(":", 1)
        self.host_var.set(ip)
        self.port_var.set(port)
        self.connect()

    # ----------------------------------------------------------- настройки
    def open_settings(self):
        s = load_settings()
        win = tk.Toplevel(self.root)
        win.title("Настройки")
        win.transient(self.root)
        win.resizable(False, False)
        frm = ttk.Frame(win, padding=10)
        frm.pack(fill="both", expand=True)

        http_box = ttk.LabelFrame(frm, text="HTTP (/bot)", padding=6)
        http_box.pack(fill="x")
        ttk.Label(http_box, text="URL API:").grid(row=0, column=0, sticky="w")
        e_http = ttk.Entry(http_box, width=42)
        e_http.insert(0, s["http_url"])
        e_http.grid(row=0, column=1, padx=(6, 0))

        fields = {}
        for title, group, rows in (
            ("FTP (/upload)", "ftp",
             [("Хост", "host"), ("Порт", "port"), ("Логин", "user"),
              ("Пароль", "password"), ("Каталог", "dir")]),
            ("SMTP (/save)", "smtp",
             [("Хост", "host"), ("Порт", "port"), ("Логин", "user"),
              ("Пароль", "password"), ("Кому (To)", "to")]),
        ):
            box = ttk.LabelFrame(frm, text=title, padding=6)
            box.pack(fill="x", pady=(8, 0))
            for i, (label, key) in enumerate(rows):
                ttk.Label(box, text=label).grid(row=i, column=0, sticky="w")
                entry = ttk.Entry(box, width=34, show="*" if key == "password" else "")
                entry.insert(0, str(s[group].get(key, "")))
                entry.grid(row=i, column=1, padx=(6, 0), pady=1, sticky="ew")
                fields[(group, key)] = entry

        def on_save():
            s["http_url"] = e_http.get().strip()
            for (group, key), entry in fields.items():
                s[group][key] = entry.get().strip()
            try:
                s["ftp"]["port"] = int(s["ftp"]["port"] or 21)
                s["smtp"]["port"] = int(s["smtp"]["port"] or 587)
            except ValueError:
                messagebox.showerror("Ошибка", "Порт должен быть числом.", parent=win)
                return
            save_settings(s)
            win.destroy()
            self._append("system", "Настройки сохранены.")

        ttk.Button(frm, text="Сохранить", command=on_save).pack(pady=(10, 0))

    def show_help(self):
        messagebox.showinfo(
            "Команды",
            "/ping — проверить задержку (UDP)\n"
            "/bot — запрос к HTTP API, ответ публикуется в чат\n"
            "/upload — выбрать файл и загрузить на FTP\n"
            "/save — отправить историю переписки по SMTP\n"
            "/help — эта справка",
            parent=self.root,
        )

    # ----------------------------------------------------------- выход
    def on_close(self):
        try:
            self.disconnect()
        finally:
            if self.server:
                self.server.stop()
                self.server = None
            self.root.destroy()


def main():
    root = tk.Tk()
    MessengerApp(root)
    root.mainloop()


if __name__ == "__main__":
    main()