#!/usr/bin/env python3
import argparse
import json
import os
import socket
import struct
import threading
import time
import wave
import select
from typing import Dict, Optional, Tuple


# Protocolo (TCP):
# 1) Cliente conecta e envia: HELLO\n
# 2) Cliente envia: AUTH <usuario> <senha>\n
#    Servidor responde: OK\n ou ERR\n e fecha
# 3) Servidor envia 1 linha JSON:
#    {
#      "rate":..., "channels":..., "sampwidth":..., "chunk_frames":...,
#      "stream_start_epoch": <unix_epoch_float>,
#      "server_epoch": <unix_epoch_float>
#    }
# 4) Stream em chunks:
#    [4 bytes big-endian: N] + [N bytes]
#    N=0 => fim do arquivo.
#
# Comandos do cliente (linhas):
#   PAUSE\n
#   RESUME\n
#   STOP\n



def send_all(sock: socket.socket, b: bytes) -> None:
    view = memoryview(b)
    while view:
        sent = sock.send(view)
        if sent <= 0:
            raise ConnectionError("Falha ao enviar (socket fechado).")
        view = view[sent:]


def send_chunk(sock: socket.socket, payload: bytes) -> None:
    header = struct.pack("!I", len(payload))
    send_all(sock, header + payload)


class SyncStartManager:
    """
    Sincronização simples:
    - Mantém um start_epoch (unix time) para a "rodada" atual.
    - Todos que autenticar/conectar antes desse horário recebem o MESMO start_epoch.
    - Depois que passa, na próxima conexão cria uma nova rodada.
    """
    def __init__(self, start_delay_sec: float = 2.0, window_sec: float = 6.0):
        self._lock = threading.Lock()
        self._start_epoch: Optional[float] = None
        self._window_sec = window_sec
        self._start_delay_sec = start_delay_sec

    def get_or_create_start(self) -> float:
        now = time.time()
        with self._lock:
            if self._start_epoch is None:
                self._start_epoch = now + self._start_delay_sec
                return self._start_epoch

            # Se a rodada atual já começou há algum tempo, cria uma nova
            if now > self._start_epoch + self._window_sec:
                self._start_epoch = now + self._start_delay_sec

            return self._start_epoch


def load_users(users_path: Optional[str]) -> Dict[str, str]:
    # default (pra não te travar): você pode trocar depois
    default_users = {"paula": "1234", "teste": "teste"}

    if not users_path:
        return default_users

    if not os.path.exists(users_path):
        print(f"[!] users.json não encontrado em {users_path}. Usando usuários padrão.")
        return default_users

    try:
        with open(users_path, "r", encoding="utf-8") as f:
            data = json.load(f)
        # formato esperado: {"paula":"1234", "aluno":"senha"}
        if not isinstance(data, dict):
            raise ValueError("users.json precisa ser um objeto JSON (dicionário).")
        users = {}
        for k, v in data.items():
            if isinstance(k, str) and isinstance(v, str):
                users[k] = v
        if not users:
            raise ValueError("users.json sem usuários válidos.")
        return users
    except Exception as e:
        print(f"[!] Falha lendo users.json ({e}). Usando usuários padrão.")
        return default_users


def parse_auth(line: str) -> Tuple[str, str]:
    # AUTH user pass
    parts = line.strip().split()
    if len(parts) < 3 or parts[0].upper() != "AUTH":
        raise ValueError("AUTH inválido. Use: AUTH <usuario> <senha>")
    user = parts[1]
    pwd = " ".join(parts[2:])  # permite senha com espaços (se quiser)
    return user, pwd


class ClientSession(threading.Thread):
    def __init__(
        self,
        client_sock: socket.socket,
        addr,
        wav_path: str,
        chunk_frames: int,
        users: Dict[str, str],
        sync_mgr: SyncStartManager,
    ):
        super().__init__(daemon=True)
        self.client_sock = client_sock
        self.addr = addr
        self.wav_path = wav_path
        self.chunk_frames = chunk_frames
        self.users = users
        self.sync_mgr = sync_mgr
        self.paused = False
        self.stopped = False
        self._inbuf = bytearray()


    def _check_commands_nonblocking(self) -> None:
        self.client_sock.setblocking(False)
        while True:
            r, _, _ = select.select([self.client_sock], [], [], 0)
            if not r:
                return
            try:
                data = self.client_sock.recv(1024)
            except BlockingIOError:
                return
            if not data:
                self.stopped = True
                return

            for raw in data.split(b"\n"):
                cmd = raw.decode("utf-8", errors="ignore").strip().upper()
                if not cmd:
                    continue
                if cmd == "PAUSE":
                    self.paused = True
                elif cmd == "RESUME":
                    self.paused = False
                elif cmd == "STOP":
                    self.stopped = True

    def run(self):
        print(f"[+] Cliente conectado: {self.addr}")
        try:
            # 1) HELLO
            line = self._recv_line(timeout=5.0)
            if line.upper() != "HELLO":
                raise ValueError(f"Handshake inválido: esperado HELLO, recebi: {line!r}")

            # 2) AUTH
            auth_line = self._recv_line(timeout=5.0)
            user, pwd = parse_auth(auth_line)
            if self.users.get(user) != pwd:
                send_all(self.client_sock, b"ERR\n")
                raise ValueError("Credenciais inválidas.")
            send_all(self.client_sock, b"OK\n")

            # 3) Abre WAV e manda header JSON + start sincronizado
            with wave.open(self.wav_path, "rb") as wf:
                rate = wf.getframerate()
                channels = wf.getnchannels()
                sampwidth = wf.getsampwidth()

                stream_start = self.sync_mgr.get_or_create_start()
                server_epoch = time.time()

                header = {
                    "rate": rate,
                    "channels": channels,
                    "sampwidth": sampwidth,
                    "chunk_frames": self.chunk_frames,
                    "stream_start_epoch": stream_start,
                    "server_epoch": server_epoch,
                }
                send_all(self.client_sock, (json.dumps(header) + "\n").encode("utf-8"))

                # Espera até o horário combinado (sincronização)
                wait = stream_start - time.time()
                if wait > 0:
                    time.sleep(wait)

                chunk_duration = self.chunk_frames / float(rate)

                # 4) Stream do começo (rodada)
                while not self.stopped:
                    self._check_commands_nonblocking()

                    if self.paused:
                        time.sleep(0.05)
                        continue

                    frames = wf.readframes(self.chunk_frames)
                    if not frames:
                        send_chunk(self.client_sock, b"")  # fim
                        break

                    send_chunk(self.client_sock, frames)
                    time.sleep(chunk_duration)

        except (TimeoutError, ConnectionError, OSError, ValueError) as e:
            print(f"[!] Cliente {self.addr} desconectou/erro: {e}")
        finally:
            try:
                self.client_sock.close()
            except OSError:
                pass
            print(f"[-] Sessão finalizada: {self.addr}")
            
    def _recv_line(self, timeout: float = 5.0, max_len: int = 4096) -> str:
        end = time.time() + timeout
        self.client_sock.setblocking(False)

        while time.time() < end:
            # Já tem uma linha completa no buffer?
            nl = self._inbuf.find(b"\n")
            if nl != -1:
                line = self._inbuf[:nl]
                del self._inbuf[:nl+1]
                return line.decode("utf-8", errors="replace").strip()

            r, _, _ = select.select([self.client_sock], [], [], 0.1)
            if not r:
                continue

            try:
                chunk = self.client_sock.recv(1024)
            except BlockingIOError:
                continue

            if not chunk:
                raise ConnectionError("Socket fechado durante recebimento de linha.")

            self._inbuf += chunk
            if len(self._inbuf) > max_len:
                raise ValueError("Linha muito grande (protocolo errado).")

        raise TimeoutError("Timeout esperando linha do cliente.")



def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--port", type=int, default=5000)
    ap.add_argument("--wav", required=True, help="Caminho para arquivo .wav PCM")
    ap.add_argument("--chunk-frames", type=int, default=1024)
    ap.add_argument("--users", default=None, help="JSON de usuários: {'user':'senha',...}")
    ap.add_argument("--start-delay", type=float, default=2.0, help="segundos no futuro para iniciar a rodada")
    ap.add_argument("--window", type=float, default=6.0, help="depois de quantos segundos cria nova rodada")
    args = ap.parse_args()

    if not os.path.exists(args.wav):
        raise SystemExit(f"Arquivo não encontrado: {args.wav}")

    try:
        with wave.open(args.wav, "rb") as wf:
            if wf.getcomptype() != "NONE":
                raise SystemExit("WAV precisa ser PCM (sem compressão).")
    except wave.Error as e:
        raise SystemExit(f"WAV inválido: {e}")

    users = load_users(args.users)
    sync_mgr = SyncStartManager(start_delay_sec=args.start_delay, window_sec=args.window)

    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((args.host, args.port))
    srv.listen(50)

    print(f"🎧 Servidor ON em {args.host}:{args.port}")
    print(f"   WAV: {args.wav}")
    print(f"   Usuários carregados: {len(users)} (ex.: {list(users.keys())[:3]})")
    print("   Cliente envia: HELLO, depois AUTH user senha")
    print("   Comandos do cliente: PAUSE / RESUME / STOP")

    try:
        while True:
            client_sock, addr = srv.accept()
            ClientSession(client_sock, addr, args.wav, args.chunk_frames, users, sync_mgr).start()
    except KeyboardInterrupt:
        print("\nEncerrando servidor...")
    finally:
        srv.close()


if __name__ == "__main__":
    main()
