#!/usr/bin/env python3
import argparse
import json
import socket
import struct
import threading
import time
import wave
from queue import Queue, Empty


def recv_exact(sock: socket.socket, n: int) -> bytes:
    data = bytearray()
    while len(data) < n:
        chunk = sock.recv(n - len(data))
        if not chunk:
            raise ConnectionError("Socket fechado durante recebimento.")
        data += chunk
    return bytes(data)


def recv_line(sock: socket.socket, max_len: int = 4096) -> str:
    data = bytearray()
    while True:
        b = sock.recv(1)
        if not b:
            raise ConnectionError("Socket fechado durante recebimento de linha.")
        if b == b"\n":
            return data.decode("utf-8", errors="replace").strip()
        data += b
        if len(data) > max_len:
            raise ValueError("Linha muito grande (protocolo errado).")


def recv_chunk(sock: socket.socket) -> bytes:
    hdr = recv_exact(sock, 4)
    (n,) = struct.unpack("!I", hdr)
    if n == 0:
        return b""
    return recv_exact(sock, n)


def try_audio_output(rate: int, channels: int, sampwidth: int):
    try:
        import numpy as np  # noqa: F401
        import sounddevice as sd
    except Exception:
        return None, None

    dtype_map = {1: "int8", 2: "int16", 4: "int32"}
    if sampwidth not in dtype_map:
        return None, None

    dtype = dtype_map[sampwidth]
    stream = sd.RawOutputStream(samplerate=rate, channels=channels, dtype=dtype, blocksize=0)
    stream.start()

    def write(pcm_bytes: bytes):
        stream.write(pcm_bytes)

    def close():
        stream.stop()
        stream.close()

    return write, close


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=5000)
    ap.add_argument("--user", default="paula")
    ap.add_argument("--passw", default="1234")
    ap.add_argument("--out", default="saida.wav")
    args = ap.parse_args()

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.connect((args.host, args.port))

    # 1) HELLO
    sock.sendall(b"HELLO\n")

    # 2) AUTH
    sock.sendall(f"AUTH {args.user} {args.passw}\n".encode("utf-8"))
    auth_resp = recv_line(sock)
    if auth_resp != "OK":
        raise SystemExit("❌ Auth falhou (ERR). Verifique usuário/senha no servidor.")

    # 3) Header JSON
    header_line = recv_line(sock)
    info = json.loads(header_line)

    rate = int(info["rate"])
    channels = int(info["channels"])
    sampwidth = int(info["sampwidth"])
    chunk_frames = int(info["chunk_frames"])
    stream_start = float(info["stream_start_epoch"])
    server_epoch = float(info["server_epoch"])

    print("✅ Conectado e autenticado!")
    print(f"Formato: {rate} Hz | {channels} canal(is) | {8*sampwidth}-bit | chunk_frames={chunk_frames}")
    print(f"server_epoch={server_epoch:.3f}  stream_start_epoch={stream_start:.3f}")
    print("Comandos: [p] pause  [r] resume  [s] stop  [enter] nada")

    # Sincronização: espera o horário combinado
    wait = stream_start - time.time()
    if wait > 0:
        print(f"⏳ Aguardando start sincronizado: {wait:.2f}s")
        time.sleep(wait)

    audio_write, audio_close = try_audio_output(rate, channels, sampwidth)

    wf = wave.open(args.out, "wb")
    wf.setnchannels(channels)
    wf.setsampwidth(sampwidth)
    wf.setframerate(rate)

    stop_flag = threading.Event()
    cmd_queue: Queue[str] = Queue()

    def input_thread():
        while not stop_flag.is_set():
            try:
                cmd = input().strip().lower()
            except EOFError:
                return
            cmd_queue.put(cmd)

    def command_sender():
        while not stop_flag.is_set():
            try:
                cmd = cmd_queue.get(timeout=0.1)
            except Empty:
                continue
            if cmd == "p":
                sock.sendall(b"PAUSE\n")
            elif cmd == "r":
                sock.sendall(b"RESUME\n")
            elif cmd == "s":
                sock.sendall(b"STOP\n")
                stop_flag.set()
                return

    threading.Thread(target=input_thread, daemon=True).start()
    threading.Thread(target=command_sender, daemon=True).start()

    try:
        while not stop_flag.is_set():
            chunk = recv_chunk(sock)
            if chunk == b"":
                print("🔚 Fim do stream.")
                break

            wf.writeframes(chunk)
            if audio_write is not None:
                audio_write(chunk)

    except (ConnectionError, OSError, ValueError) as e:
        print(f"[!] Erro: {e}")
    finally:
        stop_flag.set()
        try:
            wf.close()
        except Exception:
            pass
        if audio_close is not None:
            try:
                audio_close()
            except Exception:
                pass
        try:
            sock.close()
        except Exception:
            pass
        print(f"💾 Áudio salvo em: {args.out}")


if __name__ == "__main__":
    main()
