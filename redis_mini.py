#!/usr/bin/env python3
"""redis_mini - Minimal Redis server."""
import argparse, socket, threading, time, sys

class Store:
    def __init__(self):
        self.data = {}; self.expires = {}; self.lock = threading.Lock()
    def set(self, key, val, ex=None):
        with self.lock:
            self.data[key] = val
            if ex: self.expires[key] = time.time() + ex
            elif key in self.expires: del self.expires[key]
    def get(self, key):
        with self.lock:
            if key in self.expires and time.time() > self.expires[key]:
                del self.data[key]; del self.expires[key]; return None
            return self.data.get(key)
    def delete(self, key):
        with self.lock:
            existed = key in self.data
            self.data.pop(key, None); self.expires.pop(key, None)
            return existed
    def keys(self, pattern="*"):
        with self.lock:
            if pattern == "*": return list(self.data.keys())
            import fnmatch
            return [k for k in self.data if fnmatch.fnmatch(k, pattern)]

def parse_resp(data):
    lines = data.split(b"\r\n")
    if not lines[0].startswith(b"*"): return data.decode().strip().split()
    count = int(lines[0][1:]); args = []; i = 1
    for _ in range(count):
        if i < len(lines) and lines[i].startswith(b"$"):
            i += 1
            if i < len(lines): args.append(lines[i].decode()); i += 1
    return args

def resp_str(s): return f"+{s}\r\n".encode()
def resp_err(s): return f"-ERR {s}\r\n".encode()
def resp_int(n): return f":{n}\r\n".encode()
def resp_bulk(s):
    if s is None: return b"$-1\r\n"
    return f"${len(s)}\r\n{s}\r\n".encode()
def resp_array(items):
    r = f"*{len(items)}\r\n".encode()
    for i in items: r += resp_bulk(i)
    return r

def handle(client, store):
    buf = b""
    try:
        while True:
            data = client.recv(4096)
            if not data: break
            buf += data
            args = parse_resp(buf); buf = b""
            if not args: continue
            cmd = args[0].upper()
            if cmd == "PING": client.sendall(resp_str("PONG"))
            elif cmd == "SET" and len(args) >= 3:
                ex = None
                if len(args) >= 5 and args[3].upper() == "EX": ex = int(args[4])
                store.set(args[1], args[2], ex)
                client.sendall(resp_str("OK"))
            elif cmd == "GET" and len(args) >= 2:
                client.sendall(resp_bulk(store.get(args[1])))
            elif cmd == "DEL" and len(args) >= 2:
                n = sum(store.delete(k) for k in args[1:])
                client.sendall(resp_int(n))
            elif cmd == "KEYS" and len(args) >= 2:
                client.sendall(resp_array(store.keys(args[1])))
            elif cmd == "QUIT": client.sendall(resp_str("OK")); break
            else: client.sendall(resp_err(f"unknown command '{cmd}'"))
    except: pass
    client.close()

def main():
    p = argparse.ArgumentParser(description="Mini Redis server")
    p.add_argument("-p","--port",type=int,default=6380)
    a = p.parse_args()
    store = Store()
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("0.0.0.0", a.port)); srv.listen(50)
    print(f"Mini Redis on :{a.port}")
    while True:
        c, _ = srv.accept()
        threading.Thread(target=handle, args=(c, store), daemon=True).start()

if __name__ == "__main__": main()
