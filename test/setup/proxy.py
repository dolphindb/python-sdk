import socket
import threading
import select
import time

class ByteCountingProxy:
    def __init__(self, target_host, target_port):
        self.target = (target_host, target_port)
        self._srv = socket.socket()
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind(("127.0.0.1", 0))
        self._srv.listen(16)
        self._srv.setblocking(False)
        self.port = self._srv.getsockname()[1]
        self._alive = True
        self._lock = threading.Lock()
        self.bytes_up = 0
        self.bytes_down = 0
        threading.Thread(target=self._accept_loop, daemon=True).start()

    def reset(self):
        with self._lock:
            self.bytes_up = 0
            self.bytes_down = 0

    def stats(self):
        with self._lock:
            return self.bytes_up, self.bytes_down

    def _accept_loop(self):
        while self._alive:
            r, _, _ = select.select([self._srv], [], [], 0.2)
            if not r:
                continue
            try:
                client, _ = self._srv.accept()
                client.setblocking(True)
            except OSError:
                continue
            try:
                upstream = socket.create_connection(self.target, timeout=5)
            except OSError:
                client.close()
                continue
            threading.Thread(target=self._pipe, args=(client, upstream, "up"), daemon=True).start()
            threading.Thread(target=self._pipe, args=(upstream, client, "down"), daemon=True).start()

    def _pipe(self, src, dst, direction):
        try:
            while True:
                data = src.recv(262144)
                if not data:
                    break
                with self._lock:
                    if direction == "up":
                        self.bytes_up += len(data)
                    else:
                        self.bytes_down += len(data)
                dst.sendall(data)
        except OSError:
            pass
        finally:
            for s in (src, dst):
                try:
                    s.close()
                except OSError:
                    pass

    def close(self):
        self._alive = False
        try:
            self._srv.close()
        except OSError:
            pass

def measure_down_bytes(proxy, runner, **kwargs):
    proxy.reset()
    result = runner(kwargs)
    time.sleep(0.2)
    return len(result), proxy.stats()[1]