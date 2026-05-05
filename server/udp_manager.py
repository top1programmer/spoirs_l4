# udp_manager.py

import queue
import time
import threading

from udp_server import UDPServer


SESSION_TIMEOUT = 60


class UDPClientSession:
    def __init__(self, sock, sock_lock, addr):
        self.addr = addr
        self.queue = queue.Queue()
        self.server_lock = threading.Lock()

        self.worker_running = False
        self.worker_lock = threading.Lock()

        self.last_activity = time.time()

        self.server = UDPServer(
            sock,
            addr,
            sock_lock
        )

    def push(self, data):
        self.last_activity = time.time()
        self.queue.put(data)

    def start(self, pool):
        with self.worker_lock:
            if not self.worker_running:
                self.worker_running = True
                pool.submit(self.worker)

    def worker(self):
        print(f"[WORKER START] {self.addr}")

        try:
            idle_since = None

            while True:
                processed = False

                try:
                    data = self.queue.get(timeout=0.05)

                    self.last_activity = time.time()
                    idle_since = None

                    with self.server_lock:
                        self.server.process_packet(data)

                    processed = True

                except queue.Empty:
                    if idle_since is None:
                        idle_since = time.time()

                # 🔥 ВСЕГДА крутим scheduler
                with self.server_lock:
                    self.server.tick()

                # выход только если реально idle
                if not processed and idle_since:
                    if time.time() - idle_since > 1.0:
                        break

        finally:
            with self.worker_lock:
                self.worker_running = False

                # race fix
                if not self.queue.empty():
                    self.worker_running = True
                    threading.Thread(
                        target=self.worker,
                        daemon=True
                    ).start()

        print(f"[WORKER STOP] {self.addr}")

    def is_idle(self):
        with self.worker_lock:
            return (
                not self.worker_running
                and self.queue.empty()
                and time.time() - self.last_activity > SESSION_TIMEOUT
            )


class UDPSessionManager:
    def __init__(self, sock, sock_lock):
        self.sock = sock
        self.sock_lock = sock_lock

        self.sessions = {}
        self.lock = threading.Lock()

    def feed_packet(
        self,
        addr,
        data,
        pool
    ):
        with self.lock:
            if addr not in self.sessions:
                self.sessions[addr] = (
                    UDPClientSession(
                        self.sock,
                        self.sock_lock,
                        addr
                    )
                )

                print(
                    f"[UDP] new session {addr}"
                )

            session = self.sessions[addr]

        session.push(data)
        session.start(pool)

    def cleanup(self):
        dead = []

        with self.lock:
            for addr, session in (
                self.sessions.items()
            ):
                if session.is_idle():
                    dead.append(addr)

            for addr in dead:
                del self.sessions[addr]

                print(
                    f"[UDP] session removed {addr}"
                )