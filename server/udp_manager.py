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
        try:
            while True:

                # 1. пробуем получить пакет
                try:
                    data = self.queue.get(timeout=0.01)

                    self.last_activity = time.time()

                    self.server.process_packet(data)

                except queue.Empty:
                    pass

                # 2. обязательно крутим scheduler
                self.server.tick()

                # 3. timeout idle session
                if (
                    time.time() - self.last_activity
                    > SESSION_TIMEOUT
                    and self.queue.empty()
                ):
                    break

        finally:
            with self.worker_lock:
                self.worker_running = False

    def is_idle(self):
        return (
            not self.worker_running
            and self.queue.empty()
            and (
                time.time()
                - self.last_activity
                > SESSION_TIMEOUT
            )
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