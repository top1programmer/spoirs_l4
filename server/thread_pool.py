import threading
import queue
import time


class DynamicThreadPool:
    def __init__(self, min_workers=2, max_workers=16, idle_timeout=30):
        self.min_workers = min_workers
        self.max_workers = max_workers
        self.idle_timeout = idle_timeout

        self.tasks = queue.Queue()
        self.lock = threading.Lock()

        self.workers = []
        self.alive = True

        for _ in range(min_workers):
            self.spawn_worker()

    def spawn_worker(self):
        t = threading.Thread(
            target=self.worker_loop,
            daemon=True
        )
        t.start()
        self.workers.append(t)

    def submit(self, fn, *args):
        self.tasks.put((fn, args))

        with self.lock:
            if (
                self.tasks.qsize() > len(self.workers)
                and len(self.workers) < self.max_workers
            ):
                self.spawn_worker()

    def worker_loop(self):
        last_job = time.time()

        while self.alive:
            try:
                fn, args = self.tasks.get(timeout=1)
                fn(*args)
                last_job = time.time()

            except queue.Empty:
                with self.lock:
                    if len(self.workers) > self.min_workers:
                        if time.time() - last_job > self.idle_timeout:
                            self.workers.remove(
                                threading.current_thread()
                            )
                            return

    def shutdown(self):
        self.alive = False