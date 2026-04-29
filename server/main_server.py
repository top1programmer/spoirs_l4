# main_server.py

import socket
import select
import threading

from thread_pool import DynamicThreadPool
from udp_manager import UDPSessionManager
from tcp_server import TCPClient
from common.config import PORT, UDP_BUFFER_SIZE
import sys
sys.stdout.reconfigure(line_buffering=True)

def setup_keepalive(sock):
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)


def create_tcp_socket(port):
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(('', port))
    sock.listen()
    sock.setblocking(False)
    return sock


def create_udp_socket(port):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(('', port))
    sock.setblocking(False)
    return sock


def tcp_worker(conn, addr):
    setup_keepalive(conn)

    client = TCPClient(conn, addr)

    print(f"[TCP] connected {addr}")

    try:
        while True:
            r, _, _ = select.select([conn], [], [], 0.1)

            if not r:
                continue

            if not client.handle_input():
                break

    except Exception as e:
        print(f"[TCP] error {addr}: {e}")

    finally:
        try:
            client.close()
        except Exception:
            pass

        print(f"[TCP] disconnected {addr}")


def run_server(port=PORT, nmin=2, nmax=16):
    tcp_sock = create_tcp_socket(port)
    udp_sock = create_udp_socket(port)

    sock_lock = threading.Lock()

    pool = DynamicThreadPool(
        min_workers=nmin,
        max_workers=nmax,
        idle_timeout=30
    )

    udp_manager = UDPSessionManager(
        udp_sock,
        sock_lock
    )

    print(
        f"[*] Server started on port {port} "
        f"(TCP + UDP, pool {nmin}..{nmax})"
    )

    while True:
        try:
            readable, _, _ = select.select(
                [tcp_sock, udp_sock],
                [],
                [],
                0.05
            )

            for sock in readable:

                if sock is tcp_sock:
                    try:
                        conn, addr = tcp_sock.accept()
                        pool.submit(
                            tcp_worker,
                            conn,
                            addr
                        )
                    except Exception:
                        pass

                elif sock is udp_sock:
                    try:
                        data, addr = udp_sock.recvfrom(
                            UDP_BUFFER_SIZE
                        )

                        udp_manager.feed_packet(
                            addr,
                            data,
                            pool
                        )

                    except Exception:
                        pass

            udp_manager.cleanup()

        except KeyboardInterrupt:
            break

    pool.shutdown()

    tcp_sock.close()
    udp_sock.close()


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--port",
        type=int,
        default=PORT
    )

    parser.add_argument(
        "--nmin",
        type=int,
        default=2
    )

    parser.add_argument(
        "--nmax",
        type=int,
        default=16
    )

    args = parser.parse_args()

    run_server(
        port=args.port,
        nmin=args.nmin,
        nmax=args.nmax
    )