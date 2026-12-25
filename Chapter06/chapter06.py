"""Chapter 06: Distributed Python (sockets, Pyro, Celery).

python chapter06.py socket        sockets: time server and file transfer
pyro5-ns                          (terminal 1) Pyro name server
python chapter06.py pyro-server   (terminal 2) greeting and chain objects
python chapter06.py pyro-client   (terminal 3)
celery -A chapter06 worker --pool=solo --loglevel=info   (needs RabbitMQ)
python chapter06.py celery-send
"""
import socket
import sys
import threading
import time

try:
    from celery import Celery
except ImportError:
    Celery = None

HOST = "127.0.0.1"


# ---------- 1. Sockets ----------
def start_server(handler):
    """Serve one client in a background thread. Returns (thread, port)."""
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.bind((HOST, 0))  # 0 = any free port
    server.listen(1)

    def serve():
        with server:
            conn, addr = server.accept()
            with conn:
                print("Server: connected with", addr)
                handler(conn)

    thread = threading.Thread(target=serve)
    thread.start()
    return thread, server.getsockname()[1]


def receive_all(sock):
    data = b""
    while True:
        chunk = sock.recv(1024)
        if not chunk:
            return data
        data += chunk


def send_time(conn):
    conn.sendall(time.ctime().encode())


def send_file(conn):
    print("Server received:", conn.recv(1024).decode())
    with open("mytext.txt", "rb") as f:
        conn.sendall(f.read())
    conn.sendall(b" -> Thank you for connecting")


def socket_demo():
    thread, port = start_server(send_time)
    with socket.create_connection((HOST, port)) as client:
        print("Client: server time is", receive_all(client).decode())
    thread.join()

    with open("mytext.txt", "w") as f:
        f.write("hello!!!")
    thread, port = start_server(send_file)
    with socket.create_connection((HOST, port)) as client:
        client.sendall(b"HelloServer!")
        data = receive_all(client)
    thread.join()
    with open("received.txt", "wb") as f:
        f.write(data)
    print("Client saved:", data.decode())


# ---------- 2. Pyro (remote objects) ----------
def pyro_server():
    import Pyro5.api

    @Pyro5.api.expose
    class Greeter:
        def welcome(self, name):
            return "Hi welcome " + str(name)

    @Pyro5.api.expose
    class Chain:
        def __init__(self, name, next_name):
            self.name = name
            self.next_name = next_name

        def process(self, message):
            if self.name in message:
                return ["complete at " + self.name]
            print(self.name, "forwarding to", self.next_name)
            message.append(self.name)
            with Pyro5.api.Proxy("PYRONAME:chain." + self.next_name) as nxt:
                result = nxt.process(message)
            result.insert(0, "passed on from " + self.name)
            return result

    daemon = Pyro5.api.Daemon()
    names = Pyro5.api.locate_ns()
    names.register("greeter", daemon.register(Greeter()))
    for current, following in (("1", "2"), ("2", "3"), ("3", "1")):
        names.register("chain." + current,
                       daemon.register(Chain(current, following)))
    print("Pyro server ready (Ctrl+C to stop)")
    daemon.requestLoop()


def pyro_client():
    import Pyro5.api

    name = input("What is your name? ").strip()
    with Pyro5.api.Proxy("PYRONAME:greeter") as greeter:
        print(greeter.welcome(name))
    with Pyro5.api.Proxy("PYRONAME:chain.1") as chain:
        print("Result =", chain.process(["hello"]))


# ---------- 3. Celery (task queue) ----------
if Celery:
    app = Celery("chapter06", broker="pyamqp://guest@localhost//")

    @app.task(name="chapter06.add")
    def add(x, y):
        return x + y


def celery_send():
    if not Celery:
        sys.exit("Install first: pip install celery")
    add.delay(5, 5)
    print("Task add(5, 5) sent. See the worker window for the result.")


if __name__ == "__main__":
    modes = {"socket": socket_demo, "pyro-server": pyro_server,
             "pyro-client": pyro_client, "celery-send": celery_send}
    mode = sys.argv[1] if len(sys.argv) > 1 else "socket"
    if mode not in modes:
        sys.exit("Use one of: " + ", ".join(modes))
    modes[mode]()
