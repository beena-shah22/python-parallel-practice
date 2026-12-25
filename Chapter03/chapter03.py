"""Chapter 03: Process-based parallelism."""
import multiprocessing as mp
import random
import time
from datetime import datetime


def title(text):
    print("\n=====", text, "=====", flush=True)


def run_all(*processes):
    """Start all processes, then wait for all of them."""
    for p in processes:
        p.start()
    for p in processes:
        p.join()


# 1. Spawning a process with arguments
def my_func(i):
    print("Process", i, "output:", list(range(i)), flush=True)


# 2. Naming processes
def show_name():
    name = mp.current_process().name
    print("Starting", name, flush=True)
    time.sleep(0.5)
    print("Exiting", name, flush=True)


# 3. Process as a subclass
class MyProcess(mp.Process):
    def run(self):
        print("run() called in", self.name, flush=True)


# 4. Daemon and killing a process
def slow_task(seconds):
    print(mp.current_process().name, "started", flush=True)
    time.sleep(seconds)
    print(mp.current_process().name, "finished", flush=True)


def daemon_demo():
    title("Daemon vs normal process")
    background = mp.Process(name="daemon", target=slow_task,
                            args=(30,), daemon=True)
    normal = mp.Process(name="normal", target=slow_task, args=(1,))
    background.start()
    normal.start()
    normal.join()
    print("Daemon still alive:", background.is_alive())
    print("It will be stopped when the main program ends", flush=True)


def kill_demo():
    title("Killing a process")
    p = mp.Process(target=slow_task, args=(10,))
    print("Before start:", p.is_alive())
    p.start()
    print("Running:", p.is_alive(), flush=True)
    p.terminate()
    p.join()
    print("After terminate:", p.is_alive(), "exit code:", p.exitcode)


# 5. Communication with Queue (None means "stop")
def queue_producer(queue):
    for _ in range(5):
        item = random.randint(0, 256)
        queue.put(item)
        print("Produced", item, flush=True)
        time.sleep(0.2)
    queue.put(None)


def queue_consumer(queue):
    while True:
        item = queue.get()
        if item is None:
            break
        print("Consumed", item, flush=True)


# 6. Communication with Pipe (create -> multiply -> main)
def create_items(sender):
    for item in range(10):
        sender.send(item)
    sender.send(None)


def square_items(receiver, sender):
    while True:
        item = receiver.recv()
        if item is None:
            break
        sender.send(item * item)
    sender.send(None)


def pipe_demo():
    title("Pipe")
    recv1, send1 = mp.Pipe(duplex=False)
    recv2, send2 = mp.Pipe(duplex=False)
    workers = [mp.Process(target=create_items, args=(send1,)),
               mp.Process(target=square_items, args=(recv1, send2))]
    for p in workers:
        p.start()
    while True:
        item = recv2.recv()
        if item is None:
            break
        print(item, end=" ")
    print()
    for p in workers:
        p.join()


# 7. Barrier
def with_barrier(barrier, lock):
    barrier.wait()
    with lock:
        print(mp.current_process().name, datetime.now().time(), flush=True)


def without_barrier():
    print(mp.current_process().name, datetime.now().time(), flush=True)


def barrier_demo():
    title("Barrier")
    barrier, lock = mp.Barrier(2), mp.Lock()
    run_all(
        mp.Process(name="p1 with barrier", target=with_barrier,
                   args=(barrier, lock)),
        mp.Process(name="p2 with barrier", target=with_barrier,
                   args=(barrier, lock)),
        mp.Process(name="p3 without barrier", target=without_barrier),
        mp.Process(name="p4 without barrier", target=without_barrier))


# 8. Process pool
def square(x):
    return x * x


def main():
    title("Spawning")
    for i in range(6):
        run_all(mp.Process(target=my_func, args=(i,)))

    title("Naming")
    run_all(mp.Process(name="myFunc process", target=show_name),
            mp.Process(target=show_name))

    title("Subclass")
    for _ in range(3):
        run_all(MyProcess())

    daemon_demo()
    kill_demo()

    title("Queue")
    queue = mp.Queue()
    run_all(mp.Process(target=queue_producer, args=(queue,)),
            mp.Process(target=queue_consumer, args=(queue,)))

    pipe_demo()
    barrier_demo()

    title("Process pool")
    with mp.Pool(processes=4) as pool:
        print(pool.map(square, range(20)))


if __name__ == "__main__":
    main()
