"""Chapter 02: Thread-based parallelism."""
import logging
import os
import random
import sys
import threading
import time
from queue import Queue

logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                    format="%(asctime)s %(threadName)-12s %(message)s")


def run_all(*threads):
    """Start all threads, then wait for all of them."""
    for t in threads:
        t.start()
    for t in threads:
        t.join()


def title(text):
    print("\n=====", text, "=====")


# 1. Defining, naming and identifying threads
def show_thread(number):
    name = threading.current_thread().name
    print("Thread {} ({}) in process {}".format(number, name, os.getpid()))


class MyThread(threading.Thread):
    """A thread made by subclassing Thread."""

    def __init__(self, name, duration, lock=None, hold=False):
        super().__init__(name=name)
        self.duration = duration
        self.lock = lock
        self.hold = hold  # keep the lock while sleeping?

    def work(self):
        time.sleep(self.duration)
        print(self.name, "over")

    def run(self):
        if self.lock is None:
            print(self.name, "running")
            self.work()
            return
        with self.lock:
            print(self.name, "running")
            if self.hold:
                self.work()
        if not self.hold:
            self.work()


# 2. No lock vs Lock
def lock_demo(label, lock, hold):
    title(label)
    start = time.time()
    run_all(*[MyThread("Thread#{}".format(i), random.uniform(0.1, 0.5),
                       lock, hold) for i in range(1, 10)])
    print("Time: {:.2f} seconds".format(time.time() - start))


# 3. RLock: the same thread can take the lock again
class Box:
    def __init__(self):
        self.lock = threading.RLock()
        self.total = 0

    def execute(self, value):
        with self.lock:
            self.total += value

    def change(self, value, times):
        for _ in range(times):
            with self.lock:
                self.execute(value)
            time.sleep(0.1)


def rlock_demo():
    title("RLock")
    box = Box()
    run_all(threading.Thread(target=box.change, args=(1, 10)),
            threading.Thread(target=box.change, args=(-1, 4)))
    print("Items left:", box.total)


# 4. Semaphore: consumer waits for a signal
def semaphore_demo():
    title("Semaphore")
    semaphore = threading.Semaphore(0)
    items = []

    def consumer():
        semaphore.acquire()
        logging.info("consumed %s", items.pop())

    def producer():
        time.sleep(0.5)
        items.append(random.randint(0, 1000))
        logging.info("produced %s", items[-1])
        semaphore.release()

    run_all(threading.Thread(target=consumer),
            threading.Thread(target=producer))


# 5. Condition: wait until the buffer has space or items
def condition_demo():
    title("Condition")
    items = []
    condition = threading.Condition()

    def producer():
        for _ in range(8):
            with condition:
                while len(items) == 3:
                    condition.wait()
                items.append(1)
                logging.info("produced, total %d", len(items))
                condition.notify()

    def consumer():
        for _ in range(8):
            time.sleep(0.1)
            with condition:
                while not items:
                    condition.wait()
                items.pop()
                logging.info("consumed, total %d", len(items))
                condition.notify()

    run_all(threading.Thread(target=producer, name="Producer"),
            threading.Thread(target=consumer, name="Consumer"))


# 6. Event: one thread signals another
def event_demo():
    title("Event")
    items = []
    event = threading.Event()

    def producer():
        for _ in range(5):
            time.sleep(0.2)
            items.append(random.randint(0, 100))
            logging.info("produced %s", items[-1])
            event.set()

    def consumer():
        count = 0
        while count < 5:
            event.wait()
            event.clear()
            while items:
                logging.info("consumed %s", items.pop(0))
                count += 1

    run_all(threading.Thread(target=producer, name="Producer"),
            threading.Thread(target=consumer, name="Consumer"))


# 7. Barrier: all threads wait for each other
def barrier_demo():
    title("Barrier")
    runners = ["Huey", "Dewey", "Louie"]
    finish_line = threading.Barrier(len(runners))

    def runner(name):
        time.sleep(random.uniform(0.2, 1))
        print(name, "reached the barrier")
        finish_line.wait()

    run_all(*[threading.Thread(target=runner, args=(n,)) for n in runners])
    print("Race over!")


# 8. Queue: thread-safe producer and consumers
def queue_demo():
    title("Queue")
    queue = Queue()

    def consumer():
        while True:
            item = queue.get()
            logging.info("popped %s", item)
            queue.task_done()

    for i in range(3):  # daemon threads stop when the program ends
        threading.Thread(target=consumer, daemon=True,
                         name="Consumer{}".format(i + 1)).start()
    for _ in range(5):
        queue.put(random.randint(0, 256))
        time.sleep(0.2)
    queue.join()


def main():
    title("Thread definition")
    run_all(*[threading.Thread(target=show_thread, args=(i,))
              for i in range(5)])
    lock_demo("Without lock", None, False)
    lock_demo("Lock held during work", threading.Lock(), True)
    lock_demo("Lock only for print", threading.Lock(), False)
    rlock_demo()
    semaphore_demo()
    condition_demo()
    event_demo()
    barrier_demo()
    queue_demo()


if __name__ == "__main__":
    main()
