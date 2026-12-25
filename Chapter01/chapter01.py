"""Chapter 01: Python basics, serial, multithreading and multiprocessing."""
import multiprocessing
import random
import threading
import time

NUM_WORKERS = 10
SIZE = 1_000_000  # random numbers per worker


# 1. Lists, dictionary, tuple
def lists_demo():
    mylist = ["element 1", 2, 3.14]
    mylist[0] = "yet element 1"
    mylist[-1] = 3.15
    mydict = {"Key 1": "value 1", 2: 3, "pi": 3.14}
    mydict["pi"] = 3.15
    mytuple = (1, 2, 3)
    print(mylist, mydict, mytuple, len(mylist), sep="\n")


# 2. Flow control: if, for, while
def flow_demo():
    num = 1  # also try 0 and -4.5
    if num > 0:
        print("Positive number")
    elif num == 0:
        print("Zero")
    else:
        print("Negative number")

    total = 0
    for val in [6, 6, 3, 8, -3, 2, 5, 44, 12]:
        total += val
    print("The sum of list is", total)

    n, total, i = 10, 0, 1
    while i <= n:
        total += i
        i += 1
    print("The sum of 1 to", n, "is", total)


# 3. Classes and inheritance
class MyClass:
    common = 10  # class variable

    def __init__(self):
        self.myvariable = 3  # instance variable

    def myfunction(self, arg1, arg2):
        return self.myvariable


class AnotherClass(MyClass):
    def __init__(self, arg1):
        self.myvariable = 3
        print(arg1)


def classes_demo():
    a, b = MyClass(), MyClass()
    print(a.myfunction(1, 2))
    print(a.common, b.common)  # 10 10
    MyClass.common = 30
    print(a.common, b.common)  # 30 30
    a.common = 10              # creates a's own copy
    MyClass.common = 50
    print(a.common, b.common)  # 10 50

    child = AnotherClass("hello")
    print(child.myfunction(1, 2))
    child.test = 10
    print(child.test)


# 4. File handling
def file_demo():
    with open("test.txt", "w") as f:
        f.write("first line of file\n")
        f.write("second line of file\n")
    with open("test.txt") as f:
        print(f.read())


# 5. Serial vs threads vs processes
def do_something(count, out_list):
    for _ in range(count):
        out_list.append(random.random())


def serial_test():
    start = time.time()
    for _ in range(NUM_WORKERS):
        do_something(SIZE, [])
    print("Serial time =", time.time() - start)


def run_jobs(worker_class, label):
    start = time.time()
    jobs = [worker_class(target=do_something, args=(SIZE, []))
            for _ in range(NUM_WORKERS)]
    for job in jobs:
        job.start()
    for job in jobs:
        job.join()
    print(label, "time =", time.time() - start)


if __name__ == "__main__":
    lists_demo()
    flow_demo()
    classes_demo()
    file_demo()
    serial_test()
    run_jobs(threading.Thread, "Multithreading")
    run_jobs(multiprocessing.Process, "Multiprocessing")