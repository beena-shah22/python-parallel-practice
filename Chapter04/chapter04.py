"""Chapter 04: Message passing with mpi4py.

Run with:  mpiexec -n 4 python chapter04.py
"""
import numpy
from mpi4py import MPI

comm = MPI.COMM_WORLD
rank = comm.Get_rank()
size = comm.Get_size()


def show(title, text):
    """Process 0 prints every process's message in rank order."""
    messages = comm.gather(text, root=0)
    if rank == 0:
        print("\n=====", title, "=====")
        for i, message in enumerate(messages):
            if message:
                print("Process {}: {}".format(i, message))


# 1. Hello world
show("Hello world", "hello")

# 2. Point-to-point (send and recv)
text = None
if size >= 2:
    if rank == 0:
        comm.send("hello", dest=1)
        text = "sent 'hello' to process 1"
    elif rank == 1:
        text = "received '{}'".format(comm.recv(source=0))
show("Point-to-point", text)

# 3. Avoiding deadlock: one sends first, the other receives first
text = None
if size >= 2:
    if rank == 0:
        comm.send("a", dest=1)
        text = "received " + comm.recv(source=1)
    elif rank == 1:
        data = comm.recv(source=0)
        comm.send("b", dest=0)
        text = "received " + data
show("Deadlock avoided", text)

# 4. Broadcast: same value to everyone
value = comm.bcast(100 if rank == 0 else None, root=0)
show("Broadcast", "got {}".format(value))

# 5. Scatter: one item to each process
items = [i + 1 for i in range(size)] if rank == 0 else None
show("Scatter", "got {}".format(comm.scatter(items, root=0)))

# 6. Gather: collect from everyone
squares = comm.gather((rank + 1) ** 2, root=0)
show("Gather", "collected {}".format(squares) if rank == 0 else None)

# 7. Alltoall: everyone exchanges with everyone
send = (rank + 1) * numpy.arange(size, dtype=int)
recv = numpy.empty(size, dtype=int)
comm.Alltoall(send, recv)
show("Alltoall", "sent {} received {}".format(send, recv))

# 8. Reduce: add all arrays at process 0
send = (rank + 1) * numpy.arange(10, dtype=int)
total = numpy.zeros(10, dtype=int)
comm.Reduce(send, total, op=MPI.SUM, root=0)
show("Reduce", "sum = {}".format(total) if rank == 0 else None)

# 9. Virtual topology: arrange processes in a grid
dims = MPI.Compute_dims(size, 2)
grid = comm.Create_cart(dims, periods=(True, True), reorder=False)
row, col = grid.Get_coords(grid.Get_rank())
up, down = grid.Shift(0, 1)
left, right = grid.Shift(1, 1)
show("Topology {}x{}".format(*dims),
     "row {} col {} | up {} down {} left {} right {}".format(
         row, col, up, down, left, right))
