"""Wait until both computers are here: meet.py RANK A,B PORT."""
import socket, sys, time
rank, hosts, port = int(sys.argv[1]), sys.argv[2].split(","), int(sys.argv[3])
end = time.time() + 900
if rank == 0:
    with socket.create_server(("", port)) as s:
        s.settimeout(900)
        c, _ = s.accept()
        c.sendall(b"y"); c.recv(1); c.close()
else:
    while True:
        try:
            with socket.create_connection((hosts[0], port), 5) as c:
                if c.recv(1) == b"y":
                    c.sendall(b"y"); break
        except OSError as e:
            if time.time() > end: raise
        time.sleep(0.5)
print("met", time.strftime("%H:%M:%S"), flush=True)
