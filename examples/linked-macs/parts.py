"""One parallel job in independent parts: `parts.py one KEY` does a part, `parts.py all N` does N as fast as this computer can."""
import hashlib, json, os, sys, time
from multiprocessing import Pool


def part(key, rounds=36_000_000):
    t = time.time()
    done = hashlib.pbkdf2_hmac("sha256", str(key).encode(), b"part", rounds).hex()
    return {"key": key, "start": t, "end": time.time(), "answer": done}


if __name__ == "__main__":
    if sys.argv[1] == "one":
        out = part(sys.argv[2])
    else:
        t = time.time()
        with Pool() as p:
            parts = p.map(part, [f"{i:02d}" for i in range(int(sys.argv[2]))], chunksize=1)
        out = {"seconds": time.time() - t, "cores": os.cpu_count(), "load": os.getloadavg(), "parts": parts}
    with open("result.json", "w") as f:
        json.dump(out, f)
    print(json.dumps(out)[:300])
