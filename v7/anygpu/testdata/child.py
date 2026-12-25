"""What each process saw must be known whatever ends it: a wrong operation in a child that was killed, one before the program starts
itself again under the same number, and one nothing can judge in a pool, which kills its children. And a child that can't write it
down, as on a full disk, must end all the same, and not well."""
import multiprocessing, os, sys, torch
def double(y, *_): return y * 1.5
def work(how):
    a = torch.randn(100).cuda()
    if how == "wrong": sys.modules["anygpu_torch"].WRONG = "mul", double
    a * a
    if how == "wrong": os.kill(os.getpid(), 9)
    os._exit(0)
def unjudged(_): torch.linalg.lstsq(torch.randn(20, 5).cuda(), torch.randn(20, 2).cuda())
if __name__ == "__main__" and len(sys.argv) == 1:
    spawn = multiprocessing.get_context("spawn")
    for how in ("wrong", "right"): p = spawn.Process(target=work, args=(how,)); p.start(); p.join()
    with spawn.Pool(2) as p: p.map(unjudged, range(2))
    child = os.fork()
    if not child:
        shim = sys.modules["anygpu_torch"]; shim.LOG = os.devnull + "/none"
        try: shim.count("checked", "mul")
        finally: os.kill(os.getpid(), 9)                           # it went on, as a second copy of its parent
    assert os.waitstatus_to_exitcode(os.waitpid(child, 0)[1]) == 1
    sys.modules["anygpu_torch"].WRONG = "tanh", double; torch.randn(100).cuda().tanh()
    os.execv(sys.executable, [sys.executable, __file__, "again"])
elif __name__ == "__main__": torch.randn(100).cuda().tanh()
