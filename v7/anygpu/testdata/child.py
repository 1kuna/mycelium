"""A wrong operation in a child that ends without cleaning up. Its report must still say so. And a child that can't write one, as
on a full disk, must end all the same, and not well."""
import multiprocessing, os, sys, torch
def work(how):
    a = torch.randn(100).cuda()
    if how == "wrong": sys.modules["anygpu_torch"].WRONG = "mul", lambda y, *_: y * 1.5
    a * a
    if how == "wrong": os.kill(os.getpid(), 9)
    os._exit(0)
if __name__ == "__main__":
    for how in ("wrong", "right"):
        p = multiprocessing.get_context("spawn").Process(target=work, args=(how,)); p.start(); p.join()
    child = os.fork()
    if not child:
        shim = sys.modules["anygpu_torch"]; shim.R["gpu_ops"], shim.LOG = 1, os.devnull + "/none"
        try: os._exit(0)
        finally: os.kill(os.getpid(), 9)                           # it went on, as a second copy of its parent
    assert os.waitstatus_to_exitcode(os.waitpid(child, 0)[1]) == 1
