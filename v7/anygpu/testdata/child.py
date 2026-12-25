"""A wrong operation in a child that ends without cleaning up. Its report must still say so."""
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
