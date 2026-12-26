"""Programs a check must not break, and wrong ones it must end whatever they do. life.py HOW, in a run that checks itself.
right: spread, threads, views, room, cpu, rare, lists, stopped. wrong: caught, thread."""
import os, queue, signal, sys, threading, time, torch
import anygpu_torch as shim
how, began = sys.argv[1], time.time()
def on(*shape): return torch.randn(*shape).cuda()
def until(seconds): return time.time() - began < seconds
def checked(): return sum(shim.R["checked"].values())
def wrong(): shim.WRONG = "tanh", lambda y, *_: y * 1.5
if how == "spread":                                                # tables of different sizes, spread over each other
    batch, one = on(4, 3, 512, 512), on(3, 512, 512)
    on(300, 4, 64) @ on(64, 64).expand(300, 64, 64), on(300, 64) * on(64).expand(300, 64)
    for _ in range(3):
        one + batch, batch - one, torch.where(one > 0, batch, one), torch.lerp(one, batch, .3), one.maximum(batch), on(700, 1) * on(1, 700), batch.clone().copy_(one), on(3, 512, 512) + on(3, 3, 512, 512)
        torch.baddbmm(on(1, 200, 200), on(20, 200, 200), on(20, 200, 200)), torch.addmm(on(1, 600), on(600, 600), on(600, 600)), torch.nn.functional.linear(on(400, 400), on(400, 400), on(400))
        batch.softmax(0), torch.nn.functional.layer_norm(on(600, 600), (600, 600)), torch.addcdiv(on(512, 1), batch, batch.abs() + 1)
    assert checked() >= 20, shim.R
elif how == "threads":                                             # one for every request, as a server has, and some that work all the time
    batch, one = on(4, 3, 256, 256), on(3, 256, 256)
    def request(): return (one + batch).tanh().sum(0).softmax(-1).mean().item()
    def always():
        while shim.R["drawn"] < drawn + 3 and until(60): request()
    steady = [threading.Thread(target=always) for _ in range(2)]
    while until(40) and shim.R.get("drawn", 0) < 3: t = threading.Thread(target=request); t.start(); t.join()
    drawn = shim.R.get("drawn", 0)
    assert drawn, "nothing was drawn while every thread was short"
    for t in steady: t.start()
    for t in steady: t.join()
    assert shim.R["drawn"] > drawn, shim.R
elif how == "views":                                               # nothing here has an answer to check
    x = torch.empty(100, 100, device="cuda")
    while until(4): x.view(-1).reshape(100, 100).t()[3:]; x.normal_()
elif how == "room":                                                # what a check of these would take is not there
    small = checked(); torch.ones(100, 100, device="cuda").cumsum(0); assert checked() > small
    x = torch.ones(8192, 8192, device="cuda"); q = on(1, 8, 3000, 64)
    torch.nn.functional.scaled_dot_product_attention(q, q, q); x.cumsum(0).sum().item()
    print(shim.R["check_skipped"]); assert len(shim.R["check_skipped"]) >= 3 and sum(shim.R["check_skipped"].values()) >= 3, shim.R
elif how == "cpu":                                                 # work on the CPU alone is not watched for long
    from torch.utils._python_dispatch import _len_torch_dispatch_stack
    on(3) + 1; x = torch.ones(3)
    for _ in range(3000): x = x * 1
    assert not _len_torch_dispatch_stack()
    x = torch.randn(100); x * 1; x.cuda() * 1, on(100).tanh(); assert shim.R["checked"].get("aten::mul") and shim.R["checked"].get("aten::tanh"), shim.R["checked"]       # but the GPU's first calls still are
elif how == "rare":                                                # a few numbers of many lose what right rounding rarely does, but may
    on(100).tanh(); worst = shim.R["rounding"]["float32"][1]; gen = torch.Generator().manual_seed(0)
    def lose(y, args, *_):
        if y.shape != (512, 512): return y
        a, b = (x.cpu().double() for x in args[:2]); at = torch.randint(2**18, (100,), generator=gen)
        most = 3 * 3 * worst * 2**-24 * (2 * a.square() @ b.square()).sqrt()
        y = y.cpu().double(); y.view(-1)[at] = ((a @ b) + .6 * most).view(-1)[at]
        return y.float().to(args[0].device)
    shim.WRONG = "mm", lose
    before = checked(); on(512, 64) @ on(64, 512); assert checked() > before
elif how == "lists":                                               # gradients that lie beside each other in one table, and more of them than a check looks at
    flat = on(40 * 300); beside = [flat[300 * i:300 * i + 300].view(20, 15) for i in range(40)]; other = [on(20, 15) for _ in beside]
    before = checked()
    torch._foreach_mul_(beside, .5); torch._foreach_add_(beside, other, alpha=2); torch._foreach_addcmul_(beside, other, other); torch._foreach_lerp_(beside[::2], other[::2], .1)
    flat[100:200].mul_(3); flat.view(40, 300)[:, 10:20].add_(1); flat[::2].zero_(); flat[300:600].copy_(other[0].flatten())
    assert checked() >= before + 7, shim.R
elif how == "stopped":                                             # what a program does when it is told to stop comes first, and is its own
    class Stop(Exception): pass
    def stop(*_): raise Stop
    x = [on(64, 2**17).to(t) for t in (torch.float32, torch.float16)]; signal.signal(signal.SIGTERM, stop)
    def send():
        global sent
        time.sleep(3); sent = time.time(); os.kill(os.getpid(), signal.SIGTERM)
    threading.Thread(target=send).start(); came = None
    try:
        for f in ("cumsum", "sort", "logcumsumexp", "cumprod", "argsort", "std", "var", "sum", "mean", "amax", "logsumexp", "cummax", "norm", "prod", "argmax"):
            for y in x:
                for dim in (0, 1): getattr(y, f)(dim=dim)
        while until(60): time.sleep(.01)
    except Stop: came = time.time() - sent
    before = checked(); on(100).erf(); print("waited", came, "after", before, "checks"); assert came is not None and came < 5 and checked() == before
    assert signal.getsignal(signal.SIGTERM) is stop
elif how == "caught":                                              # as handling of too little memory often does
    wrong()
    while until(40):
        try: on(100).tanh()
        except BaseException: pass
elif how == "thread":                                              # the rest waits for an answer that never comes
    wrong(); answers = queue.Queue()
    threading.Thread(target=lambda: answers.put(on(100).tanh())).start(); answers.get(timeout=40)
assert not [n for n in shim.R["notes"] if "could not check" in n], shim.R["notes"]      # a check that breaks is left out, so only this shows it
print("ended")
