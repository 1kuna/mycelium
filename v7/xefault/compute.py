"""Run and verify a small kernel on one explicitly identified OpenCL GPU."""
import ctypes as c
import sys

cl = c.CDLL("libOpenCL.so.1")
handle, uint, size = c.c_void_p, c.c_uint, c.c_size_t
p_handle, p_uint, p_int = c.POINTER(handle), c.POINTER(uint), c.POINTER(c.c_int)


def bind(name, result, *args):
    fn = getattr(cl, name)
    fn.restype, fn.argtypes = result, args
    return fn


get_platforms = bind("clGetPlatformIDs", c.c_int, uint, p_handle, p_uint)
get_devices = bind("clGetDeviceIDs", c.c_int, handle, c.c_ulonglong, uint, p_handle, p_uint)
device_info = bind("clGetDeviceInfo", c.c_int, handle, uint, size, handle, c.POINTER(size))
create_context = bind("clCreateContext", handle, handle, uint, p_handle, handle, handle, p_int)
create_queue = bind("clCreateCommandQueue", handle, handle, handle, c.c_ulonglong, p_int)
create_program = bind("clCreateProgramWithSource", handle, handle, uint, c.POINTER(c.c_char_p), c.POINTER(size), p_int)
build_program = bind("clBuildProgram", c.c_int, handle, uint, p_handle, c.c_char_p, handle, handle)
create_kernel = bind("clCreateKernel", handle, handle, c.c_char_p, p_int)
create_buffer = bind("clCreateBuffer", handle, handle, c.c_ulonglong, size, handle, p_int)
set_arg = bind("clSetKernelArg", c.c_int, handle, uint, size, handle)
enqueue = bind("clEnqueueNDRangeKernel", c.c_int, handle, handle, uint, handle, c.POINTER(size), handle, uint, handle, handle)
read_buffer = bind("clEnqueueReadBuffer", c.c_int, handle, handle, uint, size, size, handle, uint, handle, handle)


def check(code):
    if code != 0:
        raise RuntimeError(f"OpenCL error {code}")


def find_gpu(pci):
    count = uint()
    check(get_platforms(0, None, c.byref(count)))
    platforms = (handle * count.value)()
    check(get_platforms(count, platforms, None))
    for platform in platforms:
        count = uint()
        if get_devices(platform, 4, 0, None, c.byref(count)) != 0 or not count.value:
            continue
        devices = (handle * count.value)()
        check(get_devices(platform, 4, count, devices, None))  # CL_DEVICE_TYPE_GPU
        for device in devices:
            addr = (uint * 4)()
            if device_info(device, 0x410F, c.sizeof(addr), addr, None) == 0:  # CL_DEVICE_PCI_BUS_INFO_KHR
                if f"{addr[0]:04x}:{addr[1]:02x}:{addr[2]:02x}.{addr[3]:x}" == pci:
                    return handle(device)
    raise RuntimeError("no OpenCL GPU exposes the requested PCI address")


def compute(device):
    status = c.c_int()
    err = c.byref(status)
    ctx = create_context(None, 1, c.byref(device), None, None, err)
    check(status.value)
    queue = create_queue(ctx, device, 0, err)
    check(status.value)
    source = c.c_char_p(b"__kernel void verify(__global uint *out) { uint i = get_global_id(0); out[i] = i*i + 17; }")
    program = create_program(ctx, 1, c.byref(source), None, err)
    check(status.value)
    check(build_program(program, 1, c.byref(device), None, None, None))
    kernel = create_kernel(program, b"verify", err)
    check(status.value)
    result = (uint * 64)()
    count = size(len(result))
    buffer = handle(create_buffer(ctx, 1, c.sizeof(result), None, err))
    check(status.value)
    check(set_arg(kernel, 0, c.sizeof(buffer), c.byref(buffer)))
    check(enqueue(queue, kernel, 1, None, c.byref(count), None, 0, None, None))
    check(read_buffer(queue, buffer, 1, 0, c.sizeof(result), result, 0, None, None))
    if list(result) != [i*i + 17 for i in range(len(result))]:
        raise RuntimeError("GPU returned incorrect values")


if __name__ == "__main__":
    compute(find_gpu(sys.argv[1]))
