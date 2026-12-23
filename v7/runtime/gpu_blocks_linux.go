package runtime

import (
	"os"
	"strconv"
	"strings"
	"unsafe"

	"golang.org/x/sys/unix"
)

// gpuBlock is the free block of RAM each new CUDA context takes where the GPU
// has no memory of its own. The driver asks for the context's 1.34 MiB main
// buffer in one piece and fails without it, however much smaller pieces are
// free (#3812).
const gpuBlock = 2 << 20

// GPUBlocks says how many of the n blocks new CUDA contexts need the kernel
// has. If too few are free it asks the kernel to put them together, as a huge
// page is the same block, and gives them straight back.
func GPUBlocks(n int) int {
	info, err := os.ReadFile("/proc/buddyinfo")
	if free, known := freeBlocks(string(info), os.Getpagesize()); err != nil || !known || free >= n {
		return n // nothing says there are too few
	}
	return makeBlocks(n)
}

// freeBlocks reads /proc/buddyinfo: each zone's free blocks of one page, two
// pages, four and so on. The driver's requests are served from Normal.
func freeBlocks(info string, page int) (n int, known bool) {
	for line := range strings.Lines(info) {
		_, zone, _ := strings.Cut(line, "zone")
		counts := strings.Fields(zone)
		if len(counts) == 0 || counts[0] != "Normal" {
			continue
		}
		known = true
		for order, count := range counts[1:] {
			if size := page << order; size >= gpuBlock {
				c, _ := strconv.Atoi(count)
				n += c * (size / gpuBlock)
			}
		}
	}
	return n, known
}

// makeBlocks holds each block until it has them all, so none counts twice.
func makeBlocks(n int) int {
	mem, err := unix.Mmap(-1, 0, (n+1)*gpuBlock, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANONYMOUS)
	if err != nil {
		return 0
	}
	defer unix.Munmap(mem)
	mem = mem[-uintptr(unsafe.Pointer(&mem[0]))%gpuBlock:]
	for i := range n {
		block := mem[i*gpuBlock:][:gpuBlock]
		block[0] = 1 // the kernel joins only memory that is in use
		if err := unix.Madvise(block, unix.MADV_COLLAPSE); err == unix.EINVAL {
			return n // this kernel can't say
		} else if err != nil {
			return i
		}
	}
	return n
}
