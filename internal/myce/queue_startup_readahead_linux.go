package myce

import (
	"os"
	"slices"
	"unsafe"

	"golang.org/x/sys/unix"
)

// SQLite's rowid scan follows overflow pages to read large job histories. On
// a cold, fragmented database those small random reads can leave the queue
// offline long after a sequential read of the same file would have finished.
// Populate the cache in physical file order before SQLite starts making
// random reads. SQLite still owns the read snapshot, including the WAL.
// This is an optimization: opening the queue never requires this pass to
// succeed. Open and close the file before SQLite acquires its POSIX locks.
func warmStartupQueueFile(path string) (readBytes int64) {
	const readSize = 8 << 20 // Give the kernel consecutive multi-megabyte ranges.
	if path == "" || !modelRootLocalFilesystem(path) {
		return
	}
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() <= readSize || info.Size() > int64(int(^uint(0)>>1)) {
		return
	}
	memory, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return
	}
	available, err := parseMemAvailable(memory)
	if err != nil {
		return
	}
	headroom, err := processMemoryHeadroom(int64(available * (1 << 30)))
	// Keep enough room for a database-sized decoded generation as well as
	// readahead. Skip a speculative sweep when those would compete for RAM.
	if err != nil || info.Size() > headroom/2 {
		return
	}

	pageSize := os.Getpagesize()
	resident, err := queueStartupResidentPages(f, int(info.Size()), pageSize)
	cold := func(flags byte) bool { return flags&1 == 0 }
	if err != nil || !slices.ContainsFunc(resident, cold) {
		return
	}

	_ = unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_SEQUENTIAL)
	buf := make([]byte, readSize)
	pagesPerRead := readSize / pageSize
	for start := 0; start < len(resident); start += pagesPerRead {
		pages := resident[start:min(start+pagesPerRead, len(resident))]
		if !slices.ContainsFunc(pages, cold) {
			continue
		}
		offset := int64(start) * int64(pageSize)
		n := min(int64(readSize), info.Size()-offset)
		read, err := f.ReadAt(buf[:n], offset)
		readBytes += int64(read)
		if err != nil {
			break
		}
	}
	return readBytes
}

func queueStartupResidentPages(f *os.File, size, pageSize int) ([]byte, error) {
	// Mapping without touching the bytes lets mincore examine page-cache
	// residency. Unmap before issuing any reads. The map consumes no file RAM.
	mapped, err := unix.Mmap(int(f.Fd()), 0, size, unix.PROT_NONE, unix.MAP_SHARED)
	if err != nil {
		return nil, err
	}
	defer unix.Munmap(mapped)
	resident := make([]byte, (size-1)/pageSize+1)
	_, _, errno := unix.Syscall(unix.SYS_MINCORE, uintptr(unsafe.Pointer(&mapped[0])), uintptr(size), uintptr(unsafe.Pointer(&resident[0])))
	if errno != 0 {
		return nil, errno
	}
	return resident, nil
}
