/* SPDX-License-Identifier: GPL-2.0-only */
/*
 * Copies of a running job take only the pages it wrote since the copy before.
 * CRIU knows them from the kernel's soft-dirty bits, which ARM doesn't have, so
 * here it asks an asynchronous userfaultfd. guest-freezer.sh adds this file to
 * CRIU's mem.c.
 *
 * Nothing is lost this way: memory the kernel knows nothing about counts as
 * written. Whoever runs CRIU keeps the descriptors, over the socket in
 * CRIU_TRACK_FD: for each process it is sent the number, and lets go of the
 * descriptor it had, and is then sent the new one. It answers each with a byte.
 */
#include <linux/userfaultfd.h>
#include "common/scm.h"
#include "pagemap_scan.h"

static int track_uffd = -1, track_pid;

/* open_track has a process open its own userfaultfd, before the parasite's memory is in it. */
int open_track(struct parasite_ctl *ctl, int pid)
{
	struct uffdio_api api = { .api = UFFD_API,
				  .features = UFFD_FEATURE_WP_ASYNC | UFFD_FEATURE_WP_UNPOPULATED | UFFD_FEATURE_PAGEFAULT_FLAG_WP };
	long theirs, gone;
	int pidfd;

	if (!opts.track_mem || !getenv("CRIU_TRACK_FD"))
		return 0;
	close_safe(&track_uffd);
	if (compel_syscall(ctl, __NR_userfaultfd, &theirs, O_CLOEXEC | O_NONBLOCK | UFFD_USER_MODE_ONLY, 0, 0, 0, 0, 0) || theirs < 0) {
		pr_err("No userfaultfd for %d: %ld\n", pid, theirs);
		return -1;
	}
	pidfd = syscall(__NR_pidfd_open, pid, 0);
	if (pidfd >= 0)
		track_uffd = syscall(__NR_pidfd_getfd, pidfd, (int)theirs, 0);
	close_safe(&pidfd);
	if (compel_syscall(ctl, __NR_close, &gone, theirs, 0, 0, 0, 0, 0) || gone)
		return -1;
	if (track_uffd < 0 || ioctl(track_uffd, UFFDIO_API, &api)) {
		pr_perror("Can't track the writes of %d", pid);
		return -1;
	}
	track_pid = pid;
	return 0;
}

/* written says whether a page has to be in this copy. One that isn't there now has been dropped, whatever is remembered of it. */
static bool written(unsigned long categories)
{
	return (categories & (PAGE_IS_WRITTEN | PAGE_IS_PRESENT)) != PAGE_IS_PRESENT;
}

/* track_writes starts afresh once all pages of a process are in this copy. */
static int track_writes(int pid, struct vm_area_list *vmas)
{
	static struct page_region found[4096];
	char *to = getenv("CRIU_TRACK_FD"), ok;
	struct vma_area *vma;
	int sk, pm, ret = -1;

	if (!opts.track_mem || !to)
		return 0;
	if (track_uffd < 0 || track_pid != pid)
		return -1;
	sk = atoi(to);
	if (write(sk, &pid, sizeof(pid)) != sizeof(pid) || read(sk, &ok, 1) != 1) {
		pr_perror("Nobody keeps the tracking of %d", pid);
		return -1;
	}
	pm = open_proc(pid, "pagemap");
	if (pm < 0)
		return -1;
	list_for_each_entry(vma, &vmas->h, list) {
		unsigned long start = vma->e->start, end = vma->e->end;
		struct uffdio_register r = { .range = { start, end - start }, .mode = UFFDIO_REGISTER_MODE_WP };
		struct pm_scan_arg a = { .size = sizeof(a), .flags = PM_SCAN_WP_MATCHING, .start = start, .end = end,
					 .vec = (long)found, .vec_len = 4096, .category_mask = PAGE_IS_WRITTEN, .return_mask = PAGE_IS_WRITTEN };

		if (!vma_area_is_private(vma, kdat.task_size) || (vma->e->flags & MAP_HUGETLB))
			continue;
		if (ioctl(track_uffd, UFFDIO_REGISTER, &r)) { /* all of it counts as written */
			pr_info("Can't track %lx-%lx: %d\n", start, end, errno);
			continue;
		}
		for (; a.start < end; a.start = a.walk_end)
			if (ioctl(pm, PAGEMAP_SCAN, &a) < 0) {
				pr_perror("Can't start tracking %lx-%lx", start, end);
				goto out;
			}
	}
	if (send_fds(sk, NULL, 0, &track_uffd, 1, NULL, 0) || read(sk, &ok, 1) != 1) {
		pr_perror("Nobody keeps the tracking of %d", pid);
		goto out;
	}
	ret = 0;
out:
	close_safe(&track_uffd);
	close_safe(&pm);
	return ret;
}
