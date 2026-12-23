package body

import "testing"

func TestAFileIsItsPathNotItsNumber(t *testing.T) {
	const regular = 0o100644
	one := &Meta{Mode: regular, Nlink: 1, Ino: 7 | 9<<40, Ctime: 1}
	shown1, who1 := identity("/a/one", one)
	shown2, who2 := identity("/b/two", &Meta{Mode: regular, Nlink: 1, Ino: one.Ino, Ctime: 2})
	if who1 == who2 || shown1 == shown2 {
		t.Fatal("a file and the one that got its number later are one file")
	}
	if uint32(shown1) != uint32(one.Ino) {
		t.Fatal("git would read every file again")
	}
	link := &Meta{Mode: regular, Nlink: 2, Ino: 9, Ctime: 3}
	x, whox := identity("/a/x", link)
	y, whoy := identity("/b/y", link)
	if x != y || whox == whoy {
		t.Fatal("two names of one file must show one number and stay two names")
	}
	for _, p := range []string{"/none", "/", "/c"} {
		if n, _ := identity(p, &Meta{Mode: 0o40755, Nlink: 2, Ino: 1 << 63}); n <= 1 || n>>56 != 0 {
			t.Fatalf("%s has the number %d", p, n)
		}
	}
}
