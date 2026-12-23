package runtime

import (
	"testing"

	"mycelium/v7/contract"
)

func TestDiskUseCountsPhysicalDisksOnce(t *testing.T) {
	stat := "259:0 rbytes=100 wbytes=200 rios=3 wios=4 dbytes=9 dios=1\n" +
		"7:1 rbytes=100 wbytes=200 rios=3 wios=4 dbytes=0 dios=0\n" + // the loop image on that disk
		"8:0 \n8:16 rbytes=1 wbytes=2 rios=1 wios=1 dbytes=0 dios=0 cost.usage=5\n"
	got := diskUse(stat, func(dev string) bool { return dev != "7:1" })
	if want := (contract.DiskUse{ReadBytes: 101, WriteBytes: 202, Reads: 4, Writes: 5}); *got != want {
		t.Fatalf("got %+v, want %+v", *got, want)
	}
}
