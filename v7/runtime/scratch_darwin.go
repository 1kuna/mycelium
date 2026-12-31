package runtime

import "mycelium/v7/contract"

func observeScratch(*plan) func() *contract.ScratchPeak {
	return func() *contract.ScratchPeak { return nil }
}
