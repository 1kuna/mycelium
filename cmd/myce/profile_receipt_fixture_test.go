package main

import "mycelium/internal/submission"

type profileReceipt = submission.Receipt

var profileLock = submission.Lock
var waitSubmitLock = submission.WaitLock

func readProfileJSON[T any](path string, value *T) error {
	return submission.ReadJSON(path, value)
}
