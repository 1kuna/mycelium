package myce

// Other worker fixtures keep the new optional hardware boundary synthetic.
// Health tests inject their observations explicitly.
func init() { workerHostHealthSource = nil }
