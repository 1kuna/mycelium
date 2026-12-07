package myce

// The queue still advertises these for previous-release workers, which send
// their additive disk-budget fields only after seeing them.
const workerDiskBudgetProtocol = "worker-disk-budget-v1"
const workerDiskHeadroomProtocol = "worker-disk-headroom-v1"
const workerDiskTrendProtocol = "worker-disk-trend-v1"
