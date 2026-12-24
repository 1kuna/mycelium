package dev

import (
	"context"

	"mycelium/v7/contract"
)

func lend(_ context.Context, _ WorkerConfig, r contract.Runner, e contract.Environments, p contract.Prober, _ contract.Sweeper) (contract.Runner, contract.Environments, contract.Prober) {
	return r, e, p
}
