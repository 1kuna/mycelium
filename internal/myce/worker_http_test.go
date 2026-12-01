package myce

import (
	"net/http"
)

func workerTestHandler(handler http.Handler) http.Handler { return handler }
