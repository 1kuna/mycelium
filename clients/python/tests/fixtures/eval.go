//go:build ignore

// Native sidecar for the disposable serving qualification test.
package main

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
)

func main() {
	if os.Args[1] == "wait" {
		// Keep the attempt alive until the external runner finishes.
		conn, err := net.Dial("tcp", os.Args[2])
		if err != nil {
			panic(err)
		}
		defer conn.Close()
		if _, err := io.ReadFull(conn, make([]byte, 1)); err != nil {
			panic(err)
		}
		return
	}
	var host, port string
	for i, arg := range os.Args {
		switch arg {
		case "--host":
			host = os.Args[i+1]
		case "--port":
			port = os.Args[i+1]
		case "-m", "-md":
			data, err := os.ReadFile(os.Args[i+1])
			if err != nil || string(data) != os.Args[i+1] {
				panic("wrong model")
			}
		}
	}
	addr := net.JoinHostPort(host, port)
	if "http://"+addr != os.Getenv("MYCE_SIDECAR_ENGINE_URL") {
		panic("sidecar bind differs from the runtime readiness address")
	}
	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {})
	http.HandleFunc("/generate", func(w http.ResponseWriter, r *http.Request) {
		n, err := strconv.Atoi(r.URL.Query().Get("output"))
		if err != nil || n < 1 || n > 4096 {
			http.Error(w, "bad length", http.StatusBadRequest)
			return
		}
		io.Copy(io.Discard, r.Body)
		fmt.Fprint(w, strings.Repeat("y", n))
	})
	panic(http.ListenAndServe(addr, nil))
}
