//go:build ignore

// Native sidecar for the disposable serving qualification test.
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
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
	// Give the other launcher time to enter the measured load phase.
	time.Sleep(200 * time.Millisecond)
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
	http.HandleFunc("/v1/models", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"data":[{"id":"Chat","meta":{"n_ctx":272000,"n_ctx_train":1048576}}]}`)
	})
	http.HandleFunc("/props", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"total_slots":2}`)
	})
	http.HandleFunc("/apply-template", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"prompt":"four synthetic prompt tokens"}`)
	})
	http.HandleFunc("/tokenize", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"tokens":[1,2,3,4]}`)
	})
	key, err := os.ReadFile("relay.key")
	if err != nil || len(key) == 0 {
		panic("missing engine key")
	}
	slots := make(chan struct{}, 2)
	http.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+string(key) {
			http.Error(w, "wrong key", 403)
			return
		}
		slots <- struct{}{}
		defer func() { <-slots }()
		var body struct {
			Messages []struct{ Content string }
			Max      int `json:"max_tokens"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			panic(err)
		}
		prompt, err := strconv.Atoi(body.Messages[0].Content)
		if err != nil {
			panic(err)
		}
		answer := strings.Fields(body.Messages[1].Content)[0]
		time.Sleep(25 * time.Millisecond)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "data: "+`{"model":"Chat","choices":[{"index":0,"delta":{"content":%q}}]}`+"\n\n", answer)
		w.(http.Flusher).Flush()
		time.Sleep(25 * time.Millisecond)
		fmt.Fprintf(w, "data: "+`{"model":"Chat","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":%d,"completion_tokens":%d},"timings":{"prompt_n":%d,"predicted_n":%d,"prompt_ms":25,"predicted_ms":25,"draft_n":4,"draft_n_accepted":3}}`+"\n\ndata: [DONE]\n\n", prompt, body.Max, prompt, body.Max)
	})
	panic(http.ListenAndServe(addr, nil))
}
