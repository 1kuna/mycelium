package command

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"strconv"
	"strings"
	"time"

	"mycelium/internal/myce"
)

func devClockCommand(args []string, out io.Writer) error {
	if len(args) < 2 || args[0] != "advance" {
		return errors.New("usage: myce dev clock advance <duration> [--queue URL] [--token TOKEN]")
	}
	f := flag.NewFlagSet("dev clock advance", flag.ContinueOnError)
	queue := f.String("queue", env("MYCE_QUEUE", "http://127.0.0.1:7331"), "dev queue address")
	token := f.String("token", env("MYCE_TOKEN", "dev-token"), "dev queue token")
	f.Lookup("token").DefValue = ""
	if err := parsePositionals(f, args[1:], 1, "dev clock advance requires one duration"); err != nil {
		return err
	}
	delta, err := parseClockAdvance(f.Arg(0))
	if err != nil || delta < time.Nanosecond || delta > 90*24*time.Hour {
		return errors.New("advance must be positive, at least 1ns and at most 90d")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var reply struct {
		Now time.Time `json:"now"`
	}
	client := myce.Client{URL: *queue, Token: *token}
	if err := client.Call(ctx, "POST", "/api/dev/clock/advance", struct {
		Seconds float64 `json:"seconds"`
	}{delta.Seconds()}, &reply); err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(reply)
}

func parseClockAdvance(s string) (time.Duration, error) {
	value, dayUnit := strings.CutSuffix(s, "d")
	if !dayUnit {
		return time.ParseDuration(s)
	}
	days, err := strconv.ParseFloat(value, 64)
	if err != nil || !(days > 0 && days <= 90) {
		return 0, errors.New("advance must be between 0 and 90 days")
	}
	return time.Duration(days * float64(24*time.Hour)), nil
}
