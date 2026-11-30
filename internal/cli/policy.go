package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"gopkg.in/yaml.v3"
	"mycelium/internal/myce"
)

func (a CLI) policy(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: myce policy get [--yaml] | set policy.yaml --if-revision N")
	}
	if args[0] != "get" && args[0] != "set" {
		return errors.New("policy command must be get or set")
	}
	f, authority := a.flags("policy " + args[0])
	asYAML := f.Bool("yaml", false, "export policy YAML (revision is printed to stderr)")
	revision := ""
	if args[0] == "set" {
		f.StringVar(&revision, "if-revision", "", "required current policy revision")
	}
	if err := ParseFlags(f, args[1:]); err != nil {
		return err
	}
	authority.Owner = args[0] == "set"
	client, err := a.connect(*authority)
	if err != nil {
		return err
	}
	defer client.close()
	if args[0] != "get" {
		var stop context.CancelFunc
		ctx, stop = context.WithTimeout(ctx, 15*time.Second)
		defer stop()
	}
	var record myce.PriorityPolicyRecord
	switch args[0] {
	case "get":
		if f.NArg() != 0 {
			return errors.New("policy get accepts no file or revision")
		}
		if err := client.Call(ctx, "GET", "/api/policy", nil, &record); err != nil {
			return err
		}
	case "set":
		expected, err := strconv.ParseUint(revision, 10, 64)
		if err != nil || f.NArg() != 1 {
			return errors.New("policy set requires a file and --if-revision N")
		}
		file, err := os.Open(f.Arg(0))
		if err != nil {
			return err
		}
		policy, err := myce.ReadPriorityPolicy(file)
		closeErr := file.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
		request := struct {
			ExpectedRevision uint64              `json:"expected_revision"`
			Policy           myce.PriorityPolicy `json:"policy"`
		}{expected, policy}
		// The file is authoritative for file-store limits; an older queue ignores this.
		if err := client.Call(ctx, "PUT", "/api/policy?file_store_limits=1", request, &record); err != nil {
			return err
		}
	}
	if *asYAML {
		fmt.Fprintf(a.Err, "policy revision %d\n", record.Revision)
		return yaml.NewEncoder(a.Out).Encode(record.Policy)
	}
	return json.NewEncoder(a.Out).Encode(record)
}
