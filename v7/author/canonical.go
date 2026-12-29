package author

import (
	"cmp"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"

	"mycelium/v7/contract"
)

// Entry submission keys and frozen extension versions hash authored YAML, so
// its field order is content: changing it here re-runs unchanged work and
// makes every extension qualify again. contract's own order can't follow it,
// because the queue hashes that one for keyed retries and learned work.
const (
	specFields = `pipeline supersedes wall_time checkpoint_grace requirement_reasons isolation reason shared_inputs
		model_snapshots diagnostics keep_on_failure disk after targets require_target fan_out workload submission_key files
		args size_hint memory_limit_gb inputs outputs name project priority job_priority class logs deadline run needs
		execution extension extension_digest environment excluded_machines allowed_machines start_by start_window
		give_up_at expected_minutes resumable resume_compatibility preemptible advanced`
	stageFields    = "queue_limit name job batch from idle_timeout"
	advancedFields = `checkpoint worker_data allow_cpu_fallback exclusive exclusive_device resumable resume_compatibility
		preemptible isolation reason wall_time checkpoint_grace give_up_at expected_minutes start_by start_window disk
		size_hint memory_limit_gb pin allowed_machines excluded_machines requirement_reasons require_target logs keep_on_failure`
	runFields       = "memory_gb command workdir env sidecars"
	needsFields     = `tools network memory gpu cpu_cores memory_gb host_memory_gb min_host_memory_gb min_device_memory_gb min_cpu_cores platform`
	gpuFields       = "count devices shardable"
	extensionFields = `requirement_reasons isolation reason outputs assets default_class variants name version purpose
		platforms memory_gb host_memory_gb resumable setup run check baselines platform_baselines notes`
	variantFields = "quality references target environments needs execution setup check baselines"
	recipeFields  = "manifest environment backend python lock_file binary build"
)

func orderVariants(n *yaml.Node, fields string) {
	if variants := child(n, "variants"); variants != nil {
		for _, variant := range variants.Content {
			reorder(variant, fields)
			reorderNeeds(variant)
			if environments := child(variant, "environments"); environments != nil {
				for i := 1; i < len(environments.Content); i += 2 {
					reorder(environments.Content[i], recipeFields)
				}
			}
		}
	}
}

// orderJob preserves the identity of the authored entry, including any
// stage job that was read as YAML but is ignored when submitting the entry.
func orderJob(n *yaml.Node) {
	reorder(n, specFields)
	reorder(child(n, "run"), runFields)
	reorder(child(n, "advanced"), advancedFields)
	reorderNeeds(n)
	if reports := child(child(n, "diagnostics"), "reports"); reports != nil {
		for _, report := range reports.Content {
			if child(report, "format") == nil {
				report.Content = append(report.Content,
					&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "format"},
					&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str"})
			}
		}
	}
	if stages := child(child(n, "pipeline"), "stages"); stages != nil {
		for _, stage := range stages.Content {
			reorder(stage, stageFields)
			orderJob(child(stage, "job"))
		}
	}
}

func extensionYAML(x contract.Extension) ([]byte, error) {
	n := &yaml.Node{}
	if err := n.Encode(x); err != nil {
		return nil, err
	}
	reorder(n, extensionFields)
	orderVariants(n, variantFields)
	return yaml.Marshal(n)
}

func reorderNeeds(n *yaml.Node) {
	needs := child(n, "needs")
	reorder(needs, needsFields)
	reorder(child(needs, "gpu"), gpuFields)
}

func child(n *yaml.Node, key string) *yaml.Node {
	if n == nil || n.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i < len(n.Content); i += 2 {
		if n.Content[i].Value == key {
			return n.Content[i+1]
		}
	}
	return nil
}

func reorder(n *yaml.Node, fields string) {
	if n == nil || n.Kind != yaml.MappingNode {
		return
	}
	order := strings.Fields(fields)
	rank := func(pair []*yaml.Node) int {
		if i := slices.Index(order, pair[0].Value); i >= 0 {
			return i
		}
		return len(order)
	}
	pairs := slices.Collect(slices.Chunk(n.Content, 2))
	slices.SortStableFunc(pairs, func(a, b []*yaml.Node) int { return cmp.Compare(rank(a), rank(b)) })
	n.Content = slices.Concat(pairs...)
}
