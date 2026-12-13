package contract

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"slices"
)

// Staging pages are immutable. A parent names the upper key and content
// version of each child. Hashing the cache key also bounds historical keys
// from producers with different naming conventions.
const (
	StagingFanout    = 16
	StagingLeaf      = 128
	StagingPageBytes = 16 << 10
	MaxStagingLevel  = 16
)

type StagingChild struct {
	Last    string        `json:"last"`
	Version WorkerVersion `json:"version"`
}

type StagingPage struct {
	Level    int               `json:"level"`
	First    string            `json:"first"`
	Last     string            `json:"last"`
	Children []StagingChild    `json:"children,omitempty"`
	Sizes    map[string]uint64 `json:"sizes,omitempty"`
}

func StagingKey(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}

func (p StagingPage) Valid() bool {
	validKey := func(key string) bool {
		raw, err := hex.DecodeString(key)
		return err == nil && len(raw) == sha256.Size && hex.EncodeToString(raw) == key
	}
	if !validKey(p.First) || !validKey(p.Last) || p.First > p.Last {
		return false
	}
	if p.Level == 0 {
		if len(p.Sizes) == 0 || len(p.Sizes) > StagingLeaf || p.Children != nil {
			return false
		}
		for key := range p.Sizes {
			if !validKey(key) || key < p.First || key > p.Last {
				return false
			}
		}
		_, first := p.Sizes[p.First]
		_, last := p.Sizes[p.Last]
		return first && last
	}
	if p.Level < 1 || p.Level > MaxStagingLevel || p.Sizes != nil || len(p.Children) == 0 || len(p.Children) > StagingFanout {
		return false
	}
	previous := ""
	for _, child := range p.Children {
		if !validKey(child.Last) || child.Last <= previous || !validKey(child.Version.Digest) || child.Version.Bytes <= 0 || child.Version.Bytes > StagingPageBytes {
			return false
		}
		previous = child.Last
	}
	return previous == p.Last
}

// PublishStaging emits children before parents. Only a complete tree
// may be referenced by ordinary evidence. Empty and absent maps stay
// inline because they have distinct meanings on older workers.
func PublishStaging(sizes map[string]uint64, put func([]byte) (WorkerVersion, error)) (WorkerVersion, error) {
	hashed := make(map[string]uint64, len(sizes))
	for key, n := range sizes {
		hashed[StagingKey(key)] = n
	}
	keys := slices.Sorted(maps.Keys(hashed))
	if len(keys) == 0 {
		return WorkerVersion{}, errors.New("worker: empty staging tree")
	}
	// Split by hash prefix so inserting one new key changes only its
	// ancestors. A sorted fixed-width partition would shift every later leaf.
	var publish func([]string, int) (WorkerVersion, int, error)
	publish = func(keys []string, depth int) (WorkerVersion, int, error) {
		p := StagingPage{First: keys[0], Last: keys[len(keys)-1]}
		if len(keys) <= StagingLeaf {
			p.Sizes = make(map[string]uint64, len(keys))
			for _, key := range keys {
				p.Sizes[key] = hashed[key]
			}
		} else {
			if depth >= MaxStagingLevel {
				return WorkerVersion{}, 0, errors.New("worker: staging tree too deep")
			}
			for len(keys) != 0 {
				end := 1
				for end < len(keys) && keys[end][depth] == keys[0][depth] {
					end++
				}
				version, level, err := publish(keys[:end], depth+1)
				if err != nil {
					return WorkerVersion{}, 0, err
				}
				p.Level = max(p.Level, level+1)
				p.Children = append(p.Children, StagingChild{Last: keys[end-1], Version: version})
				keys = keys[end:]
			}
		}
		raw, err := json.Marshal(struct {
			Page StagingPage `json:"staging_page"`
		}{p})
		if err != nil {
			return WorkerVersion{}, 0, err
		}
		if len(raw) > StagingPageBytes || !p.Valid() {
			return WorkerVersion{}, 0, errors.New("worker: invalid staging page")
		}
		version, err := put(raw)
		if err == nil && version != VersionOf(raw) {
			err = errors.New("worker: staging digest mismatch")
		}
		return version, p.Level, err
	}
	root, _, err := publish(keys, 0)
	return root, err
}
