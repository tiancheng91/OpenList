package persistentcache

import (
	"encoding/json"
	"fmt"
	"path"
	"strings"
)

type Policy struct {
	WebFastList            bool   `json:"web_fast_list,omitempty"`
	Path                   string `json:"path"`
	Recursive              bool   `json:"recursive"`
	Metadata               bool   `json:"metadata"`
	Content                bool   `json:"content"`
	MaxObjectBytes         int64  `json:"max_object_bytes,omitempty"`
	RebuildIntervalSeconds int64  `json:"rebuild_interval_seconds,omitempty"`
	CacheOnUpload          bool   `json:"cache_on_upload,omitempty"`
}

func ParsePolicies(raw string) ([]Policy, error) {
	if raw == "" {
		return nil, nil
	}
	if len(raw) > 65536 {
		return nil, fmt.Errorf("persistent cache policies exceed 64 KiB")
	}
	var policies []Policy
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.DisallowUnknownFields()
	if !json.Valid([]byte(raw)) {
		return nil, fmt.Errorf("invalid persistent cache policy JSON")
	}
	if err := decoder.Decode(&policies); err != nil {
		return nil, err
	}
	seen := make(map[string]bool)
	for _, policy := range policies {
		if !strings.HasPrefix(policy.Path, "/") || path.Clean(policy.Path) != policy.Path ||
			strings.ContainsAny(policy.Path, "\\\x00") || seen[policy.Path] {
			return nil, fmt.Errorf("persistent cache policy paths must be unique canonical mount-relative paths")
		}
		if policy.MaxObjectBytes < 0 || policy.MaxObjectBytes > 32<<20 {
			return nil, fmt.Errorf("content max_object_bytes must be between 0 and 32 MiB")
		}
		if interval := policy.RebuildIntervalSeconds; interval != 0 && (interval < 60 || interval > 365*86400) {
			return nil, fmt.Errorf("rebuild interval must be zero or between 60 seconds and 365 days")
		}
		seen[policy.Path] = true
	}
	return policies, nil
}

func Within(root, candidate string) bool {
	return root == candidate || strings.HasPrefix(candidate, strings.TrimSuffix(root, "/")+"/")
}

func Resolve(policies []Policy, objectPath string) (Policy, bool) {
	selected := Match(policies, objectPath)
	return selected, selected.Metadata
}

func Match(policies []Policy, objectPath string) Policy {
	return match(policies, objectPath, path.Dir(objectPath))
}

// MatchDirectory selects the policy governing the listing itself. A
// non-recursive policy covers the contents of its own directory only.
func MatchDirectory(policies []Policy, dir string) Policy {
	return match(policies, dir, dir)
}

func match(policies []Policy, target, parent string) Policy {
	var selected Policy
	for _, policy := range policies {
		if (policy.Path == target || policy.Path == parent ||
			(policy.Recursive && Within(policy.Path, target))) && len(policy.Path) > len(selected.Path) {
			selected = policy
		}
	}
	return selected
}
