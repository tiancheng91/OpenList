package persistentcache

import "testing"

func TestResolve(t *testing.T) {
	policies, err := ParsePolicies(`[{"path":"/foo","recursive":true,"metadata":true},{"path":"/foo/private","recursive":true,"metadata":false},{"path":"/foo/private/ok","metadata":true}]`)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		path, scope string
		enabled     bool
	}{
		{"/foo", "/foo", true}, {"/foo/a/b", "/foo", true}, {"/foobar/a", "", false},
		{"/foo/private/x", "/foo/private", false}, {"/foo/private/ok/file", "/foo/private/ok", true},
		{"/foo/private/ok/sub/file", "/foo/private", false},
	} {
		policy, ok := Resolve(policies, tc.path)
		if ok != tc.enabled || policy.Path != tc.scope {
			t.Errorf("Resolve(%q) = %q,%t; want %q,%t", tc.path, policy.Path, ok, tc.scope, tc.enabled)
		}
	}
	for _, raw := range []string{`[{"path":"foo"}]`, `[{"path":"/foo/"}]`, `[{"path":"/x"},{"path":"/x"}]`, `[{"path":"/","max_object_bytes":-1}]`} {
		if _, err := ParsePolicies(raw); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
}
