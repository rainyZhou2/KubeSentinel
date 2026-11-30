package main

import "testing"

func TestOptionsRequireExplicitScopeAndBoundConcurrency(t *testing.T) {
	required := []string{"--watch-namespace=prod", "--cluster-id=cluster-a"}
	valid, err := parseOptions(required)
	if err != nil || valid.namespace != "prod" || !valid.leaderElection {
		t.Fatalf("options %#v, error %v", valid, err)
	}
	for _, invalid := range [][]string{
		nil,
		{"--watch-namespace=prod"},
		{"--watch-namespace=*", "--cluster-id=cluster-a"},
		append(append([]string(nil), required...), "--workers=0"),
		append(append([]string(nil), required...), "--recheck=0s"),
		append(append([]string(nil), required...), "--retention=-1h"),
	} {
		if _, err := parseOptions(invalid); err == nil {
			t.Fatalf("accepted %v", invalid)
		}
	}
}
