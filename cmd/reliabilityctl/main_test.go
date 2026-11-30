package main

import (
	"slices"
	"testing"
)

func TestTopologyNamespacesMustBeExplicit(t *testing.T) {
	for _, input := range []string{"", "*", "prod,", "prod,other/tenant", "a,b,c,d,e,f,g,h,i"} {
		if _, err := parseNamespaces(input); err == nil {
			t.Fatalf("accepted invalid scope %q", input)
		}
	}
	scope, err := parseNamespaces("workloads,platform,workloads")
	if err != nil || !slices.Equal(scope, []string{"platform", "workloads"}) {
		t.Fatalf("unexpected scope %v, %v", scope, err)
	}
}
