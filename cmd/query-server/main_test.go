package main

import "testing"

func TestQueryUsesKubernetesServiceIPAndHonorsExplicitOrigin(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "fd00::1")
	t.Setenv("KUBERNETES_SERVICE_PORT_HTTPS", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "443")
	args := []string{"--namespace=workloads", "--cluster-id=test", "--tls-cert-file=tls.crt", "--tls-key-file=tls.key", "--kube-ca-file=ca.crt"}
	config, err := parseOptions(args)
	if err != nil || config.kubeAPI != "https://[fd00::1]:443" {
		t.Fatalf("in-cluster upstream: %q, %v", config.kubeAPI, err)
	}
	config, err = parseOptions(append(args, "--kube-api-url=https://explicit.example"))
	if err != nil || config.kubeAPI != "https://explicit.example" {
		t.Fatalf("explicit upstream: %q, %v", config.kubeAPI, err)
	}
}
