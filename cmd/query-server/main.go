package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/rainyZhou2/KubeOperator/internal/query"
	"github.com/rainyZhou2/KubeOperator/internal/queryhttp"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/rest"
)

type options struct {
	namespace, clusterID, listen, tlsCert, tlsKey, kubeCA, kubeAPI string
}

func main() {
	config, err := parseOptions(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err == nil {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		err = run(ctx, config)
	}
	if err != nil {
		slog.Error("Query server stopped", "error", err)
		os.Exit(1)
	}
}

func parseOptions(args []string) (options, error) {
	flags := flag.NewFlagSet("query-server", flag.ContinueOnError)
	var config options
	flags.StringVar(&config.namespace, "namespace", "", "Explicit namespace served by this instance")
	flags.StringVar(&config.clusterID, "cluster-id", "", "Stable cluster identity")
	flags.StringVar(&config.listen, "listen", ":8443", "HTTPS listener address")
	flags.StringVar(&config.tlsCert, "tls-cert-file", "", "PEM serving certificate")
	flags.StringVar(&config.tlsKey, "tls-key-file", "", "PEM serving private key")
	flags.StringVar(&config.kubeCA, "kube-ca-file", "", "PEM Kubernetes API trust bundle")
	flags.StringVar(&config.kubeAPI, "kube-api-url", "", "Fixed Kubernetes API HTTPS address, defaults to the Pod service environment")
	if err := flags.Parse(args); err != nil {
		return options{}, err
	}
	if flags.NArg() != 0 || len(validation.IsDNS1123Label(config.namespace)) != 0 ||
		len(validation.IsDNS1123Subdomain(config.clusterID)) != 0 || config.listen == "" ||
		config.tlsCert == "" || config.tlsKey == "" || config.kubeCA == "" {
		return options{}, errors.New("provide an explicit namespace, cluster ID, TLS certificate and key, and Kubernetes CA")
	}
	if config.kubeAPI == "" {
		host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT_HTTPS")
		if port == "" {
			port = os.Getenv("KUBERNETES_SERVICE_PORT")
		}
		if host == "" || port == "" {
			return options{}, errors.New("provide --kube-api-url or the Kubernetes API service environment")
		}
		config.kubeAPI = "https://" + net.JoinHostPort(host, port)
	}
	return config, nil
}

func run(ctx context.Context, config options) error {
	reader, err := query.NewKubernetesReader(&rest.Config{Host: config.kubeAPI, TLSClientConfig: rest.TLSClientConfig{CAFile: config.kubeCA}})
	if err != nil {
		return fmt.Errorf("configure Kubernetes query transport: %w", err)
	}
	certificate, err := tls.LoadX509KeyPair(config.tlsCert, config.tlsKey)
	if err != nil {
		return fmt.Errorf("load query server TLS certificate: %w", err)
	}
	server := &http.Server{
		Addr: config.listen, Handler: queryhttp.New(query.New(config.clusterID, config.namespace, reader)),
		TLSConfig:         &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{certificate}},
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 26 * time.Second,
		IdleTimeout: 45 * time.Second, MaxHeaderBytes: 32 << 10,
	}
	result := make(chan error, 1)
	go func() { result <- server.ListenAndServeTLS("", "") }()
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			return errors.Join(err, server.Close())
		}
		err := <-result
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}
