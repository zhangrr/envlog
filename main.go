package main

import (
	"context"
	"flag"
	"os"

	"envlog/log"

	"github.com/zeromicro/go-zero/core/logc"
)

func main() {
	// Command-line flags
	template := flag.String("template", "", "Template filepath for fluentd or filebeat.")
	flag.Parse()

	// Validate runtime type
	if os.Getenv("RUNTIME_TYPE") == "" {
		panic("Please set service type, (docker|containerd)")
	}

	// Validate template
	if *template == "" {
		panic("template file cannot be empty")
	}

	// Run log processing
	if err := log.Run(*template, getLogPrefix(), getBaseDir()); err != nil {
		logc.Errorf(context.Background(), "%v", err)
		// Non-zero so kubelet restarts the pod and the status shows the failure.
		os.Exit(1)
	}
}

// getLogPrefix retrieves the log prefix from the environment or defaults to "envlog".
func getLogPrefix() string {
	if lp := os.Getenv("LOG_PREFIX"); len(lp) > 0 {
		return lp
	}
	return "envlog"
}

// getBaseDir get log base store dir or defaults to "/var/log/containers"
func getBaseDir() string {
	if lbd := os.Getenv("LOG_BASE_DIR"); len(lbd) > 0 {
		return lbd
	}
	return "/var/log/containers"
}
