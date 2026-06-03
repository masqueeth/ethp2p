package main

import (
	"context"
	"flag"
	"os"
	"testing"

	"github.com/ethp2p/ethp2p/sim"
)

var configFile = flag.String("config", "", "Path to run config YAML")

func TestScenario(t *testing.T) {
	if *configFile == "" {
		t.Skip("--config not provided; simctl supplies this when compiling the simnet test harness")
	}

	rc, err := sim.LoadRunConfig(*configFile)
	if err != nil {
		t.Fatalf("failed to load config: %v", err)
	}

	os.Setenv("LOG_LEVEL", rc.Simulation.LogLevel)

	scenario, err := rc.NewScenario("simnet", nil)
	if err != nil {
		t.Fatalf("failed to create simnet scenario: %v", err)
	}
	defer scenario.Close()

	ctx, cancel := context.WithTimeout(context.Background(), rc.Workload.StopTime())
	defer cancel()

	if _, err := sim.RunSimnetScenario(ctx, scenario, rc.Workload.PublishWait()); err != nil {
		t.Fatalf("simnet scenario failed: %v", err)
	}
}
