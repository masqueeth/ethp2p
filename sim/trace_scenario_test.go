package sim

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethp2p/ethp2p/broadcast/rs"
	"github.com/stretchr/testify/require"
)

// TestTraceScenario runs a small 6-node RS simulation with tracing enabled
// and writes the .bctrace output to $TMPDIR/test.bctrace.
func TestTraceScenario(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		topo := Topology{
			Nodes: []NodeSpec{
				{Num: 0, UploadBWMbps: 50, DownloadBWMbps: 50},
				{Num: 1, UploadBWMbps: 50, DownloadBWMbps: 50},
				{Num: 2, UploadBWMbps: 50, DownloadBWMbps: 50},
				{Num: 3, UploadBWMbps: 50, DownloadBWMbps: 50},
				{Num: 4, UploadBWMbps: 50, DownloadBWMbps: 50},
				{Num: 5, UploadBWMbps: 50, DownloadBWMbps: 50},
			},
			Edges: []EdgeSpec{
				{Source: 0, Target: 1, LatencyMs: 50},
				{Source: 0, Target: 4, LatencyMs: 50},
				{Source: 1, Target: 2, LatencyMs: 50},
				{Source: 1, Target: 4, LatencyMs: 50},
				{Source: 2, Target: 1, LatencyMs: 50},
				{Source: 2, Target: 3, LatencyMs: 50},
				{Source: 3, Target: 2, LatencyMs: 50},
				{Source: 3, Target: 4, LatencyMs: 50},
				{Source: 4, Target: 1, LatencyMs: 50},
				{Source: 4, Target: 0, LatencyMs: 50},
				{Source: 4, Target: 5, LatencyMs: 50},
				{Source: 5, Target: 4, LatencyMs: 50},
			},
		}

		nodes := make([]string, len(topo.Nodes))
		for i, ns := range topo.Nodes {
			nodes[i] = fmt.Sprintf("n%d", ns.Num)
		}
		cfgJSON, _ := json.Marshal(map[string]any{
			"strategy": "rs", "dataShards": 16, "parityShards": 16,
		})

		var buf bytes.Buffer
		tw, err := NewTraceWriter(&buf, time.Now(), nodes, topo, cfgJSON)
		require.NoError(t, err)

		drv := &SimnetDriver{
			Strategy: ECStrategy(rs.NewScheme(rs.Config{
				DataShards:   16,
				ParityShards: 16,
			})),
			Topology:    topo,
			TraceWriter: tw,
		}

		s := &Scenario{
			NumMessages: 1,
			MessageSize: 10 * 1024,
			Driver:      drv,
		}
		defer s.Close()

		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
		defer cancel()

		stats, err := RunSimnetScenario(ctx, s, 5*time.Second)
		require.NoError(t, err)
		require.Len(t, stats.ReceivedMessages, len(topo.Nodes)-1)

		require.NoError(t, tw.Close())

		outPath := os.TempDir() + "/test.bctrace"
		require.NoError(t, os.WriteFile(outPath, buf.Bytes(), 0644))
		t.Logf("trace written to %s (%d bytes)", outPath, buf.Len())
	})
}

func TestTraceScenario_RelayModelWritesExplicitRoleMarkers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tracePath := t.TempDir() + "/relay-model.bctrace"
		scenario := newRelayModelScenarioForTest(t, StrategyNameOHTTPRelayModel, tracePath)
		defer scenario.Close()

		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()

		_, err := RunSimnetScenario(ctx, scenario, 5*time.Millisecond)
		require.NoError(t, err)
		require.NoError(t, scenario.Driver.(*SimnetDriver).TraceWriter.Close())

		roleBoundaries := readRelayMarkerRoleBoundaries(t, tracePath)
		require.Contains(t, roleBoundaries, "source:source_emit")
		require.Contains(t, roleBoundaries, "hop1:hop1_ingress")
		require.Contains(t, roleBoundaries, "hop2:hop2_ingress")
		require.Contains(t, roleBoundaries, "beacon2_boundary:beacon2_boundary_accept")
		require.Contains(t, roleBoundaries, "observer:observer_first_seen")
	})
}

func TestTraceScenario_RelayModelDoesNotWriteTraceMarkersWhenMarkerDeliveryFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tracePath := t.TempDir() + "/relay-model-blocked-marker.bctrace"
		scenario := newRelayModelScenarioForTest(t, StrategyNameOHTTPRelayModel, tracePath)

		published := make(chan NodeEvent, 1)
		blockedMarkers := make(chan RelayMarkerEvent)
		scenario.PushEventsTo(published, nil, nil)
		scenario.PushRelayMarkersTo(blockedMarkers)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		collector := scenario.NewStatsCollector()
		statsCh := make(chan ScenarioStats, 1)
		go func() {
			statsCh <- collector.Run(ctx)
		}()

		node, err := scenario.NewNode(ctx, *scenario.RelayModel.Roles.Source)
		require.NoError(t, err)
		defer node.Close()

		done := make(chan struct{}, 1)
		go func() {
			scenario.RunNode(ctx, node, nil, 5*time.Millisecond)
			done <- struct{}{}
		}()

		<-published
		scenario.Close()
		cancel()
		<-done

		stats := <-statsCh
		require.Empty(t, stats.RelayMarkers, "failed relay-marker delivery should not surface partial marker stats")

		roleBoundaries := readRelayMarkerRoleBoundaries(t, tracePath)
		require.Empty(t, roleBoundaries, "trace should only contain relay markers that were actually delivered")
	})
}

func readRelayMarkerRoleBoundaries(t *testing.T, tracePath string) []string {
	t.Helper()

	data, err := os.ReadFile(tracePath)
	require.NoError(t, err)

	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	require.GreaterOrEqual(t, len(lines), 2, "expected at least header and footer")

	var roleBoundaries []string
	for _, line := range lines[1 : len(lines)-1] {
		var ev []any
		require.NoError(t, json.Unmarshal([]byte(line), &ev))
		if len(ev) < 6 {
			continue
		}
		if code, _ := ev[2].(string); code != "rm" {
			continue
		}
		role, _ := ev[4].(string)
		boundary, _ := ev[5].(string)
		roleBoundaries = append(roleBoundaries, role+":"+boundary)
	}

	return roleBoundaries
}
