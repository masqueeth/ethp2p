package sim

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/broadcast/rs"
	"github.com/stretchr/testify/require"
)

func TestNetwork(t *testing.T) {
	tests := []Topology{
		{
			Nodes: []NodeSpec{
				{Num: 0, UploadBWMbps: 50, DownloadBWMbps: 50},
				{Num: 1, UploadBWMbps: 50, DownloadBWMbps: 50},
			},
			Edges: []EdgeSpec{
				{Source: 0, Target: 1, LatencyMs: 50},
			},
		},
		{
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
		},
	}
	for i, tt := range tests {
		nets := []struct {
			Name     string
			Scenario *Scenario
		}{
			{
				Name: "RS",
				Scenario: &Scenario{
					NumMessages: 1,
					MessageSize: 10 * 1024,
					Driver: &SimnetDriver{
						Strategy: ECStrategy(rs.NewScheme(rs.Config{
							DataShards:   16,
							ParityShards: 16,
						})),
						Topology: tt,
					},
				},
			},
			{
				Name: "RS-ChunkLen",
				Scenario: &Scenario{
					NumMessages: 10,
					MessageSize: 10 * 1024,
					Driver: &SimnetDriver{
						Strategy: ECStrategy(rs.NewScheme(rs.Config{
							ChunkLen: 16 << 10,
						})),
						Topology: tt,
					},
				},
			},
			{
				Name: "RS-ChunkLen-2",
				Scenario: &Scenario{
					NumMessages: 10,
					MessageSize: 10 * 1024,
					Driver: &SimnetDriver{
						Strategy: ECStrategy(rs.NewScheme(rs.Config{
							ChunkLen: 16 << 10,
						})),
						Topology: tt,
					},
				},
			},
			{
				Name: "Gossipsub",
				Scenario: &Scenario{
					NumMessages: 30,
					MessageSize: 10 * 1024,
					Driver: &SimnetDriver{
						Strategy: GossipsubStrategy(),
						Topology: tt,
					},
				},
			},
		}
		for _, ns := range nets {
			t.Run(fmt.Sprintf("%s-%d", ns.Name, i), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					defer ns.Scenario.Close()
					ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
					defer cancel()
					stats, err := RunSimnetScenario(ctx, ns.Scenario, 5*time.Second)
					require.NoError(t, err)
					require.Len(t, stats.ReceivedMessages, len(tt.Nodes)-1)
					for nn, received := range stats.ReceivedMessages {
						require.Len(t, received, ns.Scenario.NumMessages)
						for mid, data := range received {
							require.Equal(t, stats.PublishedMessages[mid], data,
								"node %d received wrong data for message %s", nn, mid)
						}
					}
				})
			})
		}
	}
}

func TestRelayModelScenario_ExposesExplicitRelayMarkers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scenario := newRelayModelScenarioForTest(t, StrategyNameOHTTPRelayModel, "")
		defer scenario.Close()

		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()

		stats, err := RunSimnetScenario(ctx, scenario, 5*time.Millisecond)
		require.NoError(t, err)

		rv := reflect.ValueOf(stats)
		relayMarkers := rv.FieldByName("RelayMarkers")
		require.True(t, relayMarkers.IsValid(), "ScenarioStats should expose RelayMarkers")
		require.Equal(t, 1, relayMarkers.Len(), "expected one relay marker set for one message")

		iter := relayMarkers.MapRange()
		require.True(t, iter.Next(), "expected relay marker entry")
		marker := iter.Value()
		for _, fieldName := range []string{"SourceEmit", "Hop1Ingress", "Hop2Ingress", "Beacon2BoundaryAccept", "ObserverFirstSeen"} {
			field := marker.FieldByName(fieldName)
			require.True(t, field.IsValid(), "relay marker field %s should exist", fieldName)
			require.False(t, field.Interface().(time.Time).IsZero(), "relay marker field %s should be populated", fieldName)
		}

		require.Equal(t, 1, len(stats.ReceivedMessages), "only observer receipts should count as downstream receives")
		require.Contains(t, stats.ReceivedMessages, 4)
	})
}

func TestRelayModelScenario_OHTTPLatencyExceedsMASQUE(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ohttpScenario := newRelayModelScenarioForTest(t, StrategyNameOHTTPRelayModel, "")
		defer ohttpScenario.Close()
		masqueScenario := newRelayModelScenarioForTest(t, StrategyNameMASQUERelayModel, "")
		defer masqueScenario.Close()

		ohttpCtx, ohttpCancel := context.WithTimeout(t.Context(), time.Minute)
		defer ohttpCancel()
		ohttpStats, err := RunSimnetScenario(ohttpCtx, ohttpScenario, 5*time.Millisecond)
		require.NoError(t, err)

		masqueCtx, masqueCancel := context.WithTimeout(t.Context(), time.Minute)
		defer masqueCancel()
		masqueStats, err := RunSimnetScenario(masqueCtx, masqueScenario, 5*time.Millisecond)
		require.NoError(t, err)

		msgID := broadcast.MessageID("msg-0")
		ohttpLatency := ohttpStats.ReceivedLatency[4][msgID]
		masqueLatency := masqueStats.ReceivedLatency[4][msgID]
		require.Greater(t, ohttpLatency, masqueLatency, "OHTTP relay model should stay RTT-heavier than MASQUE on the same path")
	})
}

func TestRelayModelScenario_RoleOrderingMatchesRelayContract(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scenario := newRelayModelScenarioForTest(t, StrategyNameOHTTPRelayModel, "")
		defer scenario.Close()

		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()

		stats, err := RunSimnetScenario(ctx, scenario, 5*time.Millisecond)
		require.NoError(t, err)

		marker := stats.RelayMarkers[broadcast.MessageID("msg-0")]
		require.True(t, marker.SourceEmit.Before(marker.Hop1Ingress), "source should emit before hop1 ingress")
		require.True(t, marker.Hop1Ingress.Before(marker.Hop2Ingress), "hop1 ingress should precede hop2 ingress")
		require.True(t, marker.Hop2Ingress.Before(marker.Beacon2BoundaryAccept), "hop2 ingress should precede beacon2 boundary accept")
		require.True(t, marker.Beacon2BoundaryAccept.Before(marker.ObserverFirstSeen), "beacon2 boundary accept should precede observer receipt")
		require.Equal(t, marker.ObserverByNode[4], marker.ObserverFirstSeen)
	})
}

func TestRelayModelScenario_MultiObserverTracksEarliestAndPerNodeReceipts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		topo := Topology{
			Nodes: relayModelNodesForTestWithCount(6),
			Edges: []EdgeSpec{
				{Source: 0, Target: 1, LatencyMs: 10},
				{Source: 1, Target: 0, LatencyMs: 10},
				{Source: 1, Target: 2, LatencyMs: 20},
				{Source: 2, Target: 1, LatencyMs: 20},
				{Source: 2, Target: 3, LatencyMs: 5},
				{Source: 3, Target: 2, LatencyMs: 5},
				{Source: 3, Target: 4, LatencyMs: 15},
				{Source: 4, Target: 3, LatencyMs: 15},
				{Source: 3, Target: 5, LatencyMs: 8},
				{Source: 5, Target: 3, LatencyMs: 8},
			},
		}
		roles := RelayRoleBindings{
			Source:          intPtr(0),
			Hop1:            intPtr(1),
			Hop2:            intPtr(2),
			Beacon2Boundary: intPtr(3),
			Observer:        []int{4, 5},
		}
		scenario := newRelayModelScenarioForTestWithTopology(t, StrategyNameOHTTPRelayModel, topo, roles, "")
		defer scenario.Close()

		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()

		stats, err := RunSimnetScenario(ctx, scenario, 5*time.Millisecond)
		require.NoError(t, err)

		marker := stats.RelayMarkers[broadcast.MessageID("msg-0")]
		require.Len(t, marker.ObserverByNode, 2)
		require.Contains(t, marker.ObserverByNode, 4)
		require.Contains(t, marker.ObserverByNode, 5)
		require.True(t, marker.ObserverByNode[5].Before(marker.ObserverByNode[4]), "observer 5 should see the message first on the shorter downstream leg")
		require.Equal(t, marker.ObserverByNode[5], marker.ObserverFirstSeen, "ObserverFirstSeen should track the earliest observer receipt")
		require.Contains(t, stats.ReceivedMessages, 4)
		require.Contains(t, stats.ReceivedMessages, 5)
	})
}

func TestRelayModelScenario_DirectModeDoesNotRequireRelayPathMarkers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		topo := Topology{
			Nodes: relayModelNodesForTest(),
			Edges: []EdgeSpec{{Source: 0, Target: 4, LatencyMs: 12}},
		}
		scenario := newRelayModelScenarioForTestWithTopology(t, StrategyNameDirect, topo, relayRolesForTest(), "")
		defer scenario.Close()

		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()

		stats, err := RunSimnetScenario(ctx, scenario, 5*time.Millisecond)
		require.NoError(t, err)

		marker := stats.RelayMarkers[broadcast.MessageID("msg-0")]
		require.False(t, marker.Incomplete, "direct mode should remain complete without relay-boundary markers")
		require.Empty(t, marker.Missing)
		require.False(t, marker.SourceEmit.IsZero())
		require.False(t, marker.ObserverFirstSeen.IsZero())
		require.True(t, marker.Hop1Ingress.IsZero())
		require.True(t, marker.Hop2Ingress.IsZero())
		require.True(t, marker.Beacon2BoundaryAccept.IsZero())
	})
}

func TestRelayModelScenario_RelayPathFailureReturnsError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		topo := Topology{
			Nodes: relayModelNodesForTest(),
			Edges: []EdgeSpec{
				{Source: 0, Target: 1, LatencyMs: 10},
				{Source: 3, Target: 4, LatencyMs: 15},
			},
		}
		scenario := newRelayModelScenarioForTestWithTopology(t, StrategyNameOHTTPRelayModel, topo, relayRolesForTest(), "")
		defer scenario.Close()

		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()

		stats, err := RunSimnetScenario(ctx, scenario, 5*time.Millisecond)
		require.Error(t, err)
		require.ErrorContains(t, err, "no relay-model path between node 1 and node 2")
		require.Empty(t, stats.PublishedMessages, "invalid relay paths should fail before publish state is recorded")
		require.Empty(t, stats.PublishedAt, "invalid relay paths should fail before publish timestamps are recorded")
		require.Empty(t, stats.ReceivedMessages, "invalid relay paths should not record observer receipts")
		require.Empty(t, stats.ReceivedAt, "invalid relay paths should not record observer receipt timestamps")
		require.Empty(t, stats.ReceivedLatency, "invalid relay paths should not record observer latency")
		require.Empty(t, stats.RelayMarkers, "invalid relay paths should fail before any relay markers are recorded")
	})
}

func TestRelayModelStrategy_Beacon2BoundaryStopsAtBoundaryAcceptance(t *testing.T) {
	near := relayPathTimings{
		SourceToHop1:       10 * time.Millisecond,
		Hop1ToHop2:         20 * time.Millisecond,
		Hop2ToBoundary:     5 * time.Millisecond,
		BoundaryToObserver: 15 * time.Millisecond,
	}
	far := relayPathTimings{
		SourceToHop1:       30 * time.Millisecond,
		Hop1ToHop2:         60 * time.Millisecond,
		Hop2ToBoundary:     5 * time.Millisecond,
		BoundaryToObserver: 15 * time.Millisecond,
	}

	ohttpNear := ohttpRelayStrategy{}.Timeline(near)
	ohttpFar := ohttpRelayStrategy{}.Timeline(far)
	masqueNear := masqueRelayStrategy{}.Timeline(near)
	masqueFar := masqueRelayStrategy{}.Timeline(far)

	upstreamOneWayDelta := (far.SourceToHop1 - near.SourceToHop1) + (far.Hop1ToHop2 - near.Hop1ToHop2)
	// OHTTP uses RTT (2× one-way) per hop, so its delta scales by 2×.
	upstreamRTTDelta := 2 * upstreamOneWayDelta

	require.Equal(t, upstreamRTTDelta, ohttpFar.Hop2Ingress-ohttpNear.Hop2Ingress, "OHTTP hop2 ingress delta should scale with RTT (2× one-way)")
	require.Equal(t, upstreamOneWayDelta, masqueFar.Beacon2BoundaryAccept-masqueNear.Beacon2BoundaryAccept, "MASQUE boundary timing should remain one-way dominant")
	require.Equal(t, upstreamRTTDelta, ohttpFar.Beacon2BoundaryAccept-ohttpNear.Beacon2BoundaryAccept, "OHTTP boundary delta should scale with RTT (2× one-way)")
	require.Greater(t, ohttpNear.Beacon2BoundaryAccept, masqueNear.Beacon2BoundaryAccept, "OHTTP should still be heavier than MASQUE on the same path")
	require.Greater(t, ohttpFar.Beacon2BoundaryAccept, masqueFar.Beacon2BoundaryAccept, "OHTTP should remain heavier than MASQUE on longer paths too")
}

// TestDirectionalInvariant_OHTTPRTTvsMASQUEOneWay proves that OHTTP uses
// per-hop RTT (2× one-way) while MASQUE uses one-way, producing a ~2× ratio
// in relay cell overhead for the same topology.
// Ref: Issue #16, httpclient.go (Do blocks), masqueclient.go (WriteTo fire-and-forget).
func TestDirectionalInvariant_OHTTPRTTvsMASQUEOneWay(t *testing.T) {
	cases := []struct {
		name           string
		sourceToHop1   time.Duration
		hop1ToHop2     time.Duration
		hop2ToBoundary time.Duration
	}{
		{"ClassA", 2 * time.Millisecond, 2 * time.Millisecond, 1 * time.Millisecond},
		{"ClassB", 30 * time.Millisecond, 15 * time.Millisecond, 1 * time.Millisecond},
		{"ClassC", 120 * time.Millisecond, 60 * time.Millisecond, 1 * time.Millisecond},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := relayPathTimings{
				SourceToHop1:       tc.sourceToHop1,
				Hop1ToHop2:         tc.hop1ToHop2,
				Hop2ToBoundary:     tc.hop2ToBoundary,
				BoundaryToObserver: 50 * time.Millisecond,
			}
			ohttp := ohttpRelayStrategy{}.Timeline(path)
			masque := masqueRelayStrategy{}.Timeline(path)

			// OHTTP must always exceed MASQUE for the same path.
			require.Greater(t, ohttp.Beacon2BoundaryAccept, masque.Beacon2BoundaryAccept,
				"OHTTP relay cell must exceed MASQUE for same path (%s)", tc.name)

			// The ratio should be close to 2× (RTT vs one-way) for the
			// latency-dominated portion, minus the small fixed processing delta.
			ohttpRelay := ohttp.Beacon2BoundaryAccept
			masqueRelay := masque.Beacon2BoundaryAccept
			ratio := float64(ohttpRelay) / float64(masqueRelay)
			require.Greater(t, ratio, 1.5,
				"OHTTP/MASQUE ratio should be well above 1× (%s): got %.2f", tc.name, ratio)
		})
	}
}

func newRelayModelScenarioForTest(t *testing.T, strategyName string, traceFile string) *Scenario {
	t.Helper()
	return newRelayModelScenarioForTestWithTopology(t, strategyName, relayModelTopologyForTest(), relayRolesForTest(), traceFile)
}

func newRelayModelScenarioForTestWithTopology(t *testing.T, strategyName string, topo Topology, roles RelayRoleBindings, traceFile string) *Scenario {
	t.Helper()

	topologyPath := writeScenarioTopologyJSON(t, t.TempDir(), topo)
	rc := &RunConfig{
		Simulation: SimulationConfig{
			Driver:    "simnet",
			LogLevel:  "info",
			TraceFile: traceFile,
		},
		Strategy: StrategyConfig{Name: strategyName},
		Workload: WorkloadConfig{
			NumMessages:        1,
			MessageSize:        1024,
			PublishWaitSeconds: 0.005,
			StopTimeMinutes:    1,
		},
		Topology: TopologyConfig{File: topologyPath},
		RelayModel: &RelayModelConfig{
			PathClass: PathClassA,
			Roles:     roles,
		},
	}

	scenario, err := rc.NewScenario("simnet", nil)
	require.NoError(t, err)
	return scenario
}

func writeScenarioTopologyJSON(t *testing.T, dir string, topo Topology) string {
	t.Helper()
	topologyPath := filepath.Join(dir, "relay-topology.json")
	data, err := json.Marshal(topo)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(topologyPath, data, 0o644))
	return topologyPath
}

func relayModelTopologyForTest() Topology {
	return Topology{
		Nodes: relayModelNodesForTest(),
		Edges: []EdgeSpec{
			{Source: 0, Target: 1, LatencyMs: 10},
			{Source: 1, Target: 0, LatencyMs: 10},
			{Source: 1, Target: 2, LatencyMs: 20},
			{Source: 2, Target: 1, LatencyMs: 20},
			{Source: 2, Target: 3, LatencyMs: 5},
			{Source: 3, Target: 2, LatencyMs: 5},
			{Source: 3, Target: 4, LatencyMs: 15},
			{Source: 4, Target: 3, LatencyMs: 15},
		},
	}
}

func relayModelNodesForTest() []NodeSpec {
	return relayModelNodesForTestWithCount(5)
}

func relayModelNodesForTestWithCount(count int) []NodeSpec {
	nodes := make([]NodeSpec, 0, count)
	for i := range count {
		nodes = append(nodes, NodeSpec{Num: i, UploadBWMbps: 100, DownloadBWMbps: 100})
	}
	return nodes
}

func relayRolesForTest() RelayRoleBindings {
	return RelayRoleBindings{
		Source:          intPtr(0),
		Hop1:            intPtr(1),
		Hop2:            intPtr(2),
		Beacon2Boundary: intPtr(3),
		Observer:        []int{4},
	}
}

func intPtr(v int) *int {
	return &v
}
