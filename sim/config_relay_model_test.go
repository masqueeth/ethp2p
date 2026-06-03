package sim

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func writeTopologyJSON(t *testing.T, dir string, nodeIDs []int) string {
	t.Helper()
	topologyPath := filepath.Join(dir, "topology.json")
	nodes := ""
	for i, nodeID := range nodeIDs {
		if i > 0 {
			nodes += ",\n"
		}
		nodes += fmt.Sprintf(`    {"num": %d, "upload_bw_mbps": 100, "download_bw_mbps": 100}`, nodeID)
	}
	content := fmt.Sprintf(`{
  "nodes": [
%s
  ],
  "edges": []
}
`, nodes)
	require.NoError(t, os.WriteFile(topologyPath, []byte(content), 0o644))
	return topologyPath
}

func writeRelayModelRunConfigWithTopology(t *testing.T, strategyName string, relayModel string, nodeIDs []int) string {
	t.Helper()
	tempDir := t.TempDir()
	topologyPath := writeTopologyJSON(t, tempDir, nodeIDs)
	configPath := filepath.Join(tempDir, "run.yaml")
	content := fmt.Sprintf(`simulation:
  driver: simnet
  log_level: info

strategy:
  name: %s

workload:
  num_messages: 1
  message_size: 100000
  publish_wait_seconds: 5.0
  stop_time_minutes: 30.0

topology:
  file: %s
%s`, strategyName, topologyPath, relayModel)
	require.NoError(t, os.WriteFile(configPath, []byte(content), 0o644))
	return configPath
}

func writeRelayModelRunConfig(t *testing.T, strategyName string, relayModel string) string {
	t.Helper()
	return writeRelayModelRunConfigWithTopology(t, strategyName, relayModel, []int{0, 1, 2, 3, 4})
}

func TestLoadRunConfigAcceptsRelayModelStrategies(t *testing.T) {
	strategies := []string{"direct", "ohttp-relay-model", "masque-relay-model"}
	for _, strategyName := range strategies {
		t.Run(strategyName, func(t *testing.T) {
			configPath := writeRelayModelRunConfig(t, strategyName, `
relay_model:
  path_class: A
  roles:
    source: 0
    hop1: 1
    hop2: 2
    beacon2_boundary: 3
    observer:
      - 4
`)

			rc, err := LoadRunConfig(configPath)
			require.NoError(t, err)
			require.Equal(t, strategyName, rc.Strategy.Name)
			require.NotNil(t, rc.RelayModel)
			require.Equal(t, "A", rc.RelayModel.PathClass)
			require.Equal(t, 0, *rc.RelayModel.Roles.Source)
			require.Equal(t, 1, *rc.RelayModel.Roles.Hop1)
			require.Equal(t, 2, *rc.RelayModel.Roles.Hop2)
			require.Equal(t, 3, *rc.RelayModel.Roles.Beacon2Boundary)
			require.Equal(t, []int{4}, rc.RelayModel.Roles.Observer)
		})
	}
}

func TestLoadRunConfigAcceptsRelayModelReferenceArtifact(t *testing.T) {
	referenceDir := filepath.Join(t.TempDir(), "reference")
	require.NoError(t, os.Mkdir(referenceDir, 0o755))

	configPath := writeRelayModelRunConfig(t, "direct", fmt.Sprintf(`
relay_model:
  path_class: A
  roles:
    source: 0
    hop1: 1
    hop2: 2
    beacon2_boundary: 3
    observer:
      - 4
  reference_artifact:
    kind: synthesized
    path: %s
`, referenceDir))

	rc, err := LoadRunConfig(configPath)
	require.NoError(t, err)
	require.NotNil(t, rc.RelayModel)
	require.NotNil(t, rc.RelayModel.ReferenceArtifact)
	require.Equal(t, "synthesized", rc.RelayModel.ReferenceArtifact.Kind)
	require.Equal(t, referenceDir, rc.RelayModel.ReferenceArtifact.Path)
}

func TestLoadRunConfigResolvesRelativeReferenceArtifactPathAgainstConfigDir(t *testing.T) {
	configDir := t.TempDir()
	referenceDir := filepath.Join(configDir, "reference")
	require.NoError(t, os.Mkdir(referenceDir, 0o755))
	topologyPath := writeTopologyJSON(t, configDir, []int{0, 1, 2, 3, 4})

	configPath := filepath.Join(configDir, "run.yaml")
	content := fmt.Sprintf(`simulation:
  driver: simnet
  log_level: info

strategy:
  name: direct

workload:
  num_messages: 1
  message_size: 100000
  publish_wait_seconds: 5.0
  stop_time_minutes: 30.0

topology:
  file: %s

relay_model:
  path_class: A
  roles:
    source: 0
    hop1: 1
    hop2: 2
    beacon2_boundary: 3
    observer:
      - 4
  reference_artifact:
    kind: synthesized
    path: reference
`, topologyPath)
	require.NoError(t, os.WriteFile(configPath, []byte(content), 0o644))

	rc, err := LoadRunConfig(configPath)
	require.NoError(t, err)
	require.NotNil(t, rc.RelayModel)
	require.NotNil(t, rc.RelayModel.ReferenceArtifact)
	require.Equal(t, referenceDir, rc.RelayModel.ReferenceArtifact.Path)
}

func TestLoadRunConfigResolvesRelativeTopologyFileAgainstConfigDir(t *testing.T) {
	configDir := t.TempDir()
	writeTopologyJSON(t, configDir, []int{0, 2, 4, 6, 8})

	configPath := filepath.Join(configDir, "run.yaml")
	content := `simulation:
  driver: simnet
  log_level: info

strategy:
  name: direct

workload:
  num_messages: 1
  message_size: 100000
  publish_wait_seconds: 5.0
  stop_time_minutes: 30.0

topology:
  file: topology.json

relay_model:
  path_class: A
  roles:
    source: 0
    hop1: 2
    hop2: 4
    beacon2_boundary: 6
    observer:
      - 8
`
	require.NoError(t, os.WriteFile(configPath, []byte(content), 0o644))

	rc, err := LoadRunConfig(configPath)
	require.NoError(t, err)
	require.Equal(t, filepath.Join(configDir, "topology.json"), rc.Topology.File)
}

func TestLoadRunConfigRejectsMissingTopologyFileForRelayModel(t *testing.T) {
	configDir := t.TempDir()
	configPath := filepath.Join(configDir, "run.yaml")
	content := `simulation:
  driver: simnet
  log_level: info

strategy:
  name: direct

workload:
  num_messages: 1
  message_size: 100000
  publish_wait_seconds: 5.0
  stop_time_minutes: 30.0

topology:
  file: missing-topology.json

relay_model:
  path_class: A
  roles:
    source: 0
    hop1: 1
    hop2: 2
    beacon2_boundary: 3
    observer:
      - 4
`
	require.NoError(t, os.WriteFile(configPath, []byte(content), 0o644))

	_, err := LoadRunConfig(configPath)
	require.Error(t, err)
	require.ErrorContains(t, err, "read topology file")
	require.ErrorContains(t, err, filepath.Join(configDir, "missing-topology.json"))
}

func TestLoadRunConfigRejectsUnknownRelayModelStrategy(t *testing.T) {
	configPath := writeRelayModelRunConfig(t, "unknown-relay-model", `
relay_model:
  path_class: A
  roles:
    source: 0
    hop1: 1
    hop2: 2
    beacon2_boundary: 3
    observer:
      - 4
`)

	_, err := LoadRunConfig(configPath)
	require.Error(t, err)
	require.ErrorContains(t, err, "unknown strategy")
}

func TestLoadRunConfigRejectsRelayStrategyWithoutRelayModel(t *testing.T) {
	configPath := writeRelayModelRunConfig(t, "direct", "")

	_, err := LoadRunConfig(configPath)
	require.Error(t, err)
	require.ErrorContains(t, err, "relay_model")
}

func TestLoadRunConfigRejectsMissingRequiredRelayRole(t *testing.T) {
	configPath := writeRelayModelRunConfig(t, "ohttp-relay-model", `
relay_model:
  path_class: A
  roles:
    source: 0
    hop1: 1
    beacon2_boundary: 3
    observer:
      - 4
`)

	_, err := LoadRunConfig(configPath)
	require.Error(t, err)
	require.ErrorContains(t, err, "hop2")
}

func TestLoadRunConfigRejectsDuplicateSingletonRelayRoles(t *testing.T) {
	configPath := writeRelayModelRunConfig(t, "masque-relay-model", `
relay_model:
  path_class: B
  roles:
    source: 0
    hop1: 0
    hop2: 2
    beacon2_boundary: 3
    observer:
      - 4
`)

	_, err := LoadRunConfig(configPath)
	require.Error(t, err)
	require.ErrorContains(t, err, "must map to distinct nodes")
}

func TestLoadRunConfigRejectsInvalidPathClass(t *testing.T) {
	configPath := writeRelayModelRunConfig(t, "direct", `
relay_model:
  path_class: Z
  roles:
    source: 0
    hop1: 1
    hop2: 2
    beacon2_boundary: 3
    observer:
      - 4
`)

	_, err := LoadRunConfig(configPath)
	require.Error(t, err)
	require.ErrorContains(t, err, "path_class")
}

func TestLoadRunConfigRejectsUnknownTopologyNodeInRelayRoles(t *testing.T) {
	configPath := writeRelayModelRunConfigWithTopology(t, "direct", `
relay_model:
  path_class: A
  roles:
    source: 0
    hop1: 2
    hop2: 4
    beacon2_boundary: 6
    observer:
      - 1
`, []int{0, 2, 4, 6, 8})

	_, err := LoadRunConfig(configPath)
	require.Error(t, err)
	require.ErrorContains(t, err, "observer[0]")
	require.ErrorContains(t, err, "unknown topology node 1")
}

func TestLoadRunConfigRejectsMissingReferenceArtifactPath(t *testing.T) {
	missingPath := filepath.Join(t.TempDir(), "missing-reference")
	configPath := writeRelayModelRunConfig(t, "direct", fmt.Sprintf(`
relay_model:
  path_class: A
  roles:
    source: 0
    hop1: 1
    hop2: 2
    beacon2_boundary: 3
    observer:
      - 4
  reference_artifact:
    kind: synthesized
    path: %s
`, missingPath))

	_, err := LoadRunConfig(configPath)
	require.Error(t, err)
	require.ErrorContains(t, err, "reference_artifact.path")
	require.ErrorContains(t, err, "does not exist")
}

func TestLoadRunConfigKeepsLegacyStrategiesValid(t *testing.T) {
	strategies := []string{"RS", "RS-ChunkLen", "gossipsub"}
	for _, strategyName := range strategies {
		t.Run(strategyName, func(t *testing.T) {
			configPath := writeRelayModelRunConfig(t, strategyName, "")
			rc, err := LoadRunConfig(configPath)
			require.NoError(t, err)
			require.Equal(t, strategyName, rc.Strategy.Name)
		})
	}
}

func TestBuildTraceHeaderOptions_OmitsRelayMetadataForNonRelayStrategies(t *testing.T) {
	rc := &RunConfig{
		Strategy: StrategyConfig{Name: StrategyNameGossipsub},
		RelayModel: &RelayModelConfig{
			PathClass: PathClassA,
			Roles: RelayRoleBindings{
				Source:          intPtr(0),
				Hop1:            intPtr(1),
				Hop2:            intPtr(2),
				Beacon2Boundary: intPtr(3),
				Observer:        []int{4},
			},
		},
	}
	topo := Topology{Nodes: relayModelNodesForTest()}

	opts, err := rc.BuildTraceHeaderOptions(topo)
	require.NoError(t, err)
	require.Equal(t, StrategyNameGossipsub, opts.Strategy)
	require.Equal(t, "gossipsub", opts.DecoderName)
	require.Len(t, opts.PeerIDs, len(topo.Nodes))
	require.Empty(t, opts.PathClass, "non-relay strategies should not advertise relay path metadata in trace headers")
	require.Nil(t, opts.RelayRoles, "non-relay strategies should not advertise relay role bindings in trace headers")
}
