package sim

import (
	"fmt"
	"os"
	"path/filepath"
)

// NodeSpec describes a node in the simulation topology.
type NodeSpec struct {
	Num            int `json:"num" yaml:"num"`
	UploadBWMbps   int `json:"upload_bw_mbps" yaml:"upload_bw_mbps"`
	DownloadBWMbps int `json:"download_bw_mbps" yaml:"download_bw_mbps"`
}

// EdgeSpec describes a directed edge in the topology.
type EdgeSpec struct {
	Source    int `json:"source" yaml:"source"`
	Target    int `json:"target" yaml:"target"`
	LatencyMs int `json:"latency_ms" yaml:"latency_ms"`
}

// Topology describes the network topology for simulation.
type Topology struct {
	Nodes []NodeSpec `json:"nodes" yaml:"nodes"`
	Edges []EdgeSpec `json:"edges" yaml:"edges"`
}

const (
	PathClassA = "A"
	PathClassB = "B"
	PathClassC = "C"

	ReferenceArtifactKindSynthesized = "synthesized"
	ReferenceArtifactKindMeasured    = "measured"
)

// RelayModelConfig carries role-aware metadata for relay-model runs.
type RelayModelConfig struct {
	PathClass         string                   `json:"path_class" yaml:"path_class"`
	Roles             RelayRoleBindings        `json:"roles" yaml:"roles"`
	ReferenceArtifact *ReferenceArtifactConfig `json:"reference_artifact,omitempty" yaml:"reference_artifact,omitempty"`
}

// ReferenceArtifactConfig describes an optional pinned comparison input for later relay-model work.
type ReferenceArtifactConfig struct {
	Kind string `json:"kind" yaml:"kind"`
	Path string `json:"path" yaml:"path"`
}

// RelayRoleBindings maps the required relay roles onto topology node IDs.
type RelayRoleBindings struct {
	Source          *int  `json:"source,omitempty" yaml:"source,omitempty"`
	Hop1            *int  `json:"hop1,omitempty" yaml:"hop1,omitempty"`
	Hop2            *int  `json:"hop2,omitempty" yaml:"hop2,omitempty"`
	Beacon2Boundary *int  `json:"beacon2_boundary,omitempty" yaml:"beacon2_boundary,omitempty"`
	Observer        []int `json:"observer,omitempty" yaml:"observer,omitempty"`
}

func (c RelayModelConfig) Validate() error {
	switch c.PathClass {
	case PathClassA, PathClassB, PathClassC:
		// valid
	default:
		return fmt.Errorf("relay_model.path_class must be one of %q, %q, or %q", PathClassA, PathClassB, PathClassC)
	}
	if err := c.Roles.Validate(); err != nil {
		return err
	}
	if c.ReferenceArtifact != nil {
		if err := c.ReferenceArtifact.Validate(); err != nil {
			return err
		}
	}
	return nil
}

func (c *ReferenceArtifactConfig) ResolveRelativePath(baseDir string) {
	if c == nil || c.Path == "" || filepath.IsAbs(c.Path) {
		return
	}
	c.Path = filepath.Join(baseDir, c.Path)
}

func (c ReferenceArtifactConfig) Validate() error {
	switch c.Kind {
	case ReferenceArtifactKindSynthesized, ReferenceArtifactKindMeasured:
		// valid
	case "":
		return fmt.Errorf("relay_model.reference_artifact.kind is required")
	default:
		return fmt.Errorf(
			"relay_model.reference_artifact.kind must be one of %q or %q",
			ReferenceArtifactKindSynthesized,
			ReferenceArtifactKindMeasured,
		)
	}
	if c.Path == "" {
		return fmt.Errorf("relay_model.reference_artifact.path is required")
	}
	if _, err := os.Stat(c.Path); err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("relay_model.reference_artifact.path does not exist: %s", c.Path)
		}
		return fmt.Errorf("relay_model.reference_artifact.path stat failed: %w", err)
	}
	return nil
}

func (r RelayRoleBindings) Validate() error {
	required := []struct {
		name  string
		value *int
	}{
		{name: "source", value: r.Source},
		{name: "hop1", value: r.Hop1},
		{name: "hop2", value: r.Hop2},
		{name: "beacon2_boundary", value: r.Beacon2Boundary},
	}

	assigned := make(map[int]string, len(required)+len(r.Observer))
	for _, role := range required {
		if role.value == nil {
			return fmt.Errorf("relay_model.roles.%s is required", role.name)
		}
		if prev, ok := assigned[*role.value]; ok {
			return fmt.Errorf("relay_model.roles must map to distinct nodes: %s and %s both use node %d", prev, role.name, *role.value)
		}
		assigned[*role.value] = role.name
	}

	if len(r.Observer) == 0 {
		return fmt.Errorf("relay_model.roles.observer is required")
	}
	for i, nodeID := range r.Observer {
		roleName := fmt.Sprintf("observer[%d]", i)
		if prev, ok := assigned[nodeID]; ok {
			return fmt.Errorf("relay_model.roles must map to distinct nodes: %s and %s both use node %d", prev, roleName, nodeID)
		}
		assigned[nodeID] = roleName
	}

	return nil
}

func (c RelayModelConfig) ValidateAgainstTopology(t Topology) error {
	return c.Roles.ValidateAgainstNodeSet(t.NodeIDs())
}

func (r RelayRoleBindings) ValidateAgainstNodeSet(validNodeIDs map[int]struct{}) error {
	required := []struct {
		name  string
		value *int
	}{
		{name: "source", value: r.Source},
		{name: "hop1", value: r.Hop1},
		{name: "hop2", value: r.Hop2},
		{name: "beacon2_boundary", value: r.Beacon2Boundary},
	}

	for _, role := range required {
		if role.value == nil {
			continue
		}
		if _, ok := validNodeIDs[*role.value]; !ok {
			return fmt.Errorf("relay_model.roles.%s references unknown topology node %d", role.name, *role.value)
		}
	}
	for i, nodeID := range r.Observer {
		if _, ok := validNodeIDs[nodeID]; !ok {
			return fmt.Errorf("relay_model.roles.observer[%d] references unknown topology node %d", i, nodeID)
		}
	}
	return nil
}

func (t Topology) NodeIDs() map[int]struct{} {
	ids := make(map[int]struct{}, len(t.Nodes))
	for _, node := range t.Nodes {
		ids[node.Num] = struct{}{}
	}
	return ids
}

// EdgesMap returns a map from node number to its outgoing peer node numbers.
func (t Topology) EdgesMap() map[int][]int {
	peers := make(map[int][]int)
	for _, e := range t.Edges {
		peers[e.Source] = append(peers[e.Source], e.Target)
	}
	return peers
}
