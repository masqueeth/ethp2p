package eipbatch

import (
	"bytes"
	"testing"
)

func TestWireAttestationSingleRoundTrip(t *testing.T) {
	wire := NewSingleWire([]byte{0xaa, 0xbb})

	encoded, err := wire.MarshalSSZ()
	if err != nil {
		t.Fatalf("MarshalSSZ() error = %v", err)
	}
	wantEncoded := []byte{0x00, 0xaa, 0xbb}
	if !bytes.Equal(encoded, wantEncoded) {
		t.Fatalf("MarshalSSZ() = %x, want %x", encoded, wantEncoded)
	}

	decoded, err := UnmarshalWireAttestation(encoded)
	if err != nil {
		t.Fatalf("UnmarshalWireAttestation() error = %v", err)
	}
	if decoded.Selector != SelectorSingleAttestation {
		t.Fatalf("decoded selector = %#x, want %#x", decoded.Selector, SelectorSingleAttestation)
	}
	if !bytes.Equal(decoded.Payload, []byte{0xaa, 0xbb}) {
		t.Fatalf("decoded payload = %x, want aabb", decoded.Payload)
	}
}

func TestWireAttestationBatchRoundTrip(t *testing.T) {
	wire := NewBatchWire([]byte{0xcc, 0xdd})

	encoded, err := wire.MarshalSSZ()
	if err != nil {
		t.Fatalf("MarshalSSZ() error = %v", err)
	}
	wantEncoded := []byte{0x01, 0xcc, 0xdd}
	if !bytes.Equal(encoded, wantEncoded) {
		t.Fatalf("MarshalSSZ() = %x, want %x", encoded, wantEncoded)
	}

	decoded, err := UnmarshalWireAttestation(encoded)
	if err != nil {
		t.Fatalf("UnmarshalWireAttestation() error = %v", err)
	}
	if decoded.Selector != SelectorBatchAttestation {
		t.Fatalf("decoded selector = %#x, want %#x", decoded.Selector, SelectorBatchAttestation)
	}
	if !bytes.Equal(decoded.Payload, []byte{0xcc, 0xdd}) {
		t.Fatalf("decoded payload = %x, want ccdd", decoded.Payload)
	}
}

func TestWireAttestationClonesPayloads(t *testing.T) {
	payload := []byte{0xaa, 0xbb}
	wire := NewSingleWire(payload)
	payload[0] = 0xff
	if !bytes.Equal(wire.Payload, []byte{0xaa, 0xbb}) {
		t.Fatalf("constructor aliased payload: %x", wire.Payload)
	}

	encoded, err := wire.MarshalSSZ()
	if err != nil {
		t.Fatalf("MarshalSSZ() error = %v", err)
	}
	decoded, err := UnmarshalWireAttestation(encoded)
	if err != nil {
		t.Fatalf("UnmarshalWireAttestation() error = %v", err)
	}
	encoded[1] = 0xee
	if !bytes.Equal(decoded.Payload, []byte{0xaa, 0xbb}) {
		t.Fatalf("unmarshal aliased payload: %x", decoded.Payload)
	}
}

func TestWireAttestationMarshalRejectsInvalidInput(t *testing.T) {
	if _, err := (WireAttestation{Selector: 0x7f, Payload: []byte{0xaa}}).MarshalSSZ(); err == nil {
		t.Fatal("MarshalSSZ() accepted unknown selector")
	}
	if _, err := (WireAttestation{Selector: SelectorSingleAttestation}).MarshalSSZ(); err == nil {
		t.Fatal("MarshalSSZ() accepted empty payload")
	}
}

func TestWireAttestationRejectsUnknownSelector(t *testing.T) {
	_, err := UnmarshalWireAttestation([]byte{0x7f, 0xaa})
	if err == nil {
		t.Fatal("UnmarshalWireAttestation() accepted unknown selector")
	}
}

func TestWireAttestationRejectsEmptyInput(t *testing.T) {
	_, err := UnmarshalWireAttestation(nil)
	if err == nil {
		t.Fatal("UnmarshalWireAttestation() accepted empty input")
	}
}

func TestWireAttestationRejectsSelectorOnlyInput(t *testing.T) {
	_, err := UnmarshalWireAttestation([]byte{SelectorSingleAttestation})
	if err == nil {
		t.Fatal("UnmarshalWireAttestation() accepted selector-only input")
	}
}
