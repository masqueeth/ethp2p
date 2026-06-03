package eipbatch

import "fmt"

const (
	SelectorSingleAttestation byte = 0x00
	SelectorBatchAttestation  byte = 0x01
)

type WireAttestation struct {
	Selector byte
	Payload  []byte
}

func NewSingleWire(payload []byte) WireAttestation {
	return WireAttestation{Selector: SelectorSingleAttestation, Payload: cloneBytes(payload)}
}

func NewBatchWire(payload []byte) WireAttestation {
	return WireAttestation{Selector: SelectorBatchAttestation, Payload: cloneBytes(payload)}
}

func (w WireAttestation) MarshalSSZ() ([]byte, error) {
	return w.MarshalSSZTo(make([]byte, 0, w.SizeSSZ()))
}

func (w WireAttestation) MarshalSSZTo(dst []byte) ([]byte, error) {
	if !knownSelector(w.Selector) {
		return nil, fmt.Errorf("unknown wire attestation selector %#x", w.Selector)
	}
	if len(w.Payload) == 0 {
		return nil, fmt.Errorf("wire attestation payload is required")
	}
	dst = append(dst, w.Selector)
	dst = append(dst, w.Payload...)
	return dst, nil
}

func (w WireAttestation) SizeSSZ() int {
	return 1 + len(w.Payload)
}

func UnmarshalWireAttestation(data []byte) (WireAttestation, error) {
	if len(data) == 0 {
		return WireAttestation{}, fmt.Errorf("wire attestation input is required")
	}
	if len(data) == 1 {
		return WireAttestation{}, fmt.Errorf("wire attestation payload is required")
	}
	selector := data[0]
	if !knownSelector(selector) {
		return WireAttestation{}, fmt.Errorf("unknown wire attestation selector %#x", selector)
	}
	return WireAttestation{Selector: selector, Payload: cloneBytes(data[1:])}, nil
}

func knownSelector(selector byte) bool {
	return selector == SelectorSingleAttestation || selector == SelectorBatchAttestation
}

func cloneBytes(payload []byte) []byte {
	if payload == nil {
		return nil
	}
	return append([]byte(nil), payload...)
}
