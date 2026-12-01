package satellite

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestCompressedCheckpointRoundTrip(t *testing.T) {
	engine := New()
	engine.state.Offset = 42
	engine.state.HasOffset = true
	for i := range 4096 {
		key := string(rune(0x1000 + i))
		engine.state.Tombstones[key] = true
	}
	plain, err := engine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	packed, err := engine.compressedSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if len(packed) >= len(plain) {
		t.Fatalf("compressed size %d >= plain size %d", len(packed), len(plain))
	}
	for _, payload := range [][]byte{plain, packed} {
		restored, err := Restore(payload)
		if err != nil {
			t.Fatal(err)
		}
		result, err := restored.Snapshot()
		if err != nil || !bytes.Equal(result, plain) {
			t.Fatalf("restored state differs: %v", err)
		}
	}
	var envelope checkpointEnvelope
	if err := json.Unmarshal(packed, &envelope); err != nil {
		t.Fatal(err)
	}
	envelope.Offset++
	mismatch, err := json.Marshal(envelope)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Restore(mismatch); err == nil {
		t.Fatal("accepted mismatched checkpoint header")
	}
}
