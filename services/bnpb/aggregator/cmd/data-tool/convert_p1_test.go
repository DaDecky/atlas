package main

import (
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"

	"atlas/services/bnpb/aggregator/internal/aggregator"
)

func TestSeismicConversionPreservesIdentityAndChecksChecksum(t *testing.T) {
	const record = `{"event_id":"p1-test","occurred_at":"2026-11-20T00:00:00Z","magnitude":5.6,"depth_km":12,"epicenter_lat":-6,"epicenter_lon":110,"region_name":"Jawa","potential_tsunami":false}`
	checksum := fmt.Sprintf("%x", sha256.Sum256([]byte("p1-test")))

	events, err := readSeismic(strings.NewReader(record), 1, checksum)
	if err != nil {
		t.Fatal(err)
	}
	event := events[0]
	if event.SourceRefID != "p1-test" || event.HazardID != aggregator.CanonicalHazardID(aggregator.SourceBMKG, "p1-test") {
		t.Fatalf("incorrect canonical identity: %+v", event)
	}
	if _, err = readSeismic(strings.NewReader(record), 1, "bad"); err == nil {
		t.Fatal("expected checksum mismatch")
	}
	if _, err = readSeismic(strings.NewReader(record+"\n"+record), 2, checksum); err == nil {
		t.Fatal("expected duplicate event ID to be rejected")
	}
}
