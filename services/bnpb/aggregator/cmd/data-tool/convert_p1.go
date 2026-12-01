package main

import (
	"bufio"
	"compress/gzip"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"time"

	"atlas/services/bnpb/aggregator/internal/aggregator"
)

const p1Records = 25001
const p1Checksum = "8600358903602dad850c6a5bd96b670336ad0d4ffd9a69932dea25c58b344f0f"

func convertP1(path string, output io.Writer) error {
	var input io.Reader = os.Stdin
	if path != "-" {
		file, err := os.Open(path)
		if err != nil {
			return err
		}
		defer file.Close()
		input = file
	}

	if strings.HasSuffix(path, ".gz") {
		gzipInput, err := gzip.NewReader(input)
		if err != nil {
			return err
		}
		defer gzipInput.Close()
		input = gzipInput
	}

	events, err := readSeismic(input, p1Records, p1Checksum)
	if err != nil {
		return err
	}

	encoder := json.NewEncoder(output)
	for _, event := range events {
		if err := encoder.Encode(event); err != nil {
			return err
		}
	}
	return nil
}

func readSeismic(input io.Reader, count int, checksum string) ([]aggregator.HazardEvent, error) {
	scanner := bufio.NewScanner(input)
	scanner.Buffer(make([]byte, 64<<10), 4<<20)
	events := make([]aggregator.HazardEvent, 0, count)
	ids := make([]string, 0, count)
	seen := make(map[string]bool, count)
	now := time.Now().UTC()

	for line := 1; scanner.Scan(); line++ {
		if strings.TrimSpace(scanner.Text()) == "" {
			continue
		}
		if len(events) == count {
			return nil, fmt.Errorf("dataset exceeds %d records", count)
		}
		var object aggregator.Object
		if err := json.Unmarshal(scanner.Bytes(), &object); err != nil {
			return nil, fmt.Errorf("line %d: %w", line, err)
		}
		event, err := aggregator.MapSeismic(object, nil, now)
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", line, err)
		}
		if seen[event.SourceRefID] {
			return nil, fmt.Errorf("duplicate event_id at line %d", line)
		}
		seen[event.SourceRefID] = true
		ids = append(ids, event.SourceRefID)
		events = append(events, event)
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}

	sort.Strings(ids)
	actual := fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(ids, "\n"))))
	if len(events) != count || actual != checksum {
		return nil, fmt.Errorf("dataset mismatch: records=%d sha256=%s", len(events), actual)
	}
	return events, nil
}
