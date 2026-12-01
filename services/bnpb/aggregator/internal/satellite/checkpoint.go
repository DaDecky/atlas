package satellite

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
)

type checkpointEnvelope struct {
	Version   int    `json:"version"`
	HasOffset bool   `json:"has_offset"`
	Offset    int64  `json:"offset"`
	Gzip      string `json:"gzip_checkpoint"`
}

// compressedSnapshot writes state directly into gzip and base64. The uncompressed
// snapshot never needs to exist as a single byte slice in the ingest process.
func (e *Engine) compressedSnapshot() ([]byte, error) {
	var out bytes.Buffer
	fmt.Fprintf(&out, `{"version":%d,"has_offset":%t,"offset":%d,"gzip_checkpoint":"`,
		e.state.Version, e.state.HasOffset, e.state.Offset)
	b64 := base64.NewEncoder(base64.StdEncoding, &out)
	compressed, err := gzip.NewWriterLevel(b64, gzip.BestSpeed)
	if err != nil {
		return nil, err
	}
	writeErr := jsonv2.MarshalWrite(compressed, e.state, json.DefaultOptionsV1())
	if err := errors.Join(writeErr, compressed.Close(), b64.Close()); err != nil {
		return nil, err
	}
	out.WriteString(`"}`)
	return out.Bytes(), nil
}

func decodeCheckpoint(raw []byte, state *State) error {
	var envelope checkpointEnvelope
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return err
	}
	if envelope.Gzip == "" {
		return jsonv2.Unmarshal(raw, state, json.DefaultOptionsV1())
	}
	reader, err := gzip.NewReader(base64.NewDecoder(base64.StdEncoding, bytes.NewBufferString(envelope.Gzip)))
	if err != nil {
		return err
	}
	defer reader.Close()
	if err := jsonv2.UnmarshalRead(reader, state, json.DefaultOptionsV1()); err != nil {
		return err
	}
	if envelope.Version != state.Version || envelope.Offset != state.Offset || envelope.HasOffset != state.HasOffset {
		return errors.New("compressed checkpoint header and state disagree")
	}
	return nil
}
