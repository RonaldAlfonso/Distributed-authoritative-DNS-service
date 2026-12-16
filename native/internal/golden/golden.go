// Package golden reads the golden files of tests/golden, the language-neutral vectors that the Python and the Go service must both pass
// byte for byte (rule P10 of ADR 0002, tool T1). For tests only.
package golden

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

// Dir finds tests/golden by walking up from the working directory, which `go test` sets to the directory of the package.
func Dir() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		candidate := filepath.Join(dir, "tests", "golden")
		if info, err := os.Stat(filepath.Join(candidate, "vectors.json")); err == nil && !info.IsDir() {
			return candidate, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("tests/golden not found above the working directory")
		}
		dir = parent
	}
}

// Read returns the bytes of one file of tests/golden, for example "example.test.zone".
func Read(name string) ([]byte, error) {
	dir, err := Dir()
	if err != nil {
		return nil, err
	}
	return os.ReadFile(filepath.Join(dir, name))
}

func load(name string, into any) error {
	data, err := Read(name)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(data, into); err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	return nil
}

// Hex is a field of a golden file that holds bytes written in hexadecimal.
type Hex []byte

// UnmarshalJSON reads a hexadecimal string; null is nil (for example a query that gets no response).
func (h *Hex) UnmarshalJSON(data []byte) error {
	if string(data) == "null" {
		*h = nil
		return nil
	}
	var text string
	if err := json.Unmarshal(data, &text); err != nil {
		return err
	}
	b, err := hex.DecodeString(text)
	if err != nil {
		return err
	}
	*h = b
	return nil
}

// DNSVector is one entry of vectors.json: a query and the exact response of the server for the zone of the file. Response is nil
// when the server must not answer.
type DNSVector struct {
	ID          string          `json:"id"`
	Behavior    string          `json:"behavior"`
	Description string          `json:"description"`
	Transport   string          `json:"transport"`
	Query       Hex             `json:"query"`
	Response    Hex             `json:"response"`
	Expect      json.RawMessage `json:"expect"`
	Dig         json.RawMessage `json:"dig"`
}

type DNSVectors struct {
	Zone    string      `json:"zone"`
	Vectors []DNSVector `json:"vectors"`
}

// FrameVector is one entry of frames.json: a frame between nodes and the body it carries. Key is null for a frame without MAC.
type FrameVector struct {
	ID          string          `json:"id"`
	Description string          `json:"description"`
	Type        int             `json:"type"`
	Key         *string         `json:"key"`
	Frame       Hex             `json:"frame"`
	Body        json.RawMessage `json:"body"`
}

type FrameVectors struct {
	Cluster string        `json:"cluster"`
	Vectors []FrameVector `json:"vectors"`
}

// AuthVector is one entry of auth.json: a signed administrative request and the answer the endpoint gives.
type AuthVector struct {
	ID           string          `json:"id"`
	Description  string          `json:"description"`
	Method       string          `json:"method"`
	Target       string          `json:"target"`
	Time         string          `json:"time"`
	KeyID        string          `json:"key_id"`
	Body         string          `json:"body"`
	StringToSign string          `json:"string_to_sign"`
	Signature    string          `json:"signature"`
	Answer       json.RawMessage `json:"answer"`
}

type AuthVectors struct {
	Secret  Hex          `json:"secret"`
	Vectors []AuthVector `json:"vectors"`
}

func DNS() (DNSVectors, error)      { var v DNSVectors; return v, load("vectors.json", &v) }
func Frames() (FrameVectors, error) { var v FrameVectors; return v, load("frames.json", &v) }
func Auth() (AuthVectors, error)    { var v AuthVectors; return v, load("auth.json", &v) }
