package config

import (
	"encoding/json"
	"slices"
	"testing"

	"github.com/metacubex/mihomo/common/yaml"
)

func TestMultiPortUnmarshalYAML(t *testing.T) {
	tests := []struct {
		name        string
		input       string
		wantPrimary int
		wantExtras  []int
		wantErr     bool
	}{
		{
			name:        "single integer",
			input:       "mixed-port: 7890\n",
			wantPrimary: 7890,
			wantExtras:  nil,
		},
		{
			name:        "single zero disables port",
			input:       "mixed-port: 0\n",
			wantPrimary: 0,
			wantExtras:  nil,
		},
		{
			name:        "null disables port",
			input:       "mixed-port: null\n",
			wantPrimary: 0,
			wantExtras:  nil,
		},
		{
			name:        "inline yaml list",
			input:       "mixed-port: [1111, 2222, 3333]\n",
			wantPrimary: 1111,
			wantExtras:  []int{2222, 3333},
		},
		{
			name:        "block yaml list",
			input:       "mixed-port:\n  - 1111\n  - 2222\n",
			wantPrimary: 1111,
			wantExtras:  []int{2222},
		},
		{
			name:        "dedup and skip zero preserve order",
			input:       "mixed-port: [0, 2222, 1111, 2222, 0, 3333]\n",
			wantPrimary: 2222,
			wantExtras:  []int{1111, 3333},
		},
		{
			name:        "empty list",
			input:       "mixed-port: []\n",
			wantPrimary: 0,
			wantExtras:  nil,
		},
		{
			name:    "reject comma separated string",
			input:   "mixed-port: 1111,2222\n",
			wantErr: true,
		},
		{
			name:    "reject out of range port",
			input:   "mixed-port: [1111, 70000]\n",
			wantErr: true,
		},
		{
			name:    "reject negative port",
			input:   "mixed-port: -1\n",
			wantErr: true,
		},
		{
			name:    "reject non-integer list item",
			input:   "mixed-port: [1111, abc]\n",
			wantErr: true,
		},
		{
			name:    "reject mapping",
			input:   "mixed-port:\n  a: 1111\n",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var doc struct {
				MixedPort MultiPort `yaml:"mixed-port"`
			}
			err := yaml.Unmarshal([]byte(tt.input), &doc)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil (primary=%d, extras=%v)", doc.MixedPort.Primary(), doc.MixedPort.Extras())
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if doc.MixedPort.Primary() != tt.wantPrimary {
				t.Fatalf("primary = %d, want %d", doc.MixedPort.Primary(), tt.wantPrimary)
			}
			if !slices.Equal(doc.MixedPort.Extras(), tt.wantExtras) {
				t.Fatalf("extras = %v, want %v", doc.MixedPort.Extras(), tt.wantExtras)
			}
		})
	}
}

func TestParseGeneralMultiPortsAndJSONCompatibility(t *testing.T) {
	rawYAML := `
port: [7890, 7891]
socks-port:
  - 7892
  - 7893
mixed-port: [1111, 2222, 3333]
`
	rawCfg, err := UnmarshalRawConfig([]byte(rawYAML))
	if err != nil {
		t.Fatalf("UnmarshalRawConfig failed: %v", err)
	}

	general, err := parseGeneral(rawCfg)
	if err != nil {
		t.Fatalf("parseGeneral failed: %v", err)
	}

	if general.Port != 7890 || !slices.Equal(general.ExtraPorts.HTTP, []int{7891}) {
		t.Fatalf("unexpected HTTP ports: primary=%d extra=%v", general.Port, general.ExtraPorts.HTTP)
	}
	if general.SocksPort != 7892 || !slices.Equal(general.ExtraPorts.Socks, []int{7893}) {
		t.Fatalf("unexpected SOCKS ports: primary=%d extra=%v", general.SocksPort, general.ExtraPorts.Socks)
	}
	if general.MixedPort != 1111 || !slices.Equal(general.ExtraPorts.Mixed, []int{2222, 3333}) {
		t.Fatalf("unexpected Mixed ports: primary=%d extra=%v", general.MixedPort, general.ExtraPorts.Mixed)
	}

	// Ensure GET /configs JSON keeps integer ports and hides ExtraPorts.
	payload, err := json.Marshal(general)
	if err != nil {
		t.Fatalf("json.Marshal failed: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(payload, &m); err != nil {
		t.Fatalf("json.Unmarshal failed: %v", err)
	}
	if m["port"] != float64(7890) || m["socks-port"] != float64(7892) || m["mixed-port"] != float64(1111) {
		t.Fatalf("unexpected json ports: port=%v socks=%v mixed=%v", m["port"], m["socks-port"], m["mixed-port"])
	}
	if _, exists := m["ExtraPorts"]; exists {
		t.Fatalf("ExtraPorts should not be serialized into GET /configs JSON")
	}
}
