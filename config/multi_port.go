package config

import (
	"encoding/json"
	"fmt"
	"slices"

	"go.yaml.in/yaml/v3"
)

// MultiPort supports either a single port integer (e.g. 7890)
// or a YAML list / JSON array of port integers (e.g. [1111, 2222]).
type MultiPort struct {
	ports []int
}

func (m MultiPort) Primary() int {
	if len(m.ports) == 0 {
		return 0
	}
	return m.ports[0]
}

func (m MultiPort) Extras() []int {
	if len(m.ports) <= 1 {
		return nil
	}
	return slices.Clone(m.ports[1:])
}

func (m *MultiPort) setPorts(raw []int) error {
	seen := make(map[int]struct{}, len(raw))
	normalized := make([]int, 0, len(raw))

	for _, p := range raw {
		if p < 0 || p > 65535 {
			return fmt.Errorf("invalid port %d: must be between 0 and 65535", p)
		}
		if p == 0 {
			continue
		}
		if _, ok := seen[p]; ok {
			continue
		}
		seen[p] = struct{}{}
		normalized = append(normalized, p)
	}

	if len(normalized) == 0 {
		m.ports = nil
	} else {
		m.ports = normalized
	}
	return nil
}

func (m *MultiPort) UnmarshalYAML(value *yaml.Node) error {
	switch value.Kind {
	case yaml.ScalarNode:
		if value.Tag == "!!null" {
			m.ports = nil
			return nil
		}
		var port int
		if err := value.Decode(&port); err != nil {
			return fmt.Errorf("invalid port value %q: expected integer or list of integers", value.Value)
		}
		return m.setPorts([]int{port})
	case yaml.SequenceNode:
		ports := make([]int, 0, len(value.Content))
		for _, item := range value.Content {
			if item.Kind != yaml.ScalarNode {
				return fmt.Errorf("invalid port list item: expected integer")
			}
			var port int
			if err := item.Decode(&port); err != nil {
				return fmt.Errorf("invalid port list item %q: expected integer", item.Value)
			}
			ports = append(ports, port)
		}
		return m.setPorts(ports)
	default:
		return fmt.Errorf("invalid port configuration: expected integer or list of integers")
	}
}

func (m *MultiPort) UnmarshalJSON(data []byte) error {
	if string(data) == "null" {
		m.ports = nil
		return nil
	}

	var single int
	if err := json.Unmarshal(data, &single); err == nil {
		return m.setPorts([]int{single})
	}

	var list []int
	if err := json.Unmarshal(data, &list); err == nil {
		return m.setPorts(list)
	}

	return fmt.Errorf("invalid port value %s: expected integer or array of integers", string(data))
}

func (m MultiPort) MarshalJSON() ([]byte, error) {
	if len(m.ports) <= 1 {
		return json.Marshal(m.Primary())
	}
	return json.Marshal(m.ports)
}
