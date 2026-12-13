package mcpguard

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"unicode/utf8"
)

// Schema defines a deterministic subset of JSON Schema for validating
// MCP / AI Agent tool arguments before side effects execute.
type Schema struct {
	Type                 string             `json:"type,omitempty"`
	Required             []string           `json:"required,omitempty"`
	Properties           map[string]*Schema `json:"properties,omitempty"`
	AdditionalProperties *bool              `json:"additionalProperties,omitempty"`
	Items                *Schema            `json:"items,omitempty"`
	Enum                 []any              `json:"enum,omitempty"`
	MinLength            *int               `json:"minLength,omitempty"`
	MaxLength            *int               `json:"maxLength,omitempty"`
	Minimum              *float64           `json:"minimum,omitempty"`
	Maximum              *float64           `json:"maximum,omitempty"`
	MinItems             *int               `json:"minItems,omitempty"`
	MaxItems             *int               `json:"maxItems,omitempty"`
}

// BoolPtr returns a pointer to v for convenience when constructing Schema values.
func BoolPtr(v bool) *bool { return &v }

// IntPtr returns a pointer to v for convenience when constructing Schema values.
func IntPtr(v int) *int { return &v }

// Float64Ptr returns a pointer to v for convenience when constructing Schema values.
func Float64Ptr(v float64) *float64 { return &v }

// ValidateRaw decodes raw JSON and validates it against s.
func (s *Schema) ValidateRaw(raw json.RawMessage) error {
	if s == nil {
		return nil
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		trimmed = []byte("{}")
	}
	var val any
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	if err := dec.Decode(&val); err != nil {
		return &ValidationError{Message: fmt.Sprintf("invalid JSON: %v", err)}
	}
	return s.ValidateValue(val)
}

// ValidateValue validates a decoded JSON value against s.
func (s *Schema) ValidateValue(val any) error {
	if s == nil {
		return nil
	}
	return s.validate("$", val)
}

func (s *Schema) validate(path string, val any) error {
	if len(s.Enum) > 0 {
		matched := false
		for _, allowed := range s.Enum {
			if jsonEqual(val, allowed) {
				matched = true
				break
			}
		}
		if !matched {
			return &ValidationError{
				Path:    path,
				Message: fmt.Sprintf("value %v is not in allowed enum", val),
			}
		}
	}

	if s.Type != "" {
		if err := checkType(path, s.Type, val); err != nil {
			return err
		}
	}

	switch v := val.(type) {
	case string:
		n := utf8.RuneCountInString(v)
		if s.MinLength != nil && n < *s.MinLength {
			return &ValidationError{
				Path:    path,
				Message: fmt.Sprintf("string length %d is less than minLength %d", n, *s.MinLength),
			}
		}
		if s.MaxLength != nil && n > *s.MaxLength {
			return &ValidationError{
				Path:    path,
				Message: fmt.Sprintf("string length %d exceeds maxLength %d", n, *s.MaxLength),
			}
		}

	case json.Number, float64, float32, int, int64, int32, uint, uint64:
		f, ok := toFloat64(v)
		if ok {
			if s.Minimum != nil && f < *s.Minimum {
				return &ValidationError{
					Path:    path,
					Message: fmt.Sprintf("number %v is less than minimum %v", f, *s.Minimum),
				}
			}
			if s.Maximum != nil && f > *s.Maximum {
				return &ValidationError{
					Path:    path,
					Message: fmt.Sprintf("number %v exceeds maximum %v", f, *s.Maximum),
				}
			}
		}

	case map[string]any:
		for _, req := range s.Required {
			if _, exists := v[req]; !exists {
				return &ValidationError{
					Path:    path + "." + req,
					Message: "missing required property",
				}
			}
		}
		for k, propVal := range v {
			propSchema, defined := s.Properties[k]
			if !defined {
				if s.AdditionalProperties != nil && !*s.AdditionalProperties {
					return &ValidationError{
						Path:    path + "." + k,
						Message: "additional property is not allowed",
					}
				}
				continue
			}
			if propSchema != nil {
				if err := propSchema.validate(path+"."+k, propVal); err != nil {
					return err
				}
			}
		}

	case []any:
		if s.MinItems != nil && len(v) < *s.MinItems {
			return &ValidationError{
				Path:    path,
				Message: fmt.Sprintf("array length %d is less than minItems %d", len(v), *s.MinItems),
			}
		}
		if s.MaxItems != nil && len(v) > *s.MaxItems {
			return &ValidationError{
				Path:    path,
				Message: fmt.Sprintf("array length %d exceeds maxItems %d", len(v), *s.MaxItems),
			}
		}
		if s.Items != nil {
			for i, item := range v {
				if err := s.Items.validate(fmt.Sprintf("%s[%d]", path, i), item); err != nil {
					return err
				}
			}
		}
	}

	return nil
}

func checkType(path, want string, val any) error {
	switch want {
	case "object":
		if _, ok := val.(map[string]any); !ok {
			return &ValidationError{Path: path, Message: fmt.Sprintf("expected object, got %T", val)}
		}
	case "array":
		if _, ok := val.([]any); !ok {
			return &ValidationError{Path: path, Message: fmt.Sprintf("expected array, got %T", val)}
		}
	case "string":
		if _, ok := val.(string); !ok {
			return &ValidationError{Path: path, Message: fmt.Sprintf("expected string, got %T", val)}
		}
	case "boolean":
		if _, ok := val.(bool); !ok {
			return &ValidationError{Path: path, Message: fmt.Sprintf("expected boolean, got %T", val)}
		}
	case "null":
		if val != nil {
			return &ValidationError{Path: path, Message: fmt.Sprintf("expected null, got %T", val)}
		}
	case "number":
		if _, ok := toFloat64(val); !ok {
			return &ValidationError{Path: path, Message: fmt.Sprintf("expected number, got %T", val)}
		}
	case "integer":
		f, ok := toFloat64(val)
		if !ok || math.Trunc(f) != f {
			return &ValidationError{Path: path, Message: fmt.Sprintf("expected integer, got %v", val)}
		}
	default:
		return &ValidationError{Path: path, Message: fmt.Sprintf("unsupported schema type %q", want)}
	}
	return nil
}

func toFloat64(v any) (float64, bool) {
	switch n := v.(type) {
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case int32:
		return float64(n), true
	case uint:
		return float64(n), true
	case uint64:
		return float64(n), true
	default:
		return 0, false
	}
}

func jsonEqual(a, b any) bool {
	if fa, okA := toFloat64(a); okA {
		if fb, okB := toFloat64(b); okB {
			return fa == fb
		}
	}
	ba, errA := json.Marshal(a)
	bb, errB := json.Marshal(b)
	if errA != nil || errB != nil {
		return false
	}
	return bytes.Equal(ba, bb)
}
