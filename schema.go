package mcpguard

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"regexp"
	"sync"
	"unicode/utf8"
)

// Schema defines a deterministic JSON Schema validator (Draft 2020-12 / Pydantic /
// Zod / FastMCP compatible) for validating MCP tool arguments before side effects run.
type Schema struct {
	Type                 string             `json:"-"`
	Types                []string           `json:"-"`
	Nullable             bool               `json:"nullable,omitempty"`
	Required             []string           `json:"required,omitempty"`
	Properties           map[string]*Schema `json:"properties,omitempty"`
	AdditionalProperties *bool              `json:"additionalProperties,omitempty"`
	Items                *Schema            `json:"items,omitempty"`
	AnyOf                []*Schema          `json:"anyOf,omitempty"`
	OneOf                []*Schema          `json:"oneOf,omitempty"`
	AllOf                []*Schema          `json:"allOf,omitempty"`
	Enum                 []any              `json:"enum,omitempty"`
	Const                any                `json:"const,omitempty"`
	HasConst             bool               `json:"-"`
	Pattern              string             `json:"pattern,omitempty"`
	MinLength            *int               `json:"minLength,omitempty"`
	MaxLength            *int               `json:"maxLength,omitempty"`
	Minimum              *float64           `json:"minimum,omitempty"`
	Maximum              *float64           `json:"maximum,omitempty"`
	ExclusiveMinimum     *float64           `json:"exclusiveMinimum,omitempty"`
	ExclusiveMaximum     *float64           `json:"exclusiveMaximum,omitempty"`
	MultipleOf           *float64           `json:"multipleOf,omitempty"`
	MinItems             *int               `json:"minItems,omitempty"`
	MaxItems             *int               `json:"maxItems,omitempty"`
	UniqueItems          bool               `json:"uniqueItems,omitempty"`

	patternOnce sync.Once
	patternRe   *regexp.Regexp
	patternErr  error
}

// UnmarshalJSON supports both single-string ("type": "string") and union-array
// ("type": ["string", "null"]) JSON Schema type declarations commonly emitted by
// FastMCP, Pydantic, Zod, and Go reflection schema generators.
func (s *Schema) UnmarshalJSON(data []byte) error {
	type rawSchema struct {
		Type                 json.RawMessage    `json:"type,omitempty"`
		Nullable             bool               `json:"nullable,omitempty"`
		Required             []string           `json:"required,omitempty"`
		Properties           map[string]*Schema `json:"properties,omitempty"`
		AdditionalProperties *bool              `json:"additionalProperties,omitempty"`
		Items                *Schema            `json:"items,omitempty"`
		AnyOf                []*Schema          `json:"anyOf,omitempty"`
		OneOf                []*Schema          `json:"oneOf,omitempty"`
		AllOf                []*Schema          `json:"allOf,omitempty"`
		Enum                 []any              `json:"enum,omitempty"`
		Const                json.RawMessage    `json:"const,omitempty"`
		Pattern              string             `json:"pattern,omitempty"`
		MinLength            *int               `json:"minLength,omitempty"`
		MaxLength            *int               `json:"maxLength,omitempty"`
		Minimum              *float64           `json:"minimum,omitempty"`
		Maximum              *float64           `json:"maximum,omitempty"`
		ExclusiveMinimum     *float64           `json:"exclusiveMinimum,omitempty"`
		ExclusiveMaximum     *float64           `json:"exclusiveMaximum,omitempty"`
		MultipleOf           *float64           `json:"multipleOf,omitempty"`
		MinItems             *int               `json:"minItems,omitempty"`
		MaxItems             *int               `json:"maxItems,omitempty"`
		UniqueItems          bool               `json:"uniqueItems,omitempty"`
	}

	var aux rawSchema
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}

	*s = Schema{
		Nullable:             aux.Nullable,
		Required:             aux.Required,
		Properties:           aux.Properties,
		AdditionalProperties: aux.AdditionalProperties,
		Items:                aux.Items,
		AnyOf:                aux.AnyOf,
		OneOf:                aux.OneOf,
		AllOf:                aux.AllOf,
		Enum:                 aux.Enum,
		Pattern:              aux.Pattern,
		MinLength:            aux.MinLength,
		MaxLength:            aux.MaxLength,
		Minimum:              aux.Minimum,
		Maximum:              aux.Maximum,
		ExclusiveMinimum:     aux.ExclusiveMinimum,
		ExclusiveMaximum:     aux.ExclusiveMaximum,
		MultipleOf:           aux.MultipleOf,
		MinItems:             aux.MinItems,
		MaxItems:             aux.MaxItems,
		UniqueItems:          aux.UniqueItems,
	}

	if typeBytes := bytes.TrimSpace(aux.Type); len(typeBytes) > 0 && !bytes.Equal(typeBytes, []byte("null")) {
		if typeBytes[0] == '[' {
			var union []string
			if err := json.Unmarshal(typeBytes, &union); err != nil {
				return fmt.Errorf("invalid schema type array: %w", err)
			}
			s.Types = union
		} else {
			var single string
			if err := json.Unmarshal(typeBytes, &single); err != nil {
				return fmt.Errorf("invalid schema type: %w", err)
			}
			s.Type = single
		}
	}

	if constBytes := bytes.TrimSpace(aux.Const); len(constBytes) > 0 {
		dec := json.NewDecoder(bytes.NewReader(constBytes))
		dec.UseNumber()
		var cv any
		if err := dec.Decode(&cv); err != nil {
			return fmt.Errorf("invalid schema const: %w", err)
		}
		s.Const = cv
		s.HasConst = true
	}

	return nil
}

// ParseSchema decodes a raw JSON Schema document (such as an MCP tool's inputSchema)
// into a validated Schema ready for deterministic argument checking.
func ParseSchema(raw json.RawMessage) (*Schema, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, fmt.Errorf("mcpguard: empty schema JSON")
	}

	var s Schema
	if err := json.Unmarshal(trimmed, &s); err != nil {
		return nil, fmt.Errorf("mcpguard: invalid schema definition: %w", err)
	}
	if err := s.compilePatterns(); err != nil {
		return nil, err
	}
	return &s, nil
}

func (s *Schema) compilePatterns() error {
	if s == nil {
		return nil
	}
	if s.Pattern != "" {
		if _, err := s.compiledPattern(); err != nil {
			return fmt.Errorf("mcpguard: invalid schema pattern %q: %w", s.Pattern, err)
		}
	}
	for _, prop := range s.Properties {
		if err := prop.compilePatterns(); err != nil {
			return err
		}
	}
	if s.Items != nil {
		if err := s.Items.compilePatterns(); err != nil {
			return err
		}
	}
	for _, sub := range s.AnyOf {
		if err := sub.compilePatterns(); err != nil {
			return err
		}
	}
	for _, sub := range s.OneOf {
		if err := sub.compilePatterns(); err != nil {
			return err
		}
	}
	for _, sub := range s.AllOf {
		if err := sub.compilePatterns(); err != nil {
			return err
		}
	}
	return nil
}

func (s *Schema) compiledPattern() (*regexp.Regexp, error) {
	s.patternOnce.Do(func() {
		s.patternRe, s.patternErr = regexp.Compile(s.Pattern)
	})
	return s.patternRe, s.patternErr
}

// BoolPtr returns a pointer to v for convenience when constructing Schema values.
func BoolPtr(v bool) *bool { return &v }

// IntPtr returns a pointer to v for convenience when constructing Schema values.
func IntPtr(v int) *int { return &v }

// Float64Ptr returns a pointer to v for convenience when constructing Schema values.
func Float64Ptr(v float64) *float64 { return &v }

// ValidateRaw decodes raw JSON and validates it against s.
// Trailing non-whitespace bytes after the root JSON value are rejected.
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
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return &ValidationError{Message: "unexpected trailing tokens in JSON payload"}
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
	if val == nil && s.Nullable {
		return nil
	}

	if s.HasConst || s.Const != nil {
		if !jsonEqual(val, s.Const) {
			return &ValidationError{
				Path:    path,
				Message: fmt.Sprintf("value %v must equal const %v", val, s.Const),
			}
		}
	}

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

	if len(s.Types) > 0 {
		matched := false
		for _, t := range s.Types {
			if checkType(path, t, val) == nil {
				matched = true
				break
			}
		}
		if !matched {
			return &ValidationError{
				Path:    path,
				Message: fmt.Sprintf("expected one of %v, got %T", s.Types, val),
			}
		}
	} else if s.Type != "" {
		if err := checkType(path, s.Type, val); err != nil {
			return err
		}
	}

	if len(s.AllOf) > 0 {
		for _, sub := range s.AllOf {
			if sub != nil {
				if err := sub.validate(path, val); err != nil {
					return err
				}
			}
		}
	}

	if len(s.AnyOf) > 0 {
		matched := false
		for _, sub := range s.AnyOf {
			if sub == nil || sub.validate(path, val) == nil {
				matched = true
				break
			}
		}
		if !matched {
			return &ValidationError{
				Path:    path,
				Message: "value does not match any schema in anyOf",
			}
		}
	}

	if len(s.OneOf) > 0 {
		matches := 0
		for _, sub := range s.OneOf {
			if sub == nil || sub.validate(path, val) == nil {
				matches++
			}
		}
		if matches != 1 {
			return &ValidationError{
				Path:    path,
				Message: fmt.Sprintf("value must match exactly one schema in oneOf (matched %d)", matches),
			}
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
		if s.Pattern != "" {
			re, err := s.compiledPattern()
			if err != nil {
				return &ValidationError{
					Path:    path,
					Message: fmt.Sprintf("invalid schema pattern %q: %v", s.Pattern, err),
				}
			}
			if !re.MatchString(v) {
				return &ValidationError{
					Path:    path,
					Message: fmt.Sprintf("string does not match pattern %q", s.Pattern),
				}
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
			if s.ExclusiveMinimum != nil && f <= *s.ExclusiveMinimum {
				return &ValidationError{
					Path:    path,
					Message: fmt.Sprintf("number %v must be greater than exclusiveMinimum %v", f, *s.ExclusiveMinimum),
				}
			}
			if s.ExclusiveMaximum != nil && f >= *s.ExclusiveMaximum {
				return &ValidationError{
					Path:    path,
					Message: fmt.Sprintf("number %v must be less than exclusiveMaximum %v", f, *s.ExclusiveMaximum),
				}
			}
			if s.MultipleOf != nil && *s.MultipleOf > 0 {
				quotient := f / *s.MultipleOf
				if math.Abs(quotient-math.Round(quotient)) > 1e-9 {
					return &ValidationError{
						Path:    path,
						Message: fmt.Sprintf("number %v is not a multiple of %v", f, *s.MultipleOf),
					}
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
		if s.UniqueItems && len(v) > 1 {
			for i := 0; i < len(v); i++ {
				for j := i + 1; j < len(v); j++ {
					if jsonEqual(v[i], v[j]) {
						return &ValidationError{
							Path:    fmt.Sprintf("%s[%d]", path, j),
							Message: "array items must be unique",
						}
					}
				}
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
