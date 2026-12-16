// Copyright (C) 2026 ScyllaDB

// Package yaml reads YAML through the JSON representation used by cloud bundles
// and workflow fixtures. This preserves JSON field names and base64 byte slices.
package yaml

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"reflect"
	"strconv"
	"strings"

	yamlv4 "go.yaml.in/yaml/v4"
)

// Unmarshal decodes YAML through JSON for cloud bundles and workflow fixtures.
// String coercion assumes plain string fields and unambiguous JSON field names.
// Unknown fields are ignored, as they are in cloud connection bundles.
func Unmarshal(data []byte, out any) error {
	var node yamlv4.Node
	if err := yamlv4.NewDecoder(bytes.NewReader(data)).Decode(&node); err != nil && err != io.EOF {
		return err
	}
	if err := legacyScalars(&node); err != nil {
		return err
	}
	var value any
	if len(node.Content) != 0 {
		if err := node.Load(&value, yamlv4.WithUniqueKeys(false), yamlv4.WithPlugin(newLegacyMerge(&node))); err != nil {
			return err
		}
	}
	value, err := jsonValue(value, reflect.TypeOf(out))
	if err != nil {
		return err
	}
	data, err = json.Marshal(value)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, out)
}

func legacyScalars(node *yamlv4.Node) error {
	// The previous decoder resolved YAML 1.1 booleans before JSON conversion
	// and kept timestamp scalars as strings. Preserve existing bundle values.
	if node.Kind == yamlv4.ScalarNode {
		if node.Tag == "!!merge" || (node.Tag == "!" && node.Value == "<<") {
			node.Tag = "!!str"
		}
		if (node.Tag == "!!float" || node.Tag == "!!int") && node.Value == "-0" {
			node.Value = "0"
			if node.Style&yamlv4.TaggedStyle == 0 {
				node.Tag = "!!int"
			}
		}
		if err := legacyUnsigned(node); err != nil {
			return err
		}
		if node.Tag == "!!timestamp" {
			var timestamp any
			if err := node.Load(&timestamp); err != nil {
				return err
			}
			node.Tag = "!!str"
		} else if node.Tag == "!!bool" || (node.Tag == "!!str" && node.Style == 0) {
			switch node.Value {
			case "y", "Y", "yes", "Yes", "YES", "on", "On", "ON":
				node.Tag, node.Value = "!!bool", "true"
			case "n", "N", "no", "No", "NO", "off", "Off", "OFF":
				node.Tag, node.Value = "!!bool", "false"
			}
		}
	}
	for i, child := range node.Content {
		// Preserve real directive keys on copies. Aliases keep the original
		// scalar, which must remain a literal string outside the key role.
		var directive *yamlv4.Node
		if node.Kind == yamlv4.MappingNode && i%2 == 0 && isMergeKey(child) {
			copyKey := *child
			copyKey.Tag = "!!merge"
			directive = &copyKey
		}
		if err := legacyScalars(child); err != nil {
			return err
		}
		if directive != nil {
			node.Content[i] = directive
		}
	}
	return nil
}

func isMergeKey(node *yamlv4.Node) bool {
	return node.Kind == yamlv4.ScalarNode && node.Value == "<<" && (node.Tag == "!!merge" || node.Tag == "!")
}

// The previous resolver did not strip a leading plus for unsigned parsing,
// and explicit floats could convert signed integers only.
func legacyUnsigned(node *yamlv4.Node) error {
	if node.Tag != "!!int" && node.Tag != "!!float" {
		return nil
	}
	text := strings.ReplaceAll(node.Value, "_", "")
	if _, err := strconv.ParseInt(text, 0, 64); err == nil {
		return nil
	}
	if _, err := strconv.ParseUint(strings.TrimPrefix(text, "+"), 0, 64); err != nil {
		return nil
	}
	if !strings.HasPrefix(text, "+") {
		if node.Tag == "!!float" {
			return fmt.Errorf("unsigned integer %q cannot be a YAML float", node.Value)
		}
		return nil
	}
	number, err := strconv.ParseFloat(text, 64)
	if node.Style&yamlv4.TaggedStyle != 0 && (node.Tag == "!!int" || err != nil) {
		return fmt.Errorf("invalid YAML numeric tag for %q", node.Value)
	}
	if err != nil {
		node.Tag = "!!str"
	} else {
		node.Tag, node.Value = "!!float", strconv.FormatFloat(number, 'g', -1, 64)
	}
	return nil
}

type mergeStep struct {
	merge   bool
	sources int
}

// legacyMerge preserves document-order writes, including a merge directive
// after an explicit field. The loader still resolves aliases and guards cycles.
type legacyMerge struct {
	orders map[[2]int][]mergeStep
	keys   map[[2]int]*yamlv4.Node
}

func newLegacyMerge(root *yamlv4.Node) legacyMerge {
	result := legacyMerge{
		orders: make(map[[2]int][]mergeStep),
		keys:   make(map[[2]int]*yamlv4.Node),
	}
	var visit func(*yamlv4.Node)
	visit = func(node *yamlv4.Node) {
		if node.Kind == yamlv4.MappingNode {
			var order []mergeStep
			for i := 0; i < len(node.Content); i += 2 {
				step := mergeStep{}
				key := node.Content[i]
				if isMergeKey(key) {
					step.merge, step.sources = true, 1
					if node.Content[i+1].Kind == yamlv4.SequenceNode {
						step.sources = len(node.Content[i+1].Content)
					}
				} else if key.Kind == yamlv4.ScalarNode || key.Kind == yamlv4.AliasNode {
					// Scalar and alias key positions survive the loader's node
					// copies. Retain their types across nested merge results.
					position := [2]int{key.Line, key.Column}
					if original, exists := result.keys[position]; !exists || original == key {
						result.keys[position] = key
					} else {
						result.keys[position] = nil
					}
				}
				order = append(order, step)
			}
			position := [2]int{node.Line, node.Column}
			if _, exists := result.orders[position]; exists {
				// Collection keys can share their parent's position. Keep an
				// ambiguous position unusable instead of replacing its order.
				result.orders[position] = nil
			} else {
				result.orders[position] = order
			}
		}
		for _, child := range node.Content {
			visit(child)
		}
	}
	visit(root)
	return result
}

func (legacyMerge) MergeKeyConfig() yamlv4.MergeKeyConfig {
	return yamlv4.MergeKeyConfig{Multiple: "combine"}
}

func (merge legacyMerge) MergeMappings(in yamlv4.MergeKeyInput) (*yamlv4.Node, error) {
	steps := merge.orders[[2]int{in.Target.Line, in.Target.Column}]
	if steps == nil {
		return nil, fmt.Errorf("missing or ambiguous YAML merge order")
	}
	result := *in.Target
	result.Content = nil
	field, source := 0, 0
	for _, step := range steps {
		if !step.merge {
			if len(in.Target.Content)-field < 2 {
				return nil, fmt.Errorf("inconsistent YAML merge fields")
			}
			result.Content = append(result.Content, in.Target.Content[field:field+2]...)
			field += 2
		} else {
			if step.sources > len(in.Sources)-source {
				return nil, fmt.Errorf("inconsistent YAML merge sources")
			}
			// The first source in a merge sequence wins, so apply it last.
			for i := source + step.sources - 1; i >= source; i-- {
				result.Content = append(result.Content, in.Sources[i].Content...)
			}
			source += step.sources
		}
	}
	if field != len(in.Target.Content) || source != len(in.Sources) {
		return nil, fmt.Errorf("incomplete YAML merge order")
	}
	// Resolve duplicate typed keys before loading values or formatting keys.
	// In particular, float -0 and +0 compare equal, and replaced submaps must
	// not fail JSON conversion before their replacement takes effect.
	keys := make([]any, len(result.Content)/2)
	last := make(map[any]int, len(keys))
	for i := 0; i < len(result.Content); i += 2 {
		key := result.Content[i]
		if key.Kind == yamlv4.ScalarNode || key.Kind == yamlv4.AliasNode {
			if original, exists := merge.keys[[2]int{key.Line, key.Column}]; exists {
				if original == nil {
					return nil, fmt.Errorf("ambiguous YAML merge key position")
				}
				key = original
			}
		}
		var value any = key.Value
		if key.Kind != yamlv4.ScalarNode || key.Tag != "!!str" {
			if err := key.Load(&value); err != nil {
				return nil, err
			}
		}
		if value != nil && !reflect.TypeOf(value).Comparable() {
			return nil, fmt.Errorf("unsupported YAML map key %T", value)
		}
		keys[i/2], last[value] = value, i/2
	}
	content := result.Content[:0]
	for i, value := range keys {
		if index, ok := last[value]; ok && index != i {
			continue
		}
		// V4 chooses a map's key type before expanding merges. Normalize
		// surviving keys so merge-only maps still use JSON key conversion.
		name, err := jsonKey(value)
		if err != nil {
			return nil, err
		}
		copyKey := *result.Content[i*2]
		copyKey.Kind, copyKey.Tag, copyKey.Value, copyKey.Alias = yamlv4.ScalarNode, "!!str", name, nil
		content = append(content, &copyKey, result.Content[i*2+1])
	}
	result.Content = content
	return &result, nil
}

// Marshal encodes the JSON representation of a value as YAML. In particular,
// certificate and key bytes stay base64 strings rather than integer sequences.
func Marshal(value any) ([]byte, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	var object any
	if err := yamlv4.Unmarshal(data, &object); err != nil {
		return nil, err
	}
	return yamlv4.Marshal(object)
}

func jsonKey(key any) (string, error) {
	var name string
	switch key := key.(type) {
	case string:
		name = key
	case int, int64, bool:
		name = fmt.Sprint(key)
	case float64:
		name = strconv.FormatFloat(key, 'g', -1, 32)
		switch name {
		case "+Inf":
			name = ".inf"
		case "-Inf":
			name = "-.inf"
		case "NaN":
			name = ".nan"
		}
	default:
		return "", fmt.Errorf("unsupported YAML map key %T", key)
	}
	return name, nil
}

func jsonValue(value any, target reflect.Type) (any, error) {
	for target != nil && target.Kind() == reflect.Pointer {
		target = target.Elem()
	}
	convertMap := func(values map[any]any) (any, error) {
		result := make(map[string]any, len(values))
		for key, value := range values {
			name, err := jsonKey(key)
			if err != nil {
				return nil, err
			}
			converted, err := jsonValue(value, fieldType(target, name))
			if err != nil {
				return nil, err
			}
			result[name] = converted
		}
		return result, nil
	}
	// YAML can contain non-string map keys, which JSON represents as strings.
	switch value := value.(type) {
	case map[any]any:
		return convertMap(value)
	case map[string]any:
		result := make(map[any]any, len(value))
		for key, value := range value {
			result[key] = value
		}
		return convertMap(result)
	case []any:
		var element reflect.Type
		if target != nil && (target.Kind() == reflect.Slice || target.Kind() == reflect.Array) {
			element = target.Elem()
		}
		for i := range value {
			var err error
			value[i], err = jsonValue(value[i], element)
			if err != nil {
				return nil, err
			}
		}
		return value, nil
	default:
		// The previous YAML-to-JSON decoder accepted unquoted numeric and
		// boolean values for string fields, including usernames and passwords.
		if target != nil && target.Kind() == reflect.String {
			switch value := value.(type) {
			case int, int64, uint64, bool:
				return fmt.Sprint(value), nil
			case float64:
				return strconv.FormatFloat(value, 'g', -1, 32), nil
			}
		}
		return value, nil
	}
}

func fieldType(target reflect.Type, name string) reflect.Type {
	if target == nil {
		return nil
	}
	if target.Kind() == reflect.Map {
		return target.Elem()
	}
	if target.Kind() == reflect.Struct {
		for i := range target.NumField() {
			field := target.Field(i)
			key := strings.Split(field.Tag.Get("json"), ",")[0]
			if key == "" {
				key = field.Name
			}
			if field.IsExported() && key != "-" && strings.EqualFold(key, name) {
				return field.Type
			}
		}
	}
	return nil
}
