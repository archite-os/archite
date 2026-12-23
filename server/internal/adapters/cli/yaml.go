package cli

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/archite-os/archite/server/internal/ports"
)

type StreamParserConfig struct {
	EventFormat     string   `yaml:"event_format"`
	ErrorSignatures []string `yaml:"error_signatures"`
}

type AdapterConfig struct {
	ID           string             `yaml:"id"`
	CLIBinary    string             `yaml:"cli_binary"`
	VersionRegex string             `yaml:"version_regex"`
	ArgvTemplate []string           `yaml:"argv_template"`
	EnvAllowlist []string           `yaml:"env_allowlist"`
	StreamParser StreamParserConfig `yaml:"stream_parser"`
}

type parsedAdapter struct {
	config       AdapterConfig
	versionRegex *regexp.Regexp
}

func parseAdapterYAML(raw []byte) (parsedAdapter, error) {
	var doc yaml.Node
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	if err := dec.Decode(&doc); err != nil {
		if errors.Is(err, io.EOF) {
			return parsedAdapter{}, fmt.Errorf("adapter YAML is empty: %w", ports.ErrInvalidInput)
		}
		return parsedAdapter{}, fmt.Errorf("parse adapter YAML AST: %w (%w)", err, ports.ErrInvalidInput)
	}

	var extra yaml.Node
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return parsedAdapter{}, fmt.Errorf("multiple YAML documents are not allowed: %w", ports.ErrInvalidInput)
		}
		return parsedAdapter{}, fmt.Errorf("parse trailing YAML document: %w (%w)", err, ports.ErrInvalidInput)
	}

	if doc.Kind != yaml.DocumentNode || len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
		return parsedAdapter{}, fmt.Errorf("adapter YAML root must be a mapping: %w", ports.ErrInvalidInput)
	}

	// AST walk before struct decode blocks anchors, aliases, merges, and duplicate keys.
	if err := validateYAMLNode(&doc, ""); err != nil {
		return parsedAdapter{}, fmt.Errorf("%w (%w)", err, ports.ErrInvalidInput)
	}

	var cfg AdapterConfig
	strictDec := yaml.NewDecoder(bytes.NewReader(raw))
	strictDec.KnownFields(true)
	if err := strictDec.Decode(&cfg); err != nil {
		return parsedAdapter{}, fmt.Errorf("decode adapter YAML: %w (%w)", err, ports.ErrInvalidInput)
	}

	return validateAdapterConfig(cfg)
}

func validateYAMLNode(n *yaml.Node, path string) error {
	if n == nil {
		return nil
	}
	if n.Anchor != "" {
		return fmt.Errorf("YAML anchor %q at %s is not allowed", n.Anchor, displayPath(path))
	}
	if n.Kind == yaml.AliasNode {
		return fmt.Errorf("YAML alias %q at %s is not allowed", n.Value, displayPath(path))
	}
	if n.Tag == "!!merge" {
		return fmt.Errorf("YAML merge tag at %s is not allowed", displayPath(path))
	}

	switch n.Kind {
	case yaml.DocumentNode:
		for _, child := range n.Content {
			if err := validateYAMLNode(child, path); err != nil {
				return err
			}
		}
	case yaml.MappingNode:
		if len(n.Content)%2 != 0 {
			return fmt.Errorf("malformed YAML mapping at %s", displayPath(path))
		}
		seen := make(map[string]struct{}, len(n.Content)/2)
		for i := 0; i < len(n.Content); i += 2 {
			k := n.Content[i]
			v := n.Content[i+1]
			if err := validateYAMLNode(k, path); err != nil {
				return err
			}
			if k.Kind != yaml.ScalarNode {
				return fmt.Errorf("non-scalar YAML mapping key at %s is not allowed", displayPath(path))
			}
			if k.Tag == "!!merge" || k.Value == "<<" {
				return fmt.Errorf("YAML merge key %q at %s is not allowed", k.Value, displayPath(path))
			}
			dupKey := k.Tag + "\x00" + k.Value
			if _, exists := seen[dupKey]; exists {
				return fmt.Errorf("duplicate YAML mapping key %q at %s", k.Value, displayPath(path))
			}
			seen[dupKey] = struct{}{}

			childPath := k.Value
			if path != "" {
				childPath = path + "." + k.Value
			}
			if err := validateYAMLNode(v, childPath); err != nil {
				return err
			}
		}
	case yaml.SequenceNode:
		for idx, item := range n.Content {
			itemPath := fmt.Sprintf("%s[%d]", displayPath(path), idx)
			if err := validateYAMLNode(item, itemPath); err != nil {
				return err
			}
		}
	case yaml.ScalarNode:
	}
	return nil
}

func displayPath(path string) string {
	if path == "" {
		return "<root>"
	}
	return path
}

func validateAdapterConfig(cfg AdapterConfig) (parsedAdapter, error) {
	if strings.TrimSpace(cfg.ID) == "" || cfg.ID != strings.TrimSpace(cfg.ID) {
		return parsedAdapter{}, fmt.Errorf("adapter id is required and must not have leading/trailing whitespace: %w", ports.ErrInvalidInput)
	}
	if strings.TrimSpace(cfg.CLIBinary) == "" || cfg.CLIBinary != strings.TrimSpace(cfg.CLIBinary) {
		return parsedAdapter{}, fmt.Errorf("cli_binary is required and must not have leading/trailing whitespace: %w", ports.ErrInvalidInput)
	}
	if strings.TrimSpace(cfg.VersionRegex) == "" {
		return parsedAdapter{}, fmt.Errorf("version_regex is required: %w", ports.ErrInvalidInput)
	}
	versionRe, err := regexp.Compile(cfg.VersionRegex)
	if err != nil {
		return parsedAdapter{}, fmt.Errorf("compile version_regex %q: %w (%w)", cfg.VersionRegex, err, ports.ErrInvalidInput)
	}
	if len(cfg.ArgvTemplate) == 0 {
		return parsedAdapter{}, fmt.Errorf("argv_template must be non-empty: %w", ports.ErrInvalidInput)
	}
	for i, arg := range cfg.ArgvTemplate {
		if err := scanPlaceholders(arg); err != nil {
			return parsedAdapter{}, fmt.Errorf("argv_template[%d]: %w (%w)", i, err, ports.ErrInvalidInput)
		}
	}

	seenEnv := make(map[string]struct{}, len(cfg.EnvAllowlist))
	dedupEnv := make([]string, 0, len(cfg.EnvAllowlist))
	for i, name := range cfg.EnvAllowlist {
		if name == "" || strings.TrimSpace(name) != name || strings.Contains(name, "=") {
			return parsedAdapter{}, fmt.Errorf("env_allowlist[%d] %q is invalid: %w", i, name, ports.ErrInvalidInput)
		}
		if _, exists := seenEnv[name]; !exists {
			seenEnv[name] = struct{}{}
			dedupEnv = append(dedupEnv, name)
		}
	}
	cfg.EnvAllowlist = dedupEnv

	if cfg.StreamParser.EventFormat == "" {
		cfg.StreamParser.EventFormat = "jsonl"
	} else if cfg.StreamParser.EventFormat != "jsonl" {
		return parsedAdapter{}, fmt.Errorf("unsupported stream_parser.event_format %q (only \"jsonl\" is supported): %w", cfg.StreamParser.EventFormat, ports.ErrInvalidInput)
	}

	cfg.ArgvTemplate = append([]string(nil), cfg.ArgvTemplate...)
	cfg.StreamParser.ErrorSignatures = append([]string(nil), cfg.StreamParser.ErrorSignatures...)

	return parsedAdapter{
		config:       cfg,
		versionRegex: versionRe,
	}, nil
}

var textTemplateKeywords = []string{
	"if", "else", "end", "range", "with", "define", "template", "block",
}

func scanPlaceholders(s string) error {
	i := 0
	for i < len(s) {
		openRel := strings.Index(s[i:], "{{")
		closeRel := strings.Index(s[i:], "}}")

		if closeRel != -1 && (openRel == -1 || closeRel < openRel) {
			return fmt.Errorf("unmatched closing '}}' in %q", s)
		}
		if openRel == -1 {
			break
		}

		openIdx := i + openRel
		afterOpen := s[openIdx+2:]
		if strings.HasPrefix(afterOpen, "-") {
			return fmt.Errorf("text/template syntax '{{-' is not allowed in %q", s)
		}

		nextClose := strings.Index(afterOpen, "}}")
		if nextClose == -1 {
			return fmt.Errorf("unclosed placeholder '{{' in %q", s)
		}
		if nestedOpen := strings.Index(afterOpen[:nextClose], "{{"); nestedOpen != -1 {
			return fmt.Errorf("nested or unclosed placeholder '{{' in %q", s)
		}

		inner := afterOpen[:nextClose]
		if strings.HasSuffix(inner, "-") {
			return fmt.Errorf("text/template syntax '-}}' is not allowed in %q", s)
		}

		trimmed := strings.TrimSpace(inner)
		if strings.HasPrefix(trimmed, ".") || strings.HasPrefix(trimmed, "$") {
			return fmt.Errorf("text/template expression %q is not allowed (only {{prompt}} and {{worktree}})", "{{"+inner+"}}")
		}
		for _, kw := range textTemplateKeywords {
			if trimmed == kw || strings.HasPrefix(trimmed, kw+" ") || strings.HasPrefix(trimmed, kw+"\t") || strings.HasPrefix(trimmed, kw+"(") {
				return fmt.Errorf("text/template construct %q is not allowed (only {{prompt}} and {{worktree}})", "{{"+inner+"}}")
			}
		}

		if inner != "prompt" && inner != "worktree" {
			return fmt.Errorf("unknown placeholder %q (only {{prompt}} and {{worktree}} are allowed)", "{{"+inner+"}}")
		}

		i = openIdx + 2 + nextClose + 2
	}
	return nil
}
