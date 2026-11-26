package gdlcli

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// ContextEntry stores connection settings for a named Gondolier environment.
type ContextEntry struct {
	DoganaURL string `json:"doganaUrl"`
	User      string `json:"user,omitempty"`
	AuthToken string `json:"authToken,omitempty"`
}

// LocalConfig is persisted at ~/.gondolier/config.json (mode 0600).
type LocalConfig struct {
	CurrentContext string                  `json:"currentContext,omitempty"`
	Contexts       map[string]ContextEntry `json:"contexts,omitempty"`
}

func configPath() string {
	if p := strings.TrimSpace(os.Getenv("GONDOLIER_CLI_CONFIG")); p != "" {
		return p
	}
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return ".gondolier-config.json"
	}
	return filepath.Join(home, ".gondolier", "config.json")
}

// LoadLocalConfig reads ~/.gondolier/config.json (returning an empty config if missing).
func LoadLocalConfig() (LocalConfig, error) {
	lc := LocalConfig{Contexts: make(map[string]ContextEntry)}
	raw, err := os.ReadFile(configPath())
	if err != nil {
		if os.IsNotExist(err) {
			return lc, nil
		}
		return lc, err
	}
	if len(raw) == 0 {
		return lc, nil
	}
	if err := json.Unmarshal(raw, &lc); err != nil {
		return lc, fmt.Errorf("parse %s: %w", configPath(), err)
	}
	if lc.Contexts == nil {
		lc.Contexts = make(map[string]ContextEntry)
	}
	return lc, nil
}

// SaveLocalConfig persists LocalConfig atomically with 0700 dir / 0600 file permissions.
func SaveLocalConfig(lc LocalConfig) error {
	p := configPath()
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return err
	}
	b, err := json.MarshalIndent(lc, "", "  ")
	if err != nil {
		return err
	}
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, p)
}

func (lc LocalConfig) sortedContextNames() []string {
	names := make([]string, 0, len(lc.Contexts))
	for k := range lc.Contexts {
		names = append(names, k)
	}
	sort.Strings(names)
	return names
}
