package murano

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"gondolier/fondamenta/netguard"
)

const (
	muranoExecTimeout = 30 * time.Second
	muranoMaxOutBytes = 4 << 20 // 4 MiB
)

// isolatedExecEnv builds a minimal environment for helm/kustomize subprocesses
// so host secrets (GONDOLIER_*, cloud keys, tokens) are never exposed to templates or plugins.
func isolatedExecEnv(tmpDir string) []string {
	pathVal := os.Getenv("PATH")
	if pathVal == "" {
		pathVal = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
	}
	return []string{
		"PATH=" + pathVal,
		"HOME=" + tmpDir,
		"TMPDIR=" + tmpDir,
		"XDG_CACHE_HOME=" + filepath.Join(tmpDir, ".cache"),
		"XDG_CONFIG_HOME=" + filepath.Join(tmpDir, ".config"),
		"HELM_CACHE_HOME=" + filepath.Join(tmpDir, ".helm-cache"),
		"HELM_CONFIG_HOME=" + filepath.Join(tmpDir, ".helm-config"),
		"HELM_DATA_HOME=" + filepath.Join(tmpDir, ".helm-data"),
		"HELM_PLUGINS=" + filepath.Join(tmpDir, ".helm-plugins-disabled"),
	}
}

// validateLocalChartPath rejects arbitrary host filesystem paths unless explicitly permitted.
func validateLocalChartPath(p string) error {
	if strings.TrimSpace(p) == "" {
		return nil
	}
	if !strings.EqualFold(strings.TrimSpace(os.Getenv("GONDOLIER_MURANO_ALLOW_LOCAL_PATHS")), "true") {
		return fmt.Errorf("local chartPath is disabled by security policy (set GONDOLIER_MURANO_ALLOW_LOCAL_PATHS=true to enable)")
	}
	clean := filepath.Clean(p)
	if base := strings.TrimSpace(os.Getenv("GONDOLIER_MURANO_ALLOWED_BASE_DIR")); base != "" {
		cleanBase := filepath.Clean(base)
		if clean != cleanBase && !strings.HasPrefix(clean, cleanBase+string(os.PathSeparator)) {
			return fmt.Errorf("chartPath %q escapes allowed base directory", p)
		}
	}
	return nil
}

// validateHelmRepoURL ensures remote Helm repo URLs satisfy SSRF/egress policy.
func validateHelmRepoURL(raw string) error {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	if err := netguard.ValidateURL(raw); err != nil {
		return fmt.Errorf("helm repoUrl rejected: %w", err)
	}
	return nil
}

// validateOverrideKey prevents flag injection or malformed keys in `helm --set`.
func validateOverrideKey(k string) error {
	if k == "" || strings.HasPrefix(k, "-") || strings.ContainsAny(k, "\r\n\x00=") {
		return fmt.Errorf("invalid override key %q", k)
	}
	return nil
}

// runCommandSandboxed executes a binary with an isolated environment, hard timeout, and capped output.
func runCommandSandboxed(ctx context.Context, tmpDir, name string, args ...string) (string, error) {
	runCtx, cancel := context.WithTimeout(ctx, muranoExecTimeout)
	defer cancel()

	cmd := exec.CommandContext(runCtx, name, args...)
	cmd.Dir = tmpDir
	cmd.Env = isolatedExecEnv(tmpDir)

	var buf limitedBuffer
	buf.limit = muranoMaxOutBytes
	cmd.Stdout = &buf
	cmd.Stderr = &buf

	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("%s failed: %s", name, strings.TrimSpace(buf.String()))
	}
	return buf.String(), nil
}

type limitedBuffer struct {
	bytes.Buffer
	limit int
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	rem := b.limit - b.Len()
	if rem <= 0 {
		return 0, io.ErrShortWrite
	}
	if len(p) > rem {
		_, _ = b.Buffer.Write(p[:rem])
		return 0, io.ErrShortWrite
	}
	return b.Buffer.Write(p)
}
