package vaporetto

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"gondolier/fondamenta/crypto"
	"gondolier/fondamenta/model"
)

const (
	inClusterTokenPath = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	inClusterCAPath    = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
)

// InClusterAvailable returns true when running inside a Kubernetes pod with a mounted ServiceAccount.
func InClusterAvailable() bool {
	if os.Getenv("GONDOLIER_DISABLE_INCLUSTER_K8S") == "true" {
		return false
	}
	if os.Getenv("KUBERNETES_SERVICE_HOST") == "" {
		return false
	}
	_, err := os.Stat(inClusterTokenPath)
	return err == nil
}

func isLiveK8sAccount(acc model.Account) bool {
	if acc.CloudProvider != "kubernetes" && acc.Type != "kubernetes" {
		return false
	}
	if acc.LiveKubernetes || strings.TrimSpace(acc.Kubeconfig) != "" {
		return true
	}
	if acc.LiveKubectl && (acc.APIServerURL != "" || InClusterAvailable()) {
		return true
	}
	return false
}

func checkAccountNamespace(acc model.Account, ns string) error {
	if len(acc.AllowedNamespaces) == 0 {
		return nil
	}
	if ns == "" {
		ns = "default"
	}
	if slices.Contains(acc.AllowedNamespaces, "*") || slices.Contains(acc.AllowedNamespaces, ns) {
		return nil
	}
	return fmt.Errorf("namespace %q is not permitted for account %q (allowed: %s)", ns, acc.Name, strings.Join(acc.AllowedNamespaces, ", "))
}

// k8sClient talks directly to the Kubernetes API Server over HTTPS/HTTP using the Go standard library.
type k8sClient struct {
	baseURL    string
	token      string
	tokenFile  string
	basicUser  string
	basicPass  string
	transport  *http.Transport
	httpClient *http.Client
}

type cachedK8sClient struct {
	fingerprint string
	client      *k8sClient
}

func (c *k8sClient) close() {
	if c != nil && c.transport != nil {
		c.transport.CloseIdleConnections()
	}
}

func k8sClientFingerprint(acc model.Account) string {
	h := sha256.New()
	fmt.Fprintf(h, "%s|%s|%s|%s|%s|%t",
		acc.APIServerURL, acc.BearerToken, acc.Kubeconfig, acc.Context, acc.CAFile, acc.InsecureSkipVerify)
	return hex.EncodeToString(h.Sum(nil))
}

// getK8sClient returns a cached, connection-pooled Kubernetes API client for the given account.
// If the account's connection or credential configuration changes, the old transport's idle
// connections are closed before creating a replacement client.
func (s *Server) getK8sClient(acc model.Account) (*k8sClient, error) {
	fp := k8sClientFingerprint(acc)
	s.k8sClientsMu.Lock()
	if s.k8sClients != nil {
		if entry, ok := s.k8sClients[acc.Name]; ok && entry.fingerprint == fp {
			cli := entry.client
			s.k8sClientsMu.Unlock()
			return cli, nil
		}
	}
	s.k8sClientsMu.Unlock()

	cli, err := newK8sClient(acc)
	if err != nil {
		return nil, err
	}

	s.k8sClientsMu.Lock()
	if s.k8sClients == nil {
		s.k8sClients = make(map[string]*cachedK8sClient)
	}
	if prev, ok := s.k8sClients[acc.Name]; ok {
		if prev.fingerprint == fp {
			// Another goroutine raced and cached an identical client; close our duplicate.
			existing := prev.client
			s.k8sClientsMu.Unlock()
			cli.close()
			return existing, nil
		}
		prev.client.close()
	}
	s.k8sClients[acc.Name] = &cachedK8sClient{
		fingerprint: fp,
		client:      cli,
	}
	s.k8sClientsMu.Unlock()
	return cli, nil
}

func (s *Server) invalidateK8sClient(accountName string) {
	if accountName == "" {
		return
	}
	s.k8sClientsMu.Lock()
	if prev, ok := s.k8sClients[accountName]; ok {
		prev.client.close()
		delete(s.k8sClients, accountName)
	}
	s.k8sClientsMu.Unlock()
}

func newK8sClient(acc model.Account) (*k8sClient, error) {
	baseURL := strings.TrimRight(acc.APIServerURL, "/")
	token, err := crypto.OpenFromEnv(acc.BearerToken)
	if err != nil {
		return nil, fmt.Errorf("decrypt account %q bearerToken: %w", acc.Name, err)
	}
	tokenFile := ""
	caFile := acc.CAFile
	basicUser := ""
	basicPass := ""

	tlsCfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: acc.InsecureSkipVerify,
	}

	if strings.TrimSpace(acc.Kubeconfig) != "" {
		rawKC, err := crypto.OpenFromEnv(acc.Kubeconfig)
		if err != nil {
			return nil, fmt.Errorf("decrypt account %q kubeconfig: %w", acc.Name, err)
		}
		pk, err := parseKubeconfig(rawKC, acc.Context)
		if err != nil {
			return nil, fmt.Errorf("parse account %q kubeconfig: %w", acc.Name, err)
		}
		if baseURL == "" {
			baseURL = pk.Server
		}
		if token == "" {
			token = pk.Token
		}
		basicUser = pk.Username
		basicPass = pk.Password
		if err := pk.applyTLS(tlsCfg); err != nil {
			return nil, fmt.Errorf("configure TLS for account %q: %w", acc.Name, err)
		}
	}

	if baseURL == "" {
		host := os.Getenv("KUBERNETES_SERVICE_HOST")
		port := os.Getenv("KUBERNETES_SERVICE_PORT")
		if host == "" {
			return nil, fmt.Errorf("kubernetes API server URL not configured and KUBERNETES_SERVICE_HOST is empty")
		}
		if port == "" {
			port = "443"
		}
		if strings.Contains(host, ":") {
			baseURL = fmt.Sprintf("https://[%s]:%s", host, port)
		} else {
			baseURL = fmt.Sprintf("https://%s:%s", host, port)
		}
		if token == "" {
			tokenFile = inClusterTokenPath
		}
		if caFile == "" {
			caFile = inClusterCAPath
		}
	}

	if caFile != "" {
		if pemBytes, err := os.ReadFile(caFile); err == nil && len(pemBytes) > 0 {
			pool := x509.NewCertPool()
			if pool.AppendCertsFromPEM(pemBytes) {
				tlsCfg.RootCAs = pool
			}
		}
	}

	tr := &http.Transport{
		TLSClientConfig:       tlsCfg,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          32,
		MaxIdleConnsPerHost:   10,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}

	return &k8sClient{
		baseURL:   baseURL,
		token:     token,
		tokenFile: tokenFile,
		basicUser: basicUser,
		basicPass: basicPass,
		transport: tr,
		httpClient: &http.Client{
			Timeout:   20 * time.Second,
			Transport: tr,
		},
	}, nil
}

func (c *k8sClient) bearerToken() string {
	if c.token != "" {
		return c.token
	}
	if c.tokenFile != "" {
		if raw, err := os.ReadFile(c.tokenFile); err == nil {
			return strings.TrimSpace(string(raw))
		}
	}
	return ""
}

func (c *k8sClient) do(ctx context.Context, method, path, contentType string, body []byte, out any) (int, error) {
	var rdr io.Reader
	if len(body) > 0 {
		rdr = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, rdr)
	if err != nil {
		return 0, err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	req.Header.Set("Accept", "application/json")
	if tok := c.bearerToken(); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	} else if c.basicUser != "" {
		req.SetBasicAuth(c.basicUser, c.basicPass)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return resp.StatusCode, err
	}
	if resp.StatusCode >= 400 {
		return resp.StatusCode, fmt.Errorf("k8s %s %s -> HTTP %d: %s", method, path, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if out != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return resp.StatusCode, fmt.Errorf("decode k8s %s: %w", path, err)
		}
	}
	return resp.StatusCode, nil
}

type k8sDocHeader struct {
	APIVersion string
	Kind       string
	Name       string
	Namespace  string
	Raw        []byte
}

// resolveK8sResourcePath builds the Kubernetes REST URL for a given apiVersion, kind, namespace, and object name.
func resolveK8sResourcePath(apiVersion, kind, namespace, name string) (string, error) {
	if apiVersion == "" {
		apiVersion = defaultAPIVersionForKind(kind)
	}
	plural, namespaced := pluralForKind(kind)
	if plural == "" {
		return "", fmt.Errorf("unsupported kubernetes kind %q", kind)
	}

	var prefix string
	if apiVersion == "v1" {
		prefix = "/api/v1"
	} else {
		prefix = "/apis/" + apiVersion
	}

	if namespaced {
		if namespace == "" {
			namespace = "default"
		}
		if name == "" {
			return fmt.Sprintf("%s/namespaces/%s/%s", prefix, url.PathEscape(namespace), plural), nil
		}
		return fmt.Sprintf("%s/namespaces/%s/%s/%s", prefix, url.PathEscape(namespace), plural, url.PathEscape(name)), nil
	}
	if name == "" {
		return fmt.Sprintf("%s/%s", prefix, plural), nil
	}
	return fmt.Sprintf("%s/%s/%s", prefix, plural, url.PathEscape(name)), nil
}

func defaultAPIVersionForKind(kind string) string {
	switch strings.ToLower(kind) {
	case "deployment", "replicaset", "statefulset", "daemonset":
		return "apps/v1"
	case "ingress", "networkpolicy":
		return "networking.k8s.io/v1"
	case "job", "cronjob":
		return "batch/v1"
	case "horizontalpodautoscaler":
		return "autoscaling/v2"
	case "poddisruptionbudget":
		return "policy/v1"
	case "role", "rolebinding", "clusterrole", "clusterrolebinding":
		return "rbac.authorization.k8s.io/v1"
	case "httproute", "gateway":
		return "gateway.networking.k8s.io/v1"
	default:
		return "v1"
	}
}

func pluralForKind(kind string) (plural string, namespaced bool) {
	switch strings.ToLower(kind) {
	case "pod", "pods":
		return "pods", true
	case "service", "services", "svc":
		return "services", true
	case "configmap", "configmaps", "cm":
		return "configmaps", true
	case "secret", "secrets":
		return "secrets", true
	case "serviceaccount", "serviceaccounts", "sa":
		return "serviceaccounts", true
	case "persistentvolumeclaim", "persistentvolumeclaims", "pvc":
		return "persistentvolumeclaims", true
	case "namespace", "namespaces", "ns":
		return "namespaces", false
	case "deployment", "deployments", "deploy":
		return "deployments", true
	case "replicaset", "replicasets", "rs":
		return "replicasets", true
	case "statefulset", "statefulsets", "sts":
		return "statefulsets", true
	case "daemonset", "daemonsets", "ds":
		return "daemonsets", true
	case "job", "jobs":
		return "jobs", true
	case "cronjob", "cronjobs":
		return "cronjobs", true
	case "ingress", "ingresses", "ing":
		return "ingresses", true
	case "httproute", "httproutes":
		return "httproutes", true
	case "gateway", "gateways", "gtw":
		return "gateways", true
	case "networkpolicy", "networkpolicies":
		return "networkpolicies", true
	case "horizontalpodautoscaler", "horizontalpodautoscalers", "hpa":
		return "horizontalpodautoscalers", true
	case "poddisruptionbudget", "poddisruptionbudgets", "pdb":
		return "poddisruptionbudgets", true
	case "role", "roles":
		return "roles", true
	case "rolebinding", "rolebindings":
		return "rolebindings", true
	case "clusterrole", "clusterroles":
		return "clusterroles", false
	case "clusterrolebinding", "clusterrolebindings":
		return "clusterrolebindings", false
	default:
		return "", true
	}
}

// parseYAMLDocuments splits multi-document YAML and extracts top-level apiVersion, kind, metadata.name, and metadata.namespace.
func parseYAMLDocuments(rawYAML string) []k8sDocHeader {
	norm := strings.ReplaceAll(rawYAML, "\r\n", "\n")
	chunks := strings.Split("\n"+norm, "\n---")
	var docs []k8sDocHeader
	for _, chunk := range chunks {
		trimmed := strings.TrimSpace(chunk)
		if trimmed == "" {
			continue
		}
		var hdr k8sDocHeader
		inMeta := false
		metaIndent := -1
		for _, line := range strings.Split(chunk, "\n") {
			clean := line
			if idx := strings.Index(clean, "#"); idx >= 0 {
				clean = clean[:idx]
			}
			if strings.TrimSpace(clean) == "" {
				continue
			}
			indent := len(clean) - len(strings.TrimLeft(clean, " "))
			kv := strings.TrimSpace(clean)

			if indent == 0 {
				inMeta = false
				if v, ok := cutYAMLKey(kv, "apiVersion"); ok {
					hdr.APIVersion = v
				} else if v, ok := cutYAMLKey(kv, "kind"); ok {
					hdr.Kind = v
				} else if kv == "metadata:" {
					inMeta = true
					metaIndent = -1
				}
			} else if inMeta {
				if metaIndent == -1 {
					metaIndent = indent
				}
				if indent == metaIndent {
					if v, ok := cutYAMLKey(kv, "name"); ok {
						hdr.Name = v
					} else if v, ok := cutYAMLKey(kv, "namespace"); ok {
						hdr.Namespace = v
					}
				}
			}
		}
		if hdr.Kind != "" && hdr.Name != "" {
			hdr.Raw = []byte(trimmed + "\n")
			docs = append(docs, hdr)
		}
	}
	return docs
}

func cutYAMLKey(line, key string) (string, bool) {
	prefix := key + ":"
	if !strings.HasPrefix(line, prefix) {
		return "", false
	}
	val := strings.TrimSpace(strings.TrimPrefix(line, prefix))
	val = strings.Trim(val, `"'`)
	return val, true
}

func buildSynthesizedDeployment(app, name, namespace, image string, replicas int, port int) map[string]any {
	if port <= 0 {
		port = 8080
	}
	labels := map[string]string{
		"app":                          name,
		"app.kubernetes.io/name":       name,
		"app.kubernetes.io/managed-by": "gondolier",
		"app.gondolier.io/application": app,
	}
	return map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata": map[string]any{
			"name":      name,
			"namespace": namespace,
			"labels":    labels,
		},
		"spec": map[string]any{
			"replicas": replicas,
			"selector": map[string]any{
				"matchLabels": map[string]string{"app": name},
			},
			"template": map[string]any{
				"metadata": map[string]any{
					"labels": labels,
				},
				"spec": map[string]any{
					"containers": []map[string]any{
						{
							"name":  name,
							"image": image,
							"ports": []map[string]any{{"containerPort": port}},
						},
					},
				},
			},
		},
	}
}

// applyLiveManifests applies YAML or JSON manifests to the Kubernetes API via Server-Side Apply.
func (s *Server) applyLiveManifests(ctx context.Context, acc model.Account, app, defaultNS string, p map[string]any, task *model.VaporettoTask) ([]string, error) {
	cli, err := s.getK8sClient(acc)
	if err != nil {
		return nil, err
	}

	var docs []k8sDocHeader
	if rawYAML := extractRawYAML(p); rawYAML != "" {
		docs = parseYAMLDocuments(rawYAML)
	}
	if len(docs) == 0 {
		manifests := extractManifests(p)
		if len(manifests) == 0 {
			name := strVal(p, "name", app)
			replicas := intVal(p, "replicas", 2)
			image := strVal(p, "image", "nginx:latest")
			port := intVal(p, "port", 8080)
			manifests = []map[string]any{buildSynthesizedDeployment(app, name, defaultNS, image, replicas, port)}
		}
		for _, m := range manifests {
			apiVer := strVal(m, "apiVersion", "")
			kind := strVal(m, "kind", "Deployment")
			meta, _ := m["metadata"].(map[string]any)
			if meta == nil {
				meta = map[string]any{}
				m["metadata"] = meta
			}
			name := strVal(meta, "name", app)
			ns := strVal(meta, "namespace", defaultNS)
			meta["name"] = name
			if _, namespaced := pluralForKind(kind); namespaced {
				meta["namespace"] = ns
			}
			labels, _ := meta["labels"].(map[string]any)
			if labels == nil {
				labels = map[string]any{}
			}
			if _, ok := labels["app.gondolier.io/application"]; !ok {
				labels["app.gondolier.io/application"] = app
			}
			labels["app.kubernetes.io/managed-by"] = "gondolier"
			meta["labels"] = labels

			// Ensure minimal Deployment spec has selector & container if shorthand was passed
			if strings.EqualFold(kind, "Deployment") {
				spec, _ := m["spec"].(map[string]any)
				if spec == nil {
					spec = map[string]any{}
					m["spec"] = spec
				}
				if _, hasTmpl := spec["template"]; !hasTmpl {
					full := buildSynthesizedDeployment(app, name, ns, strVal(p, "image", "nginx:latest"), intVal(spec, "replicas", intVal(p, "replicas", 2)), 8080)
					m = full
				}
			}

			rawBytes, err := json.Marshal(m)
			if err != nil {
				return nil, err
			}
			docs = append(docs, k8sDocHeader{
				APIVersion: apiVer,
				Kind:       kind,
				Name:       name,
				Namespace:  ns,
				Raw:        rawBytes,
			})
		}
	}

	var deployed []string
	var touchedNS []string
	for _, doc := range docs {
		ns := doc.Namespace
		if ns == "" {
			ns = defaultNS
		}
		if _, namespaced := pluralForKind(doc.Kind); namespaced {
			if err := checkAccountNamespace(acc, ns); err != nil {
				return nil, err
			}
		}
		resPath, err := resolveK8sResourcePath(doc.APIVersion, doc.Kind, ns, doc.Name)
		if err != nil {
			return nil, err
		}
		// Ensure namespace exists before applying namespaced resources.
		if _, namespaced := pluralForKind(doc.Kind); namespaced && ns != "" && ns != "default" {
			nsBody, _ := json.Marshal(map[string]any{
				"apiVersion": "v1",
				"kind":       "Namespace",
				"metadata":   map[string]any{"name": ns},
			})
			_, _ = cli.do(ctx, http.MethodPatch, "/api/v1/namespaces/"+url.PathEscape(ns)+"?fieldManager=gondolier&force=true", "application/apply-patch+yaml", nsBody, nil)
			if !slices.Contains(touchedNS, ns) {
				touchedNS = append(touchedNS, ns)
			}
		}

		ssaPath := resPath + "?fieldManager=gondolier&force=true"
		if _, err := cli.do(ctx, http.MethodPatch, ssaPath, "application/apply-patch+yaml", doc.Raw, nil); err != nil {
			return nil, err
		}
		fullName := fmt.Sprintf("%s %s", strings.ToLower(doc.Kind), doc.Name)
		deployed = append(deployed, fullName)
		s.appendHistory(task, "K8S_APPLY", fmt.Sprintf("Applied %s in namespace %s via Kubernetes API", fullName, ns))
	}

	// Track any newly used namespaces on the account so background sync watches them too.
	if len(touchedNS) > 0 {
		changed := false
		for _, ns := range touchedNS {
			if !slices.Contains(acc.Namespaces, ns) {
				acc.Namespaces = append(acc.Namespaces, ns)
				changed = true
			}
			if !slices.Contains(acc.Regions, ns) {
				acc.Regions = append(acc.Regions, ns)
				changed = true
			}
		}
		if changed {
			_ = s.accounts.PutNoHistory(acc.Name, acc)
		}
	}

	// Immediately synchronize live state from Kubernetes API so callers see real objects right away.
	_ = s.SyncKubernetesAccount(ctx, acc)
	return deployed, nil
}

func (s *Server) scaleLiveManifest(ctx context.Context, acc model.Account, ns, manifestName string, replicas int, task *model.VaporettoTask) error {
	if err := checkAccountNamespace(acc, ns); err != nil {
		return err
	}
	cli, err := s.getK8sClient(acc)
	if err != nil {
		return err
	}
	kind, objName := splitManifestName(manifestName)
	resPath, err := resolveK8sResourcePath("", kind, ns, objName)
	if err != nil {
		return err
	}
	patch, _ := json.Marshal(map[string]any{
		"spec": map[string]any{"replicas": replicas},
	})
	if _, err := cli.do(ctx, http.MethodPatch, resPath+"/scale", "application/merge-patch+json", patch, nil); err != nil {
		return err
	}
	s.appendHistory(task, "K8S_SCALE", fmt.Sprintf("Scaled %s in namespace %s to %d replicas via Kubernetes API", manifestName, ns, replicas))
	_ = s.SyncKubernetesAccount(ctx, acc)
	return nil
}

func (s *Server) deleteLiveManifest(ctx context.Context, acc model.Account, ns, manifestName string, task *model.VaporettoTask) error {
	if err := checkAccountNamespace(acc, ns); err != nil {
		return err
	}
	cli, err := s.getK8sClient(acc)
	if err != nil {
		return err
	}
	kind, objName := splitManifestName(manifestName)
	resPath, err := resolveK8sResourcePath("", kind, ns, objName)
	if err != nil {
		return err
	}
	status, err := cli.do(ctx, http.MethodDelete, resPath, "", nil, nil)
	if err != nil && status != http.StatusNotFound {
		return err
	}
	s.appendHistory(task, "K8S_DELETE", fmt.Sprintf("Deleted %s in namespace %s via Kubernetes API", manifestName, ns))
	_ = s.SyncKubernetesAccount(ctx, acc)
	return nil
}

func splitManifestName(manifestName string) (kind, name string) {
	parts := strings.Fields(strings.TrimSpace(manifestName))
	if len(parts) == 2 {
		return parts[0], parts[1]
	}
	return "Deployment", manifestName
}

// StartSyncLoop continuously synchronizes real Kubernetes Deployments, Pods, and Services into Vaporetto's cache.
func (s *Server) StartSyncLoop(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 3 * time.Second
	}
	s.SyncAllKubernetes(ctx)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.SyncAllKubernetes(ctx)
		}
	}
}

// SyncAllKubernetes syncs all Kubernetes accounts that have live API access enabled.
func (s *Server) SyncAllKubernetes(ctx context.Context) int {
	synced := 0
	for _, acc := range s.accounts.List() {
		if !isLiveK8sAccount(acc) {
			continue
		}
		if err := s.SyncKubernetesAccount(ctx, acc); err != nil {
			slog.Debug("vaporetto k8s sync warning", "account", acc.Name, "err", err)
		} else {
			synced++
		}
	}
	return synced
}

type k8sDeploymentList struct {
	Items []k8sDeploymentItem `json:"items"`
}

type k8sDeploymentItem struct {
	Metadata struct {
		Name              string            `json:"name"`
		Namespace         string            `json:"namespace"`
		CreationTimestamp string            `json:"creationTimestamp"`
		Generation        int               `json:"generation"`
		Labels            map[string]string `json:"labels"`
		Annotations       map[string]string `json:"annotations"`
	} `json:"metadata"`
	Spec struct {
		Replicas *int `json:"replicas"`
		Selector struct {
			MatchLabels map[string]string `json:"matchLabels"`
		} `json:"selector"`
		Template struct {
			Spec struct {
				Containers []struct {
					Name  string `json:"name"`
					Image string `json:"image"`
				} `json:"containers"`
			} `json:"spec"`
		} `json:"template"`
	} `json:"spec"`
}

type k8sPodList struct {
	Items []k8sPodItem `json:"items"`
}

type k8sPodItem struct {
	Metadata struct {
		Name              string            `json:"name"`
		Namespace         string            `json:"namespace"`
		CreationTimestamp string            `json:"creationTimestamp"`
		DeletionTimestamp string            `json:"deletionTimestamp"`
		Labels            map[string]string `json:"labels"`
	} `json:"metadata"`
	Spec struct {
		NodeName string `json:"nodeName"`
	} `json:"spec"`
	Status struct {
		Phase      string `json:"phase"`
		PodIP      string `json:"podIP"`
		Conditions []struct {
			Type   string `json:"type"`
			Status string `json:"status"`
		} `json:"conditions"`
		ContainerStatuses []struct {
			RestartCount int  `json:"restartCount"`
			Ready        bool `json:"ready"`
			State        struct {
				Waiting *struct {
					Reason string `json:"reason"`
				} `json:"waiting"`
			} `json:"state"`
		} `json:"containerStatuses"`
	} `json:"status"`
}

type k8sServiceList struct {
	Items []struct {
		Metadata struct {
			Name      string            `json:"name"`
			Namespace string            `json:"namespace"`
			Labels    map[string]string `json:"labels"`
		} `json:"metadata"`
		Spec struct {
			Type      string `json:"type"`
			ClusterIP string `json:"clusterIP"`
			Ports     []struct {
				Port int `json:"port"`
			} `json:"ports"`
		} `json:"spec"`
		Status struct {
			LoadBalancer struct {
				Ingress []struct {
					IP       string `json:"ip"`
					Hostname string `json:"hostname"`
				} `json:"ingress"`
			} `json:"loadBalancer"`
		} `json:"status"`
	} `json:"items"`
}

// SyncKubernetesAccount queries Deployments, Pods, and Services in acc.Namespaces and reconciles Vaporetto's cache.
func (s *Server) SyncKubernetesAccount(ctx context.Context, acc model.Account) error {
	cli, err := s.getK8sClient(acc)
	if err != nil {
		return err
	}
	namespaces := acc.Namespaces
	if len(namespaces) == 0 {
		namespaces = []string{"default"}
	}

	type existingEntry struct {
		region string
		raw    []byte
	}
	existingSG := make(map[string]existingEntry)
	for _, sg := range s.serverGroups.List() {
		if sg.Account == acc.Name {
			if raw, err := json.Marshal(sg); err == nil {
				existingSG[sgKey(sg.Account, sg.Region, sg.Name)] = existingEntry{region: sg.Region, raw: raw}
			}
		}
	}
	existingLB := make(map[string]existingEntry)
	for _, lb := range s.loadBalancers.List() {
		if lb.Account == acc.Name {
			if raw, err := json.Marshal(lb); err == nil {
				existingLB[sgKey(lb.Account, lb.Region, lb.Name)] = existingEntry{region: lb.Region, raw: raw}
			}
		}
	}

	seenSGKeys := make(map[string]bool)
	seenLBKeys := make(map[string]bool)
	syncedNS := make(map[string]bool)

	for _, ns := range namespaces {
		var depList k8sDeploymentList
		stCode, err := cli.do(ctx, http.MethodGet, "/apis/apps/v1/namespaces/"+url.PathEscape(ns)+"/deployments", "", nil, &depList)
		if err != nil {
			if stCode == http.StatusNotFound {
				syncedNS[ns] = true
				continue
			}
			return err
		}
		var podList k8sPodList
		_, _ = cli.do(ctx, http.MethodGet, "/api/v1/namespaces/"+url.PathEscape(ns)+"/pods", "", nil, &podList)

		var svcList k8sServiceList
		_, _ = cli.do(ctx, http.MethodGet, "/api/v1/namespaces/"+url.PathEscape(ns)+"/services", "", nil, &svcList)

		syncedNS[ns] = true

		s.mu.Lock()
		for _, dep := range depList.Items {
			app := inferApplicationName(dep.Metadata.Labels, dep.Metadata.Name)
			desired := 1
			if dep.Spec.Replicas != nil {
				desired = *dep.Spec.Replicas
			}
			image := ""
			if len(dep.Spec.Template.Spec.Containers) > 0 {
				image = dep.Spec.Template.Spec.Containers[0].Image
			}
			seq := max(dep.Metadata.Generation, 1)
			if revStr := dep.Metadata.Annotations["deployment.kubernetes.io/revision"]; revStr != "" {
				if rev, convErr := strconv.Atoi(revStr); convErr == nil {
					seq = rev
				}
			}

			createdMs := model.NowMillis()
			if t, tErr := time.Parse(time.RFC3339, dep.Metadata.CreationTimestamp); tErr == nil {
				createdMs = t.UnixMilli()
			}

			var instances []model.Instance
			for _, pod := range podList.Items {
				if !labelsMatch(dep.Spec.Selector.MatchLabels, pod.Metadata.Labels) {
					continue
				}
				launchMs := createdMs
				if pt, ptErr := time.Parse(time.RFC3339, pod.Metadata.CreationTimestamp); ptErr == nil {
					launchMs = pt.UnixMilli()
				}
				restarts := 0
				for _, cs := range pod.Status.ContainerStatuses {
					restarts += cs.RestartCount
				}
				instances = append(instances, model.Instance{
					ID:          pod.Metadata.Name,
					Name:        pod.Metadata.Name,
					HealthState: classifyPodHealth(pod),
					Zone:        pod.Spec.NodeName,
					LaunchTime:  launchMs,
					PrivateIP:   pod.Status.PodIP,
					Metadata: map[string]string{
						"phase":    pod.Status.Phase,
						"restarts": strconv.Itoa(restarts),
					},
				})
			}

			fullName := "deployment " + dep.Metadata.Name
			key := sgKey(acc.Name, ns, fullName)
			seenSGKeys[key] = true

			labels := make(map[string]string, len(dep.Metadata.Labels)+2)
			for k, v := range dep.Metadata.Labels {
				labels[k] = v
			}
			labels["kind"] = "Deployment"
			labels["namespace"] = ns

			sg := model.ServerGroup{
				Name:           fullName,
				Cluster:        fullName,
				Application:    app,
				Account:        acc.Name,
				Region:         ns,
				CloudProvider:  "kubernetes",
				Type:           "kubernetes",
				Sequence:       seq,
				Disabled:       desired == 0,
				CreatedTime:    createdMs,
				Image:          image,
				Capacity:       model.Capacity{Min: desired, Max: desired, Desired: desired},
				InstanceCounts: countInstances(instances),
				Instances:      instances,
				Labels:         labels,
			}
			if raw, err := json.Marshal(sg); err != nil || !bytes.Equal(existingSG[key].raw, raw) {
				_ = s.serverGroups.PutNoHistory(key, sg)
			}
		}

		for _, svc := range svcList.Items {
			if svc.Metadata.Name == "kubernetes" {
				continue
			}
			dns := svc.Spec.ClusterIP
			if len(svc.Status.LoadBalancer.Ingress) > 0 {
				ing := svc.Status.LoadBalancer.Ingress[0]
				if ing.Hostname != "" {
					dns = ing.Hostname
				} else if ing.IP != "" {
					dns = ing.IP
				}
			}
			var ports []int
			for _, p := range svc.Spec.Ports {
				ports = append(ports, p.Port)
			}
			lbName := "service " + svc.Metadata.Name
			lKey := sgKey(acc.Name, ns, lbName)
			seenLBKeys[lKey] = true
			lb := model.LoadBalancer{
				Name:          lbName,
				Account:       acc.Name,
				Region:        ns,
				CloudProvider: "kubernetes",
				Type:          svc.Spec.Type,
				DNSName:       dns,
				Ports:         ports,
				Metadata:      svc.Metadata.Labels,
			}
			if raw, err := json.Marshal(lb); err != nil || !bytes.Equal(existingLB[lKey].raw, raw) {
				_ = s.loadBalancers.PutNoHistory(lKey, lb)
			}
		}
		s.mu.Unlock()
	}

	// Prune server groups & load balancers deleted directly in Kubernetes for synced namespaces.
	s.mu.Lock()
	for key, entry := range existingSG {
		if syncedNS[entry.region] && !seenSGKeys[key] {
			_ = s.serverGroups.Delete(key)
		}
	}
	for key, entry := range existingLB {
		if syncedNS[entry.region] && !seenLBKeys[key] {
			_ = s.loadBalancers.Delete(key)
		}
	}
	s.mu.Unlock()

	return nil
}

func inferApplicationName(labels map[string]string, fallback string) string {
	for _, k := range []string{
		"app.gondolier.io/application",
		"app.kubernetes.io/part-of",
		"app",
		"app.kubernetes.io/name",
	} {
		if v := strings.TrimSpace(labels[k]); v != "" {
			return strings.ToLower(v)
		}
	}
	return strings.ToLower(fallback)
}

func labelsMatch(selector, podLabels map[string]string) bool {
	if len(selector) == 0 {
		return false
	}
	for k, v := range selector {
		if podLabels[k] != v {
			return false
		}
	}
	return true
}

func classifyPodHealth(pod k8sPodItem) string {
	if pod.Metadata.DeletionTimestamp != "" {
		return "OutOfService"
	}
	if pod.Status.Phase == "Failed" {
		return "Down"
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.State.Waiting != nil {
			switch cs.State.Waiting.Reason {
			case "CrashLoopBackOff", "ErrImagePull", "ImagePullBackOff", "InvalidImageName", "CreateContainerConfigError":
				return "Down"
			}
		}
	}
	if pod.Status.Phase == "Running" {
		for _, cond := range pod.Status.Conditions {
			if cond.Type == "Ready" && cond.Status == "True" {
				return "Up"
			}
		}
		return "Starting"
	}
	if pod.Status.Phase == "Succeeded" {
		return "Up"
	}
	return "Starting"
}
