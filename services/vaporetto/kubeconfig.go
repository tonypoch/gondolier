package vaporetto

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

// parsedKubeconfig holds connection settings extracted from a Kubernetes kubeconfig (YAML or JSON).
type parsedKubeconfig struct {
	Server             string
	Token              string
	Username           string
	Password           string
	CAPEM              []byte
	ClientCertPEM      []byte
	ClientKeyPEM       []byte
	InsecureSkipVerify bool
	DefaultNamespace   string
}

type kubeconfigDoc struct {
	CurrentContext string              `json:"current-context"`
	Clusters       []kubeconfigCluster `json:"clusters"`
	Contexts       []kubeconfigContext `json:"contexts"`
	Users          []kubeconfigUser    `json:"users"`
}

type kubeconfigCluster struct {
	Name    string `json:"name"`
	Cluster struct {
		Server                   string `json:"server"`
		CertificateAuthorityData string `json:"certificate-authority-data"`
		CertificateAuthority     string `json:"certificate-authority"`
		InsecureSkipTLSVerify    bool   `json:"insecure-skip-tls-verify"`
	} `json:"cluster"`
}

type kubeconfigContext struct {
	Name    string `json:"name"`
	Context struct {
		Cluster   string `json:"cluster"`
		User      string `json:"user"`
		Namespace string `json:"namespace"`
	} `json:"context"`
}

type kubeconfigUser struct {
	Name string `json:"name"`
	User struct {
		Token                 string `json:"token"`
		Username              string `json:"username"`
		Password              string `json:"password"`
		ClientCertificateData string `json:"client-certificate-data"`
		ClientKeyData         string `json:"client-key-data"`
		ClientCertificate     string `json:"client-certificate"`
		ClientKey             string `json:"client-key"`
	} `json:"user"`
}

// parseKubeconfig parses a standard Kubernetes kubeconfig in JSON, YAML, or base64-encoded form
// using only the Go standard library. If contextOverride is non-empty, it selects that named context
// instead of current-context.
func parseKubeconfig(raw, contextOverride string) (parsedKubeconfig, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return parsedKubeconfig{}, fmt.Errorf("empty kubeconfig")
	}

	// Support base64-encoded kubeconfig payloads transparently.
	if !strings.HasPrefix(trimmed, "{") && !strings.Contains(trimmed, "clusters:") && !strings.Contains(trimmed, "apiVersion:") {
		if dec, err := base64.StdEncoding.DecodeString(trimmed); err == nil {
			s := strings.TrimSpace(string(dec))
			if strings.HasPrefix(s, "{") || strings.Contains(s, "clusters:") {
				trimmed = s
			}
		}
	}

	var doc kubeconfigDoc
	if strings.HasPrefix(trimmed, "{") {
		if err := json.Unmarshal([]byte(trimmed), &doc); err != nil {
			return parsedKubeconfig{}, fmt.Errorf("parse JSON kubeconfig: %w", err)
		}
	} else {
		doc = parseKubeconfigYAML(trimmed)
	}

	ctxName := strings.TrimSpace(contextOverride)
	if ctxName == "" {
		ctxName = strings.TrimSpace(doc.CurrentContext)
	}

	var selectedCtx *kubeconfigContext
	if ctxName != "" {
		for i := range doc.Contexts {
			if doc.Contexts[i].Name == ctxName {
				selectedCtx = &doc.Contexts[i]
				break
			}
		}
		if selectedCtx == nil {
			return parsedKubeconfig{}, fmt.Errorf("kubeconfig context %q not found", ctxName)
		}
	} else if len(doc.Contexts) > 0 {
		selectedCtx = &doc.Contexts[0]
	}

	var clusterName, userName, defaultNS string
	if selectedCtx != nil {
		clusterName = selectedCtx.Context.Cluster
		userName = selectedCtx.Context.User
		defaultNS = selectedCtx.Context.Namespace
	}

	var selectedCluster *kubeconfigCluster
	for i := range doc.Clusters {
		if clusterName == "" || doc.Clusters[i].Name == clusterName {
			selectedCluster = &doc.Clusters[i]
			break
		}
	}
	if selectedCluster == nil || strings.TrimSpace(selectedCluster.Cluster.Server) == "" {
		return parsedKubeconfig{}, fmt.Errorf("kubeconfig cluster %q with server URL not found", clusterName)
	}

	out := parsedKubeconfig{
		Server:             strings.TrimRight(strings.TrimSpace(selectedCluster.Cluster.Server), "/"),
		InsecureSkipVerify: selectedCluster.Cluster.InsecureSkipTLSVerify,
		DefaultNamespace:   strings.TrimSpace(defaultNS),
	}

	if caData := strings.TrimSpace(selectedCluster.Cluster.CertificateAuthorityData); caData != "" {
		b, err := base64.StdEncoding.DecodeString(caData)
		if err != nil {
			return parsedKubeconfig{}, fmt.Errorf("decode certificate-authority-data: %w", err)
		}
		out.CAPEM = b
	} else if caFile := strings.TrimSpace(selectedCluster.Cluster.CertificateAuthority); caFile != "" {
		b, err := os.ReadFile(caFile)
		if err != nil {
			return parsedKubeconfig{}, fmt.Errorf("read certificate-authority %q: %w", caFile, err)
		}
		out.CAPEM = b
	}

	var selectedUser *kubeconfigUser
	for i := range doc.Users {
		if userName != "" && doc.Users[i].Name == userName {
			selectedUser = &doc.Users[i]
			break
		}
	}
	if selectedUser == nil && userName == "" && len(doc.Users) > 0 {
		selectedUser = &doc.Users[0]
	}

	if selectedUser != nil {
		out.Token = strings.TrimSpace(selectedUser.User.Token)
		out.Username = strings.TrimSpace(selectedUser.User.Username)
		out.Password = strings.TrimSpace(selectedUser.User.Password)

		if certData := strings.TrimSpace(selectedUser.User.ClientCertificateData); certData != "" {
			b, err := base64.StdEncoding.DecodeString(certData)
			if err != nil {
				return parsedKubeconfig{}, fmt.Errorf("decode client-certificate-data: %w", err)
			}
			out.ClientCertPEM = b
		} else if certFile := strings.TrimSpace(selectedUser.User.ClientCertificate); certFile != "" {
			b, err := os.ReadFile(certFile)
			if err != nil {
				return parsedKubeconfig{}, fmt.Errorf("read client-certificate %q: %w", certFile, err)
			}
			out.ClientCertPEM = b
		}

		if keyData := strings.TrimSpace(selectedUser.User.ClientKeyData); keyData != "" {
			b, err := base64.StdEncoding.DecodeString(keyData)
			if err != nil {
				return parsedKubeconfig{}, fmt.Errorf("decode client-key-data: %w", err)
			}
			out.ClientKeyPEM = b
		} else if keyFile := strings.TrimSpace(selectedUser.User.ClientKey); keyFile != "" {
			b, err := os.ReadFile(keyFile)
			if err != nil {
				return parsedKubeconfig{}, fmt.Errorf("read client-key %q: %w", keyFile, err)
			}
			out.ClientKeyPEM = b
		}
	}

	return out, nil
}

// applyTLS applies CA and optional client mTLS certificate from parsedKubeconfig to a tls.Config.
func (pk parsedKubeconfig) applyTLS(tlsCfg *tls.Config) error {
	if pk.InsecureSkipVerify {
		tlsCfg.InsecureSkipVerify = true
	}
	if len(pk.CAPEM) > 0 {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pk.CAPEM) {
			return fmt.Errorf("invalid CA PEM in kubeconfig")
		}
		tlsCfg.RootCAs = pool
	}
	if len(pk.ClientCertPEM) > 0 && len(pk.ClientKeyPEM) > 0 {
		cert, err := tls.X509KeyPair(pk.ClientCertPEM, pk.ClientKeyPEM)
		if err != nil {
			return fmt.Errorf("load client keypair from kubeconfig: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}
	return nil
}

// parseKubeconfigYAML parses standard Kubernetes kubeconfig YAML into kubeconfigDoc.
func parseKubeconfigYAML(raw string) kubeconfigDoc {
	var doc kubeconfigDoc
	section := ""
	curCluster := -1
	curContext := -1
	curUser := -1

	lines := strings.Split(strings.ReplaceAll(raw, "\r\n", "\n"), "\n")
	for _, line := range lines {
		// Strip comments outside quotes.
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		indent := len(line) - len(strings.TrimLeft(line, " "))

		// Top-level keys (note: YAML allows sequence items "- ..." at indent 0 under a section).
		if indent == 0 && !strings.HasPrefix(trimmed, "-") {
			k, v, ok := splitYAMLKV(trimmed)
			if !ok {
				continue
			}
			switch k {
			case "current-context":
				doc.CurrentContext = unquoteYAML(v)
				section = ""
			case "clusters":
				section = "clusters"
			case "contexts":
				section = "contexts"
			case "users":
				section = "users"
			default:
				section = ""
			}
			continue
		}

		// List item marker ("- ...") inside clusters/contexts/users.
		isListItem := strings.HasPrefix(trimmed, "- ") || trimmed == "-"
		itemLine := trimmed
		if isListItem {
			itemLine = strings.TrimSpace(strings.TrimPrefix(trimmed, "-"))
			switch section {
			case "clusters":
				doc.Clusters = append(doc.Clusters, kubeconfigCluster{})
				curCluster = len(doc.Clusters) - 1
			case "contexts":
				doc.Contexts = append(doc.Contexts, kubeconfigContext{})
				curContext = len(doc.Contexts) - 1
			case "users":
				doc.Users = append(doc.Users, kubeconfigUser{})
				curUser = len(doc.Users) - 1
			}
		}

		if itemLine == "" {
			continue
		}
		k, v, ok := splitYAMLKV(itemLine)
		if !ok {
			continue
		}
		val := unquoteYAML(v)

		switch section {
		case "clusters":
			if curCluster < 0 {
				continue
			}
			c := &doc.Clusters[curCluster]
			switch k {
			case "name":
				c.Name = val
			case "server":
				c.Cluster.Server = val
			case "certificate-authority-data":
				c.Cluster.CertificateAuthorityData = val
			case "certificate-authority":
				c.Cluster.CertificateAuthority = val
			case "insecure-skip-tls-verify":
				c.Cluster.InsecureSkipTLSVerify = strings.EqualFold(val, "true")
			}

		case "contexts":
			if curContext < 0 {
				continue
			}
			cx := &doc.Contexts[curContext]
			switch k {
			case "name":
				cx.Name = val
			case "cluster":
				cx.Context.Cluster = val
			case "user":
				cx.Context.User = val
			case "namespace":
				cx.Context.Namespace = val
			}

		case "users":
			if curUser < 0 {
				continue
			}
			u := &doc.Users[curUser]
			switch k {
			case "name":
				u.Name = val
			case "token":
				u.User.Token = val
			case "username":
				u.User.Username = val
			case "password":
				u.User.Password = val
			case "client-certificate-data":
				u.User.ClientCertificateData = val
			case "client-key-data":
				u.User.ClientKeyData = val
			case "client-certificate":
				u.User.ClientCertificate = val
			case "client-key":
				u.User.ClientKey = val
			}
		}
	}
	return doc
}

func splitYAMLKV(s string) (string, string, bool) {
	idx := strings.IndexByte(s, ':')
	if idx <= 0 {
		return "", "", false
	}
	key := strings.TrimSpace(s[:idx])
	val := strings.TrimSpace(s[idx+1:])
	// Strip trailing inline comment when not quoted.
	if val != "" && val[0] != '"' && val[0] != '\'' {
		if hash := strings.Index(val, " #"); hash >= 0 {
			val = strings.TrimSpace(val[:hash])
		}
	}
	return key, val, true
}

func unquoteYAML(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= 2 && ((s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'')) {
		return s[1 : len(s)-1]
	}
	return s
}
