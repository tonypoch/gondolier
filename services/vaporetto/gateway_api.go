package vaporetto

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"gondolier/fondamenta/model"
)

// trafficBackend represents a single weighted Kubernetes Service backend in a Gateway API HTTPRoute.
type trafficBackend struct {
	Name      string
	Namespace string
	Port      int
	Weight    int
}

func parseTrafficBackends(p map[string]any) ([]trafficBackend, error) {
	rawList, ok := p["backends"].([]any)
	if !ok || len(rawList) == 0 {
		// Also accept shorthand `backendRefs` (native Gateway API field name).
		rawList, ok = p["backendRefs"].([]any)
	}
	if !ok || len(rawList) == 0 {
		return nil, fmt.Errorf("trafficSplit requires a non-empty backends list")
	}

	out := make([]trafficBackend, 0, len(rawList))
	totalWeight := 0
	for i, item := range rawList {
		m, ok := item.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("backends[%d] must be an object", i)
		}
		name := strings.TrimSpace(strVal(m, "name", strVal(m, "service", "")))
		if name == "" {
			return nil, fmt.Errorf("backends[%d] requires name", i)
		}
		port := intVal(m, "port", 80)
		if port <= 0 || port > 65535 {
			return nil, fmt.Errorf("backends[%d] (%s) has invalid port %d", i, name, port)
		}
		weight := intVal(m, "weight", -1)
		if weight < 0 {
			return nil, fmt.Errorf("backends[%d] (%s) requires non-negative weight", i, name)
		}
		totalWeight += weight
		out = append(out, trafficBackend{
			Name:      name,
			Namespace: strings.TrimSpace(strVal(m, "namespace", "")),
			Port:      port,
			Weight:    weight,
		})
	}
	if totalWeight <= 0 {
		return nil, fmt.Errorf("trafficSplit total weight across backends must be > 0")
	}
	return out, nil
}

func (s *Server) opTrafficSplit(ctx context.Context, p map[string]any, task *model.VaporettoTask) error {
	account := strVal(p, "account", "k8s-local")
	ns := strVal(p, "location", strVal(p, "namespace", "default"))
	routeName := strings.TrimSpace(strVal(p, "routeName", strVal(p, "httpRoute", strVal(p, "name", ""))))
	if routeName == "" {
		return fmt.Errorf("trafficSplit requires routeName (Gateway API HTTPRoute name)")
	}
	ruleIndex := intVal(p, "ruleIndex", 0)
	if ruleIndex < 0 {
		return fmt.Errorf("trafficSplit ruleIndex must be >= 0")
	}
	backends, err := parseTrafficBackends(p)
	if err != nil {
		return err
	}

	if acc, ok := s.accounts.Get(account); ok && isLiveK8sAccount(acc) {
		return s.setLiveHTTPRouteWeights(ctx, acc, ns, routeName, ruleIndex, backends, p, task)
	}

	// Simulated / non-live mode: record split summary cleanly for local/unit testing.
	summary := formatWeightSummary(backends)
	s.appendHistory(task, "TRAFFIC_SPLIT", fmt.Sprintf("Set HTTPRoute %s/%s weights (%s)", ns, routeName, summary))
	task.ResultObjects = append(task.ResultObjects, map[string]any{
		"kind":      "HTTPRoute",
		"namespace": ns,
		"name":      routeName,
		"ruleIndex": ruleIndex,
		"weights":   summary,
	})
	return nil
}

// setLiveHTTPRouteWeights patches (or creates) a Gateway API gateway.networking.k8s.io/v1 HTTPRoute
// with weighted backendRefs for canary / progressive traffic shifting.
func (s *Server) setLiveHTTPRouteWeights(
	ctx context.Context,
	acc model.Account,
	ns, routeName string,
	ruleIndex int,
	backends []trafficBackend,
	p map[string]any,
	task *model.VaporettoTask,
) error {
	if err := checkAccountNamespace(acc, ns); err != nil {
		return err
	}
	cli, err := s.getK8sClient(acc)
	if err != nil {
		return err
	}

	resPath, err := resolveK8sResourcePath("gateway.networking.k8s.io/v1", "HTTPRoute", ns, routeName)
	if err != nil {
		return err
	}

	backendRefs := make([]map[string]any, 0, len(backends))
	for _, b := range backends {
		ref := map[string]any{
			"name":   b.Name,
			"port":   b.Port,
			"weight": b.Weight,
		}
		if b.Namespace != "" && b.Namespace != ns {
			ref["namespace"] = b.Namespace
		}
		backendRefs = append(backendRefs, ref)
	}

	var existing map[string]any
	status, getErr := cli.do(ctx, http.MethodGet, resPath, "", nil, &existing)
	if getErr != nil && status != http.StatusNotFound {
		return fmt.Errorf("fetch HTTPRoute %s/%s: %w", ns, routeName, getErr)
	}

	if status == http.StatusNotFound {
		gwName := strings.TrimSpace(strVal(p, "gatewayName", ""))
		if gwName == "" {
			return fmt.Errorf("HTTPRoute %s/%s not found (provide gatewayName to create it automatically)", ns, routeName)
		}
		parentRef := map[string]any{"name": gwName}
		if gwNS := strings.TrimSpace(strVal(p, "gatewayNamespace", "")); gwNS != "" {
			parentRef["namespace"] = gwNS
		}
		spec := map[string]any{
			"parentRefs": []any{parentRef},
			"rules": []any{
				map[string]any{
					"backendRefs": backendRefs,
				},
			},
		}
		if host := strings.TrimSpace(strVal(p, "hostname", "")); host != "" {
			spec["hostnames"] = []string{host}
		}
		routeObj := map[string]any{
			"apiVersion": "gateway.networking.k8s.io/v1",
			"kind":       "HTTPRoute",
			"metadata": map[string]any{
				"name":      routeName,
				"namespace": ns,
				"labels":    map[string]any{"app.kubernetes.io/managed-by": "gondolier"},
			},
			"spec": spec,
		}
		rawObj, _ := json.Marshal(routeObj)
		if _, err := cli.do(ctx, http.MethodPatch, resPath+"?fieldManager=gondolier&force=true", "application/apply-patch+yaml", rawObj, nil); err != nil {
			return fmt.Errorf("create HTTPRoute %s/%s: %w", ns, routeName, err)
		}
	} else {
		spec, _ := existing["spec"].(map[string]any)
		if spec == nil {
			spec = map[string]any{}
		}
		rules, _ := spec["rules"].([]any)
		for len(rules) <= ruleIndex {
			rules = append(rules, map[string]any{})
		}
		rule, _ := rules[ruleIndex].(map[string]any)
		if rule == nil {
			rule = map[string]any{}
		}
		rule["backendRefs"] = backendRefs
		rules[ruleIndex] = rule

		patchBody, _ := json.Marshal(map[string]any{
			"spec": map[string]any{
				"rules": rules,
			},
		})
		if _, err := cli.do(ctx, http.MethodPatch, resPath, "application/merge-patch+json", patchBody, nil); err != nil {
			return fmt.Errorf("patch HTTPRoute %s/%s weights: %w", ns, routeName, err)
		}
	}

	summary := formatWeightSummary(backends)
	s.appendHistory(task, "K8S_TRAFFIC_SPLIT", fmt.Sprintf("Updated Gateway API HTTPRoute %s/%s rule[%d] weights: %s", ns, routeName, ruleIndex, summary))
	task.ResultObjects = append(task.ResultObjects, map[string]any{
		"apiVersion": "gateway.networking.k8s.io/v1",
		"kind":       "HTTPRoute",
		"namespace":  ns,
		"name":       routeName,
		"ruleIndex":  ruleIndex,
		"weights":    summary,
	})
	return nil
}

func formatWeightSummary(backends []trafficBackend) string {
	parts := make([]string, 0, len(backends))
	for _, b := range backends {
		parts = append(parts, fmt.Sprintf("%s=%d", b.Name, b.Weight))
	}
	return strings.Join(parts, ", ")
}
