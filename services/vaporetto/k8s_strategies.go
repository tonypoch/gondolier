package vaporetto

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"gondolier/fondamenta/model"
)

const (
	labelVersion          = "app.gondolier.io/version"
	labelCluster          = "app.gondolier.io/cluster"
	labelApplication      = "app.gondolier.io/application"
	annOriginalReplicas   = "app.gondolier.io/original-replicas"
	defaultReadinessSecs  = 30.0
	readinessPollInterval = 50 * time.Millisecond
)

var versionSuffixRe = regexp.MustCompile(`^(.*)-v(\d{3,})$`)

type trafficManagementConfig struct {
	Enabled             bool
	Services            []string
	Strategy            string
	MaxRemainingAsgs    int
	ScaleDown           bool
	ReadinessTimeoutSec float64
}

func parseTrafficManagement(p map[string]any) (trafficManagementConfig, error) {
	raw, ok := p["trafficManagement"].(map[string]any)
	if !ok || raw == nil {
		return trafficManagementConfig{}, nil
	}
	enabled := boolVal(raw, "enabled", false)
	if !enabled {
		return trafficManagementConfig{}, nil
	}

	strat := strings.ToLower(strings.TrimSpace(strVal(raw, "strategy", "redblack")))
	switch strat {
	case "redblack", "bluegreen", "highlander", "none":
	default:
		return trafficManagementConfig{}, fmt.Errorf("unknown kubernetes trafficManagement strategy %q (supported: redblack, bluegreen, highlander, none)", strat)
	}

	services := strSlice(raw["services"])
	maxRem := intVal(raw, "maxRemainingAsgs", 2)
	scaleDown := boolVal(raw, "scaleDown", false)
	timeoutSec := float64(intVal(raw, "readinessTimeoutSec", int(defaultReadinessSecs)))
	if f, ok := raw["readinessTimeoutSec"].(float64); ok && f > 0 {
		timeoutSec = f
	}
	if timeoutSec <= 0 {
		timeoutSec = defaultReadinessSecs
	}

	return trafficManagementConfig{
		Enabled:             true,
		Services:            services,
		Strategy:            strat,
		MaxRemainingAsgs:    maxRem,
		ScaleDown:           scaleDown,
		ReadinessTimeoutSec: timeoutSec,
	}, nil
}

func parseVersionedName(name string) (base string, seq int, ok bool) {
	m := versionSuffixRe.FindStringSubmatch(name)
	if m == nil {
		return name, 0, false
	}
	n, err := strconv.Atoi(m[2])
	if err != nil {
		return name, 0, false
	}
	return m[1], n, true
}

func formatVersionLabel(seq int) string {
	return fmt.Sprintf("v%03d", seq)
}

func normalizeServiceName(raw string) string {
	s := strings.TrimSpace(raw)
	if strings.HasPrefix(strings.ToLower(s), "service ") {
		return strings.TrimSpace(s[len("service "):])
	}
	return s
}

func isWorkloadKind(kind string) bool {
	switch strings.ToLower(kind) {
	case "deployment", "replicaset", "statefulset":
		return true
	default:
		return false
	}
}

type k8sDeploymentStatusResp struct {
	Metadata struct {
		Name        string            `json:"name"`
		Namespace   string            `json:"namespace"`
		Labels      map[string]string `json:"labels"`
		Annotations map[string]string `json:"annotations"`
	} `json:"metadata"`
	Spec struct {
		Replicas *int `json:"replicas"`
	} `json:"spec"`
	Status struct {
		Replicas          int `json:"replicas"`
		ReadyReplicas     int `json:"readyReplicas"`
		AvailableReplicas int `json:"availableReplicas"`
		UpdatedReplicas   int `json:"updatedReplicas"`
	} `json:"status"`
}

// applyLiveManifestsWithTrafficManagement deploys versioned workloads via the Kubernetes API,
// waits for readiness, switches Service selectors, and manages older versions per strategy.
func (s *Server) applyLiveManifestsWithTrafficManagement(
	ctx context.Context,
	acc model.Account,
	app, defaultNS string,
	p map[string]any,
	tm trafficManagementConfig,
	task *model.VaporettoTask,
) (map[string]any, error) {
	cli, err := s.getK8sClient(acc)
	if err != nil {
		return nil, err
	}

	manifests := extractManifests(p)
	if len(manifests) == 0 {
		name := strVal(p, "name", app)
		replicas := intVal(p, "replicas", 2)
		image := strVal(p, "image", "nginx:latest")
		port := intVal(p, "port", 8080)
		manifests = []map[string]any{buildSynthesizedDeployment(app, name, defaultNS, image, replicas, port)}
	}

	var (
		deployedNames    []string
		deployedVersion  string
		previousVersion  string
		previousManifest string
		primaryCluster   string
		primaryNS        = defaultNS
		touchedNS        []string
	)

	for _, orig := range manifests {
		// Deep-copy via JSON roundtrip so we never mutate caller maps.
		m := cloneMap(orig)
		kind := strVal(m, "kind", "Deployment")
		apiVer := strVal(m, "apiVersion", defaultAPIVersionForKind(kind))
		meta, _ := m["metadata"].(map[string]any)
		if meta == nil {
			meta = map[string]any{}
			m["metadata"] = meta
		}
		origName := strVal(meta, "name", app)
		ns := strVal(meta, "namespace", defaultNS)
		if ns == "" {
			ns = "default"
		}
		primaryNS = ns

		// Ensure namespace exists before applying namespaced resources.
		if _, namespaced := pluralForKind(kind); namespaced && ns != "" && ns != "default" {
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

		if !isWorkloadKind(kind) {
			rawBytes, err := json.Marshal(m)
			if err != nil {
				return nil, err
			}
			resPath, err := resolveK8sResourcePath(apiVer, kind, ns, origName)
			if err != nil {
				return nil, err
			}
			if _, err := cli.do(ctx, http.MethodPatch, resPath+"?fieldManager=gondolier&force=true", "application/apply-patch+yaml", rawBytes, nil); err != nil {
				return nil, err
			}
			deployedNames = append(deployedNames, fmt.Sprintf("%s %s", strings.ToLower(kind), origName))
			continue
		}

		baseName, _, _ := parseVersionedName(origName)
		primaryCluster = baseName

		// Discover existing versioned deployments in this namespace.
		var depList k8sDeploymentList
		_, _ = cli.do(ctx, http.MethodGet, "/apis/apps/v1/namespaces/"+url.PathEscape(ns)+"/deployments", "", nil, &depList)

		type versionedDep struct {
			name     string
			seq      int
			version  string
			replicas int
		}
		var existing []versionedDep
		maxSeq := 0
		for _, dep := range depList.Items {
			depBase, seq, ok := parseVersionedName(dep.Metadata.Name)
			if ok && depBase == baseName {
				if seq > maxSeq {
					maxSeq = seq
				}
				rep := 1
				if dep.Spec.Replicas != nil {
					rep = *dep.Spec.Replicas
				}
				ver := dep.Metadata.Labels[labelVersion]
				if ver == "" {
					ver = formatVersionLabel(seq)
				}
				existing = append(existing, versionedDep{name: dep.Metadata.Name, seq: seq, version: ver, replicas: rep})
			}
		}
		sort.Slice(existing, func(i, j int) bool { return existing[i].seq > existing[j].seq })
		if len(existing) > 0 {
			previousVersion = existing[0].version
			previousManifest = fmt.Sprintf("%s %s", strings.ToLower(kind), existing[0].name)
		}

		nextSeq := maxSeq + 1
		verLabel := formatVersionLabel(nextSeq)
		versionedName := fmt.Sprintf("%s-%s", baseName, verLabel)
		deployedVersion = verLabel

		// Ensure Deployment spec has template & container if shorthand was passed.
		desired := intVal(p, "replicas", 2)
		if spec, ok := m["spec"].(map[string]any); ok {
			if r := intVal(spec, "replicas", -1); r >= 0 {
				desired = r
			}
			if _, hasTmpl := spec["template"]; !hasTmpl {
				m = buildSynthesizedDeployment(app, baseName, ns, strVal(p, "image", "nginx:latest"), desired, intVal(p, "port", 8080))
				meta, _ = m["metadata"].(map[string]any)
			}
		} else {
			m = buildSynthesizedDeployment(app, baseName, ns, strVal(p, "image", "nginx:latest"), desired, intVal(p, "port", 8080))
			meta, _ = m["metadata"].(map[string]any)
		}

		// Apply versioned metadata, selector, and pod template labels.
		meta["name"] = versionedName
		meta["namespace"] = ns
		metaLabels := ensureStringAnyMap(meta, "labels")
		metaLabels[labelVersion] = verLabel
		metaLabels[labelCluster] = baseName
		metaLabels[labelApplication] = app
		metaLabels["app.kubernetes.io/managed-by"] = "gondolier"
		if _, ok := metaLabels["app"]; !ok {
			metaLabels["app"] = baseName
		}

		metaAnns := ensureStringAnyMap(meta, "annotations")
		metaAnns[annOriginalReplicas] = strconv.Itoa(desired)

		spec := ensureStringAnyMap(m, "spec")
		spec["replicas"] = desired
		selector := ensureStringAnyMap(spec, "selector")
		matchLabels := ensureStringAnyMap(selector, "matchLabels")
		if _, ok := matchLabels["app"]; !ok {
			matchLabels["app"] = baseName
		}
		matchLabels[labelVersion] = verLabel

		tmpl := ensureStringAnyMap(spec, "template")
		tmplMeta := ensureStringAnyMap(tmpl, "metadata")
		tmplLabels := ensureStringAnyMap(tmplMeta, "labels")
		if _, ok := tmplLabels["app"]; !ok {
			tmplLabels["app"] = baseName
		}
		tmplLabels[labelVersion] = verLabel
		tmplLabels[labelCluster] = baseName
		tmplLabels[labelApplication] = app

		rawBytes, err := json.Marshal(m)
		if err != nil {
			return nil, err
		}
		resPath, err := resolveK8sResourcePath(apiVer, kind, ns, versionedName)
		if err != nil {
			return nil, err
		}
		if _, err := cli.do(ctx, http.MethodPatch, resPath+"?fieldManager=gondolier&force=true", "application/apply-patch+yaml", rawBytes, nil); err != nil {
			return nil, fmt.Errorf("apply versioned %s %s: %w", kind, versionedName, err)
		}
		fullName := fmt.Sprintf("%s %s", strings.ToLower(kind), versionedName)
		deployedNames = append(deployedNames, fullName)
		s.appendHistory(task, "K8S_DEPLOY_VERSION", fmt.Sprintf("Applied versioned workload %s (version=%s, strategy=%s)", fullName, verLabel, tm.Strategy))

		// Wait for readiness through the Kubernetes API before switching traffic.
		if err := waitForLiveWorkloadReady(ctx, cli, resPath, desired, time.Duration(tm.ReadinessTimeoutSec*float64(time.Second))); err != nil {
			return nil, fmt.Errorf("workload %s failed readiness check: %w", versionedName, err)
		}
		s.appendHistory(task, "K8S_READY", fmt.Sprintf("Workload %s is ready (%d/%d replicas)", versionedName, desired, desired))

		// Switch Service selector(s) to point to the new version.
		for _, rawSvc := range tm.Services {
			svcName := normalizeServiceName(rawSvc)
			if svcName == "" {
				continue
			}
			if err := patchLiveServiceVersion(ctx, cli, ns, svcName, verLabel); err != nil {
				return nil, fmt.Errorf("switch service %s selector to %s: %w", svcName, verLabel, err)
			}
			s.appendHistory(task, "K8S_TRAFFIC_SWITCH", fmt.Sprintf("Switched Service %s/%s selector %s=%s", ns, svcName, labelVersion, verLabel))
		}

		// Handle older versions according to strategy.
		switch tm.Strategy {
		case "redblack":
			if tm.ScaleDown {
				for _, old := range existing {
					if old.replicas > 0 {
						oldPath, _ := resolveK8sResourcePath(apiVer, kind, ns, old.name)
						patch, _ := json.Marshal(map[string]any{"spec": map[string]any{"replicas": 0}})
						_, _ = cli.do(ctx, http.MethodPatch, oldPath+"/scale", "application/merge-patch+json", patch, nil)
						s.appendHistory(task, "K8S_REDBLACK", fmt.Sprintf("Scaled down older workload %s to 0", old.name))
					}
				}
			}
			if tm.MaxRemainingAsgs > 0 && len(existing) > tm.MaxRemainingAsgs-1 {
				for _, old := range existing[tm.MaxRemainingAsgs-1:] {
					oldPath, _ := resolveK8sResourcePath(apiVer, kind, ns, old.name)
					_, _ = cli.do(ctx, http.MethodDelete, oldPath, "", nil, nil)
					s.appendHistory(task, "K8S_REDBLACK", fmt.Sprintf("Deleted excess older workload %s (maxRemainingAsgs=%d)", old.name, tm.MaxRemainingAsgs))
				}
			}
		case "bluegreen":
			// Keep previous version intact for fast rollback; only scale down if explicitly requested.
			if tm.ScaleDown {
				for _, old := range existing {
					if old.replicas > 0 {
						oldPath, _ := resolveK8sResourcePath(apiVer, kind, ns, old.name)
						patch, _ := json.Marshal(map[string]any{"spec": map[string]any{"replicas": 0}})
						_, _ = cli.do(ctx, http.MethodPatch, oldPath+"/scale", "application/merge-patch+json", patch, nil)
						s.appendHistory(task, "K8S_BLUEGREEN", fmt.Sprintf("Scaled down previous workload %s to 0", old.name))
					}
				}
			}
		case "highlander":
			for _, old := range existing {
				oldPath, _ := resolveK8sResourcePath(apiVer, kind, ns, old.name)
				_, _ = cli.do(ctx, http.MethodDelete, oldPath, "", nil, nil)
				s.appendHistory(task, "K8S_HIGHLANDER", fmt.Sprintf("Deleted older workload %s", old.name))
			}
		}
	}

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

	_ = s.SyncKubernetesAccount(ctx, acc)

	return map[string]any{
		"manifestNamesByNamespace": map[string][]string{primaryNS: deployedNames},
		"deployedManifests":        deployedNames,
		"deployedVersion":          deployedVersion,
		"previousVersion":          previousVersion,
		"previousManifest":         previousManifest,
		"cluster":                  primaryCluster,
		"namespace":                primaryNS,
		"account":                  acc.Name,
		"services":                 tm.Services,
		"strategy":                 tm.Strategy,
	}, nil
}

func waitForLiveWorkloadReady(ctx context.Context, cli *k8sClient, resPath string, desired int, timeout time.Duration) error {
	if desired <= 0 {
		return nil
	}
	deadline := time.Now().Add(timeout)
	for {
		var dep k8sDeploymentStatusResp
		_, err := cli.do(ctx, http.MethodGet, resPath, "", nil, &dep)
		if err == nil {
			if dep.Status.ReadyReplicas >= desired || dep.Status.AvailableReplicas >= desired {
				return nil
			}
		}
		if time.Now().After(deadline) {
			if err != nil {
				return fmt.Errorf("readiness timeout (%s): last error: %w", timeout, err)
			}
			return fmt.Errorf("readiness timeout (%s): readyReplicas=%d, desired=%d", timeout, dep.Status.ReadyReplicas, desired)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(readinessPollInterval):
		}
	}
}

func patchLiveServiceVersion(ctx context.Context, cli *k8sClient, ns, svcName, version string) error {
	svcPath := fmt.Sprintf("/api/v1/namespaces/%s/services/%s", url.PathEscape(ns), url.PathEscape(svcName))
	patch, err := json.Marshal(map[string]any{
		"spec": map[string]any{
			"selector": map[string]string{
				labelVersion: version,
			},
		},
	})
	if err != nil {
		return err
	}
	_, err = cli.do(ctx, http.MethodPatch, svcPath, "application/merge-patch+json", patch, nil)
	return err
}

// deploySimulatedManifestWithTrafficManagement implements versioned manifest traffic management
// for the in-memory/simulated Kubernetes driver (used when no live cluster is attached).
func (s *Server) deploySimulatedManifestWithTrafficManagement(
	account, app, defaultNS string,
	p map[string]any,
	tm trafficManagementConfig,
	task *model.VaporettoTask,
) (map[string]any, error) {
	manifests := extractManifests(p)
	if len(manifests) == 0 {
		name := strVal(p, "name", app)
		manifests = []map[string]any{
			{
				"apiVersion": "apps/v1",
				"kind":       "Deployment",
				"metadata":   map[string]any{"name": name, "namespace": defaultNS},
				"spec":       map[string]any{"replicas": intVal(p, "replicas", 2)},
			},
		}
	}

	var (
		deployedNames    []string
		deployedVersion  string
		previousVersion  string
		previousManifest string
		primaryCluster   string
		primaryNS        = defaultNS
	)

	s.mu.Lock()
	defer s.mu.Unlock()

	for _, orig := range manifests {
		m := cloneMap(orig)
		kind := strVal(m, "kind", "Deployment")
		meta, _ := m["metadata"].(map[string]any)
		origName := strVal(meta, "name", app)
		ns := strVal(meta, "namespace", defaultNS)
		if ns == "" {
			ns = "default"
		}
		primaryNS = ns

		replicas := intVal(p, "replicas", 2)
		image := strVal(p, "image", "nginx:latest")
		if spec, ok := m["spec"].(map[string]any); ok {
			if r := intVal(spec, "replicas", -1); r >= 0 {
				replicas = r
			}
			if tmpl, ok := spec["template"].(map[string]any); ok {
				if pspec, ok := tmpl["spec"].(map[string]any); ok {
					if cs, ok := pspec["containers"].([]any); ok && len(cs) > 0 {
						if c0, ok := cs[0].(map[string]any); ok {
							if img := strVal(c0, "image", ""); img != "" {
								image = img
							}
						}
					}
				}
			}
		}

		baseName, _, _ := parseVersionedName(origName)
		primaryCluster = baseName
		clusterName := fmt.Sprintf("%s %s", strings.ToLower(kind), baseName)

		// Find existing versioned server groups in this cluster.
		existing := s.findClusterServerGroupsLocked(app, account, ns, clusterName)
		sort.Slice(existing, func(i, j int) bool { return existing[i].Sequence > existing[j].Sequence })
		nextSeq := 1
		if len(existing) > 0 {
			nextSeq = existing[0].Sequence + 1
			previousManifest = existing[0].Name
			previousVersion = existing[0].Labels[labelVersion]
			if previousVersion == "" {
				previousVersion = formatVersionLabel(existing[0].Sequence)
			}
		}

		verLabel := formatVersionLabel(nextSeq)
		deployedVersion = verLabel
		versionedName := fmt.Sprintf("%s-%s", baseName, verLabel)
		fullName := fmt.Sprintf("%s %s", strings.ToLower(kind), versionedName)

		instances := makeInstances(versionedName, ns, replicas, false)
		sg := model.ServerGroup{
			Name:           fullName,
			Cluster:        clusterName,
			Application:    app,
			Account:        account,
			Region:         ns,
			CloudProvider:  "kubernetes",
			Type:           "kubernetes",
			Sequence:       nextSeq,
			Disabled:       false,
			CreatedTime:    model.NowMillis(),
			Image:          image,
			Capacity:       model.Capacity{Min: replicas, Max: replicas, Desired: replicas},
			InstanceCounts: countInstances(instances),
			Instances:      instances,
			LoadBalancers:  tm.Services,
			Labels: map[string]string{
				"app":                           app,
				"kind":                          kind,
				"namespace":                     ns,
				labelVersion:                    verLabel,
				labelCluster:                    baseName,
				labelApplication:                app,
				"gondolier.io/original-desired": strconv.Itoa(replicas),
			},
			Manifest: m,
		}
		_ = s.serverGroups.PutNoHistory(sgKey(account, ns, fullName), sg)
		deployedNames = append(deployedNames, fullName)
		s.appendHistory(task, "DEPLOY_MANIFEST", fmt.Sprintf("Deployed versioned %s in %s (version=%s, strategy=%s)", fullName, ns, verLabel, tm.Strategy))

		// Update simulated Service (LoadBalancer) selector metadata.
		for _, rawSvc := range tm.Services {
			svcName := normalizeServiceName(rawSvc)
			if svcName == "" {
				continue
			}
			lbName := "service " + svcName
			lKey := sgKey(account, ns, lbName)
			lb, ok := s.loadBalancers.Get(lKey)
			if !ok {
				lb = model.LoadBalancer{
					Name:          lbName,
					Account:       account,
					Region:        ns,
					CloudProvider: "kubernetes",
					Type:          "ClusterIP",
					DNSName:       fmt.Sprintf("%s.%s.svc.cluster.local", svcName, ns),
				}
			}
			if lb.Metadata == nil {
				lb.Metadata = map[string]string{}
			}
			lb.Metadata[labelVersion] = verLabel
			lb.ServerGroups = []string{fullName}
			_ = s.loadBalancers.PutNoHistory(lKey, lb)
		}

		// Manage older versions per strategy.
		switch tm.Strategy {
		case "redblack":
			for _, old := range existing {
				old.Disabled = true
				for i := range old.Instances {
					old.Instances[i].HealthState = "OutOfService"
				}
				if tm.ScaleDown && old.Capacity.Desired > 0 {
					old.Capacity.Desired = 0
					old.Capacity.Min = 0
					old.Instances = makeInstances(old.Name, ns, 0, true)
				}
				old.InstanceCounts = countInstances(old.Instances)
				_ = s.serverGroups.PutNoHistory(sgKey(account, ns, old.Name), old)
			}
			if tm.MaxRemainingAsgs > 0 && len(existing) > tm.MaxRemainingAsgs-1 {
				for _, old := range existing[tm.MaxRemainingAsgs-1:] {
					_ = s.serverGroups.Delete(sgKey(account, ns, old.Name))
				}
			}
		case "bluegreen":
			for _, old := range existing {
				old.Disabled = true
				for i := range old.Instances {
					old.Instances[i].HealthState = "OutOfService"
				}
				if tm.ScaleDown && old.Capacity.Desired > 0 {
					old.Capacity.Desired = 0
					old.Capacity.Min = 0
					old.Instances = makeInstances(old.Name, ns, 0, true)
				}
				old.InstanceCounts = countInstances(old.Instances)
				_ = s.serverGroups.PutNoHistory(sgKey(account, ns, old.Name), old)
			}
		case "highlander":
			for _, old := range existing {
				_ = s.serverGroups.Delete(sgKey(account, ns, old.Name))
			}
		}
	}

	return map[string]any{
		"manifestNamesByNamespace": map[string][]string{primaryNS: deployedNames},
		"deployedManifests":        deployedNames,
		"deployedVersion":          deployedVersion,
		"previousVersion":          previousVersion,
		"previousManifest":         previousManifest,
		"cluster":                  primaryCluster,
		"namespace":                primaryNS,
		"account":                  account,
		"services":                 tm.Services,
		"strategy":                 tm.Strategy,
	}, nil
}

// opUndoRolloutManifest restores the previous versioned Kubernetes workload and switches Service selectors back.
func (s *Server) opUndoRolloutManifest(ctx context.Context, p map[string]any, task *model.VaporettoTask) error {
	account := strVal(p, "account", strVal(p, "credentials", "k8s-local"))
	ns := strVal(p, "location", strVal(p, "namespace", "default"))
	cluster := strVal(p, "cluster", strVal(p, "manifestName", strVal(p, "name", "")))
	kind, baseName := splitManifestName(cluster)
	baseName, _, _ = parseVersionedName(baseName)
	targetVersion := strVal(p, "targetVersion", strVal(p, "previousVersion", ""))
	failedVersion := strVal(p, "failedVersion", strVal(p, "deployedVersion", ""))
	services := strSlice(p["services"])
	restoreReplicas := intVal(p, "restoreReplicas", 0)

	if acc, ok := s.accounts.Get(account); ok && isLiveK8sAccount(acc) {
		return s.undoLiveRolloutManifest(ctx, acc, ns, kind, baseName, targetVersion, failedVersion, services, restoreReplicas, task)
	}

	return s.undoSimulatedRolloutManifest(account, ns, kind, baseName, targetVersion, failedVersion, services, restoreReplicas, task)
}

func (s *Server) undoLiveRolloutManifest(
	ctx context.Context,
	acc model.Account,
	ns, kind, baseName, targetVersion, failedVersion string,
	services []string,
	restoreReplicas int,
	task *model.VaporettoTask,
) error {
	cli, err := s.getK8sClient(acc)
	if err != nil {
		return err
	}

	var depList k8sDeploymentList
	if _, err := cli.do(ctx, http.MethodGet, "/apis/apps/v1/namespaces/"+url.PathEscape(ns)+"/deployments", "", nil, &depList); err != nil {
		return fmt.Errorf("list deployments in %s: %w", ns, err)
	}

	type verDep struct {
		item    k8sDeploymentItem
		seq     int
		version string
	}
	var matching []verDep
	for _, dep := range depList.Items {
		depBase, seq, ok := parseVersionedName(dep.Metadata.Name)
		if ok && (baseName == "" || depBase == baseName) {
			ver := dep.Metadata.Labels[labelVersion]
			if ver == "" {
				ver = formatVersionLabel(seq)
			}
			matching = append(matching, verDep{item: dep, seq: seq, version: ver})
		}
	}
	if len(matching) == 0 {
		return fmt.Errorf("no versioned deployments found for %q in namespace %s", baseName, ns)
	}
	sort.Slice(matching, func(i, j int) bool { return matching[i].seq > matching[j].seq })

	var target, failed *verDep
	for i := range matching {
		if targetVersion != "" && matching[i].version == targetVersion {
			target = &matching[i]
		}
		if failedVersion != "" && matching[i].version == failedVersion {
			failed = &matching[i]
		}
	}
	if target == nil && failed == nil {
		if len(matching) < 2 {
			return fmt.Errorf("cannot undo rollout for %s: fewer than 2 versions exist", baseName)
		}
		failed = &matching[0]
		target = &matching[1]
	} else if target == nil {
		for i := range matching {
			if failed == nil || matching[i].version != failed.version {
				target = &matching[i]
				break
			}
		}
	}
	if target == nil {
		return fmt.Errorf("cannot undo rollout for %s: target version %q not found", baseName, targetVersion)
	}

	// Scale target back up if it was scaled down to 0.
	targetReplicas := 1
	if target.item.Spec.Replicas != nil {
		targetReplicas = *target.item.Spec.Replicas
	}
	targetPath, err := resolveK8sResourcePath("apps/v1", kind, ns, target.item.Metadata.Name)
	if err != nil {
		return err
	}
	if targetReplicas == 0 {
		desired := restoreReplicas
		if desired <= 0 {
			if ann := target.item.Metadata.Annotations[annOriginalReplicas]; ann != "" {
				if n, err := strconv.Atoi(ann); err == nil && n > 0 {
					desired = n
				}
			}
		}
		if desired <= 0 {
			desired = 2
		}
		patch, _ := json.Marshal(map[string]any{"spec": map[string]any{"replicas": desired}})
		if _, err := cli.do(ctx, http.MethodPatch, targetPath+"/scale", "application/merge-patch+json", patch, nil); err != nil {
			return fmt.Errorf("scale up target %s: %w", target.item.Metadata.Name, err)
		}
		targetReplicas = desired
		if err := waitForLiveWorkloadReady(ctx, cli, targetPath, desired, defaultReadinessSecs*time.Second); err != nil {
			return fmt.Errorf("target %s not ready after scale-up: %w", target.item.Metadata.Name, err)
		}
	}

	// Switch Service selector(s) back to target version.
	for _, rawSvc := range services {
		svcName := normalizeServiceName(rawSvc)
		if svcName == "" {
			continue
		}
		if err := patchLiveServiceVersion(ctx, cli, ns, svcName, target.version); err != nil {
			return fmt.Errorf("switch service %s back to %s: %w", svcName, target.version, err)
		}
		s.appendHistory(task, "K8S_UNDO_ROLLOUT", fmt.Sprintf("Switched Service %s/%s selector back to %s=%s", ns, svcName, labelVersion, target.version))
	}

	// Scale down failed version to 0.
	var failedName string
	if failed != nil {
		failedName = failed.item.Metadata.Name
		failedPath, _ := resolveK8sResourcePath("apps/v1", kind, ns, failed.item.Metadata.Name)
		patch, _ := json.Marshal(map[string]any{"spec": map[string]any{"replicas": 0}})
		_, _ = cli.do(ctx, http.MethodPatch, failedPath+"/scale", "application/merge-patch+json", patch, nil)
		s.appendHistory(task, "K8S_UNDO_ROLLOUT", fmt.Sprintf("Scaled down failed workload %s to 0", failed.item.Metadata.Name))
	}

	_ = s.SyncKubernetesAccount(ctx, acc)
	task.ResultObjects = append(task.ResultObjects, map[string]any{
		"restoredManifest": fmt.Sprintf("%s %s", strings.ToLower(kind), target.item.Metadata.Name),
		"restoredVersion":  target.version,
		"disabledManifest": failedName,
		"services":         services,
	})
	return nil
}

func (s *Server) undoSimulatedRolloutManifest(
	account, ns, kind, baseName, targetVersion, failedVersion string,
	services []string,
	restoreReplicas int,
	task *model.VaporettoTask,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	clusterName := fmt.Sprintf("%s %s", strings.ToLower(kind), baseName)
	sgs := s.findClusterServerGroupsLocked("", account, ns, clusterName)
	if len(sgs) == 0 {
		return fmt.Errorf("no versioned manifests found for %s in %s/%s", clusterName, account, ns)
	}
	sort.Slice(sgs, func(i, j int) bool { return sgs[i].Sequence > sgs[j].Sequence })

	targetIdx, failedIdx := -1, -1
	for i, sg := range sgs {
		ver := sg.Labels[labelVersion]
		if ver == "" {
			ver = formatVersionLabel(sg.Sequence)
		}
		if targetVersion != "" && ver == targetVersion {
			targetIdx = i
		}
		if failedVersion != "" && ver == failedVersion {
			failedIdx = i
		}
	}
	if targetIdx == -1 && failedIdx == -1 {
		if len(sgs) < 2 {
			return fmt.Errorf("cannot undo rollout for %s: fewer than 2 versions exist", clusterName)
		}
		failedIdx = 0
		targetIdx = 1
	} else if targetIdx == -1 {
		for i := range sgs {
			if i != failedIdx {
				targetIdx = i
				break
			}
		}
	}
	if targetIdx == -1 {
		return fmt.Errorf("cannot undo rollout for %s: target version %q not found", clusterName, targetVersion)
	}

	target := sgs[targetIdx]
	restoredVer := target.Labels[labelVersion]
	if restoredVer == "" {
		restoredVer = formatVersionLabel(target.Sequence)
	}

	var failedName string
	failedDesired := 0
	if failedIdx >= 0 && failedIdx < len(sgs) {
		failed := sgs[failedIdx]
		failedName = failed.Name
		failedDesired = failed.Capacity.Desired
		failed.Disabled = true
		for i := range failed.Instances {
			failed.Instances[i].HealthState = "OutOfService"
		}
		failed.InstanceCounts = countInstances(failed.Instances)
		_ = s.serverGroups.PutNoHistory(sgKey(account, ns, failed.Name), failed)
	}

	if target.Capacity.Desired == 0 {
		desired := restoreReplicas
		if desired <= 0 && target.Labels != nil {
			if orig, err := strconv.Atoi(target.Labels["gondolier.io/original-desired"]); err == nil && orig > 0 {
				desired = orig
			}
		}
		if desired <= 0 {
			desired = max(failedDesired, 1)
		}
		target.Capacity.Desired = desired
		target.Capacity.Min = desired
		target.Capacity.Max = desired
		target.Instances = makeInstances(target.Name, ns, desired, false)
	}
	target.Disabled = false
	for i := range target.Instances {
		target.Instances[i].HealthState = "Up"
	}
	target.InstanceCounts = countInstances(target.Instances)
	_ = s.serverGroups.PutNoHistory(sgKey(account, ns, target.Name), target)

	if len(services) == 0 {
		services = target.LoadBalancers
	}
	for _, rawSvc := range services {
		svcName := normalizeServiceName(rawSvc)
		if svcName == "" {
			continue
		}
		lKey := sgKey(account, ns, "service "+svcName)
		if lb, ok := s.loadBalancers.Get(lKey); ok {
			if lb.Metadata == nil {
				lb.Metadata = map[string]string{}
			}
			lb.Metadata[labelVersion] = restoredVer
			lb.ServerGroups = []string{target.Name}
			_ = s.loadBalancers.PutNoHistory(lKey, lb)
		}
	}

	s.appendHistory(task, "UNDO_ROLLOUT_MANIFEST", fmt.Sprintf("Restored %s (version=%s) and disabled %s", target.Name, restoredVer, failedName))
	task.ResultObjects = append(task.ResultObjects, map[string]any{
		"restoredManifest": target.Name,
		"restoredVersion":  restoredVer,
		"disabledManifest": failedName,
		"services":         services,
	})
	return nil
}

func cloneMap(m map[string]any) map[string]any {
	b, _ := json.Marshal(m)
	var out map[string]any
	_ = json.Unmarshal(b, &out)
	if out == nil {
		out = map[string]any{}
	}
	return out
}

func ensureStringAnyMap(parent map[string]any, key string) map[string]any {
	if existing, ok := parent[key].(map[string]any); ok && existing != nil {
		return existing
	}
	if sm, ok := parent[key].(map[string]string); ok {
		m := make(map[string]any, len(sm))
		for k, v := range sm {
			m[k] = v
		}
		parent[key] = m
		return m
	}
	m := map[string]any{}
	parent[key] = m
	return m
}
