package vaporetto

import (
	"context"
	"encoding/base64"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"time"

	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/model"
)

// executeOperation dispatches a single Vaporetto atomic operation.
func (s *Server) executeOperation(ctx context.Context, cloudProvider, opType string, payload map[string]any, task *model.VaporettoTask) error {
	s.appendHistory(task, opType, "Starting atomic operation "+opType)

	switch opType {
	case "createServerGroup", "cloneServerGroup":
		return s.opCreateServerGroup(ctx, cloudProvider, payload, task)
	case "resizeServerGroup":
		return s.opResizeServerGroup(payload, task)
	case "disableServerGroup":
		return s.opToggleServerGroup(payload, true, task)
	case "enableServerGroup":
		return s.opToggleServerGroup(payload, false, task)
	case "destroyServerGroup":
		return s.opDestroyServerGroup(payload, task)
	case "cutoverServerGroup":
		return s.opCutoverServerGroup(payload, task)
	case "rollbackCluster":
		return s.opRollbackClusterEnhanced(payload, task)
	case "deployManifest":
		return s.opDeployManifest(ctx, payload, task)
	case "undoRolloutManifest":
		return s.opUndoRolloutManifest(ctx, payload, task)
	case "scaleManifest":
		return s.opScaleManifest(ctx, payload, task)
	case "deleteManifest":
		return s.opDeleteManifest(ctx, payload, task)
	case "upsertLoadBalancer":
		return s.opUpsertLoadBalancer(cloudProvider, payload, task)
	case "upsertSecurityGroup":
		return s.opUpsertSecurityGroup(cloudProvider, payload, task)
	default:
		return fmt.Errorf("unsupported atomic operation: %s", opType)
	}
}

func (s *Server) opCreateServerGroup(ctx context.Context, cp string, p map[string]any, task *model.VaporettoTask) error {
	app := strings.ToLower(strVal(p, "application", "default"))
	stack := strVal(p, "stack", "")
	detail := strVal(p, "freeFormDetails", strVal(p, "detail", ""))
	account := strVal(p, "credentials", strVal(p, "account", "local-dev"))
	region := strVal(p, "region", "us-east-1")
	if cp == "" {
		cp = strVal(p, "cloudProvider", "local")
	}
	image := strVal(p, "image", strVal(p, "amiName", "gondolier/app:latest"))
	strategy, err := validateServerGroupStrategy(strVal(p, "strategy", "none"))
	if err != nil {
		return err
	}
	startDisabled := boolVal(p, "startDisabled", false)
	skipStrategy := boolVal(p, "skipStrategy", false)

	clusterName := app
	if stack != "" {
		clusterName += "-" + stack
	}
	if detail != "" {
		clusterName += "-" + detail
	}

	desired := intVal(p, "desired", 2)
	minCap := intVal(p, "min", 1)
	maxCap := intVal(p, "max", max(desired*2, 4))
	if capMap, ok := p["capacity"].(map[string]any); ok {
		if d := intVal(capMap, "desired", -1); d >= 0 {
			desired = d
		}
		if mn := intVal(capMap, "min", -1); mn >= 0 {
			minCap = mn
		}
		if mx := intVal(capMap, "max", -1); mx >= 0 {
			maxCap = mx
		}
	}

	s.mu.Lock()
	existing := s.findClusterServerGroupsLocked(app, account, region, clusterName)
	sort.Slice(existing, func(i, j int) bool { return existing[i].Sequence > existing[j].Sequence })
	nextSeq := 0
	var prevName, prevVersion string
	var prevDesired int
	if len(existing) > 0 {
		nextSeq = existing[0].Sequence + 1
		prevName = existing[0].Name
		prevVersion = fmt.Sprintf("v%03d", existing[0].Sequence)
		prevDesired = existing[0].Capacity.Desired
	}
	sgName := fmt.Sprintf("%s-v%03d", clusterName, nextSeq)
	deployedVersion := fmt.Sprintf("v%03d", nextSeq)
	instances := makeInstances(sgName, region, desired, startDisabled)

	sg := model.ServerGroup{
		Name:           sgName,
		Cluster:        clusterName,
		Application:    app,
		Account:        account,
		Region:         region,
		CloudProvider:  cp,
		Type:           cp,
		Sequence:       nextSeq,
		Disabled:       startDisabled,
		CreatedTime:    model.NowMillis(),
		Image:          image,
		Capacity:       model.Capacity{Min: minCap, Max: maxCap, Desired: desired},
		InstanceCounts: countInstances(instances),
		Instances:      instances,
		LoadBalancers:  strSlice(p["loadBalancers"]),
		SecurityGroups: strSlice(p["securityGroups"]),
		Labels: map[string]string{
			"app":                           app,
			"cluster":                       clusterName,
			"strategy":                      strategy,
			"app.gondolier.io/version":      deployedVersion,
			"gondolier.io/original-desired": strconv.Itoa(desired),
		},
	}

	key := sgKey(account, region, sgName)
	_ = s.serverGroups.PutNoHistory(key, sg)
	s.appendHistory(task, "DEPLOY", fmt.Sprintf("Created server group %s (%d instances, image=%s, disabled=%v)", sgName, desired, image, startDisabled))

	if !skipStrategy {
		s.applyServerGroupStrategyLocked(strategy, p, existing, task)
	}
	s.mu.Unlock()

	task.ResultObjects = append(task.ResultObjects, map[string]any{
		"serverGroupNameByRegion": map[string]string{region: sgName},
		"serverGroupNames":        []string{fmt.Sprintf("%s:%s", region, sgName)},
		"serverGroup":             sg,
		"cluster":                 clusterName,
		"account":                 account,
		"region":                  region,
		"deployedVersion":         deployedVersion,
		"previousServerGroup":     prevName,
		"previousVersion":         prevVersion,
		"previousDesired":         prevDesired,
	})
	_ = ctx
	return nil
}

func (s *Server) opResizeServerGroup(p map[string]any, task *model.VaporettoTask) error {
	account := strVal(p, "credentials", strVal(p, "account", "local-dev"))
	region := strVal(p, "region", "us-east-1")
	name := strVal(p, "serverGroupName", strVal(p, "asgName", ""))
	if name == "" {
		return fmt.Errorf("serverGroupName is required")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	key := sgKey(account, region, name)
	sg, ok := s.serverGroups.Get(key)
	if !ok {
		return fmt.Errorf("server group not found: %s", key)
	}

	if capMap, ok := p["capacity"].(map[string]any); ok {
		sg.Capacity.Desired = intVal(capMap, "desired", sg.Capacity.Desired)
		sg.Capacity.Min = intVal(capMap, "min", sg.Capacity.Min)
		sg.Capacity.Max = intVal(capMap, "max", sg.Capacity.Max)
	} else {
		sg.Capacity.Desired = intVal(p, "desired", sg.Capacity.Desired)
	}
	sg.Instances = makeInstances(sg.Name, sg.Region, sg.Capacity.Desired, sg.Disabled)
	sg.InstanceCounts = countInstances(sg.Instances)
	_ = s.serverGroups.PutNoHistory(key, sg)

	s.appendHistory(task, "RESIZE", fmt.Sprintf("Resized %s to desired=%d", sg.Name, sg.Capacity.Desired))
	task.ResultObjects = append(task.ResultObjects, map[string]any{"serverGroup": sg})
	return nil
}

func (s *Server) opToggleServerGroup(p map[string]any, disable bool, task *model.VaporettoTask) error {
	account := strVal(p, "credentials", strVal(p, "account", "local-dev"))
	region := strVal(p, "region", "us-east-1")
	name := strVal(p, "serverGroupName", strVal(p, "asgName", ""))
	if name == "" {
		return fmt.Errorf("serverGroupName is required")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	key := sgKey(account, region, name)
	sg, ok := s.serverGroups.Get(key)
	if !ok {
		return fmt.Errorf("server group not found: %s", key)
	}
	sg.Disabled = disable
	for i := range sg.Instances {
		if disable {
			sg.Instances[i].HealthState = "OutOfService"
		} else {
			sg.Instances[i].HealthState = "Up"
		}
	}
	sg.InstanceCounts = countInstances(sg.Instances)
	_ = s.serverGroups.PutNoHistory(key, sg)

	action := "Enabled"
	if disable {
		action = "Disabled"
	}
	s.appendHistory(task, "TOGGLE", fmt.Sprintf("%s server group %s", action, sg.Name))
	task.ResultObjects = append(task.ResultObjects, map[string]any{"serverGroup": sg})
	return nil
}

func (s *Server) opDestroyServerGroup(p map[string]any, task *model.VaporettoTask) error {
	account := strVal(p, "credentials", strVal(p, "account", "local-dev"))
	region := strVal(p, "region", "us-east-1")
	name := strVal(p, "serverGroupName", strVal(p, "asgName", ""))
	if name == "" {
		return fmt.Errorf("serverGroupName is required")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	key := sgKey(account, region, name)
	if _, ok := s.serverGroups.Get(key); !ok {
		return fmt.Errorf("server group not found: %s", key)
	}
	_ = s.serverGroups.Delete(key)
	s.appendHistory(task, "DESTROY", fmt.Sprintf("Destroyed server group %s", name))
	return nil
}

func (s *Server) opRollbackCluster(p map[string]any, task *model.VaporettoTask) error {
	app := strings.ToLower(strVal(p, "application", ""))
	account := strVal(p, "credentials", strVal(p, "account", "local-dev"))
	region := strVal(p, "region", "us-east-1")
	cluster := strVal(p, "cluster", app)

	s.mu.Lock()
	defer s.mu.Unlock()
	sgs := s.findClusterServerGroupsLocked(app, account, region, cluster)
	if len(sgs) < 2 {
		return fmt.Errorf("cannot rollback cluster %s: fewer than 2 server groups exist", cluster)
	}
	sort.Slice(sgs, func(i, j int) bool { return sgs[i].Sequence > sgs[j].Sequence })
	latest := sgs[0]
	prev := sgs[1]

	latest.Disabled = true
	for i := range latest.Instances {
		latest.Instances[i].HealthState = "OutOfService"
	}
	latest.InstanceCounts = countInstances(latest.Instances)
	_ = s.serverGroups.PutNoHistory(sgKey(latest.Account, latest.Region, latest.Name), latest)

	prev.Disabled = false
	for i := range prev.Instances {
		prev.Instances[i].HealthState = "Up"
	}
	prev.InstanceCounts = countInstances(prev.Instances)
	_ = s.serverGroups.PutNoHistory(sgKey(prev.Account, prev.Region, prev.Name), prev)

	s.appendHistory(task, "ROLLBACK", fmt.Sprintf("Rolled back %s -> restored %s and disabled %s", cluster, prev.Name, latest.Name))
	task.ResultObjects = append(task.ResultObjects, map[string]any{
		"restoredServerGroup": prev.Name,
		"disabledServerGroup": latest.Name,
	})
	return nil
}

func (s *Server) opDeployManifest(ctx context.Context, p map[string]any, task *model.VaporettoTask) error {
	account := strVal(p, "account", strVal(p, "credentials", "k8s-local"))
	app := strings.ToLower(strVal(p, "monikerApp", strVal(p, "application", "default")))
	namespace := strVal(p, "namespaceOverride", strVal(p, "namespace", "default"))

	tm, err := parseTrafficManagement(p)
	if err != nil {
		return err
	}

	// Direct Kubernetes API Server-Side Apply when live Kubernetes access is enabled.
	if acc, ok := s.accounts.Get(account); ok && isLiveK8sAccount(acc) {
		if tm.Enabled {
			resObj, err := s.applyLiveManifestsWithTrafficManagement(ctx, acc, app, namespace, p, tm, task)
			if err != nil {
				return fmt.Errorf("kubernetes traffic-managed deploy failed: %w", err)
			}
			task.ResultObjects = append(task.ResultObjects, resObj)
			return nil
		}
		deployedNames, err := s.applyLiveManifests(ctx, acc, app, namespace, p, task)
		if err != nil {
			return fmt.Errorf("kubernetes API apply failed: %w", err)
		}
		task.ResultObjects = append(task.ResultObjects, map[string]any{
			"manifestNamesByNamespace": map[string][]string{namespace: deployedNames},
			"deployedManifests":        deployedNames,
		})
		return nil
	}

	if tm.Enabled {
		resObj, err := s.deploySimulatedManifestWithTrafficManagement(account, app, namespace, p, tm, task)
		if err != nil {
			return err
		}
		task.ResultObjects = append(task.ResultObjects, resObj)
		return nil
	}

	// Optional external kubectl fallback if explicitly requested without API URL.
	if acc, ok := s.accounts.Get(account); ok && acc.LiveKubectl {
		if rawYAML := extractRawYAML(p); rawYAML != "" {
			if strings.HasPrefix(namespace, "-") || strings.ContainsAny(namespace, " \t\r\n") {
				return fmt.Errorf("invalid kubernetes namespace %q", namespace)
			}
			if strings.HasPrefix(acc.Context, "-") || strings.ContainsAny(acc.Context, " \t\r\n") {
				return fmt.Errorf("invalid kubernetes context %q", acc.Context)
			}
			args := []string{"apply", "--namespace=" + namespace, "-f", "-"}
			if acc.Context != "" {
				args = append([]string{"--context=" + acc.Context}, args...)
			}
			kCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			cmd := exec.CommandContext(kCtx, "kubectl", args...)
			cmd.Env = []string{
				"PATH=" + os.Getenv("PATH"),
				"HOME=" + os.Getenv("HOME"),
				"KUBECONFIG=" + os.Getenv("KUBECONFIG"),
			}
			cmd.Stdin = strings.NewReader(rawYAML)
			out, err := cmd.CombinedOutput()
			if err != nil {
				return fmt.Errorf("kubectl apply failed: %s (%w)", string(out), err)
			}
			s.appendHistory(task, "KUBECTL", strings.TrimSpace(string(out)))
		}
	}

	manifests := extractManifests(p)
	if len(manifests) == 0 {
		// Create a default synthetic manifest if raw YAML/base64 artifact was supplied.
		name := strVal(p, "name", app)
		manifests = []map[string]any{
			{
				"apiVersion": "apps/v1",
				"kind":       "Deployment",
				"metadata":   map[string]any{"name": name, "namespace": namespace},
				"spec":       map[string]any{"replicas": intVal(p, "replicas", 2)},
			},
		}
	}

	deployedNames := make([]string, 0, len(manifests))
	s.mu.Lock()
	for _, m := range manifests {
		kind := strVal(m, "kind", "Deployment")
		meta, _ := m["metadata"].(map[string]any)
		name := strVal(meta, "name", app)
		ns := strVal(meta, "namespace", namespace)
		if ns == "" {
			ns = "default"
		}
		replicas := 2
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

		fullName := fmt.Sprintf("%s %s", strings.ToLower(kind), name)
		key := sgKey(account, ns, fullName)
		seq := 1
		if prev, ok := s.serverGroups.Get(key); ok {
			seq = prev.Sequence + 1
		}
		instances := makeInstances(name, ns, replicas, false)
		sg := model.ServerGroup{
			Name:           fullName,
			Cluster:        fullName,
			Application:    app,
			Account:        account,
			Region:         ns,
			CloudProvider:  "kubernetes",
			Type:           "kubernetes",
			Sequence:       seq,
			Disabled:       false,
			CreatedTime:    model.NowMillis(),
			Image:          image,
			Capacity:       model.Capacity{Min: replicas, Max: replicas, Desired: replicas},
			InstanceCounts: countInstances(instances),
			Instances:      instances,
			Labels:         map[string]string{"app": app, "kind": kind, "namespace": ns},
			Manifest:       m,
		}
		_ = s.serverGroups.PutNoHistory(key, sg)
		deployedNames = append(deployedNames, fullName)
		s.appendHistory(task, "DEPLOY_MANIFEST", fmt.Sprintf("Deployed %s in namespace %s (account=%s, replicas=%d)", fullName, ns, account, replicas))
	}
	s.mu.Unlock()

	task.ResultObjects = append(task.ResultObjects, map[string]any{
		"manifestNamesByNamespace": map[string][]string{namespace: deployedNames},
		"deployedManifests":        deployedNames,
	})
	return nil
}

func (s *Server) opScaleManifest(ctx context.Context, p map[string]any, task *model.VaporettoTask) error {
	account := strVal(p, "account", "k8s-local")
	ns := strVal(p, "location", strVal(p, "namespace", "default"))
	name := strVal(p, "manifestName", strVal(p, "name", ""))
	replicas := intVal(p, "replicas", 1)

	if acc, ok := s.accounts.Get(account); ok && isLiveK8sAccount(acc) {
		return s.scaleLiveManifest(ctx, acc, ns, name, replicas, task)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	key := sgKey(account, ns, name)
	sg, ok := s.serverGroups.Get(key)
	if !ok {
		return fmt.Errorf("manifest not found: %s", key)
	}
	sg.Capacity.Desired = replicas
	sg.Capacity.Min = replicas
	sg.Capacity.Max = replicas
	sg.Instances = makeInstances(sg.Name, ns, replicas, sg.Disabled)
	sg.InstanceCounts = countInstances(sg.Instances)
	_ = s.serverGroups.PutNoHistory(key, sg)
	s.appendHistory(task, "SCALE_MANIFEST", fmt.Sprintf("Scaled %s in %s to %d replicas", name, ns, replicas))
	return nil
}

func (s *Server) opDeleteManifest(ctx context.Context, p map[string]any, task *model.VaporettoTask) error {
	account := strVal(p, "account", "k8s-local")
	ns := strVal(p, "location", strVal(p, "namespace", "default"))
	name := strVal(p, "manifestName", strVal(p, "name", ""))

	if acc, ok := s.accounts.Get(account); ok && isLiveK8sAccount(acc) {
		return s.deleteLiveManifest(ctx, acc, ns, name, task)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	key := sgKey(account, ns, name)
	_ = s.serverGroups.Delete(key)
	s.appendHistory(task, "DELETE_MANIFEST", fmt.Sprintf("Deleted manifest %s in %s", name, ns))
	return nil
}

func (s *Server) opUpsertLoadBalancer(cp string, p map[string]any, task *model.VaporettoTask) error {
	lb := model.LoadBalancer{
		Name:          strVal(p, "name", "default-lb"),
		Account:       strVal(p, "credentials", strVal(p, "account", "local-dev")),
		Region:        strVal(p, "region", "us-east-1"),
		CloudProvider: cp,
		Type:          strVal(p, "type", "http"),
		DNSName:       strVal(p, "dnsName", fmt.Sprintf("%s.gondolier.local", strVal(p, "name", "app"))),
	}
	if err := s.loadBalancers.PutNoHistory(sgKey(lb.Account, lb.Region, lb.Name), lb); err != nil {
		return err
	}
	s.appendHistory(task, "UPSERT_LB", fmt.Sprintf("Upserted load balancer %s (%s)", lb.Name, lb.DNSName))
	return nil
}

func (s *Server) opUpsertSecurityGroup(cp string, p map[string]any, task *model.VaporettoTask) error {
	sg := model.SecurityGroup{
		ID:            "sg-" + httpx.NewID()[:8],
		Name:          strVal(p, "name", "default-sg"),
		Account:       strVal(p, "credentials", strVal(p, "account", "local-dev")),
		Region:        strVal(p, "region", "us-east-1"),
		CloudProvider: cp,
		Description:   strVal(p, "description", "Managed by Gondolier"),
		InboundRules:  strSlice(p["inboundRules"]),
	}
	if err := s.securityGroups.PutNoHistory(sgKey(sg.Account, sg.Region, sg.Name), sg); err != nil {
		return err
	}
	s.appendHistory(task, "UPSERT_SG", fmt.Sprintf("Upserted security group %s", sg.Name))
	return nil
}

func (s *Server) findClusterServerGroupsLocked(app, account, region, cluster string) []model.ServerGroup {
	var res []model.ServerGroup
	for _, sg := range s.serverGroups.List() {
		if (app == "" || strings.EqualFold(sg.Application, app)) &&
			(account == "" || sg.Account == account) &&
			(region == "" || sg.Region == region) &&
			sg.Cluster == cluster {
			res = append(res, sg)
		}
	}
	return res
}

func makeInstances(sgName, region string, desired int, disabled bool) []model.Instance {
	state := "Up"
	if disabled {
		state = "OutOfService"
	}
	now := model.NowMillis()
	out := make([]model.Instance, 0, desired)
	for i := 0; i < desired; i++ {
		id := fmt.Sprintf("i-%s-%02d", httpx.NewID()[:6], i+1)
		out = append(out, model.Instance{
			ID:          id,
			Name:        fmt.Sprintf("%s-%s", sgName, id),
			HealthState: state,
			Zone:        fmt.Sprintf("%s%c", region, 'a'+(i%3)),
			LaunchTime:  now,
			PrivateIP:   fmt.Sprintf("10.0.%d.%d", (i/250)+1, (i%250)+10),
		})
	}
	return out
}

func countInstances(list []model.Instance) model.InstanceCounts {
	c := model.InstanceCounts{Total: len(list)}
	for _, inst := range list {
		switch inst.HealthState {
		case "Up":
			c.Up++
		case "Down":
			c.Down++
		case "OutOfService":
			c.OutOfService++
		case "Starting":
			c.Starting++
		default:
			c.Unknown++
		}
	}
	return c
}

func extractManifests(p map[string]any) []map[string]any {
	if raw, ok := p["manifests"].([]any); ok {
		out := make([]map[string]any, 0, len(raw))
		for _, item := range raw {
			if m, ok := item.(map[string]any); ok {
				out = append(out, m)
			}
		}
		return out
	}
	if m, ok := p["manifest"].(map[string]any); ok {
		return []map[string]any{m}
	}
	return nil
}

func extractRawYAML(p map[string]any) string {
	if s, ok := p["rawYaml"].(string); ok && s != "" {
		return s
	}
	if art, ok := p["manifestArtifact"].(map[string]any); ok {
		if ref, ok := art["reference"].(string); ok && ref != "" {
			if dec, err := base64.StdEncoding.DecodeString(ref); err == nil {
				return string(dec)
			}
		}
	}
	return ""
}

func sgKey(account, region, name string) string {
	return account + "/" + region + "/" + name
}

func strVal(m map[string]any, key, def string) string {
	if m == nil {
		return def
	}
	if v, ok := m[key]; ok && v != nil {
		if s, ok := v.(string); ok && s != "" {
			return s
		}
	}
	return def
}

func intVal(m map[string]any, key string, def int) int {
	if m == nil {
		return def
	}
	v, ok := m[key]
	if !ok || v == nil {
		return def
	}
	switch x := v.(type) {
	case int:
		return x
	case int64:
		return int(x)
	case float64:
		return int(x)
	case string:
		if n, err := strconv.Atoi(x); err == nil {
			return n
		}
	}
	return def
}

func strSlice(v any) []string {
	arr, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(arr))
	for _, it := range arr {
		if s, ok := it.(string); ok {
			out = append(out, s)
		}
	}
	return out
}
