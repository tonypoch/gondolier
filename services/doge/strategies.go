package doge

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strings"
	"time"

	"gondolier/fondamenta/model"
)

func validateDeployStrategy(raw string) (string, error) {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" || s == "none" {
		return "none", nil
	}
	switch s {
	case "redblack", "bluegreen", "highlander", "rollingredblack":
		return s, nil
	default:
		return "", fmt.Errorf("unknown deployment strategy %q (supported: none, redblack, bluegreen, highlander, rollingredblack)", raw)
	}
}

// runDeployStage executes deploy / createServerGroup stages with full strategy orchestration.
func (s *Server) runDeployStage(
	ctx context.Context,
	exec model.Execution,
	stageID string,
	cfg map[string]any,
	ctrl *execControl,
) (map[string]any, model.ExecutionStatus, error) {
	var clusters []map[string]any
	if rawClusters, ok := cfg["clusters"].([]any); ok && len(rawClusters) > 0 {
		for _, cl := range rawClusters {
			if cm, ok := cl.(map[string]any); ok {
				cloned := cloneStageMap(cm)
				if _, hasApp := cloned["application"]; !hasApp {
					cloned["application"] = exec.Application
				}
				// Inherit stage-level strategy if cluster didn't override it.
				if _, hasStrat := cloned["strategy"]; !hasStrat {
					if st, ok := cfg["strategy"]; ok {
						cloned["strategy"] = st
					}
				}
				clusters = append(clusters, cloned)
			}
		}
	}
	if len(clusters) == 0 {
		single := cloneStageMap(cfg)
		if _, hasApp := single["application"]; !hasApp {
			single["application"] = exec.Application
		}
		clusters = []map[string]any{single}
	}

	// Validate all cluster strategies up front before mutating any infrastructure.
	strategies := make([]string, len(clusters))
	for i, cl := range clusters {
		strat, err := validateDeployStrategy(strVal(cl, "strategy", "none"))
		if err != nil {
			return nil, model.StatusTerminal, err
		}
		strategies[i] = strat
	}

	var (
		deployedList    []map[string]any
		allResults      []any
		allSteps        []map[string]any
		lastSGName      string
		lastPrevName    string
		lastVersion     string
		lastPrevVersion string
		lastStrategy    string
	)

	for i, cl := range clusters {
		strat := strategies[i]
		lastStrategy = strat
		res, status, err := s.deploySingleCluster(ctx, exec, stageID, cl, strat, ctrl)
		if res != nil {
			deployedList = append(deployedList, res.summary)
			allResults = append(allResults, res.resultObjects...)
			allSteps = append(allSteps, res.steps...)
			lastSGName = res.deployedName
			lastPrevName = res.previousName
			lastVersion = res.deployedVersion
			lastPrevVersion = res.previousVersion
		}
		if err != nil {
			out := map[string]any{
				"strategy":             strat,
				"deployedServerGroups": deployedList,
				"serverGroup":          lastSGName,
				"previousServerGroup":  lastPrevName,
				"deployedVersion":      lastVersion,
				"previousVersion":      lastPrevVersion,
				"resultObjects":        allResults,
			}
			if len(allSteps) > 0 {
				out["strategySteps"] = allSteps
			}
			return out, status, err
		}
	}

	out := map[string]any{
		"strategy":             lastStrategy,
		"deployedServerGroups": deployedList,
		"serverGroup":          lastSGName,
		"previousServerGroup":  lastPrevName,
		"deployedVersion":      lastVersion,
		"previousVersion":      lastPrevVersion,
		"resultObjects":        allResults,
	}
	if len(allSteps) > 0 {
		out["strategySteps"] = allSteps
	}
	return out, model.StatusSucceeded, nil
}

type clusterDeployResult struct {
	deployedName    string
	previousName    string
	deployedVersion string
	previousVersion string
	summary         map[string]any
	resultObjects   []any
	steps           []map[string]any
}

func (s *Server) deploySingleCluster(
	ctx context.Context,
	exec model.Execution,
	stageID string,
	cl map[string]any,
	strategy string,
	ctrl *execControl,
) (*clusterDeployResult, model.ExecutionStatus, error) {
	app := strings.ToLower(strVal(cl, "application", exec.Application))
	account := strVal(cl, "credentials", strVal(cl, "account", "local-dev"))
	region := strVal(cl, "region", "us-east-1")
	cp := strVal(cl, "cloudProvider", "local")
	stack := strVal(cl, "stack", "")
	detail := strVal(cl, "freeFormDetails", strVal(cl, "detail", ""))

	clusterName := app
	if stack != "" {
		clusterName += "-" + stack
	}
	if detail != "" {
		clusterName += "-" + detail
	}

	desired := extractDesiredCapacity(cl, 2)

	// Query existing server groups in this cluster before creating the new one.
	existing := s.listClusterServerGroups(ctx, app, account, region, clusterName)
	sort.Slice(existing, func(i, j int) bool { return existing[i].Sequence > existing[j].Sequence })

	var prevName, prevVersion string
	var prevDesired int
	if len(existing) > 0 {
		prevName = existing[0].Name
		prevVersion = fmt.Sprintf("v%03d", existing[0].Sequence)
		prevDesired = existing[0].Capacity.Desired
	}

	// Build createServerGroup payload; Doge orchestrates multi-step strategies.
	createPayload := cloneStageMap(cl)
	createPayload["application"] = app
	createPayload["skipStrategy"] = true
	if strategy == "bluegreen" {
		createPayload["startDisabled"] = true
	}

	var steps []map[string]any
	var targetPcts []int
	if strategy == "rollingredblack" {
		var err error
		targetPcts, err = parseTargetPercentages(cl)
		if err != nil {
			return nil, model.StatusTerminal, err
		}
		initialDesired := calcPercentCapacity(desired, targetPcts[0])
		setCapacityDesired(createPayload, initialDesired)
	}

	createOut, st, err := s.runVaporettoOp(ctx, exec, "createServerGroup", createPayload)
	if err != nil {
		return nil, st, err
	}

	newName, newVersion, resObjs := extractCreatedServerGroup(createOut, region)
	result := &clusterDeployResult{
		deployedName:    newName,
		previousName:    prevName,
		deployedVersion: newVersion,
		previousVersion: prevVersion,
		resultObjects:   resObjs,
		summary: map[string]any{
			"serverGroup":         newName,
			"cluster":             clusterName,
			"application":         app,
			"account":             account,
			"region":              region,
			"cloudProvider":       cp,
			"version":             newVersion,
			"previousServerGroup": prevName,
			"previousVersion":     prevVersion,
			"previousDesired":     prevDesired,
			"strategy":            strategy,
		},
	}

	switch strategy {
	case "none":
		return result, model.StatusSucceeded, nil

	case "redblack":
		if err := s.waitServerGroupHealthy(ctx, app, account, region, newName, desired); err != nil {
			return result, model.StatusTerminal, err
		}
		if err := sleepCtx(ctx, floatVal(cl, "delayBeforeDisableSec", 0)); err != nil {
			return result, model.StatusCanceled, err
		}
		scaleDown := boolVal(cl, "scaleDown", false)
		maxRemaining := int(floatVal(cl, "maxRemainingAsgs", 2))
		for _, old := range existing {
			if !old.Disabled {
				if _, st, err := s.runVaporettoOp(ctx, exec, "disableServerGroup", map[string]any{
					"application": app, "account": account, "region": region, "cloudProvider": cp,
					"serverGroupName": old.Name,
				}); err != nil {
					return result, st, err
				}
			}
			if scaleDown && old.Capacity.Desired > 0 {
				if _, st, err := s.runVaporettoOp(ctx, exec, "resizeServerGroup", map[string]any{
					"application": app, "account": account, "region": region, "cloudProvider": cp,
					"serverGroupName": old.Name,
					"capacity":        map[string]any{"min": 0, "desired": 0, "max": old.Capacity.Max},
				}); err != nil {
					return result, st, err
				}
			}
		}
		if maxRemaining > 0 && len(existing) > maxRemaining-1 {
			for _, old := range existing[maxRemaining-1:] {
				if _, st, err := s.runVaporettoOp(ctx, exec, "destroyServerGroup", map[string]any{
					"application": app, "account": account, "region": region, "cloudProvider": cp,
					"serverGroupName": old.Name,
				}); err != nil {
					return result, st, err
				}
			}
		}

	case "bluegreen":
		// New group was created disabled while old keeps serving; verify health first.
		if err := s.waitServerGroupHealthy(ctx, app, account, region, newName, desired); err != nil {
			return result, model.StatusTerminal, err
		}
		if err := sleepCtx(ctx, floatVal(cl, "delayBeforeCutoverSec", 0)); err != nil {
			return result, model.StatusCanceled, err
		}
		// Optional manual judgment gate before atomic cutover.
		if boolVal(cl, "manualCutover", false) || boolVal(cl, "waitForManualJudgment", false) {
			if err := s.waitForStageCutoverJudgment(ctx, stageID, cl, ctrl); err != nil {
				if ctx.Err() != nil {
					return result, model.StatusCanceled, ctx.Err()
				}
				return result, model.StatusStopped, err
			}
		}
		// Atomic traffic cutover: enable new group and disable old groups in one Vaporetto op.
		if _, st, err := s.runVaporettoOp(ctx, exec, "cutoverServerGroup", map[string]any{
			"application": app, "account": account, "region": region, "cloudProvider": cp,
			"cluster": clusterName, "serverGroupName": newName,
		}); err != nil {
			return result, st, err
		}
		// Old group stays disabled for quick rollback; destroy only if delayBeforeCleanupSec > 0.
		if cleanupSec := floatVal(cl, "delayBeforeCleanupSec", 0); cleanupSec > 0 {
			if err := sleepCtx(ctx, cleanupSec); err != nil {
				return result, model.StatusCanceled, err
			}
			for _, old := range existing {
				if _, st, err := s.runVaporettoOp(ctx, exec, "destroyServerGroup", map[string]any{
					"application": app, "account": account, "region": region, "cloudProvider": cp,
					"serverGroupName": old.Name,
				}); err != nil {
					return result, st, err
				}
			}
		}

	case "highlander":
		if err := s.waitServerGroupHealthy(ctx, app, account, region, newName, desired); err != nil {
			return result, model.StatusTerminal, err
		}
		for _, old := range existing {
			if _, st, err := s.runVaporettoOp(ctx, exec, "destroyServerGroup", map[string]any{
				"application": app, "account": account, "region": region, "cloudProvider": cp,
				"serverGroupName": old.Name,
			}); err != nil {
				return result, st, err
			}
		}

	case "rollingredblack":
		scaleDown := boolVal(cl, "scaleDown", false)
		maxRemaining := int(floatVal(cl, "maxRemainingAsgs", 2))
		stepDelaySec := floatVal(cl, "delayBetweenStepsSec", floatVal(cl, "delayBeforeScaleDownSec", 0))
		pauseSteps := boolVal(cl, "pauseBetweenSteps", false)

		for idx, pct := range targetPcts {
			newDesired := calcPercentCapacity(desired, pct)
			oldDesired := max(0, desired-newDesired)

			if idx > 0 {
				if _, st, err := s.runVaporettoOp(ctx, exec, "resizeServerGroup", map[string]any{
					"application": app, "account": account, "region": region, "cloudProvider": cp,
					"serverGroupName": newName,
					"capacity":        map[string]any{"min": min(newDesired, 1), "desired": newDesired, "max": max(desired*2, newDesired)},
				}); err != nil {
					return result, st, err
				}
			}

			if err := s.waitServerGroupHealthy(ctx, app, account, region, newName, newDesired); err != nil {
				return result, model.StatusTerminal, err
			}

			// Shift capacity down on previously active server group(s).
			for _, old := range existing {
				if old.Disabled {
					continue
				}
				if pct >= 100 || oldDesired == 0 {
					if _, st, err := s.runVaporettoOp(ctx, exec, "disableServerGroup", map[string]any{
						"application": app, "account": account, "region": region, "cloudProvider": cp,
						"serverGroupName": old.Name,
					}); err != nil {
						return result, st, err
					}
					if scaleDown {
						_, _, _ = s.runVaporettoOp(ctx, exec, "resizeServerGroup", map[string]any{
							"application": app, "account": account, "region": region, "cloudProvider": cp,
							"serverGroupName": old.Name,
							"capacity":        map[string]any{"min": 0, "desired": 0, "max": old.Capacity.Max},
						})
					}
				} else {
					if _, st, err := s.runVaporettoOp(ctx, exec, "resizeServerGroup", map[string]any{
						"application": app, "account": account, "region": region, "cloudProvider": cp,
						"serverGroupName": old.Name,
						"capacity":        map[string]any{"min": min(oldDesired, 1), "desired": oldDesired, "max": max(old.Capacity.Max, oldDesired)},
					}); err != nil {
						return result, st, err
					}
				}
			}

			steps = append(steps, map[string]any{
				"percentage": pct,
				"newDesired": newDesired,
				"oldDesired": oldDesired,
			})

			if idx < len(targetPcts)-1 {
				if err := sleepCtx(ctx, stepDelaySec); err != nil {
					return result, model.StatusCanceled, err
				}
				if pauseSteps {
					if err := s.waitForStageCutoverJudgment(ctx, stageID, cl, ctrl); err != nil {
						if ctx.Err() != nil {
							return result, model.StatusCanceled, ctx.Err()
						}
						return result, model.StatusStopped, err
					}
				}
			}
		}

		// Final cleanup: ensure old groups disabled and maxRemainingAsgs enforced.
		if maxRemaining > 0 && len(existing) > maxRemaining-1 {
			for _, old := range existing[maxRemaining-1:] {
				if _, st, err := s.runVaporettoOp(ctx, exec, "destroyServerGroup", map[string]any{
					"application": app, "account": account, "region": region, "cloudProvider": cp,
					"serverGroupName": old.Name,
				}); err != nil {
					return result, st, err
				}
			}
		}
		result.steps = steps
	}

	return result, model.StatusSucceeded, nil
}

// runDeployManifestStage runs Vaporetto deployManifest and promotes version/traffic fields to stage outputs.
func (s *Server) runDeployManifestStage(
	ctx context.Context,
	exec model.Execution,
	cfg map[string]any,
) (map[string]any, model.ExecutionStatus, error) {
	out, st, err := s.runVaporettoOp(ctx, exec, "deployManifest", cfg)
	if err != nil {
		return out, st, err
	}
	if out == nil {
		out = map[string]any{}
	}
	if ros, ok := out["resultObjects"].([]map[string]any); ok && len(ros) > 0 {
		for _, ro := range ros {
			for _, k := range []string{
				"deployedManifests", "manifestNamesByNamespace",
				"deployedVersion", "previousVersion", "previousManifest",
				"cluster", "namespace", "account", "services", "strategy",
			} {
				if v, exists := ro[k]; exists {
					out[k] = v
				}
			}
		}
	}
	return out, st, nil
}

func (s *Server) listClusterServerGroups(ctx context.Context, app, account, region, cluster string) []model.ServerGroup {
	var all []model.ServerGroup
	if err := s.vaporetto.DoJSON(ctx, http.MethodGet, "/applications/"+app+"/serverGroups", nil, &all); err != nil {
		return nil
	}
	var out []model.ServerGroup
	for _, sg := range all {
		if sg.Account == account && sg.Region == region && sg.Cluster == cluster {
			out = append(out, sg)
		}
	}
	return out
}

func (s *Server) waitServerGroupHealthy(ctx context.Context, app, account, region, name string, desired int) error {
	if name == "" || desired <= 0 {
		return nil
	}
	path := fmt.Sprintf("/applications/%s/serverGroups/%s/%s/%s", app, account, region, name)
	deadline := time.Now().Add(15 * time.Second)
	for {
		var sg model.ServerGroup
		err := s.vaporetto.DoJSON(ctx, http.MethodGet, path, nil, &sg)
		if err == nil {
			if sg.InstanceCounts.Down > 0 {
				return fmt.Errorf("server group %s has %d unhealthy (Down) instances", name, sg.InstanceCounts.Down)
			}
			// For enabled groups expect Up >= desired; for disabled (bluegreen pre-cutover) expect Total >= desired and 0 Down/Starting.
			if sg.Disabled {
				if sg.InstanceCounts.Total >= desired && sg.InstanceCounts.Starting == 0 {
					return nil
				}
			} else if sg.InstanceCounts.Up >= desired {
				return nil
			}
		}
		if time.Now().After(deadline) {
			if err != nil {
				return fmt.Errorf("health check for %s timed out: %w", name, err)
			}
			return fmt.Errorf("health check for %s timed out: counts=%+v desired=%d", name, sg.InstanceCounts, desired)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(40 * time.Millisecond):
		}
	}
}

func (s *Server) waitForStageCutoverJudgment(ctx context.Context, stageID string, cfg map[string]any, ctrl *execControl) error {
	if js := strVal(cfg, "judgmentStatus", ""); js != "" {
		if strings.EqualFold(js, "continue") || strings.EqualFold(js, "approve") {
			return nil
		}
		return fmt.Errorf("cutover judgment rejected (%s)", js)
	}
	ch := ctrl.judgmentChan(stageID)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case dec := <-ch:
		if strings.EqualFold(dec.Status, "continue") || strings.EqualFold(dec.Status, "approve") {
			return nil
		}
		return fmt.Errorf("cutover judgment stopped by %s", dec.User)
	}
}

func sleepCtx(ctx context.Context, sec float64) error {
	if sec <= 0 {
		return nil
	}
	t := time.NewTimer(time.Duration(sec * float64(time.Second)))
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func parseTargetPercentages(cl map[string]any) ([]int, error) {
	raw, exists := cl["targetPercentages"]
	if !exists || raw == nil {
		return []int{50, 100}, nil
	}
	var out []int
	switch arr := raw.(type) {
	case []any:
		for _, item := range arr {
			switch n := item.(type) {
			case float64:
				out = append(out, int(n))
			case int:
				out = append(out, n)
			case int64:
				out = append(out, int(n))
			}
		}
	case []int:
		out = append(out, arr...)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("rollingredblack targetPercentages must be a non-empty list of integers in 1..100")
	}
	for _, p := range out {
		if p <= 0 || p > 100 {
			return nil, fmt.Errorf("invalid rollingredblack targetPercentage %d (must be 1..100)", p)
		}
	}
	return out, nil
}

func calcPercentCapacity(total, pct int) int {
	if total <= 0 || pct <= 0 {
		return 0
	}
	n := int(math.Ceil(float64(total) * float64(pct) / 100.0))
	if n > total {
		return total
	}
	if n < 1 {
		return 1
	}
	return n
}

func extractDesiredCapacity(cl map[string]any, def int) int {
	if capMap, ok := cl["capacity"].(map[string]any); ok {
		if d := int(floatVal(capMap, "desired", -1)); d >= 0 {
			return d
		}
	}
	return int(floatVal(cl, "desired", float64(def)))
}

func setCapacityDesired(cl map[string]any, desired int) {
	if capMap, ok := cl["capacity"].(map[string]any); ok {
		clonedCap := cloneStageMap(capMap)
		clonedCap["desired"] = desired
		if mn := int(floatVal(clonedCap, "min", 0)); mn > desired {
			clonedCap["min"] = desired
		}
		cl["capacity"] = clonedCap
		return
	}
	cl["desired"] = desired
}

func extractCreatedServerGroup(out map[string]any, region string) (name, version string, results []any) {
	if out == nil {
		return "", "", nil
	}
	if ros, ok := out["resultObjects"].([]map[string]any); ok {
		for _, ro := range ros {
			results = append(results, ro)
			if v := strVal(ro, "deployedVersion", ""); v != "" {
				version = v
			}
			if byReg, ok := ro["serverGroupNameByRegion"].(map[string]any); ok {
				if n, ok := byReg[region].(string); ok && n != "" {
					name = n
				}
			}
			if byReg, ok := ro["serverGroupNameByRegion"].(map[string]string); ok {
				if n := byReg[region]; n != "" {
					name = n
				}
			}
			if name == "" {
				if sg, ok := ro["serverGroup"].(map[string]any); ok {
					name = strVal(sg, "name", "")
				}
			}
		}
	}
	return name, version, results
}

func cloneStageMap(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func boolVal(m map[string]any, key string, def bool) bool {
	if m == nil {
		return def
	}
	v, ok := m[key]
	if !ok || v == nil {
		return def
	}
	switch x := v.(type) {
	case bool:
		return x
	case string:
		return strings.EqualFold(x, "true")
	default:
		return def
	}
}
