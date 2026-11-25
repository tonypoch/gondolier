package vaporetto

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"gondolier/fondamenta/model"
)

// validateServerGroupStrategy normalizes and validates a server-group deployment strategy name.
func validateServerGroupStrategy(raw string) (string, error) {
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

// applyServerGroupStrategyLocked applies strategy mutations to older server groups under s.mu.
func (s *Server) applyServerGroupStrategyLocked(
	strategy string,
	p map[string]any,
	existing []model.ServerGroup,
	task *model.VaporettoTask,
) {
	if len(existing) == 0 || strategy == "none" {
		return
	}

	sort.Slice(existing, func(i, j int) bool { return existing[i].Sequence > existing[j].Sequence })

	switch strategy {
	case "redblack", "rollingredblack":
		scaleDown := boolVal(p, "scaleDown", false)
		maxRemaining := intVal(p, "maxRemainingAsgs", 2)

		for i := range existing {
			prev := existing[i]
			changed := false
			if !prev.Disabled {
				prev.Disabled = true
				for j := range prev.Instances {
					prev.Instances[j].HealthState = "OutOfService"
				}
				prev.InstanceCounts = countInstances(prev.Instances)
				changed = true
				s.appendHistory(task, strings.ToUpper(strategy), fmt.Sprintf("Disabled previous server group %s", prev.Name))
			}
			if scaleDown && prev.Capacity.Desired > 0 {
				if prev.Labels == nil {
					prev.Labels = map[string]string{}
				}
				prev.Labels["gondolier.io/original-desired"] = strconv.Itoa(prev.Capacity.Desired)
				prev.Capacity.Desired = 0
				prev.Capacity.Min = 0
				prev.Instances = makeInstances(prev.Name, prev.Region, 0, true)
				prev.InstanceCounts = countInstances(prev.Instances)
				changed = true
				s.appendHistory(task, strings.ToUpper(strategy), fmt.Sprintf("Scaled down previous server group %s to 0", prev.Name))
			}
			if changed {
				_ = s.serverGroups.PutNoHistory(sgKey(prev.Account, prev.Region, prev.Name), prev)
			}
		}

		if maxRemaining > 0 && len(existing) > maxRemaining-1 {
			for _, old := range existing[maxRemaining-1:] {
				_ = s.serverGroups.Delete(sgKey(old.Account, old.Region, old.Name))
				s.appendHistory(task, strings.ToUpper(strategy), fmt.Sprintf("Destroyed excess server group %s (maxRemainingAsgs=%d)", old.Name, maxRemaining))
			}
		}

	case "bluegreen":
		for i := range existing {
			prev := existing[i]
			if !prev.Disabled {
				prev.Disabled = true
				for j := range prev.Instances {
					prev.Instances[j].HealthState = "OutOfService"
				}
				prev.InstanceCounts = countInstances(prev.Instances)
				_ = s.serverGroups.PutNoHistory(sgKey(prev.Account, prev.Region, prev.Name), prev)
				s.appendHistory(task, "BLUEGREEN", fmt.Sprintf("Disabled previous server group %s", prev.Name))
			}
		}

	case "highlander":
		for _, prev := range existing {
			_ = s.serverGroups.Delete(sgKey(prev.Account, prev.Region, prev.Name))
			s.appendHistory(task, "HIGHLANDER", fmt.Sprintf("Destroyed previous server group %s", prev.Name))
		}
	}
}

// opCutoverServerGroup atomically enables the target server group and disables all other groups in the cluster.
func (s *Server) opCutoverServerGroup(p map[string]any, task *model.VaporettoTask) error {
	app := strings.ToLower(strVal(p, "application", ""))
	account := strVal(p, "credentials", strVal(p, "account", "local-dev"))
	region := strVal(p, "region", "us-east-1")
	name := strVal(p, "serverGroupName", strVal(p, "asgName", ""))
	if name == "" {
		return fmt.Errorf("serverGroupName is required for cutoverServerGroup")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	targetKey := sgKey(account, region, name)
	target, ok := s.serverGroups.Get(targetKey)
	if !ok {
		return fmt.Errorf("server group not found: %s", targetKey)
	}
	cluster := strVal(p, "cluster", target.Cluster)
	if app == "" {
		app = target.Application
	}

	// Enable target atomically.
	target.Disabled = false
	for i := range target.Instances {
		target.Instances[i].HealthState = "Up"
	}
	target.InstanceCounts = countInstances(target.Instances)
	_ = s.serverGroups.PutNoHistory(targetKey, target)

	// Disable all other groups in the same cluster.
	var disabledNames []string
	for _, sg := range s.findClusterServerGroupsLocked(app, account, region, cluster) {
		if sg.Name == target.Name {
			continue
		}
		if !sg.Disabled {
			sg.Disabled = true
			for i := range sg.Instances {
				sg.Instances[i].HealthState = "OutOfService"
			}
			sg.InstanceCounts = countInstances(sg.Instances)
			_ = s.serverGroups.PutNoHistory(sgKey(sg.Account, sg.Region, sg.Name), sg)
			disabledNames = append(disabledNames, sg.Name)
		}
	}

	s.appendHistory(task, "CUTOVER", fmt.Sprintf("Switched traffic to %s and disabled %v", target.Name, disabledNames))
	task.ResultObjects = append(task.ResultObjects, map[string]any{
		"enabledServerGroup":   target.Name,
		"disabledServerGroups": disabledNames,
		"serverGroup":          target,
	})
	return nil
}

// opRollbackClusterEnhanced supports deterministic, idempotent rollback with optional target/failed group names
// and capacity restoration when the previous group was scaled down.
func (s *Server) opRollbackClusterEnhanced(p map[string]any, task *model.VaporettoTask) error {
	app := strings.ToLower(strVal(p, "application", ""))
	account := strVal(p, "credentials", strVal(p, "account", "local-dev"))
	region := strVal(p, "region", "us-east-1")
	cluster := strVal(p, "cluster", app)
	targetName := strVal(p, "targetServerGroup", strVal(p, "previousServerGroup", ""))
	failedName := strVal(p, "failedServerGroup", strVal(p, "deployedServerGroup", ""))
	restoreCap := intVal(p, "restoreCapacity", 0)

	s.mu.Lock()
	defer s.mu.Unlock()

	sgs := s.findClusterServerGroupsLocked(app, account, region, cluster)
	if len(sgs) == 0 {
		return fmt.Errorf("cannot rollback cluster %s: no server groups exist", cluster)
	}
	sort.Slice(sgs, func(i, j int) bool { return sgs[i].Sequence > sgs[j].Sequence })

	var failedIdx, targetIdx = -1, -1
	if failedName != "" {
		for i, sg := range sgs {
			if sg.Name == failedName {
				failedIdx = i
				break
			}
		}
	}
	if targetName != "" {
		for i, sg := range sgs {
			if sg.Name == targetName {
				targetIdx = i
				break
			}
		}
	}

	// Default behavior when explicit names are omitted: disable highest sequence, enable second-highest.
	if failedIdx == -1 && targetIdx == -1 {
		if len(sgs) < 2 {
			return fmt.Errorf("cannot rollback cluster %s: fewer than 2 server groups exist", cluster)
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
	} else if failedIdx == -1 {
		for i := range sgs {
			if i != targetIdx {
				failedIdx = i
				break
			}
		}
	}

	if targetIdx == -1 {
		return fmt.Errorf("cannot rollback cluster %s: previous server group %q not found", cluster, targetName)
	}

	target := sgs[targetIdx]
	failedCap := 0
	var disabledName string
	if failedIdx >= 0 && failedIdx < len(sgs) {
		failed := sgs[failedIdx]
		failedCap = failed.Capacity.Desired
		disabledName = failed.Name
		if !failed.Disabled {
			failed.Disabled = true
			for i := range failed.Instances {
				failed.Instances[i].HealthState = "OutOfService"
			}
			failed.InstanceCounts = countInstances(failed.Instances)
			_ = s.serverGroups.PutNoHistory(sgKey(failed.Account, failed.Region, failed.Name), failed)
		}
	}

	// Restore capacity if the target group was scaled down (either to 0 or below original desired).
	if target.Capacity.Desired == 0 || (restoreCap > 0 && target.Capacity.Desired < restoreCap) {
		desired := restoreCap
		if desired <= 0 && target.Labels != nil {
			if orig, err := strconv.Atoi(target.Labels["gondolier.io/original-desired"]); err == nil && orig > 0 {
				desired = orig
			}
		}
		if desired <= 0 {
			desired = max(failedCap, 1)
		}
		target.Capacity.Desired = desired
		if target.Capacity.Max < desired {
			target.Capacity.Max = desired
		}
		target.Instances = makeInstances(target.Name, target.Region, desired, false)
	}

	target.Disabled = false
	for i := range target.Instances {
		target.Instances[i].HealthState = "Up"
	}
	target.InstanceCounts = countInstances(target.Instances)
	_ = s.serverGroups.PutNoHistory(sgKey(target.Account, target.Region, target.Name), target)

	s.appendHistory(task, "ROLLBACK", fmt.Sprintf("Rolled back %s -> restored %s and disabled %s", cluster, target.Name, disabledName))
	task.ResultObjects = append(task.ResultObjects, map[string]any{
		"restoredServerGroup": target.Name,
		"disabledServerGroup": disabledName,
		"serverGroup":         target,
	})
	return nil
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
