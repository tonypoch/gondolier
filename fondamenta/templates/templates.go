package templates

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"regexp"
	"slices"
	"strings"

	"gondolier/fondamenta/exprlang"
	"gondolier/fondamenta/model"
)

var tplExprRe = regexp.MustCompile(`\$\{([^}]+)\}`)

// Render expands a templatedPipeline against tpl, validates variables, applies stageOverrides,
// and resolves ${ templateVariables.* } expressions while leaving runtime expressions intact.
func Render(tpl model.PipelineTemplate, pipe model.Pipeline) (model.TemplatePlanResult, map[string]any) {
	var errs []string

	// 1. Resolve and validate template variables.
	resolvedVars := make(map[string]any, len(tpl.Variables)+len(pipe.Variables))
	for k, v := range pipe.Variables {
		resolvedVars[k] = v
	}
	for _, decl := range tpl.Variables {
		val, provided := resolvedVars[decl.Name]
		if !provided || val == nil {
			if decl.DefaultValue != nil {
				val = decl.DefaultValue
				resolvedVars[decl.Name] = val
			} else if decl.Required {
				errs = append(errs, fmt.Sprintf("missing required template variable %q", decl.Name))
				continue
			} else {
				continue
			}
		}
		if decl.Type != "" {
			if err := validateVarType(decl.Name, decl.Type, val); err != nil {
				errs = append(errs, err.Error())
			}
		}
	}

	// 2. Deep-copy base pipeline and template slices so we never mutate caller inputs.
	out := pipe
	stages := cloneSlice(tpl.Stages)
	if len(stages) == 0 && len(pipe.Stages) > 0 {
		stages = cloneSlice(pipe.Stages)
	}

	// 3. Apply stageOverrides in order.
	for i, ov := range pipe.StageOverrides {
		var err error
		stages, err = applyStageOverride(stages, ov)
		if err != nil {
			errs = append(errs, fmt.Sprintf("stageOverrides[%d] (%s refId=%q): %v", i, ov.Action, ov.RefID, err))
		}
	}

	// 4. Merge triggers, notifications, expectedArtifacts, parameterConfig.
	triggers := cloneSlice(tpl.Triggers)
	if len(pipe.Triggers) > 0 {
		triggers = append(triggers, cloneSlice(pipe.Triggers)...)
	}
	notifications := cloneSlice(tpl.Notifications)
	if len(pipe.Notifications) > 0 {
		notifications = append(notifications, cloneSlice(pipe.Notifications)...)
	}
	expectedArtifacts := cloneSlice(tpl.ExpectedArtifacts)
	if len(pipe.ExpectedArtifacts) > 0 {
		expectedArtifacts = append(expectedArtifacts, cloneSlice(pipe.ExpectedArtifacts)...)
	}
	paramCfg := cloneSlice(tpl.ParameterConfig)
	if len(pipe.ParameterConfig) > 0 {
		paramCfg = append(paramCfg, cloneSlice(pipe.ParameterConfig)...)
	}

	out.Stages = stages
	out.Triggers = triggers
	out.Notifications = notifications
	out.ExpectedArtifacts = expectedArtifacts
	out.ParameterConfig = paramCfg

	// 5. Evaluate ${ templateVariables.* } expressions across rendered stages, triggers, notifications, expectedArtifacts.
	ctx := map[string]any{"templateVariables": resolvedVars}
	for i := range out.Stages {
		out.Stages[i].Name = evalTemplateString(out.Stages[i].Name, ctx)
		if out.Stages[i].Config != nil {
			if ev, ok := evalTemplateAny(out.Stages[i].Config, ctx).(map[string]any); ok {
				out.Stages[i].Config = ev
			}
		}
		if out.Stages[i].Extra != nil {
			if ev, ok := evalTemplateAny(out.Stages[i].Extra, ctx).(map[string]any); ok {
				out.Stages[i].Extra = ev
			}
		}
		if out.Stages[i].StageEnabled != nil {
			out.Stages[i].StageEnabled = &model.StageEnabled{
				Type:       out.Stages[i].StageEnabled.Type,
				Expression: evalTemplateString(out.Stages[i].StageEnabled.Expression, ctx),
			}
		}
	}
	for i := range out.Triggers {
		out.Triggers[i].Branch = evalTemplateString(out.Triggers[i].Branch, ctx)
		out.Triggers[i].Project = evalTemplateString(out.Triggers[i].Project, ctx)
		out.Triggers[i].Slug = evalTemplateString(out.Triggers[i].Slug, ctx)
		out.Triggers[i].Repository = evalTemplateString(out.Triggers[i].Repository, ctx)
		out.Triggers[i].Tag = evalTemplateString(out.Triggers[i].Tag, ctx)
	}
	for i := range out.ExpectedArtifacts {
		out.ExpectedArtifacts[i].DisplayName = evalTemplateString(out.ExpectedArtifacts[i].DisplayName, ctx)
		out.ExpectedArtifacts[i].MatchArtifact.Name = evalTemplateString(out.ExpectedArtifacts[i].MatchArtifact.Name, ctx)
		out.ExpectedArtifacts[i].MatchArtifact.Reference = evalTemplateString(out.ExpectedArtifacts[i].MatchArtifact.Reference, ctx)
		out.ExpectedArtifacts[i].MatchArtifact.Version = evalTemplateString(out.ExpectedArtifacts[i].MatchArtifact.Version, ctx)
		if out.ExpectedArtifacts[i].DefaultArtifact != nil {
			da := *out.ExpectedArtifacts[i].DefaultArtifact
			da.Name = evalTemplateString(da.Name, ctx)
			da.Reference = evalTemplateString(da.Reference, ctx)
			da.Version = evalTemplateString(da.Version, ctx)
			out.ExpectedArtifacts[i].DefaultArtifact = &da
		}
	}
	for i := range out.Notifications {
		out.Notifications[i].Address = evalTemplateString(out.Notifications[i].Address, ctx)
	}

	return model.TemplatePlanResult{
		Pipeline:        out,
		Errors:          errs,
		Valid:           len(errs) == 0,
		TemplateVersion: tpl.Version,
	}, resolvedVars
}

func validateVarType(name, wantType string, val any) error {
	switch strings.ToLower(wantType) {
	case "string":
		if _, ok := val.(string); !ok {
			return fmt.Errorf("variable %q expected type string, got %T", name, val)
		}
	case "int", "integer":
		switch x := val.(type) {
		case int, int32, int64:
			return nil
		case float64:
			if x == math.Trunc(x) {
				return nil
			}
			return fmt.Errorf("variable %q expected type int, got float %v", name, x)
		default:
			return fmt.Errorf("variable %q expected type int, got %T", name, val)
		}
	case "bool", "boolean":
		if _, ok := val.(bool); !ok {
			return fmt.Errorf("variable %q expected type bool, got %T", name, val)
		}
	case "list", "array":
		rt := reflect.TypeOf(val)
		if rt == nil || rt.Kind() != reflect.Slice {
			return fmt.Errorf("variable %q expected type list, got %T", name, val)
		}
	case "object", "map":
		rt := reflect.TypeOf(val)
		if rt == nil || rt.Kind() != reflect.Map {
			return fmt.Errorf("variable %q expected type object, got %T", name, val)
		}
	default:
		return fmt.Errorf("variable %q has unsupported type %q", name, wantType)
	}
	return nil
}

func applyStageOverride(stages []model.StageConfig, ov model.StageOverride) ([]model.StageConfig, error) {
	idx := -1
	for i, st := range stages {
		if st.RefID == ov.RefID {
			idx = i
			break
		}
	}
	if idx == -1 {
		return stages, fmt.Errorf("target stage refId %q not found", ov.RefID)
	}

	switch strings.ToLower(ov.Action) {
	case "replace":
		if ov.Stage == nil {
			return stages, fmt.Errorf("replace requires stage definition")
		}
		repl := *ov.Stage
		if repl.RefID == "" {
			repl.RefID = ov.RefID
		}
		if repl.RequisiteStageRefIds == nil {
			repl.RequisiteStageRefIds = slices.Clone(stages[idx].RequisiteStageRefIds)
		}
		stages[idx] = repl
		return stages, nil

	case "remove":
		removed := stages[idx]
		out := append(stages[:idx], stages[idx+1:]...)
		// Rewire downstream stages that depended on the removed stage.
		for i := range out {
			if slices.Contains(out[i].RequisiteStageRefIds, removed.RefID) {
				var updated []string
				for _, r := range out[i].RequisiteStageRefIds {
					if r == removed.RefID {
						for _, up := range removed.RequisiteStageRefIds {
							if !slices.Contains(updated, up) {
								updated = append(updated, up)
							}
						}
					} else if !slices.Contains(updated, r) {
						updated = append(updated, r)
					}
				}
				out[i].RequisiteStageRefIds = updated
			}
		}
		return out, nil

	case "injectbefore", "inject_before", "before":
		if ov.Stage == nil {
			return stages, fmt.Errorf("injectBefore requires stage definition")
		}
		ins := *ov.Stage
		if ins.RefID == "" {
			ins.RefID = ov.RefID + "-before"
		}
		if len(ins.RequisiteStageRefIds) == 0 {
			ins.RequisiteStageRefIds = slices.Clone(stages[idx].RequisiteStageRefIds)
		}
		stages[idx].RequisiteStageRefIds = []string{ins.RefID}
		out := make([]model.StageConfig, 0, len(stages)+1)
		out = append(out, stages[:idx]...)
		out = append(out, ins)
		out = append(out, stages[idx:]...)
		return out, nil

	case "injectafter", "inject_after", "after":
		if ov.Stage == nil {
			return stages, fmt.Errorf("injectAfter requires stage definition")
		}
		ins := *ov.Stage
		if ins.RefID == "" {
			ins.RefID = ov.RefID + "-after"
		}
		if len(ins.RequisiteStageRefIds) == 0 {
			ins.RequisiteStageRefIds = []string{ov.RefID}
		}
		// Rewire stages that depended on target refId to depend on inserted stage.
		for i := range stages {
			if i == idx {
				continue
			}
			for j, r := range stages[i].RequisiteStageRefIds {
				if r == ov.RefID {
					stages[i].RequisiteStageRefIds[j] = ins.RefID
				}
			}
		}
		out := make([]model.StageConfig, 0, len(stages)+1)
		out = append(out, stages[:idx+1]...)
		out = append(out, ins)
		out = append(out, stages[idx+1:]...)
		return out, nil

	default:
		return stages, fmt.Errorf("unsupported stageOverride action %q (use replace, injectBefore, injectAfter, remove)", ov.Action)
	}
}

func evalTemplateAny(v any, ctx map[string]any) any {
	switch x := v.(type) {
	case string:
		trimmed := strings.TrimSpace(x)
		if strings.HasPrefix(trimmed, "${") && strings.HasSuffix(trimmed, "}") && strings.Count(trimmed, "${") == 1 {
			inner := strings.TrimSpace(trimmed[2 : len(trimmed)-1])
			if isPureTemplateVarExpr(inner) {
				if ev, err := exprlang.EvalExpr(inner, ctx); err == nil {
					return ev
				}
			}
			return x
		}
		return evalTemplateString(x, ctx)
	case map[string]any:
		res := make(map[string]any, len(x))
		for k, val := range x {
			res[k] = evalTemplateAny(val, ctx)
		}
		return res
	case []any:
		res := make([]any, len(x))
		for i, val := range x {
			res[i] = evalTemplateAny(val, ctx)
		}
		return res
	default:
		return v
	}
}

func evalTemplateString(s string, ctx map[string]any) string {
	if !strings.Contains(s, "templateVariables") {
		return s
	}
	return tplExprRe.ReplaceAllStringFunc(s, func(match string) string {
		inner := strings.TrimSpace(match[2 : len(match)-1])
		if !isPureTemplateVarExpr(inner) {
			return match
		}
		val, err := exprlang.EvalExpr(inner, ctx)
		if err != nil {
			return match
		}
		if val == nil {
			return ""
		}
		return fmt.Sprintf("%v", val)
	})
}

func isPureTemplateVarExpr(inner string) bool {
	if !strings.Contains(inner, "templateVariables") {
		return false
	}
	// If the expression also references runtime symbols, defer evaluation to Doge.
	for _, runtimeSym := range []string{"trigger.", "parameters.", "execution.", "#stage(", "#artifact("} {
		if strings.Contains(inner, runtimeSym) {
			return false
		}
	}
	return true
}

func cloneSlice[T any](in []T) []T {
	if len(in) == 0 {
		return nil
	}
	b, err := json.Marshal(in)
	if err != nil {
		return nil
	}
	var out []T
	if err := json.Unmarshal(b, &out); err != nil {
		return nil
	}
	return out
}
