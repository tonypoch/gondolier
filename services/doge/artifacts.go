package doge

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strings"

	"gondolier/fondamenta/model"
	"gondolier/fondamenta/templates"
)

func (s *Server) resolvePipelineTemplate(ctx context.Context, pipe model.Pipeline) (model.Pipeline, map[string]any, error) {
	if pipe.Type != "templatedPipeline" && pipe.Template == nil {
		return pipe, nil, nil
	}
	if pipe.Template == nil || strings.TrimSpace(pipe.Template.ID) == "" {
		return pipe, nil, fmt.Errorf("templatedPipeline requires template.id")
	}
	if s.archivio.BaseURL == "" {
		return pipe, nil, fmt.Errorf("archivio URL not configured for pipeline template lookup")
	}

	path := "/pipelineTemplates/" + url.PathEscape(pipe.Template.ID)
	if v := strings.TrimSpace(pipe.Template.Version); v != "" && v != "latest" {
		path += "/" + url.PathEscape(v)
	}
	var tpl model.PipelineTemplate
	if err := s.archivio.DoJSON(ctx, http.MethodGet, path, nil, &tpl); err != nil {
		return pipe, nil, fmt.Errorf("failed to fetch pipeline template %s@%s: %w", pipe.Template.ID, pipe.Template.Version, err)
	}

	plan, resolvedVars := templates.Render(tpl, pipe)
	if !plan.Valid {
		return pipe, nil, fmt.Errorf("pipeline template %s@%s validation failed: %s", tpl.ID, tpl.Version, strings.Join(plan.Errors, "; "))
	}
	return plan.Pipeline, resolvedVars, nil
}

func (s *Server) bindExpectedArtifacts(pipe model.Pipeline, trig *model.Trigger) (map[string]model.Artifact, map[string]any, error) {
	if len(pipe.ExpectedArtifacts) == 0 {
		return nil, nil, nil
	}

	resolvedByID := make(map[string]model.Artifact, len(pipe.ExpectedArtifacts))
	lookupMap := make(map[string]any, len(pipe.ExpectedArtifacts)*2)

	for _, ea := range pipe.ExpectedArtifacts {
		var bound *model.Artifact

		// 1. Match against incoming trigger artifacts.
		for i := range trig.Artifacts {
			if artifactMatches(ea.MatchArtifact, trig.Artifacts[i]) {
				a := trig.Artifacts[i]
				bound = &a
				break
			}
		}

		// 2. Fallback to prior execution of the same pipeline.
		if bound == nil && ea.UsePriorArtifact {
			if prior, ok := s.findPriorExpectedArtifact(pipe, ea); ok {
				bound = &prior
			}
		}

		// 3. Fallback to default artifact.
		if bound == nil && ea.UseDefaultArtifact && ea.DefaultArtifact != nil {
			a := *ea.DefaultArtifact
			bound = &a
		}

		// 4. Fail if required and still unresolved.
		if bound == nil {
			if ea.Required {
				label := ea.DisplayName
				if label == "" {
					label = ea.ID
				}
				return nil, nil, fmt.Errorf("required expected artifact %q (id=%q, type=%q, name=%q) could not be resolved",
					label, ea.ID, ea.MatchArtifact.Type, ea.MatchArtifact.Name)
			}
			continue
		}

		if ea.ID != "" {
			resolvedByID[ea.ID] = *bound
			lookupMap[ea.ID] = artifactToMap(*bound)
		}
		if ea.DisplayName != "" {
			lookupMap[ea.DisplayName] = artifactToMap(*bound)
		}
		if bound.Name != "" {
			if _, exists := lookupMap[bound.Name]; !exists {
				lookupMap[bound.Name] = artifactToMap(*bound)
			}
		}

		// Ensure bound artifact is also present in trigger.artifacts.
		if !containsArtifact(trig.Artifacts, *bound) {
			trig.Artifacts = append(trig.Artifacts, *bound)
		}
	}

	return resolvedByID, lookupMap, nil
}

func (s *Server) findPriorExpectedArtifact(pipe model.Pipeline, ea model.ExpectedArtifact) (model.Artifact, bool) {
	all := s.executions.List()
	var candidates []model.Execution
	for _, ex := range all {
		if ex.Type != "PIPELINE" {
			continue
		}
		if pipe.ID != "" && ex.PipelineConfigID == pipe.ID {
			candidates = append(candidates, ex)
		} else if strings.EqualFold(ex.Application, pipe.Application) && ex.Name == pipe.Name {
			candidates = append(candidates, ex)
		}
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].BuildTime > candidates[j].BuildTime })

	for _, ex := range candidates {
		if ea.ID != "" && ex.ResolvedExpectedArtifacts != nil {
			if a, ok := ex.ResolvedExpectedArtifacts[ea.ID]; ok {
				return a, true
			}
		}
		for _, a := range ex.Trigger.Artifacts {
			if artifactMatches(ea.MatchArtifact, a) {
				return a, true
			}
		}
	}
	return model.Artifact{}, false
}

func artifactMatches(match model.Artifact, candidate model.Artifact) bool {
	if match.Type != "" && !strings.EqualFold(match.Type, candidate.Type) {
		return false
	}
	if match.Name != "" && !matchFieldRegex(match.Name, candidate.Name) {
		return false
	}
	if match.Reference != "" && !matchFieldRegex(match.Reference, candidate.Reference) {
		return false
	}
	if match.Version != "" && !matchFieldRegex(match.Version, candidate.Version) {
		return false
	}
	return true
}

func matchFieldRegex(pattern, value string) bool {
	if pattern == value {
		return true
	}
	pat := pattern
	if !strings.HasPrefix(pat, "^") {
		pat = "^" + pat
	}
	if !strings.HasSuffix(pat, "$") {
		pat = pat + "$"
	}
	re, err := regexp.Compile(pat)
	if err != nil {
		return false
	}
	return re.MatchString(value)
}

func containsArtifact(list []model.Artifact, target model.Artifact) bool {
	for _, a := range list {
		if strings.EqualFold(a.Type, target.Type) && a.Name == target.Name && a.Reference == target.Reference {
			return true
		}
	}
	return false
}

func artifactToMap(a model.Artifact) map[string]any {
	return map[string]any{
		"type":            a.Type,
		"name":            a.Name,
		"version":         a.Version,
		"reference":       a.Reference,
		"location":        a.Location,
		"artifactAccount": a.ArtifactAccount,
		"metadata":        a.Metadata,
	}
}

func collectStageExpectedArtifacts(exec model.Execution, cfg map[string]any) []model.Artifact {
	if len(exec.ResolvedExpectedArtifacts) == 0 {
		return nil
	}
	var ids []string
	if id := strVal(cfg, "expectedArtifactId", ""); id != "" {
		ids = append(ids, id)
	}
	if rawList, ok := cfg["requiredArtifactIds"].([]any); ok {
		for _, item := range rawList {
			if s, ok := item.(string); ok && s != "" {
				ids = append(ids, s)
			}
		}
	}
	if rawList, ok := cfg["expectedArtifactIds"].([]any); ok {
		for _, item := range rawList {
			if s, ok := item.(string); ok && s != "" {
				ids = append(ids, s)
			}
		}
	}
	if rawInputs, ok := cfg["inputArtifacts"].([]any); ok {
		for _, item := range rawInputs {
			if m, ok := item.(map[string]any); ok {
				if id := strVal(m, "id", strVal(m, "expectedArtifactId", "")); id != "" {
					ids = append(ids, id)
				}
			}
		}
	}

	var out []model.Artifact
	seen := map[string]bool{}
	for _, id := range ids {
		if seen[id] {
			continue
		}
		if a, ok := exec.ResolvedExpectedArtifacts[id]; ok {
			out = append(out, a)
			seen[id] = true
		}
	}
	return out
}

func applyDeployManifestArtifacts(exec model.Execution, cfg map[string]any) map[string]any {
	arts := collectStageExpectedArtifacts(exec, cfg)
	if len(arts) == 0 {
		return cfg
	}

	// Deep copy cfg via JSON so we safely mutate nested manifest maps.
	b, err := json.Marshal(cfg)
	if err != nil {
		return cfg
	}
	var cloned map[string]any
	if err := json.Unmarshal(b, &cloned); err != nil {
		return cfg
	}

	for _, art := range arts {
		if strings.EqualFold(art.Type, "docker/image") || strings.Contains(art.Reference, ":") {
			substituteManifestImages(cloned, art)
		} else if strings.EqualFold(art.Type, "embedded/base64") {
			if _, hasManifests := cloned["manifests"]; !hasManifests {
				cloned["manifestArtifact"] = artifactToMap(art)
			}
		}
	}
	return cloned
}

func substituteManifestImages(cfg map[string]any, art model.Artifact) {
	if art.Reference == "" {
		return
	}
	replacedAny := false
	targetBase := imageBaseName(art.Name)
	if targetBase == "" {
		targetBase = imageBaseName(art.Reference)
	}

	if manifests, ok := cfg["manifests"].([]any); ok {
		for _, rawM := range manifests {
			m, ok := rawM.(map[string]any)
			if !ok {
				continue
			}
			spec, _ := m["spec"].(map[string]any)
			tmpl, _ := spec["template"].(map[string]any)
			pspec, _ := tmpl["spec"].(map[string]any)
			if pspec == nil {
				continue
			}
			for _, field := range []string{"containers", "initContainers"} {
				cs, _ := pspec[field].([]any)
				for _, rawC := range cs {
					cm, ok := rawC.(map[string]any)
					if !ok {
						continue
					}
					img, _ := cm["image"].(string)
					if img == "" || imageBaseName(img) == targetBase {
						cm["image"] = art.Reference
						replacedAny = true
					}
				}
			}
		}
		// If expectedArtifactId was explicitly set and no container matched by name, substitute the first container image.
		if !replacedAny && strVal(cfg, "expectedArtifactId", "") != "" {
			for _, rawM := range manifests {
				m, _ := rawM.(map[string]any)
				spec, _ := m["spec"].(map[string]any)
				tmpl, _ := spec["template"].(map[string]any)
				pspec, _ := tmpl["spec"].(map[string]any)
				if cs, ok := pspec["containers"].([]any); ok && len(cs) > 0 {
					if cm, ok := cs[0].(map[string]any); ok {
						cm["image"] = art.Reference
						replacedAny = true
						break
					}
				}
			}
		}
	}

	if strVal(cfg, "image", "") == "" {
		cfg["image"] = art.Reference
	}
}

func imageBaseName(ref string) string {
	ref = strings.TrimSpace(ref)
	if idx := strings.Index(ref, "@"); idx >= 0 {
		ref = ref[:idx]
	}
	// Strip tag colon only if it appears after the last '/'.
	lastSlash := strings.LastIndex(ref, "/")
	if colon := strings.LastIndex(ref, ":"); colon > lastSlash {
		ref = ref[:colon]
	}
	return ref
}

func resolveBakeManifestArtifacts(exec model.Execution, cfg map[string]any, req *model.ManifestBakeRequest) {
	arts := collectStageExpectedArtifacts(exec, cfg)
	if len(arts) == 0 {
		return
	}
	req.InputArtifacts = append(req.InputArtifacts, arts...)
	for _, a := range arts {
		if strings.EqualFold(a.Type, "docker/image") && a.Reference != "" {
			if req.Overrides == nil {
				req.Overrides = map[string]any{}
			}
			if _, exists := req.Overrides["image"]; !exists {
				req.Overrides["image"] = a.Reference
			}
		}
	}
}
