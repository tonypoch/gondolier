package templates

import (
	"testing"

	"gondolier/fondamenta/model"
)

func TestRenderVariablesValidationAndExpressions(t *testing.T) {
	tpl := model.PipelineTemplate{
		ID:      "web-deploy",
		Version: "v2",
		Variables: []model.TemplateVariable{
			{Name: "env", Type: "string", Required: true},
			{Name: "replicas", Type: "int", DefaultValue: 3},
			{Name: "canary", Type: "bool", DefaultValue: false},
			{Name: "regions", Type: "list", DefaultValue: []any{"us-east-1"}},
			{Name: "labels", Type: "object", DefaultValue: map[string]any{"tier": "web"}},
		},
		Stages: []model.StageConfig{
			{
				RefID: "1",
				Type:  "deployManifest",
				Name:  "Deploy ${ templateVariables.env }",
				Config: map[string]any{
					"namespace": "${ templateVariables.env }",
					"replicas":  "${ templateVariables.replicas }",
					"commit":    "${ trigger.hash }",
					"image":     "${ #artifact('docker-image').reference }",
				},
			},
		},
	}

	// Missing required var + wrong type -> invalid with errors
	badPipe := model.Pipeline{
		Name:        "Bad",
		Application: "web",
		Type:        "templatedPipeline",
		Variables:   map[string]any{"replicas": "not-an-int", "canary": "yes"},
	}
	res, _ := Render(tpl, badPipe)
	if res.Valid || len(res.Errors) < 3 {
		t.Fatalf("expected validation errors for missing env and bad types, got valid=%v errs=%v", res.Valid, res.Errors)
	}

	// Valid vars -> templateVariables resolved, runtime expressions preserved
	goodPipe := model.Pipeline{
		Name:        "Good",
		Application: "web",
		Type:        "templatedPipeline",
		Variables:   map[string]any{"env": "staging", "replicas": float64(4), "canary": true},
	}
	res2, vars := Render(tpl, goodPipe)
	if !res2.Valid {
		t.Fatalf("expected valid render, got errors: %v", res2.Errors)
	}
	if vars["env"] != "staging" {
		t.Fatalf("expected resolved env=staging, got %v", vars["env"])
	}
	st := res2.Pipeline.Stages[0]
	if st.Name != "Deploy staging" {
		t.Fatalf("expected stage name 'Deploy staging', got %q", st.Name)
	}
	if st.Config["namespace"] != "staging" {
		t.Fatalf("expected namespace=staging, got %v", st.Config["namespace"])
	}
	if st.Config["commit"] != "${ trigger.hash }" {
		t.Fatalf("expected runtime expression preserved, got %v", st.Config["commit"])
	}
	if st.Config["image"] != "${ #artifact('docker-image').reference }" {
		t.Fatalf("expected artifact expression preserved, got %v", st.Config["image"])
	}
}

func TestStageOverridesReplaceInjectRemove(t *testing.T) {
	tpl := model.PipelineTemplate{
		ID:      "base",
		Version: "v1",
		Stages: []model.StageConfig{
			{RefID: "bake", Type: "bake", Name: "Bake"},
			{RefID: "approve", RequisiteStageRefIds: []string{"bake"}, Type: "manualJudgment", Name: "Approve"},
			{RefID: "deploy", RequisiteStageRefIds: []string{"approve"}, Type: "deploy", Name: "Deploy"},
		},
	}

	pipe := model.Pipeline{
		Name:        "Custom",
		Application: "app",
		Type:        "templatedPipeline",
		StageOverrides: []model.StageOverride{
			{
				RefID:  "approve",
				Action: "remove",
			},
			{
				RefID:  "deploy",
				Action: "injectBefore",
				Stage:  &model.StageConfig{RefID: "precheck", Type: "wait", Name: "Precheck"},
			},
			{
				RefID:  "deploy",
				Action: "injectAfter",
				Stage:  &model.StageConfig{RefID: "smoke", Type: "wait", Name: "Smoke Test"},
			},
			{
				RefID:  "bake",
				Action: "replace",
				Stage:  &model.StageConfig{RefID: "bake", Type: "bakeManifest", Name: "Bake Manifest"},
			},
		},
	}

	res, _ := Render(tpl, pipe)
	if !res.Valid {
		t.Fatalf("expected valid overrides, got errors: %v", res.Errors)
	}
	if len(res.Pipeline.Stages) != 4 {
		t.Fatalf("expected 4 stages after overrides, got %d: %+v", len(res.Pipeline.Stages), res.Pipeline.Stages)
	}
	// Expected order: bake (replaced), precheck (depends on bake), deploy (depends on precheck), smoke (depends on deploy)
	if res.Pipeline.Stages[0].Type != "bakeManifest" {
		t.Fatalf("expected bake replaced with bakeManifest, got %s", res.Pipeline.Stages[0].Type)
	}
	if res.Pipeline.Stages[1].RefID != "precheck" || len(res.Pipeline.Stages[1].RequisiteStageRefIds) != 1 || res.Pipeline.Stages[1].RequisiteStageRefIds[0] != "bake" {
		t.Fatalf("unexpected precheck deps: %+v", res.Pipeline.Stages[1])
	}
	if res.Pipeline.Stages[2].RefID != "deploy" || len(res.Pipeline.Stages[2].RequisiteStageRefIds) != 1 || res.Pipeline.Stages[2].RequisiteStageRefIds[0] != "precheck" {
		t.Fatalf("unexpected deploy deps: %+v", res.Pipeline.Stages[2])
	}
	if res.Pipeline.Stages[3].RefID != "smoke" || len(res.Pipeline.Stages[3].RequisiteStageRefIds) != 1 || res.Pipeline.Stages[3].RequisiteStageRefIds[0] != "deploy" {
		t.Fatalf("unexpected smoke deps: %+v", res.Pipeline.Stages[3])
	}
}
