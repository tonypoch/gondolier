package exprlang

import "testing"

func TestExprEval(t *testing.T) {
	ctx := map[string]any{
		"parameters": map[string]any{
			"env":     "prod",
			"retries": "3",
			"tag":     "v1.2.3-rc1",
		},
		"stages": map[string]any{
			"Bake Image": map[string]any{
				"status": "SUCCEEDED",
				"outputs": map[string]any{
					"imageName": "myapp-ubuntu-abc123",
				},
			},
		},
	}

	s, err := EvalString("deploy-${ parameters.env }-${ #stage('Bake Image')['outputs']['imageName'] }", ctx)
	if err != nil {
		t.Fatalf("EvalString error: %v", err)
	}
	if s != "deploy-prod-myapp-ubuntu-abc123" {
		t.Fatalf("unexpected string: %q", s)
	}

	ok, err := EvalBool("${ parameters.env == 'prod' && #toInt(parameters.retries) >= 3 }", ctx)
	if err != nil || !ok {
		t.Fatalf("expected true, got %v (err=%v)", ok, err)
	}

	ok, err = EvalBool("${ parameters.env == 'staging' || !false }", ctx)
	if err != nil || !ok {
		t.Fatalf("expected true, got %v (err=%v)", ok, err)
	}

	fallback, err := EvalExpr("parameters.missing ?: 'default-val'", ctx)
	if err != nil || fallback != "default-val" {
		t.Fatalf("expected default-val, got %v (err=%v)", fallback, err)
	}

	alpha, err := EvalExpr("#alphanumerical(parameters.tag)", ctx)
	if err != nil || alpha != "v123rc1" {
		t.Fatalf("expected v123rc1, got %v (err=%v)", alpha, err)
	}
}
