package exprlang

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

var exprRe = regexp.MustCompile(`\$\{([^}]+)\}`)
var stageCallRe = regexp.MustCompile(`^#stage\(['"]([^'"]+)['"]\)(.*)$`)
var artifactCallRe = regexp.MustCompile(`^#artifact\(['"]([^'"]+)['"]\)(.*)$`)
var funcCallRe = regexp.MustCompile(`^#(toInt|toFloat|toString|toUpperCase|toLowerCase|alphanumerical)\((.+)\)$`)

// EvalString evaluates all ${ ... } pipeline expressions in input against ctx.
func EvalString(input string, ctx map[string]any) (string, error) {
	if !strings.Contains(input, "${") {
		return input, nil
	}
	var evalErr error
	out := exprRe.ReplaceAllStringFunc(input, func(match string) string {
		inner := strings.TrimSpace(match[2 : len(match)-1])
		val, err := EvalExpr(inner, ctx)
		if err != nil {
			evalErr = err
			return match
		}
		return formatVal(val)
	})
	return out, evalErr
}

const maxEvalDepth = 32

// EvalAny recursively evaluates pipeline expressions inside strings, slices, and maps.
func EvalAny(v any, ctx map[string]any) (any, error) {
	return evalAnyDepth(v, ctx, 0)
}

func evalAnyDepth(v any, ctx map[string]any, depth int) (any, error) {
	if depth > maxEvalDepth {
		return nil, fmt.Errorf("expression evaluation depth limit (%d) exceeded", maxEvalDepth)
	}
	switch x := v.(type) {
	case string:
		trimmed := strings.TrimSpace(x)
		if strings.HasPrefix(trimmed, "${") && strings.HasSuffix(trimmed, "}") && strings.Count(trimmed, "${") == 1 {
			inner := strings.TrimSpace(trimmed[2 : len(trimmed)-1])
			return EvalExpr(inner, ctx)
		}
		return EvalString(x, ctx)
	case map[string]any:
		res := make(map[string]any, len(x))
		for k, val := range x {
			ev, err := evalAnyDepth(val, ctx, depth+1)
			if err != nil {
				return nil, err
			}
			res[k] = ev
		}
		return res, nil
	case []any:
		res := make([]any, len(x))
		for i, val := range x {
			ev, err := evalAnyDepth(val, ctx, depth+1)
			if err != nil {
				return nil, err
			}
			res[i] = ev
		}
		return res, nil
	default:
		return v, nil
	}
}

// EvalBool evaluates a pipeline expression (optionally wrapped in ${ ... }) as a boolean.
func EvalBool(expr string, ctx map[string]any) (bool, error) {
	s := strings.TrimSpace(expr)
	if strings.HasPrefix(s, "${") && strings.HasSuffix(s, "}") {
		s = strings.TrimSpace(s[2 : len(s)-1])
	}
	v, err := EvalExpr(s, ctx)
	if err != nil {
		return false, err
	}
	return toBool(v), nil
}

// EvalExpr evaluates a single pipeline expression (without outer ${ }).
func EvalExpr(expr string, ctx map[string]any) (any, error) {
	expr = strings.TrimSpace(expr)
	if expr == "" {
		return "", nil
	}

	// Logical OR
	if parts := splitTopLevel(expr, "||"); len(parts) > 1 {
		for _, p := range parts {
			v, err := EvalExpr(p, ctx)
			if err != nil {
				return nil, err
			}
			if toBool(v) {
				return true, nil
			}
		}
		return false, nil
	}

	// Logical AND
	if parts := splitTopLevel(expr, "&&"); len(parts) > 1 {
		for _, p := range parts {
			v, err := EvalExpr(p, ctx)
			if err != nil {
				return nil, err
			}
			if !toBool(v) {
				return false, nil
			}
		}
		return true, nil
	}

	// Unary NOT
	if strings.HasPrefix(expr, "!") && !strings.HasPrefix(expr, "!=") {
		v, err := EvalExpr(expr[1:], ctx)
		if err != nil {
			return nil, err
		}
		return !toBool(v), nil
	}

	// Elvis / default operator ?:
	if parts := splitTopLevel(expr, "?:"); len(parts) == 2 {
		v, err := EvalExpr(parts[0], ctx)
		if err == nil && v != nil && formatVal(v) != "" {
			return v, nil
		}
		return EvalExpr(parts[1], ctx)
	}

	// Comparison operators
	for _, op := range []string{"==", "!=", ">=", "<=", ">", "<"} {
		if parts := splitTopLevel(expr, op); len(parts) == 2 {
			lv, err := EvalExpr(parts[0], ctx)
			if err != nil {
				return nil, err
			}
			rv, err := EvalExpr(parts[1], ctx)
			if err != nil {
				return nil, err
			}
			return compare(lv, rv, op), nil
		}
	}

	// String / numeric literals
	if (strings.HasPrefix(expr, "'") && strings.HasSuffix(expr, "'")) ||
		(strings.HasPrefix(expr, "\"") && strings.HasSuffix(expr, "\"")) {
		return expr[1 : len(expr)-1], nil
	}
	if expr == "true" {
		return true, nil
	}
	if expr == "false" {
		return false, nil
	}
	if expr == "null" || expr == "nil" {
		return nil, nil
	}
	if n, err := strconv.ParseInt(expr, 10, 64); err == nil {
		return n, nil
	}
	if f, err := strconv.ParseFloat(expr, 64); err == nil {
		return f, nil
	}

	// #stage('StageName')['field']['nested'] or #stage('StageName').status
	if m := stageCallRe.FindStringSubmatch(expr); m != nil {
		stageName := m[1]
		stages, _ := ctx["stages"].(map[string]any)
		st, ok := stages[stageName]
		if !ok {
			return nil, fmt.Errorf("stage %q not found", stageName)
		}
		if rest := strings.TrimSpace(m[2]); rest != "" {
			return resolvePath(st, rest)
		}
		return st, nil
	}

	// #artifact('idOrName').reference or #artifact('idOrName')['version']
	if m := artifactCallRe.FindStringSubmatch(expr); m != nil {
		key := m[1]
		var found any
		if eaMap, ok := ctx["expectedArtifacts"].(map[string]any); ok {
			if a, exists := eaMap[key]; exists {
				found = a
			}
		}
		if found == nil {
			if trig, ok := ctx["trigger"].(map[string]any); ok {
				if arts, ok := trig["artifacts"].([]any); ok {
					for _, raw := range arts {
						am, ok := raw.(map[string]any)
						if !ok {
							continue
						}
						if fmt.Sprintf("%v", am["name"]) == key || fmt.Sprintf("%v", am["type"]) == key {
							found = am
							break
						}
					}
				}
			}
		}
		if found == nil {
			return nil, fmt.Errorf("artifact %q not found", key)
		}
		if rest := strings.TrimSpace(m[2]); rest != "" {
			return resolvePath(found, rest)
		}
		return found, nil
	}

	// Built-in expression helper functions
	if m := funcCallRe.FindStringSubmatch(expr); m != nil {
		fn, argExpr := m[1], m[2]
		val, err := EvalExpr(argExpr, ctx)
		if err != nil {
			return nil, err
		}
		s := formatVal(val)
		switch fn {
		case "toInt":
			n, err := strconv.ParseInt(s, 10, 64)
			if err != nil {
				f, ferr := strconv.ParseFloat(s, 64)
				if ferr != nil {
					return nil, err
				}
				return int64(f), nil
			}
			return n, nil
		case "toFloat":
			return strconv.ParseFloat(s, 64)
		case "toString":
			return s, nil
		case "toUpperCase":
			return strings.ToUpper(s), nil
		case "toLowerCase":
			return strings.ToLower(s), nil
		case "alphanumerical":
			var b strings.Builder
			for _, r := range s {
				if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
					b.WriteRune(r)
				}
			}
			return b.String(), nil
		}
	}

	// Dot/bracket path traversal into ctx
	return resolvePath(ctx, expr)
}

func resolvePath(root any, path string) (any, error) {
	// Normalize bracket access like parameters['env'] or deployedServerGroups[0] to dot segments.
	norm := strings.ReplaceAll(path, "['", ".")
	norm = strings.ReplaceAll(norm, "']", "")
	norm = strings.ReplaceAll(norm, `["`, ".")
	norm = strings.ReplaceAll(norm, `"]`, "")
	norm = strings.ReplaceAll(norm, "[", ".")
	norm = strings.ReplaceAll(norm, "]", "")
	norm = strings.TrimPrefix(norm, ".")

	parts := strings.Split(norm, ".")
	cur := root
	for _, part := range parts {
		if part == "" {
			continue
		}
		if cur == nil {
			return nil, fmt.Errorf("cannot access %q on nil", part)
		}
		switch m := cur.(type) {
		case map[string]any:
			v, ok := m[part]
			if !ok {
				return nil, fmt.Errorf("key %q not found in path %q", part, path)
			}
			cur = v
		case map[string]string:
			v, ok := m[part]
			if !ok {
				return nil, fmt.Errorf("key %q not found in path %q", part, path)
			}
			cur = v
		case []any:
			idx, err := strconv.Atoi(part)
			if err != nil || idx < 0 || idx >= len(m) {
				return nil, fmt.Errorf("index %q out of range in path %q", part, path)
			}
			cur = m[idx]
		case []map[string]any:
			idx, err := strconv.Atoi(part)
			if err != nil || idx < 0 || idx >= len(m) {
				return nil, fmt.Errorf("index %q out of range in path %q", part, path)
			}
			cur = m[idx]
		case []string:
			idx, err := strconv.Atoi(part)
			if err != nil || idx < 0 || idx >= len(m) {
				return nil, fmt.Errorf("index %q out of range in path %q", part, path)
			}
			cur = m[idx]
		default:
			return nil, fmt.Errorf("cannot traverse %q on %T", part, cur)
		}
	}
	return cur, nil
}

func splitTopLevel(s, sep string) []string {
	var parts []string
	depth := 0
	inSingle, inDouble := false, false
	last := 0
	for i := 0; i <= len(s)-len(sep); i++ {
		c := s[i]
		if c == '\'' && !inDouble {
			inSingle = !inSingle
		} else if c == '"' && !inSingle {
			inDouble = !inDouble
		} else if !inSingle && !inDouble {
			if c == '(' || c == '[' {
				depth++
			} else if c == ')' || c == ']' {
				depth--
			} else if depth == 0 && s[i:i+len(sep)] == sep {
				parts = append(parts, strings.TrimSpace(s[last:i]))
				last = i + len(sep)
				i += len(sep) - 1
			}
		}
	}
	parts = append(parts, strings.TrimSpace(s[last:]))
	return parts
}

func compare(lv, rv any, op string) bool {
	lf, lok := toFloat(lv)
	rf, rok := toFloat(rv)
	if lok && rok {
		switch op {
		case "==":
			return lf == rf
		case "!=":
			return lf != rf
		case ">":
			return lf > rf
		case "<":
			return lf < rf
		case ">=":
			return lf >= rf
		case "<=":
			return lf <= rf
		}
	}
	ls, rs := formatVal(lv), formatVal(rv)
	switch op {
	case "==":
		return ls == rs
	case "!=":
		return ls != rs
	case ">":
		return ls > rs
	case "<":
		return ls < rs
	case ">=":
		return ls >= rs
	case "<=":
		return ls <= rs
	}
	return false
}

func toFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case float64:
		return x, true
	case float32:
		return float64(x), true
	case string:
		f, err := strconv.ParseFloat(x, 64)
		return f, err == nil
	default:
		return 0, false
	}
}

func toBool(v any) bool {
	switch x := v.(type) {
	case bool:
		return x
	case string:
		return x != "" && strings.ToLower(x) != "false" && x != "0"
	case int:
		return x != 0
	case int64:
		return x != 0
	case float64:
		return x != 0
	case nil:
		return false
	default:
		return true
	}
}

func formatVal(v any) string {
	if v == nil {
		return ""
	}
	switch x := v.(type) {
	case string:
		return x
	default:
		return fmt.Sprintf("%v", x)
	}
}
