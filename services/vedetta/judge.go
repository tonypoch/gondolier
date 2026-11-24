package vedetta

import (
	"fmt"
	"math"
	"sort"

	"gondolier/fondamenta/model"
)

// JudgeMetrics runs the Mann-Whitney U statistical judge.
func JudgeMetrics(cfg model.CanaryConfig, data map[string]model.MetricPairData, thresholds model.CanaryThresholds) model.CanaryResult {
	if thresholds.Pass <= 0 {
		thresholds.Pass = 75
	}
	if thresholds.Marginal <= 0 {
		thresholds.Marginal = 50
	}

	results := make([]model.CanaryMetricResult, 0, len(cfg.Metrics))
	groupMetrics := make(map[string][]model.CanaryMetricResult)
	criticalFailed := false
	criticalName := ""

	for _, mc := range cfg.Metrics {
		pair := data[mc.Name]
		direction := "either"
		critical := false
		effectSize := 1.10 // 10% minimum effect ratio to flag deviation
		alpha := 0.05

		if ac, ok := mc.AnalysisConfig["canary"].(map[string]any); ok {
			if d, ok := ac["direction"].(string); ok && d != "" {
				direction = d
			}
			if c, ok := ac["critical"].(bool); ok {
				critical = c
			}
			if es, ok := ac["effectSize"].(float64); ok && es > 1.0 {
				effectSize = es
			}
		}

		res := judgeSingleMetric(mc.Name, mc.Groups, pair.Control, pair.Experiment, direction, alpha, effectSize, critical)
		results = append(results, res)

		if critical && res.Classification != "Pass" && res.Classification != "Nodata" {
			criticalFailed = true
			criticalName = mc.Name
		}

		groups := mc.Groups
		if len(groups) == 0 {
			groups = []string{"default"}
		}
		for _, g := range groups {
			groupMetrics[g] = append(groupMetrics[g], res)
		}
	}

	// Score each group (percentage of passing metrics in the group).
	groupNames := make([]string, 0, len(groupMetrics))
	for g := range groupMetrics {
		groupNames = append(groupNames, g)
	}
	sort.Strings(groupNames)

	groupScores := make([]model.CanaryGroupScore, 0, len(groupNames))
	totalWeight := 0.0
	weightedScore := 0.0

	for _, g := range groupNames {
		ms := groupMetrics[g]
		valid := 0
		passed := 0
		for _, m := range ms {
			if m.Classification == "Nodata" {
				continue
			}
			valid++
			if m.Classification == "Pass" {
				passed++
			}
		}
		gScore := 100.0
		if valid > 0 {
			gScore = (float64(passed) / float64(valid)) * 100.0
		}
		gClass := "Pass"
		if gScore < thresholds.Pass {
			gClass = "Fail"
		}
		groupScores = append(groupScores, model.CanaryGroupScore{
			Name:           g,
			Score:          round2(gScore),
			Classification: gClass,
		})

		w := cfg.Classifier.GroupWeights[g]
		if w <= 0 {
			w = 100.0 / float64(max(len(groupNames), 1))
		}
		totalWeight += w
		weightedScore += gScore * w
	}

	overallScore := 100.0
	if totalWeight > 0 {
		overallScore = weightedScore / totalWeight
	}
	if criticalFailed {
		overallScore = 0
	}
	overallScore = round2(overallScore)

	classification := "Fail"
	reason := fmt.Sprintf("Score %.2f is below marginal threshold %.2f", overallScore, thresholds.Marginal)
	if criticalFailed {
		classification = "Fail"
		reason = fmt.Sprintf("Critical metric %q failed canary check", criticalName)
	} else if overallScore >= thresholds.Pass {
		classification = "Pass"
		reason = fmt.Sprintf("Score %.2f met pass threshold %.2f", overallScore, thresholds.Pass)
	} else if overallScore >= thresholds.Marginal {
		classification = "Marginal"
		reason = fmt.Sprintf("Score %.2f is between marginal (%.2f) and pass (%.2f)", overallScore, thresholds.Marginal, thresholds.Pass)
	}

	judgeName := cfg.Judge.Name
	if judgeName == "" {
		judgeName = "MannWhitneyJudge-v1.0"
	}

	return model.CanaryResult{
		JudgeResult: model.CanaryJudgeResult{
			JudgeName:   judgeName,
			Results:     results,
			GroupScores: groupScores,
			Score: model.CanaryOverallScore{
				Score:                overallScore,
				Classification:       classification,
				ClassificationReason: reason,
			},
		},
		Classification:       classification,
		ClassificationReason: reason,
	}
}

func judgeSingleMetric(name string, groups []string, ctrl, exp []float64, direction string, alpha, effectSize float64, critical bool) model.CanaryMetricResult {
	cClean := filterFinite(ctrl)
	eClean := filterFinite(exp)

	if len(cClean) < 2 || len(eClean) < 2 {
		return model.CanaryMetricResult{
			Name:                 name,
			Groups:               groups,
			Classification:       "Nodata",
			ClassificationReason: "Insufficient control or experiment data points",
			Critical:             critical,
		}
	}

	cMean := mean(cClean)
	eMean := mean(eClean)
	ratio := 1.0
	if cMean != 0 {
		ratio = eMean / cMean
	} else if eMean != 0 {
		ratio = math.Inf(1)
	}

	uStat, pVal := mannWhitneyU(cClean, eClean)

	classification := "Pass"
	reason := "Canary metric is statistically consistent with baseline"

	if pVal < alpha {
		isHigh := eMean > cMean && (cMean == 0 || ratio >= effectSize)
		isLow := eMean < cMean && (eMean == 0 || (1.0/math.Max(ratio, 1e-9)) >= effectSize)

		switch direction {
		case "increase":
			if isHigh {
				classification = "High"
				reason = fmt.Sprintf("Experiment mean %.4f significantly higher than control %.4f (p=%.4g, ratio=%.2f)", eMean, cMean, pVal, ratio)
			}
		case "decrease":
			if isLow {
				classification = "Low"
				reason = fmt.Sprintf("Experiment mean %.4f significantly lower than control %.4f (p=%.4g, ratio=%.2f)", eMean, cMean, pVal, ratio)
			}
		default: // "either"
			if isHigh {
				classification = "High"
				reason = fmt.Sprintf("Experiment mean %.4f significantly higher than control %.4f (p=%.4g, ratio=%.2f)", eMean, cMean, pVal, ratio)
			} else if isLow {
				classification = "Low"
				reason = fmt.Sprintf("Experiment mean %.4f significantly lower than control %.4f (p=%.4g, ratio=%.2f)", eMean, cMean, pVal, ratio)
			}
		}
	}

	return model.CanaryMetricResult{
		Name:                 name,
		Groups:               groups,
		Classification:       classification,
		ClassificationReason: reason,
		ControlMean:          round4(cMean),
		ExperimentMean:       round4(eMean),
		PValue:               round4(pVal),
		UStatistic:           round2(uStat),
		Ratio:                round4(math.Min(ratio, 9999.0)),
		Critical:             critical,
	}
}

// mannWhitneyU computes the two-sided Mann-Whitney U statistic and normal-approximation p-value with tie correction.
func mannWhitneyU(x, y []float64) (u float64, pValue float64) {
	n1 := float64(len(x))
	n2 := float64(len(y))

	type obs struct {
		val float64
		grp int // 0 = x, 1 = y
	}
	all := make([]obs, 0, len(x)+len(y))
	for _, v := range x {
		all = append(all, obs{val: v, grp: 0})
	}
	for _, v := range y {
		all = append(all, obs{val: v, grp: 1})
	}
	sort.Slice(all, func(i, j int) bool { return all[i].val < all[j].val })

	r1 := 0.0
	tieCorrection := 0.0
	for i := 0; i < len(all); {
		j := i + 1
		for j < len(all) && all[j].val == all[i].val {
			j++
		}
		// Average 1-based rank for tied values [i..j-1]
		avgRank := float64(i+1+j) / 2.0
		count := float64(j - i)
		if count > 1 {
			tieCorrection += count*count*count - count
		}
		for k := i; k < j; k++ {
			if all[k].grp == 0 {
				r1 += avgRank
			}
		}
		i = j
	}

	u1 := r1 - n1*(n1+1)/2.0
	u2 := n1*n2 - u1
	u = math.Min(u1, u2)

	n := n1 + n2
	mu := n1 * n2 / 2.0
	variance := (n1 * n2 / 12.0) * ((n + 1.0) - tieCorrection/(n*(n-1.0)))
	if variance <= 0 {
		return u, 1.0
	}
	// Continuity correction
	z := (math.Abs(u-mu) - 0.5) / math.Sqrt(variance)
	if z < 0 {
		z = 0
	}
	pValue = math.Erfc(z / math.Sqrt2)
	if pValue > 1.0 {
		pValue = 1.0
	}
	return u, pValue
}

func filterFinite(xs []float64) []float64 {
	out := make([]float64, 0, len(xs))
	for _, v := range xs {
		if !math.IsNaN(v) && !math.IsInf(v, 0) {
			out = append(out, v)
		}
	}
	return out
}

func mean(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	s := 0.0
	for _, v := range xs {
		s += v
	}
	return s / float64(len(xs))
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

func round4(v float64) float64 {
	return math.Round(v*10000) / 10000
}
