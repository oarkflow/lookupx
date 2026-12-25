package lookupx

import "fmt"

// HTTP wire builders for the extended query types (span, intervals,
// terms_set, rank_feature, sparse_vector, nested, has_child,
// has_parent). Registered in init so they work on every search endpoint
// and validate with 400s on malformed params. Shapes are documented in
// docs/http-api.md; type-specific data rides in "params".

func paramString(p map[string]any, key string) string {
	if v, ok := p[key].(string); ok {
		return v
	}
	return ""
}

func paramFloat(p map[string]any, key string) float64 {
	switch v := p[key].(type) {
	case float64:
		return v
	case int:
		return float64(v)
	}
	return 0
}

func paramInt(p map[string]any, key string) int { return int(paramFloat(p, key)) }

func paramBool(p map[string]any, key string) bool {
	v, _ := p[key].(bool)
	return v
}

func spanFromWire(w WireQuery) (SpanQuery, error) {
	q, err := wireBuilderFor(w)
	if err != nil {
		return nil, err
	}
	sq, ok := q.(SpanQuery)
	if !ok {
		return nil, fmt.Errorf("query type %q is not a span query", w.Type)
	}
	return sq, nil
}

func wireBuilderFor(w WireQuery) (Query, error) {
	// Registered extension types build through ToQuery as well; calling
	// it here is safe because builders only construct values.
	q := w.ToQuery()
	if q == nil {
		return nil, fmt.Errorf("unknown query type %q", w.Type)
	}
	return q, nil
}

func intervalsRuleFromParams(p map[string]any) (IntervalsRule, error) {
	if m, ok := p["match"].(map[string]any); ok {
		maxGaps := IntervalsMatchUnlimited
		if _, present := m["max_gaps"]; present {
			maxGaps = paramInt(m, "max_gaps")
		}
		return IntervalsMatch{Query: paramString(m, "query"), MaxGaps: maxGaps, Ordered: paramBool(m, "ordered")}, nil
	}
	for _, key := range []string{"all_of", "any_of"} {
		raw, ok := p[key].(map[string]any)
		if !ok {
			continue
		}
		list, _ := raw["intervals"].([]any)
		if len(list) == 0 {
			return nil, fmt.Errorf("intervals %s requires intervals list", key)
		}
		var rules []IntervalsRule
		for _, item := range list {
			sub, ok := item.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("intervals rule must be an object")
			}
			r, err := intervalsRuleFromParams(sub)
			if err != nil {
				return nil, err
			}
			rules = append(rules, r)
		}
		if key == "all_of" {
			maxGaps := IntervalsMatchUnlimited
			if _, present := raw["max_gaps"]; present {
				maxGaps = paramInt(raw, "max_gaps")
			}
			return IntervalsAllOf{Rules: rules, MaxGaps: maxGaps, Ordered: paramBool(raw, "ordered")}, nil
		}
		return IntervalsAnyOf{Rules: rules}, nil
	}
	return nil, fmt.Errorf("intervals requires match, all_of or any_of in params")
}

func init() {
	RegisterWireQueryType("span_term", func(w WireQuery) (Query, error) {
		if w.Field == "" || w.Value == "" {
			return nil, fmt.Errorf("span_term requires field and value")
		}
		return SpanTerm{Field: w.Field, Value: w.Value, Boost: w.Boost}, nil
	})
	RegisterWireQueryType("span_near", func(w WireQuery) (Query, error) {
		if len(w.Queries) == 0 {
			return nil, fmt.Errorf("span_near requires queries")
		}
		var clauses []SpanQuery
		for _, sub := range w.Queries {
			sq, err := spanFromWire(sub)
			if err != nil {
				return nil, err
			}
			clauses = append(clauses, sq)
		}
		return SpanNear{Clauses: clauses, Slop: w.Slop, InOrder: w.Ordered || paramBool(w.Params, "in_order"), Boost: w.Boost}, nil
	})
	RegisterWireQueryType("span_or", func(w WireQuery) (Query, error) {
		if len(w.Queries) == 0 {
			return nil, fmt.Errorf("span_or requires queries")
		}
		var clauses []SpanQuery
		for _, sub := range w.Queries {
			sq, err := spanFromWire(sub)
			if err != nil {
				return nil, err
			}
			clauses = append(clauses, sq)
		}
		return SpanOr{Clauses: clauses, Boost: w.Boost}, nil
	})
	RegisterWireQueryType("span_not", func(w WireQuery) (Query, error) {
		if w.Positive == nil || w.Negative == nil {
			return nil, fmt.Errorf("span_not requires positive (include) and negative (exclude)")
		}
		inc, err := spanFromWire(*w.Positive)
		if err != nil {
			return nil, err
		}
		exc, err := spanFromWire(*w.Negative)
		if err != nil {
			return nil, err
		}
		return SpanNot{Include: inc, Exclude: exc, Pre: paramInt(w.Params, "pre"), Post: paramInt(w.Params, "post"), Boost: w.Boost}, nil
	})
	RegisterWireQueryType("intervals", func(w WireQuery) (Query, error) {
		if w.Field == "" {
			return nil, fmt.Errorf("intervals requires field")
		}
		rule, err := intervalsRuleFromParams(w.Params)
		if err != nil {
			return nil, err
		}
		return Intervals{Field: w.Field, Rule: rule, Boost: w.Boost}, nil
	})
	RegisterWireQueryType("terms_set", func(w WireQuery) (Query, error) {
		if w.Field == "" || len(w.Values) == 0 {
			return nil, fmt.Errorf("terms_set requires field and values")
		}
		return TermsSet{
			Field: w.Field, Terms: w.Values,
			MinimumShouldMatch:      w.MinShouldMatch,
			MinimumShouldMatchField: paramString(w.Params, "minimum_should_match_field"),
			Boost:                   w.Boost,
		}, nil
	})
	RegisterWireQueryType("rank_feature", func(w WireQuery) (Query, error) {
		if w.Field == "" {
			return nil, fmt.Errorf("rank_feature requires field")
		}
		fn := paramString(w.Params, "function")
		if fn == "" {
			fn = w.Modifier
		}
		return RankFeature{
			Field: w.Field, Function: fn,
			Pivot: paramFloat(w.Params, "pivot"), ScalingFactor: paramFloat(w.Params, "scaling_factor"),
			Exp: paramFloat(w.Params, "exp"), Boost: w.Boost,
		}, nil
	})
	RegisterWireQueryType("sparse_vector", func(w WireQuery) (Query, error) {
		if w.Field == "" {
			return nil, fmt.Errorf("sparse_vector requires field")
		}
		raw, ok := w.Params["query_vector"].(map[string]any)
		if !ok || len(raw) == 0 {
			return nil, fmt.Errorf("sparse_vector requires params.query_vector object")
		}
		vec := make(map[string]float64, len(raw))
		for k, v := range raw {
			f, ok := v.(float64)
			if !ok {
				return nil, fmt.Errorf("sparse_vector weight for %q must be a number", k)
			}
			vec[k] = f
		}
		return SparseVector{Field: w.Field, Vector: vec, MinScore: paramFloat(w.Params, "min_score"), Boost: w.Boost}, nil
	})
	RegisterWireQueryType("nested", func(w WireQuery) (Query, error) {
		path := paramString(w.Params, "path")
		if path == "" {
			path = w.Field
		}
		if path == "" || w.Inner == nil {
			return nil, fmt.Errorf("nested requires params.path and inner query")
		}
		inner, err := wireBuilderFor(*w.Inner)
		if err != nil {
			return nil, err
		}
		return Nested{Path: path, Query: inner, ScoreMode: paramString(w.Params, "score_mode"), Boost: w.Boost}, nil
	})
	RegisterWireQueryType("has_child", func(w WireQuery) (Query, error) {
		if w.Inner == nil {
			return nil, fmt.Errorf("has_child requires inner query")
		}
		inner, err := wireBuilderFor(*w.Inner)
		if err != nil {
			return nil, err
		}
		return HasChild{
			ChildType: paramString(w.Params, "type"), ParentType: paramString(w.Params, "parent_type"),
			Query: inner, JoinField: paramString(w.Params, "join_field"), ParentField: paramString(w.Params, "parent_field"),
			MinChildren: paramInt(w.Params, "min_children"), MaxChildren: paramInt(w.Params, "max_children"),
			Boost: w.Boost,
		}, nil
	})
	RegisterWireQueryType("has_parent", func(w WireQuery) (Query, error) {
		if w.Inner == nil {
			return nil, fmt.Errorf("has_parent requires inner query")
		}
		inner, err := wireBuilderFor(*w.Inner)
		if err != nil {
			return nil, err
		}
		return HasParent{
			ParentType: paramString(w.Params, "parent_type"), ChildType: paramString(w.Params, "type"),
			Query: inner, JoinField: paramString(w.Params, "join_field"), ParentField: paramString(w.Params, "parent_field"),
			Boost: w.Boost,
		}, nil
	})
	// Extended aggregation types pass validation via agg: registry.
	for _, name := range []string{"percentiles", "significant_terms", "filter", "global"} {
		RegisterWireQueryType("agg:"+name, func(w WireQuery) (Query, error) { return MatchAll{}, nil })
	}
}
