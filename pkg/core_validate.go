package lookupx

import (
	"fmt"
	"math"
	"regexp"
)

// Validate checks a query against the schema: unknown fields, unknown
// analyzers, invalid bounds and malformed clauses return sentinel-wrapped
// errors instead of silently matching nothing.
func (ix *Index) Validate(q Query) error {
	if q == nil {
		return nil
	}
	field := func(name string) error {
		if _, ok := ix.cfg.Schema.Fields[name]; !ok {
			return fmt.Errorf("%w: %q", ErrUnknownField, name)
		}
		return nil
	}
	switch v := q.(type) {
	case MatchAll, MatchNone:
		return nil
	case Term:
		return field(v.Field)
	case rawTerm:
		return field(v.Field)
	case Terms:
		return field(v.Field)
	case Prefix:
		return field(v.Field)
	case Suffix:
		return field(v.Field)
	case Contains:
		return field(v.Field)
	case Fuzzy:
		if v.Distance < 0 || v.Distance > 3 {
			return fmt.Errorf("%w: fuzzy distance %d", ErrInvalidQuery, v.Distance)
		}
		return field(v.Field)
	case FuzzyMatch:
		if v.Distance > 3 || v.PrefixLength < 0 {
			return fmt.Errorf("%w: fuzzy options", ErrInvalidQuery)
		}
		return field(v.Field)
	case Exists:
		return field(v.Field)
	case Missing:
		return field(v.Field)
	case Range:
		if err := field(v.Field); err != nil {
			return err
		}
		for _, bound := range []any{v.GTE, v.GT, v.LTE, v.LT} {
			if bound == nil {
				continue
			}
			f, ok := toFloatScalar(bound)
			if !ok || math.IsNaN(f) || math.IsInf(f, 0) {
				return fmt.Errorf("%w: range bound %v on %q", ErrInvalidQuery, bound, v.Field)
			}
		}
		if v.GTE != nil && v.GT != nil || v.LTE != nil && v.LT != nil {
			return fmt.Errorf("%w: range on %q sets both inclusive and exclusive bounds", ErrInvalidQuery, v.Field)
		}
		return nil
	case Phrase:
		if v.Slop < 0 {
			return fmt.Errorf("%w: negative slop", ErrInvalidQuery)
		}
		return field(v.Field)
	case Proximity:
		return field(v.Field)
	case Match:
		return field(v.Field)
	case MultiMatch:
		for _, f := range v.Fields {
			if err := field(f); err != nil {
				return err
			}
		}
		return nil
	case GlobalTerm:
		for _, f := range v.Fields {
			if err := field(f); err != nil {
				return err
			}
		}
		return nil
	case QueryString:
		for _, f := range v.defaultFields() {
			if err := field(f); err != nil {
				return err
			}
		}
		return ix.Validate(v.parse())
	case Wildcard:
		return field(v.Field)
	case Regexp:
		if _, err := regexp.Compile(v.Pattern); err != nil {
			return fmt.Errorf("%w: regexp: %v", ErrInvalidQuery, err)
		}
		return field(v.Field)
	case CIDR:
		if _, _, ok := parseCIDR4(v.Value); !ok {
			if !parseCIDR6(v.Value) {
				return fmt.Errorf("%w: cidr %q", ErrInvalidQuery, v.Value)
			}
		}
		return field(v.Field)
	case DomainWildcard:
		return field(v.Field)
	case Compound:
		if len(v.Fields) != len(v.Values) {
			return fmt.Errorf("%w: compound fields/values length mismatch", ErrInvalidQuery)
		}
		for _, f := range v.Fields {
			if err := field(f); err != nil {
				return err
			}
		}
		return nil
	case VectorQuery:
		if err := field(v.Field); err != nil {
			return err
		}
		if v.Filter != nil {
			return ix.Validate(v.Filter)
		}
		return nil
	case GeoDistance:
		if !validLatLon(v.Lat, v.Lon) || v.RadiusKm < 0 {
			return fmt.Errorf("%w: geo distance", ErrInvalidQuery)
		}
		return field(v.Field)
	case GeoBBox:
		return field(v.Field)
	case Bool:
		for _, list := range [][]Query{v.Must, v.Should, v.Filter, v.MustNot} {
			for _, c := range list {
				if err := ix.Validate(c); err != nil {
					return err
				}
			}
		}
		return nil
	case And:
		for _, c := range v {
			if err := ix.Validate(c); err != nil {
				return err
			}
		}
		return nil
	case Or:
		for _, c := range v {
			if err := ix.Validate(c); err != nil {
				return err
			}
		}
		return nil
	case Not:
		return ix.Validate(v.Q)
	case BoostQuery:
		return ix.Validate(v.Q)
	case ConstantScore:
		return ix.Validate(v.Q)
	case DisMax:
		for _, c := range v.Queries {
			if err := ix.Validate(c); err != nil {
				return err
			}
		}
		return nil
	case Boosting:
		if err := ix.Validate(v.Positive); err != nil {
			return err
		}
		return ix.Validate(v.Negative)
	case FunctionScore:
		if err := field(v.Field); err != nil {
			return err
		}
		return ix.Validate(v.Q)
	case MoreLikeThis:
		for _, f := range v.Fields {
			if err := field(f); err != nil {
				return err
			}
		}
		return nil
	case ExplainQuery:
		return ix.Validate(v.Q)
	case latestPerGroupQuery:
		return ix.Validate(v.Candidate)
	default:
		return ix.ValidateQuery(q)
	}
}

// SearchE is Search with query validation errors surfaced.
func (ix *Index) SearchE(req SearchRequest) (Result, error) {
	if err := ix.Validate(req.Query); err != nil {
		return Result{}, err
	}
	for _, sf := range req.Sort {
		if sf.Field != "_score" {
			if _, ok := ix.cfg.Schema.Fields[sf.Field]; !ok {
				return Result{}, fmt.Errorf("%w: sort field %q", ErrUnknownField, sf.Field)
			}
		}
	}
	for _, f := range req.Facets {
		if _, ok := ix.cfg.Schema.Fields[f]; !ok {
			return Result{}, fmt.Errorf("%w: facet field %q", ErrUnknownField, f)
		}
	}
	return ix.Search(req), nil
}
