package condition

import (
	"maps"
	"math"
	"slices"
	"sort"
	"strings"

	"hackathon-backend/app/indicator"
	"hackathon-backend/app/marketdata"
)

type indicatorOperand struct {
	spec indicator.Spec
	key  string
}

func parseIndicator(arg any, path string, d *depsBuilder) (Operand, error) {
	m, ok := arg.(map[string]any)
	if !ok {
		return nil, invalid(path, `must be an object, e.g. {"name": "rsi", "interval": "1day", "time_period": 14}`)
	}
	name, ok := m["name"].(string)
	if !ok || name == "" {
		return nil, invalid(path+".name", `missing; give an indicator name, e.g. "rsi"`)
	}
	name = strings.ToLower(name)
	ivRaw, present := m["interval"]
	ivStr, _ := ivRaw.(string)
	iv := marketdata.Interval(ivStr)
	if _, ok := intervals[iv]; !ok {
		if !present {
			return nil, invalid(path+".interval", "missing; supported: %s", list(intervalNames()))
		}
		return nil, invalid(path+".interval", "unsupported interval %s; supported: %s", quote(ivRaw), list(intervalNames()))
	}
	var out string
	if o, present := m["output"]; present {
		s, ok := o.(string)
		if !ok || s == "" {
			return nil, invalid(path+".output", "must be a non-empty string naming an output of the indicator")
		}
		out = s
	}

	var spec indicator.Spec
	var err error
	if iv == marketdata.Day1 {
		spec, err = dailySpec(name, m, out, path)
	} else if def, ok := indicator.Lookup(name); ok {
		spec, err = localSpec(def, m, iv, out, path)
	} else {
		err = invalid(path+".name", "indicator %q is not available on %s; stream intervals support %s (any Twelve Data indicator is accepted on 1day)", name, iv, list(indicator.Names()))
	}
	if err != nil {
		return nil, err
	}
	key := spec.Key()
	d.specs[key] = spec
	return indicatorOperand{spec: spec, key: key}, nil
}

func localSpec(def indicator.Def, m map[string]any, iv marketdata.Interval, out, path string) (indicator.Spec, error) {
	params := make(map[string]float64, len(def.Params))
	keys := sortedKeys(m)
	for _, k := range keys {
		if k == "name" || k == "interval" || k == "output" {
			continue
		}
		v := m[k]
		if want, ok := def.Fixed[k]; ok {
			if s, _ := v.(string); !strings.EqualFold(s, want) {
				return indicator.Spec{}, invalid(path+"."+k, "only %q is supported for %s, got %s", want, def.Name, quote(v))
			}
			continue
		}
		p, ok := def.Param(k)
		if !ok {
			return indicator.Spec{}, invalid(path+"."+k, "unknown parameter for %s; allowed: %s", def.Name, list(def.ParamNames()))
		}
		x, ok := number(v)
		if !ok || x < p.Min || x > p.Max || (p.Int && x != math.Trunc(x)) {
			kind := "a number"
			if p.Int {
				kind = "an integer"
			}
			return indicator.Spec{}, invalid(path+"."+k, "must be %s between %g and %g, got %s", kind, p.Min, p.Max, quote(v))
		}
		params[k] = x
	}
	params = withDefaults(def, params)
	if def.Check != nil {
		if err := def.Check(params); err != nil {
			return indicator.Spec{}, invalid(path, "%s", err.Error())
		}
	}
	switch {
	case len(def.Outputs) == 0 && out != "" && out != def.Name:
		return indicator.Spec{}, invalid(path+".output", "%s has a single output; remove \"output\"", def.Name)
	case len(def.Outputs) == 0:
		out = ""
	case out == "":
		out = def.Default
	default:
		found := false
		for _, o := range def.Outputs {
			found = found || o == out
		}
		if !found {
			return indicator.Spec{}, invalid(path+".output", "%s has outputs %s; got %q", def.Name, list(def.Outputs), out)
		}
	}
	return indicator.Spec{Name: def.Name, Interval: iv, Params: params, Output: out}, nil
}

// dailySpec parses an indicator on 1day: any Twelve Data indicator with its own parameters. The
// local six are computed here when the calculator supports the settings, everything else is
// fetched from the indicator's endpoint (ruling L11).
func dailySpec(name string, m map[string]any, out, path string) (indicator.Spec, error) {
	api, ok := indicator.LookupAPI(name)
	if !ok {
		return indicator.Spec{}, invalid(path+".name", "unknown indicator %q; supported on 1day: %s", name, list(indicator.APINames()))
	}
	spec := indicator.Spec{Name: name, Interval: marketdata.Day1, Params: map[string]float64{}, Text: map[string]string{}}
	def, isLocal := indicator.Lookup(name)
	for _, k := range sortedKeys(m) {
		if k == "name" || k == "interval" || k == "output" {
			continue
		}
		p, ok := api.Params[k]
		if !ok {
			allowed := "it takes no parameters"
			if len(api.Params) > 0 {
				allowed = "allowed: " + list(api.ParamNames())
			}
			return indicator.Spec{}, invalid(path+"."+k, "unknown parameter for %s; %s", name, allowed)
		}
		x, text, err := p.Parse(m[k])
		switch {
		case err != nil:
			return indicator.Spec{}, invalid(path+"."+k, "%s", err.Error())
		case text == "":
			spec.Params[k] = x
		case !isLocal || !strings.EqualFold(def.Fixed[k], text): // the calculator's own setting is no parameter
			spec.Text[k] = text
		}
	}
	if isLocal && spec.Local() {
		return localSpec(def, m, marketdata.Day1, out, path)
	}
	if isLocal && def.Check != nil {
		if err := def.Check(withDefaults(def, spec.Params)); err != nil {
			return indicator.Spec{}, invalid(path, "%s", err.Error())
		}
	}
	switch {
	case len(api.Outputs) == 1 && out != "" && out != api.Outputs[0] && out != name:
		return indicator.Spec{}, invalid(path+".output", "%s has a single output, %s; remove \"output\"", name, api.Outputs[0])
	case len(api.Outputs) == 1:
		out = ""
	case out == "":
		out = api.Outputs[0] // the first line of the response (task)
	case !slices.Contains(api.Outputs, out):
		return indicator.Spec{}, invalid(path+".output", "%s has outputs %s; got %q", name, list(api.Outputs), out)
	}
	spec.Output = out
	return spec, nil
}

func withDefaults(def indicator.Def, given map[string]float64) map[string]float64 {
	out := maps.Clone(given)
	for _, p := range def.Params {
		if _, ok := out[p.Name]; !ok {
			out[p.Name] = p.Default
		}
	}
	return out
}

func (o indicatorOperand) Value(s *Snapshot, _ FieldSource, _ string) Val {
	v, ok := s.Indicators[o.key]
	if !ok {
		return Val{St: StatusUnknown}
	}
	return Val{X: v}
}

func (o indicatorOperand) Label() string { return o.key }

func intervalNames() []string {
	var out []string
	for _, iv := range Intervals() {
		out = append(out, string(iv))
	}
	return out
}

func sortedKeys(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
