package condition

import (
	"encoding/json"

	"hackathon-backend/app/indicator"
)

// JSONSchema describes the condition grammar for the OpenAPI document. It is generated
// from the operand, operator, interval and indicator registries, so additions show up
// without editing it.
func JSONSchema() json.RawMessage {
	local := map[string]any{}
	for _, name := range indicator.Names() {
		d, _ := indicator.Lookup(name)
		params := map[string]any{}
		for _, p := range d.Params {
			typ := "number"
			if p.Int {
				typ = "integer"
			}
			params[p.Name] = map[string]any{"type": typ, "default": p.Default, "minimum": p.Min, "maximum": p.Max}
		}
		for k, v := range d.Fixed {
			params[k] = map[string]any{"const": v}
		}
		e := map[string]any{"params": params}
		if len(d.Outputs) > 0 {
			e["outputs"] = d.Outputs
			e["default_output"] = d.Default
		}
		local[name] = e
	}
	daily := map[string]any{}
	for _, name := range indicator.APINames() {
		daily[name], _ = indicator.LookupAPI(name)
	}
	operand := map[string]any{
		"type": "object", "minProperties": 1, "maxProperties": 1,
		"properties": map[string]any{
			"value": map[string]any{"type": "number"},
			"price": map[string]any{"type": "object", "maxProperties": 0,
				"description": "stream: latest tick price; daily rules: close of the latest closed daily candle"},
			"indicator": map[string]any{
				"type": "object", "required": []string{"name", "interval"},
				"properties": map[string]any{
					"name":     map[string]any{"type": "string"},
					"interval": map[string]any{"enum": intervalNames()},
					"output":   map[string]any{"type": "string", "description": "for multi-output indicators, e.g. macd_signal, lower_band"},
				},
				"additionalProperties": map[string]any{"type": []string{"number", "string", "boolean"}, "description": "indicator parameters, Twelve Data names"},
				"description":          "Every interval takes the indicators in x-local-indicators. 1day also takes every Twelve Data indicator in x-daily-indicators, with its parameters; without output the first of its outputs is used.",
				"x-local-indicators":   local,
				"x-daily-indicators":   daily,
			},
			"field": map[string]any{"type": "string", "pattern": `^[a-z_/]+\.[^.]+(\.[^.]+)*$`,
				"description": "endpoint.path into the endpoint's response; a number selects an array element (0 = latest). A missing path makes the comparison false.",
				"x-endpoints": endpointNames(),
				"examples":    []string{"statistics.valuations_metrics.trailing_pe", "earnings.earnings.0.surprise_prc"},
			},
		},
	}
	schema := map[string]any{
		"$defs": map[string]any{"operand": operand},
		"oneOf": []any{
			map[string]any{"type": "object", "required": []string{"all"}, "properties": map[string]any{"all": map[string]any{"type": "array", "minItems": 1, "items": map[string]any{"$ref": "#"}}}, "additionalProperties": false},
			map[string]any{"type": "object", "required": []string{"any"}, "properties": map[string]any{"any": map[string]any{"type": "array", "minItems": 1, "items": map[string]any{"$ref": "#"}}}, "additionalProperties": false},
			map[string]any{"type": "object", "required": []string{"news"}, "properties": map[string]any{"news": map[string]any{"type": "object", "maxProperties": 0, "description": "Fires once per fresh press release for each subscribed symbol (cannot be combined with all, any, or comparisons)"}}, "additionalProperties": false},
			map[string]any{"type": "object", "required": []string{"left", "op", "right"}, "additionalProperties": false,
				"properties": map[string]any{
					"left":  map[string]any{"$ref": "#/$defs/operand"},
					"op":    map[string]any{"enum": OperatorNames()},
					"right": map[string]any{"$ref": "#/$defs/operand"},
				}},
		},
		"description": "A rule is daily if it uses a 1day indicator or a field, otherwise stream. Intraday indicators cannot be mixed with daily data.",
	}
	b, _ := json.Marshal(schema)
	return b
}
