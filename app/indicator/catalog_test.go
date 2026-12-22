package indicator

import "testing"

// The local six must agree with the catalogue on names, defaults and outputs: the same rule may be
// computed here or fetched, depending on its settings.
func TestCatalogCoversLocalIndicators(t *testing.T) {
	for _, name := range Names() {
		d, _ := Lookup(name)
		api, ok := LookupAPI(name)
		if !ok {
			t.Errorf("%s: not in the catalogue", name)
			continue
		}
		for _, p := range d.ParamNames() {
			if _, ok := api.Params[p]; !ok {
				t.Errorf("%s: catalogue lacks parameter %s", name, p)
			}
		}
		if len(d.Outputs) > 0 && (len(api.Outputs) != len(d.Outputs) || api.Outputs[0] != d.Default) {
			t.Errorf("%s: outputs %v, catalogue %v (default %s)", name, d.Outputs, api.Outputs, d.Default)
		}
	}
	for _, name := range APINames() {
		if a, _ := LookupAPI(name); len(a.Outputs) == 0 {
			t.Errorf("%s: no outputs", name)
		}
	}
}
