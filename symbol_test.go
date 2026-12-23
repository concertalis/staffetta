package staffetta

import "testing"

func TestSymbolNameFromRuntimeCoversTheRuntimeTable(t *testing.T) {
	t.Parallel()

	tests := map[string]string{
		"example.com/app/users.List":                      "example.com/app/users.List",
		"example.com/app/users.(*Controller).Get-fm":      "example.com/app/users.Controller.Get",
		"example.com/app/users.Controller.Get-fm":         "example.com/app/users.Controller.Get",
		"example.com/app/users.Get[...]":                  "example.com/app/users.Get",
		"example.com/app.Routes.func1":                    "",
		"example.com/app.func1":                           "",
		"main.List":                                       "main.List",
		"example.com/app/yaml%2ev3.List":                  "example.com/app/yaml.v3.List",
		"example.com/app/yaml%2ev3.(*Controller).Get-fm":  "example.com/app/yaml.v3.Controller.Get",
		"example.com/app/users.(*Controller).Get[...]-fm": "example.com/app/users.Controller.Get",
	}
	for runtimeName, want := range tests {
		if got := symbolNameFromRuntime(runtimeName); got != want {
			t.Errorf("symbolNameFromRuntime(%q) = %q, want %q", runtimeName, got, want)
		}
	}
}
