package log

import (
	"strings"
	"testing"

	logtypes "envlog/log/config"
	"envlog/pkg/provider"
)

// The shipped template renders tag values as quoted YAML strings, so values
// like "on" or "123" are not turned into bool/int by filebeat.
func TestShippedTemplateQuotesValues(t *testing.T) {
	tmpl, err := loadTemplate("../assets/filebeat/filebeat.tpl")
	if err != nil {
		t.Fatal(err)
	}
	fb := provider.NewFilebeatPointer(tmpl, "")
	out, err := fb.RenderLogConfig("abc",
		map[string]string{"k8s_pod": "api-0", "k8s_pod_namespace": "default"},
		[]logtypes.LogConfig{{
			Name:      "myapp",
			InputType: "log",
			Paths:     []string{"/host/data/app 1.log"},
			Tags:      map[string]string{"index": "myapp", "flag": "on", "ver": "123", "url": "a: b #c"},
		}})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`- "/host/data/app 1.log"`,
		`"flag": "on"`,
		`"ver": "123"`,
		`"url": "a: b #c"`,
		`"k8s_pod": "api-0"`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("rendered config missing %s:\n%s", want, out)
		}
	}
}
