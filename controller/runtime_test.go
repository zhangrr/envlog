package controller

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"text/template"

	"envlog/pkg/ctx"
	"envlog/pkg/provider"
	"envlog/pkg/runtime"
)

func TestParseEnvConfigs(t *testing.T) {
	got := parseEnvConfigs("envlog", map[string]string{
		"envlog_myapp":       "/var/log/app.log",
		"envlog_my_app":      "stdout",
		"envlog_my_app_tags": "team=infra",
		"envlog_a_b_c":       "/x.log",
		"envlog_":            "stdout",
		"other_x":            "stdout",
	})

	cases := map[string]string{
		"myapp":  "/var/log/app.log",
		"my_app": "stdout",
		"a_b_c":  "/x.log",
	}
	if len(got) != len(cases) {
		t.Fatalf("got %d configs %v, want %d", len(got), keys(got), len(cases))
	}
	for name, val := range cases {
		cfg := got[name]
		if cfg == nil || cfg.Value != val {
			t.Fatalf("config %q = %+v, want value %q", name, cfg, val)
		}
	}
	if got["my_app"].Tags["team"] != "infra" {
		t.Fatalf("tags of my_app = %v", got["my_app"].Tags)
	}
}

func keys(m map[string]*envConfig) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	return out
}

func TestSanitizeStreamName(t *testing.T) {
	for in, want := range map[string]string{
		"myapp":   "myapp",
		"My-App":  "my_app",
		"a.b-c_d": "a_b_c_d",
		"-x-":     "x",
		"---":     "",
	} {
		if got := sanitizeStreamName(in); got != want {
			t.Errorf("sanitizeStreamName(%q) = %q, want %q", in, got, want)
		}
	}
}

// Rendering is deterministic and an unchanged container is not rewritten.
func TestNewCollectFileStableAndIdempotent(t *testing.T) {
	dir := t.TempDir()
	tmpl := template.Must(template.New("t").Parse(
		"{{range .configList}}{{.Name}}={{range .Paths}}{{.}}{{end}};{{end}}"))
	fb := provider.NewFilebeatPointer(tmpl, "/var/log/containers")
	fb.ConfDir = dir
	c := &ctx.Context{FilebeatPointer: fb, LogPrefix: "envlog", BaseDir: "/var/log/containers"}

	fields := CollectFields{
		Id: "abc",
		Env: []string{
			"envlog_zeta=stdout",
			"envlog_alpha=/data/a.log",
			"envlog_mid=/data/m.log",
		},
		Labels: map[string]string{},
		Mounts: []runtime.Mount{{Source: "/host/data", Destination: "/data"}},
	}

	var first string
	for i := 0; i < 20; i++ {
		if err := NewCollectFile(c, fields); err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile(filepath.Join(dir, "abc.yml"))
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			first = string(b)
			if !strings.HasPrefix(first, "alpha=") || !strings.Contains(first, "zeta=") {
				t.Fatalf("unexpected render: %q", first)
			}
		} else if string(b) != first {
			t.Fatalf("render not stable:\n%q\n%q", first, string(b))
		}
	}

	changed, err := fb.WriteConfig("abc", []byte(first))
	if err != nil || changed {
		t.Fatalf("WriteConfig identical content: changed=%v err=%v", changed, err)
	}
}

func TestDelContainerLogFileIdempotent(t *testing.T) {
	fb := provider.NewFilebeatPointer(nil, "")
	fb.ConfDir = t.TempDir()
	c := &ctx.Context{FilebeatPointer: fb}
	if err := DelContainerLogFile(c, "missing"); err != nil {
		t.Fatalf("deleting a missing config should succeed: %v", err)
	}
}

func TestNeedsUpperDir(t *testing.T) {
	mounts := []runtime.Mount{{Source: "/host/logs", Destination: "/var/log/app"}}
	cases := []struct {
		envs []string
		want bool
	}{
		{[]string{"envlog_a=stdout"}, false},
		{[]string{"envlog_a=/var/log/app/a.log"}, false},
		{[]string{"envlog_a=stdout", "envlog_b=/tmp/b.log"}, true},
		{[]string{"envlog_a_tags=team=x"}, false},
		{nil, false},
	}
	for _, c := range cases {
		if got := needsUpperDir(c.envs, mounts); got != c.want {
			t.Errorf("needsUpperDir(%v) = %v, want %v", c.envs, got, c.want)
		}
	}
}
