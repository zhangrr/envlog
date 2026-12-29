package runtime

import "testing"

func TestMapPathInContainerToHostPath(t *testing.T) {
	mounts := []Mount{
		{Source: "/var/lib/kubelet/pods/p/volumes/logs", Destination: "/var/log"},
		{Source: "/var/lib/kubelet/pods/p/volumes/app", Destination: "/var/log/app"},
	}
	cases := []struct {
		in, upper, want string
		wantErr         bool
	}{
		// longest destination wins
		{in: "/var/log/app/a.log", want: "/var/lib/kubelet/pods/p/volumes/app/a.log"},
		{in: "/var/log/b.log", want: "/var/lib/kubelet/pods/p/volumes/logs/b.log"},
		// "/var/logger" must not match the "/var/log" mount
		{in: "/var/logger/c.log", upper: "/ov/upper", want: "/ov/upper/var/logger/c.log"},
		// glob passes through
		{in: "/var/log/app/*.log", want: "/var/lib/kubelet/pods/p/volumes/app/*.log"},
		{in: "/tmp/x.log", wantErr: true},
		{in: "rel/x.log", wantErr: true},
	}
	for _, c := range cases {
		got, err := MapPathInContainerToHostPath(c.in, mounts, c.upper)
		if (err != nil) != c.wantErr || got != c.want {
			t.Errorf("Map(%q, upper=%q) = %q, %v; want %q, err=%v", c.in, c.upper, got, err, c.want, c.wantErr)
		}
	}
}

func TestApplyHostPathPrefix(t *testing.T) {
	for _, c := range []struct{ prefix, in, want string }{
		{"/host", "/var/log/a.log", "/host/var/log/a.log"},
		{"/host/", "/var/log/a.log", "/host/var/log/a.log"},
		{"", "/var/log/a.log", "/var/log/a.log"},
	} {
		if got := ApplyHostPathPrefix(c.prefix, c.in); got != c.want {
			t.Errorf("ApplyHostPathPrefix(%q, %q) = %q, want %q", c.prefix, c.in, got, c.want)
		}
	}
}

func TestDeriveDeployNameFromPod(t *testing.T) {
	for in, want := range map[string]string{
		"my-api-7d9f8c6b5-x2k9p": "my-api",
		"redis-0":                "redis",
		"standalone":             "standalone",
		"":                       "",
	} {
		if got := deriveDeployNameFromPod(in); got != want {
			t.Errorf("deriveDeployNameFromPod(%q) = %q, want %q", in, got, want)
		}
	}
}
