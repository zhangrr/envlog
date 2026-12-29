package controller

import (
	"context"
	"fmt"
	"path/filepath"
	"sort"
	"strings"

	logtypes "envlog/log/config"
	"envlog/pkg/ctx"
	"envlog/pkg/runtime"

	"github.com/zeromicro/go-zero/core/logc"
)

type InterRuntime interface {
	// Run watches the runtime and keeps collect configs in sync until ctx
	// is cancelled.
	Run(ctx context.Context)
}

// Collect 判断是否需要收集日志
func Collect(env []string, logPrefix string) bool {
	prefix := logPrefix + "_"
	for _, e := range env {
		if strings.HasPrefix(e, prefix) {
			return true
		}
	}
	return false
}

// filterLogEnvs 返回以 <logPrefix>_ 开头的 env
func filterLogEnvs(env []string, logPrefix string) []string {
	prefix := logPrefix + "_"
	var out []string
	for _, e := range env {
		if strings.HasPrefix(e, prefix) {
			out = append(out, e)
		}
	}
	return out
}

// stdoutLogPattern 返回 /var/log/containers 下该容器 stdout 日志的文件名 glob
func stdoutLogPattern(labels map[string]string) string {
	return fmt.Sprintf("%s_%s_%s-*.log",
		labels[runtime.KubernetesPodName],
		labels[runtime.KubernetesContainerNamespace],
		labels[runtime.KubernetesContainerName])
}

// Exists 判断采集容器日志的配置是否存在
func Exists(ctx *ctx.Context, containId string) bool {
	return ctx.FilebeatPointer.ConfigExists(containId)
}

// DelContainerLogFile 销毁采集容器日志文件（幂等）
func DelContainerLogFile(ctx *ctx.Context, id string) error {
	logc.Infof(context.Background(), "removing log config %s", id)
	if err := ctx.FilebeatPointer.RemoveConfig(id); err != nil {
		return fmt.Errorf("remove log config %s: %w", id, err)
	}
	return nil
}

type CollectFields struct {
	Id       string
	Env      []string
	Labels   map[string]string
	LogPath  string
	Mounts   []runtime.Mount
	UpperDir string
}

// envItemSuffixes are the recognised <prefix>_<name>_<suffix> item keys.
// Any other trailing segment is part of the stream name, so envlog_my_app
// declares stream "my_app".
var envItemSuffixes = map[string]bool{
	"tags": true,
}

type envConfig struct {
	Value string
	Tags  map[string]string
}

func parseEnvConfigs(logPrefix string, envs map[string]string) map[string]*envConfig {
	prefix := logPrefix + "_"
	out := map[string]*envConfig{}

	for fullKey, val := range envs {
		key := strings.TrimPrefix(fullKey, prefix)
		if key == fullKey || key == "" {
			continue
		}

		configName := key
		itemKey := ""
		if idx := strings.LastIndexByte(key, '_'); idx > 0 && envItemSuffixes[key[idx+1:]] {
			configName = key[:idx]
			itemKey = key[idx+1:]
		}
		if configName == "" {
			continue
		}

		cfg := out[configName]
		if cfg == nil {
			cfg = &envConfig{Tags: map[string]string{}}
			out[configName] = cfg
		}

		switch itemKey {
		case "":
			cfg.Value = val
		case "tags":
			// tags can be declared as k=v or bare k (value = k).
			tagKV := strings.SplitN(val, "=", 2)
			if len(tagKV) == 2 && tagKV[0] != "" && tagKV[1] != "" {
				cfg.Tags[tagKV[0]] = tagKV[1]
			} else if len(tagKV) == 1 && tagKV[0] != "" {
				cfg.Tags[tagKV[0]] = tagKV[0]
			}
		}
	}
	return out
}

// sanitizeStreamName normalizes an index/stream name to what Elasticsearch
// indices and OpenObserve streams accept: lowercase letters, digits and
// underscores. Anything else (uppercase, hyphens, dots...) is folded to
// underscore so a declaration like envlog_My-App still lands in a valid
// stream instead of being rejected by the backend.
func sanitizeStreamName(name string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(name) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '_':
			b.WriteRune(r)
		default:
			b.WriteRune('_')
		}
	}
	return strings.Trim(b.String(), "_")
}

// NewCollectFile 创建Filebeat采集配置
func NewCollectFile(ctx *ctx.Context, cf CollectFields) error {
	id := cf.Id
	env := cf.Env
	labels := cf.Labels
	jsonLogPattern := cf.LogPath
	containerTags := runtime.BuildContainerLabels(labels)
	envsMap := getLogEnvs(env)
	configs := parseEnvConfigs(ctx.LogPrefix, envsMap)

	logConfigs := make([]logtypes.LogConfig, 0, len(configs))
	for rawName, cfg := range configs {
		if cfg == nil || cfg.Value == "" {
			continue
		}
		name := sanitizeStreamName(rawName)
		if name == "" {
			logc.Errorf(context.Background(), "skip log config with invalid name %q, container=%s", rawName, id)
			continue
		}
		if name != rawName {
			logc.Infof(context.Background(), "log stream name %q normalized to %q, container=%s", rawName, name, id)
		}

		tags := map[string]string{
			"index": name,
			"topic": name,
		}
		for k, v := range cfg.Tags {
			if _, exists := tags[k]; !exists {
				tags[k] = v
			}
		}

		switch {
		case cfg.Value == "stdout" || cfg.Value == "stderr":
			pth := filepath.Join(ctx.BaseDir, jsonLogPattern)
			logConfigs = append(logConfigs, logtypes.LogConfig{
				Name:      name,
				InputType: "container",
				Paths:     []string{pth},
				Tags:      tags,
				Stdout:    true,
			})
		case strings.HasPrefix(cfg.Value, "/"):
			hostPath, err := runtime.MapPathInContainerToHostPath(cfg.Value, cf.Mounts, cf.UpperDir)
			if err != nil {
				logc.Errorf(context.Background(), "MapPathInContainerToHostPath failed, container=%s path=%s err=%v", id, cfg.Value, err)
				continue
			}
			pth := runtime.ApplyHostPathPrefix(ctx.HostPathPrefix, hostPath)
			logConfigs = append(logConfigs, logtypes.LogConfig{
				Name:      name,
				InputType: "log",
				Paths:     []string{pth},
				Tags:      tags,
			})
		default:
			// unsupported value
		}
	}

	if len(logConfigs) == 0 {
		return nil
	}
	// Map iteration is random; sort so the rendered file is stable and an
	// unchanged container does not cause a filebeat input reload on resync.
	sort.Slice(logConfigs, func(i, j int) bool { return logConfigs[i].Name < logConfigs[j].Name })

	//生成 filebeat 采集配置
	logConfig, err := ctx.FilebeatPointer.RenderLogConfig(id, containerTags, logConfigs)
	if err != nil {
		return fmt.Errorf("render log config %s: %w", id, err)
	}

	changed, err := ctx.FilebeatPointer.WriteConfig(id, []byte(logConfig))
	if err != nil {
		return fmt.Errorf("write log config %s: %w", id, err)
	}
	if changed {
		logc.Infof(context.Background(), "wrote log config %s", ctx.FilebeatPointer.GetConfPath(id))
	}
	return nil
}

// getLogEnvs 获取关键 Envs
func getLogEnvs(env []string) map[string]string {
	var logEnv = map[string]string{} //  map[aliyun_logs_tencent-prod-diagon-alley:stdout]
	for _, e := range env {
		envLabel := strings.SplitN(e, "=", 2) // [aliyun_logs_tencent-prod-diagon-alley stdout] 2
		if len(envLabel) == 2 {
			logEnv[envLabel[0]] = envLabel[1] // aliyun_logs_tencent-prod-diagon-alley stdout
		}
	}
	return logEnv
}
