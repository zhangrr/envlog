package controller

import (
	"context"
	"fmt"
	"github.com/zeromicro/go-zero/core/logc"
	"io/ioutil"
	"os"
	"path/filepath"
	"strings"
	logtypes "envlog/log/config"
	"envlog/pkg/ctx"
	"envlog/pkg/runtime"
)

type InterRuntime interface {
	ProcessContainers() error
}

// Collect 判断是否需要收集日志
func Collect(env []string, logPrefix string) bool {
	prefix := logPrefix + "_"
	var exist bool
	for _, e := range env {
		if strings.HasPrefix(e, prefix) {
			exist = true
		}
	}

	return exist
}

// Exists 判断采集容器日志的配置是否存在
func Exists(ctx *ctx.Context, containId string) bool {
	if _, err := os.Stat(ctx.FilebeatPointer.GetConfPath(containId)); os.IsNotExist(err) {
		return false
	}
	return true
}

// DelContainerLogFile 销毁采集容器日志文件
func DelContainerLogFile(ctx *ctx.Context, id string) error {
	logc.Infof(context.Background(), "Try removing log config %s", id)
	if err := os.Remove(ctx.FilebeatPointer.GetConfPath(id)); err != nil {
		return fmt.Errorf("removing %s log config failure, err: %s", id, err.Error())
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
		if idx := strings.LastIndexByte(key, '_'); idx >= 0 && idx < len(key)-1 {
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
			tagKV := strings.SplitN(val, "=", 2)
			if len(tagKV) == 2 && tagKV[0] != "" && tagKV[1] != "" {
				cfg.Tags[tagKV[0]] = tagKV[1]
			} else if len(tagKV) == 1 && tagKV[0] != "" {
				cfg.Tags[tagKV[0]] = tagKV[0]
			}
		default:
			// ignore other suffixes for now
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
				logc.Errorf(context.Background(), fmt.Sprintf("MapPathInContainerToHostPath failed, container=%s path=%s err=%v", id, cfg.Value, err))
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

	//生成 filebeat 采集配置
	logConfig, err := ctx.FilebeatPointer.RenderLogConfig(id, containerTags, logConfigs)
	if err != nil {
		return fmt.Errorf("RenderLogConfig failed, err: %s", err.Error())
	}

	//TODO validate config before save
	logc.Infof(context.Background(), fmt.Sprintf("Write Log config, path: %s", ctx.FilebeatPointer.GetConfPath(id)))
	if err = ioutil.WriteFile(ctx.FilebeatPointer.GetConfPath(id), []byte(logConfig), os.FileMode(0644)); err != nil {
		return fmt.Errorf("WriteFile failed, err: %s", err.Error())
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
