# EnvLog

**云原生容器日志采集：像阿里云 SLS 一样，在 Deployment 里声明容器内文件路径，日志自动采集。**

![EnvLog + OpenObserve 架构](docs/architecture.svg)

## 为什么

采集 stdout 谁都会，Loki、Filebeat 随便选。难的是采集**容器内的自定义文件**——应用把日志写到 `/var/log/app.log`，你不想改代码、不想加 sidecar、不想为每个应用写采集配置。

阿里云 SLS 能做到：在 Deployment 里声明路径，自动采集。但 SLS 按量计费，量一大账单疼。自己搭 ES 呢，堆内存、磁盘、分片调优，配起来更疼。

EnvLog 把这件事做回开源世界：

- **声明式**：业务 Pod 加一行 env，声明要采的文件（或 stdout），完事
- **自动发现**：监听 Docker / containerd 事件，新 Pod、滚动更新自动跟随，采集器不用重启
- **路径映射**：容器内路径自动映射到宿主机（volume mount 优先，overlay upperdir 兜底）——containerd 下这是最难啃的一块
- **字段干净**：只保留 `message`、`index`、`k8s_deploy_name`、`k8s_node_name`、`k8s_pod`、`k8s_pod_namespace`
- **自愈**：事件流断开自动重连 + 全量补扫，残留配置自动清理

## 最佳拍档：OpenObserve

EnvLog 解决「采得到」，[OpenObserve](https://openobserve.ai) 解决「存得起、查得快」。两者是绝配：

| | 阿里云 SLS | 自建 ES | EnvLog + OpenObserve |
|---|---|---|---|
| 声明式采容器内文件 | ✅ | ❌ 要自己配 | ✅ |
| 存储成本 | 按量计费，贵 | 磁盘 + 堆内存，贵 | Parquet 落对象存储，约 ES 的 1/10 |
| 部署复杂度 | 开通即用 | 集群调优，难配 | 两个单二进制，好配 |
| 查询 UI | ✅ | Kibana | ✅ 自带 |

对接零额外组件：OpenObserve 模拟了 Elasticsearch 7.17 的 bulk 接口，EnvLog 直接复用 Filebeat 的 elasticsearch output。`index` 字段即 stream 名，不带日期后缀，OpenObserve 自己按时间分区。

### 1. 起 OpenObserve（单机 + OSS）

```bash
ZO_DATA_DIR=/opt/openobserve/data \
ZO_LOCAL_MODE=true \
ZO_LOCAL_MODE_STORAGE=s3 \
ZO_META_STORE=sqlite \
ZO_S3_PROVIDER=s3 \
ZO_S3_SERVER_URL=https://<bucket>.oss-cn-hongkong-internal.aliyuncs.com \
ZO_S3_REGION_NAME=oss-cn-hongkong \
ZO_S3_BUCKET_NAME= \
ZO_S3_BUCKET_PREFIX=openobserve/ \
ZO_S3_ACCESS_KEY=<ak> ZO_S3_SECRET_KEY=<sk> \
ZO_ROOT_USER_EMAIL=admin@example.com \
ZO_ROOT_USER_PASSWORD=<password> \
./openobserve
```

> OSS 只认虚拟主机风格：bucket 写进域名，`ZO_S3_BUCKET_NAME` 留空（填了会在桶里再套一层桶名目录）。

### 2. 部署 EnvLog

改 `deploy/kubernetes/envlog.yaml` 的镜像和输出，然后：

```bash
kubectl apply -f ./deploy/kubernetes/envlog.yaml
```

输出切到 OpenObserve 的 env：

```yaml
- name: LOGGING_OUTPUT
  value: openobserve
- name: OPENOBSERVE_HOST
  value: "10.0.0.10"        # OpenObserve 地址
- name: OPENOBSERVE_PORT
  value: "5080"
- name: OPENOBSERVE_ORG
  value: "default"
- name: OPENOBSERVE_USER
  value: "admin@example.com"
- name: OPENOBSERVE_PASSWORD
  value: "your-password"    # 生产环境请走 Secret
```

### 3. 业务 Pod 声明采集

```yaml
env:
  - name: envlog_myapp              # envlog_<stream 名>
    value: "/var/log/myapp/app.log" # 容器内文件路径，或 stdout / stderr
```

打开 OpenObserve 的 Logs 页面，选 stream `myapp`，日志已经在那了。

## 其他输出

不止 OpenObserve，同一套声明可以发往各处：

| 输出 | 关键 env |
|---|---|
| OpenObserve 1.x+ | `LOGGING_OUTPUT=openobserve` + `OPENOBSERVE_HOST/USER/PASSWORD` |
| Elasticsearch 7.10+ | `LOGGING_OUTPUT=elasticsearch` + `ELASTICSEARCH_HOST/PORT` |
| Kafka 2.x+ | `LOGGING_OUTPUT=kafka` + `KAFKA_BROKERS` |
| Redis 6.x+ | `LOGGING_OUTPUT=redis` + `REDIS_HOST/PORT/PASSWORD` |
| 文件 | `LOGGING_OUTPUT=file` + `FILE_PATH/FILE_NAME` |

## 配置参考

| env | 说明 | 默认 |
|---|---|---|
| `RUNTIME_TYPE` | `docker` / `containerd`（必选） | — |
| `LOGGING_OUTPUT` | 输出类型（见上表） | — |
| `LOG_PREFIX` | 采集声明的 env 前缀 | `envlog` |
| `HOST_PATH_PREFIX` | 宿主机根目录在 EnvLog 容器内的挂载点 | `/host` |
| `LOG_BASE_DIR` | stdout/stderr 日志目录 | `/var/log/containers` |
| `CONTAINERD_SOCK_PATH` | containerd socket 路径 | `/run/containerd/containerd.sock` |
| `DOCKER_CONTAINERD_NAMESPACE` | dockerd 使用的 containerd 命名空间（仅 docker 模式） | `moby` |

运行时兼容：Docker 20.x+、containerd 1.2.x+。

Docker 29 起新装默认使用 containerd 镜像存储，`docker inspect` 不再给出容器可写层路径。docker 模式下，如果采集的文件不在挂载卷里，EnvLog 会通过 containerd.sock 查找可写层，所以 docker 模式也要挂载 containerd.sock（`deploy/kubernetes/envlog.yaml` 已挂载）。

## 支持

觉得 EnvLog 不错，点个 Star ⭐
