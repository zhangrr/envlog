EnvLog
========
## 🎉 项目介绍
`EnvLog`是一个云原生容器日志采集工具。你可以使用它来收集`Docker`、`Containerd`的容器日志并发送到集中式日志管理系统中，例如`elasticsearch` `kafka` `redis`等。

## ♻️ 版本兼容

**Input**

| Service    | Version    |
|------------|------------|
| Docker     | 推荐 20.x ➕  |
| Containerd | 推荐 1.2.x ➕ |

**Output**

| Service       | Version      |
|---------------|--------------|
| Elasticsearch | 推荐 7.10.x ➕  |
| Kafka         | 推荐 2.x ➕     |
| Redis         | 推荐 6.x ➕     |

## 🚀 快速开始
### 软件最大优势
#### 采集容器内自定义文件
- 阿里的SLS有个最大的优势，可以在Deployment中宣告pod容器内的文件路径，然后就会自动采集。
- Docker引擎可以很容易搜索pod路径，Containerd做起来比较费劲。
- 但这也是最吸引人的特性，如果只采集stdout，那随便什么软件loki、filebeat都可以，就没什么吸引力。
- 这个困扰了我很多年，终于在AI的加持下实现了：

例如我们要采集 Pod 内的文件 `/tmp/logtest.log`：
```yaml
    - env:
      - name: envlog_ngtest
        value: "/tmp/logtest.log"
```
该模式会尝试将容器内路径映射到宿主机路径（优先使用 volume mount，其次使用容器 overlay upperdir），并生成对应的 Filebeat `paths`。
然后发往ES、Kafka比较好，本软件优化了ES的字段，去掉了多余的字段，也便于阅读。
这也是本软件最大的特色！

### 确定参数配置
- LOG_PREFIX：日志前缀标识, 默认是envlog, 支持自定义
- LOG_BASE_DIR：日志存储目录（挂载到EnvLog容器内的路径），默认 `/var/log/containers`，缺省不用动
  - LOG_BASE_DIR 用来告诉 EnvLog “容器 stdout/stderr 日志文件在容器内哪个目录”，默认是 /var/log/containers。
  - 用途：当业务 Pod 里配置 envlog_xxx=stdout/stderr 时，把日志文件名模式（如 pod_ns_container-*.log）拼到 LOG_BASE_DIR 下生成 Filebeat 的 paths 进行采集。
- RUNTIME_TYPE：运行时类型，支持`docker` `containerd`，必选
- LOGGING_OUTPUT：日志输出类型，支持主流的`kafka` `elasticsearch` `redis` `file`等
- HOST_PATH_PREFIX：宿主机路径前缀（可选）。当采集容器内自定义文件路径时，用于将宿主机绝对路径映射为容器内可访问路径，例如挂载宿主机根目录到 `/host` 则设置为 `/host`。

**LOG_PREFIX 详细**
```yaml
            - name: LOG_PREFIX
              value: envlog
```

**LOG_BASE_DIR 详细**
```yaml
            - name: LOG_BASE_DIR
              value: "/var/log/containers"
```

**RUNTIME_TYPE 详细**
```yaml
            - name: RUNTIME_TYPE
              value: containerd
```

**LOGGING_OUTPUT 详细配置**

- elasticsearch
```yaml
            - name: LOGGING_OUTPUT
              value: elasticsearch
            - name: ELASTICSEARCH_HOST
              value: "192.168.1.190"
            - name: ELASTICSEARCH_PORT
              value: "9200"
```
- kafka
```yaml
            - name: LOGGING_OUTPUT
              value: kafka
            - name: KAFKA_BROKERS
              value: 192.168.1.190:9092
```
- redis
```yaml
            - name: LOGGING_OUTPUT
              value: redis
            - name: REDIS_HOST
              value: "192.168.1.190"
            - name: REDIS_PORT
              value: "6379"
            - name: REDIS_PASSWORD
              value: "redis@123."
```
- file
```yaml
            - name: LOGGING_OUTPUT
              value: file
            - name: FILE_PATH
              value: "/tmp/filebeat"
            - name: FILE_NAME
              value: "filebeat"
```

### 启动服务 要根据自己的实际情况修改envlog.yaml，镜像、docker or containerd、ES
```bash
kubectl apply -f ./deploy/kubernetes/envlog.yaml
```

### 运行测试用例
#### 前提条件
需要为每个被收集的`Controller`/`Pod`中, 注入日志采集前缀标志`${LOG_PREFIX}_{xxx}`的环境变量, 前缀标识取决于 EnvLog 服务的环境变量 LOG_PREFIX, 默认情况下是 envlog.
```yaml
        - env:
            - name: envlog_default-nginx
              value: stdout
```

#### 采集容器内自定义文件路径
例如采集 Pod 内 `/tmp/logtest.log`：
```yaml
    - env:
      - name: envlog_ngtest
        value: "/tmp/logtest.log"
```
该模式会尝试将容器内路径映射到宿主机路径（优先使用 volume mount，其次使用容器 overlay upperdir），并生成对应的 Filebeat `paths`。
#### 启动服务
```bash
kubectl apply -f ./deploy/kubernetes/nginx.yaml
```

然后去Elasticsearch的Stack Management，新建索引模式Create index pattern，选择：ngtest*，建立好
再去Discover，选择ngtest*，就可以看到日志了

## 🎸 支持
- 如果你觉得 EnvLog 还不错，可以通过 Star 来表示你的喜欢

