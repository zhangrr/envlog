FROM registry.cn-hangzhou.aliyuncs.com/opsre/golang:1.21.9-alpine3.19 AS build

ENV GO111MODULE=on \
    CGO_ENABLED=0 \
    GOOS=linux \
    GOARCH=amd64 \
    GOPROXY=https://goproxy.cn,direct

COPY . /workspace

WORKDIR /workspace

RUN go mod tidy && \
    CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o envlog ./main.go && \
    chmod 777 envlog

FROM registry.js.design/library/filebeat:7.17.10_python2

COPY --from=build /workspace/envlog /usr/share/filebeat/envlog/envlog

COPY assets/entrypoint assets/filebeat/ assets/healthz /usr/share/filebeat/envlog/

RUN /usr/bin/chmod +x /usr/share/filebeat/envlog/envlog /usr/share/filebeat/envlog/healthz /usr/share/filebeat/envlog/config.filebeat

HEALTHCHECK CMD /usr/share/filebeat/envlog/healthz

WORKDIR /usr/share/filebeat/

ENV PILOT_TYPE=filebeat

ENTRYPOINT ["python2", "/usr/share/filebeat/envlog/entrypoint"]
