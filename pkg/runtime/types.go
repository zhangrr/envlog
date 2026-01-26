package runtime

import (
	"os"
	"strings"
)

const (
	KubernetesPodName            = "io.kubernetes.pod.name"
	KubernetesContainerName      = "io.kubernetes.container.name"
	KubernetesContainerNamespace = "io.kubernetes.pod.namespace"
)

func putIfNotEmpty(store map[string]string, key, value string) {
	if key == "" || value == "" {
		return
	}
	store[key] = value
}

func BuildContainerLabels(labels map[string]string) map[string]string {
	c := make(map[string]string)
	pod := labels[KubernetesPodName]
	putIfNotEmpty(c, "k8s_pod", pod)
	putIfNotEmpty(c, "k8s_pod_namespace", labels[KubernetesContainerNamespace])
	putIfNotEmpty(c, "k8s_deploy_name", deriveDeployNameFromPod(pod))
	putIfNotEmpty(c, "k8s_node_name", os.Getenv("NODE_NAME"))
	return c
}

func deriveDeployNameFromPod(pod string) string {
	pod = strings.TrimSpace(pod)
	if pod == "" {
		return ""
	}

	parts := strings.Split(pod, "-")
	// Deployment/ReplicaSet pod: <deploy>-<rsHash>-<podId>
	if len(parts) >= 3 {
		rsHash := parts[len(parts)-2]
		podID := parts[len(parts)-1]
		if len(podID) == 5 && len(rsHash) >= 6 && len(rsHash) <= 12 {
			return strings.Join(parts[:len(parts)-2], "-")
		}
	}

	// StatefulSet pod: <name>-<ordinal>
	if len(parts) >= 2 {
		last := parts[len(parts)-1]
		if last != "" && isAllDigits(last) {
			return strings.Join(parts[:len(parts)-1], "-")
		}
	}

	return pod
}

func isAllDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return s != ""
}
