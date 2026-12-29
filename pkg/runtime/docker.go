package runtime

import (
	"fmt"

	docker "github.com/docker/docker/client"
)

// NewDockerClient builds a client from DOCKER_HOST/DOCKER_* env and
// negotiates the API version with the daemon on the first request.
// Setting DOCKER_API_VERSION pins the version and disables negotiation.
// A failed ping (daemon down) does not fix the version; negotiation is
// retried on the next request.
func NewDockerClient() *docker.Client {
	cli, err := docker.NewClientWithOpts(docker.FromEnv, docker.WithAPIVersionNegotiation())
	if err != nil {
		panic(fmt.Sprintf("Error: Create docker client failed, %s", err.Error()))
	}

	return cli
}
