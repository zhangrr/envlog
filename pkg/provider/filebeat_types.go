package provider

import (
	"fmt"
)

const (
	FilebeatBaseConf = "/usr/share/filebeat"
	FilebeatExecCmd  = FilebeatBaseConf + "/filebeat"
	FilebeatConfFile = FilebeatBaseConf + "/filebeat.yml"
	FilebeatConfDir  = FilebeatBaseConf + "/inputs.d"
)

// GetConfPath get configuration path <ConfDir>/${container}.yml
func (f *FilebeatPointer) GetConfPath(container string) string {
	return fmt.Sprintf("%s/%s.yml", f.ConfDir, container)
}

// GetBaseConf returns plugin root directory
func (f *FilebeatPointer) GetBaseConf() string {
	return FilebeatBaseConf
}

// GetConfHome returns configuration directory
func (f *FilebeatPointer) GetConfHome() string {
	return f.ConfDir
}
