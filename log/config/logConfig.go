package config

type LogConfig struct {
	Name         string
	InputType    string
	Paths        []string
	Tags         map[string]string
	EstimateTime bool
	Stdout       bool
}
