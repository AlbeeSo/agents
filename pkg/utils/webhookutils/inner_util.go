package webhookutils

var version string

func SetVersion(v string) {
	version = v
}

func GetVersion() string {
	return version
}
