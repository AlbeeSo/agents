package storages

const (
	CSIPluginProxySocketFile = "/run/cnfs/alinas-mounter.sock"
)

func init() {
	driversConfig = map[string]string{
		"mountProxySocket": CSIPluginProxySocketFile,
	}
}
