package storages

const (
	CSIPluginProxySocketFile = "/run/cnfs/alinas-mounter.sock"
)

func init() {
	driversConfig = map[string]string{
		// 当前CSI的底层的插件是拼写错误的，因此暂时保持一致，等CSI修正后改为准确的拼写。
		"mountPorxySocket": CSIPluginProxySocketFile,
	}
}
