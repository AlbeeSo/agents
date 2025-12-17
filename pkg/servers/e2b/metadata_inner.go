package e2b

const (
	AlibabaPrefix = "alibabacloud.com"
)

func init() {
	BlackListPrefix = append(BlackListPrefix, AlibabaPrefix)
}
