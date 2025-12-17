package credentials

import (
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/alibabacloud-go/tea/tea"
	alicred "github.com/aliyun/credentials-go/credentials"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"

	"gitlab.alibaba-inc.com/serverlessinfra/security-crypto-sdk/pkg/crypto"
)

const (
	// the secret mount file
	DefaultTokenPath          = "/var/addon/token-config"
	EnvAccessKeyID     string = "ACCESS_KEY_ID"
	EnvAccessKeySecret string = "ACCESS_KEY_SECRET"
	EnvTokenConfigPath string = "TOKEN_CONFIG_PATH"
)

// ManageTokens 定义资源账号 和 角色扮演账号
type ManageTokens struct {
	AccessKeyID     string
	AccessKeySecret string
	SecurityToken   string
	Expiration      time.Time
}

func ParseManagedTokens(content []byte) (ManageTokens, error) {
	token := &crypto.RamToken{}
	err := json.Unmarshal(content, token)
	if err != nil {
		return ManageTokens{}, fmt.Errorf("error unmarshal token config: %w", err)
	}
	token, err = crypto.RamTokenDecrypt(token)
	if err != nil {
		return ManageTokens{}, fmt.Errorf("failed to decode RAM Token: %w", err)
	}

	parsed := ManageTokens{
		AccessKeyID:     token.AccessKeyId,
		AccessKeySecret: token.AccessKeySecret,
		SecurityToken:   token.SecurityToken,
	}

	if token.Expiration != "" {
		parsed.Expiration, err = time.Parse(time.RFC3339, token.Expiration)
		if err != nil {
			return ManageTokens{}, fmt.Errorf("parse expiration failed: %w", err)
		}
	}

	return parsed, nil
}

type ManagedTokenType int

const (
	AccountToken ManagedTokenType = iota
)

type ManagedTokenCredential struct {
	tokens     ManageTokens
	tokenPath  string
	tokenType  ManagedTokenType
	reloadTime time.Time
	clock      clock.PassiveClock
	mu         sync.RWMutex
}

func (m *ManagedTokenCredential) reloadToken() (tokenErr error) {
	defer func() {
		klog.InfoS("reload token", "path", m.tokenPath, "err", tokenErr)
	}()
	encodedTokens, err := os.ReadFile(m.tokenPath)
	if err != nil {
		return fmt.Errorf("failed to read token config: %w", err)
	}

	var tokens ManageTokens
	switch m.tokenType {
	case AccountToken:
		tokens, err = ParseManagedTokens(encodedTokens)
	default:
		return fmt.Errorf("unknown token type: %d", m.tokenType)
	}
	if err != nil {
		return err
	}
	m.tokens = tokens
	m.reloadTime = m.clock.Now()

	if m.tokens.Expiration.IsZero() {
		klog.InfoS("token is not expiring")
	} else if m.tokens.Expiration.Before(m.reloadTime) {
		klog.InfoS("token already expired on load", "expire", m.tokens.Expiration)
	}

	return nil
}

// reload token every 5 minutes, or 10 minutes before expiration
func shouldReload(now, reload, expire time.Time) bool {
	if now.After(reload.Add(5 * time.Minute)) {
		return true
	}
	if !expire.IsZero() && expire.Before(now.Add(10*time.Minute)) {
		return true
	}
	return false
}

func (m *ManagedTokenCredential) reloadTokenIfNeeded() error {
	now := m.clock.Now()

	m.mu.RLock()
	if !shouldReload(now, m.reloadTime, m.tokens.Expiration) {
		m.mu.RUnlock()
		return nil
	}
	m.mu.RUnlock()
	m.mu.Lock()
	defer m.mu.Unlock()
	if !shouldReload(now, m.reloadTime, m.tokens.Expiration) {
		return nil
	}
	return m.reloadToken()
}

func GetManagedTokenPath() string {
	tokenPath := os.Getenv(EnvTokenConfigPath)
	if len(tokenPath) == 0 {
		tokenPath = DefaultTokenPath
	}
	return tokenPath
}

func NewManagedTokenCredential() (alicred.Credential, error) {
	clk := clock.RealClock{}
	tokenPath := GetManagedTokenPath()
	tokenType := AccountToken
	c := &ManagedTokenCredential{
		clock:     clk,
		tokenType: tokenType,
		tokenPath: tokenPath,
	}
	return c, nil
}

func (m *ManagedTokenCredential) GetType() *string {
	if m.tokens.SecurityToken != "" {
		return tea.String("sts")
	} else {
		return tea.String("access_key")
	}
}

func (m *ManagedTokenCredential) GetCredential() (*alicred.CredentialModel, error) {
	ak := os.Getenv(EnvAccessKeyID)
	sk := os.Getenv(EnvAccessKeySecret)
	// ak/sk
	if ak != "" && sk != "" {
		return &alicred.CredentialModel{AccessKeyId: &ak, AccessKeySecret: &sk}, nil
	}
	err := m.reloadTokenIfNeeded()
	if err != nil {
		return nil, err
	}

	m.mu.RLock()
	defer m.mu.RUnlock()
	cred := &alicred.CredentialModel{
		Type:            m.GetType(),
		AccessKeyId:     &m.tokens.AccessKeyID,
		AccessKeySecret: &m.tokens.AccessKeySecret,
	}
	if m.tokens.SecurityToken != "" {
		cred.SecurityToken = &m.tokens.SecurityToken
	}
	return cred, nil
}

func (o *ManagedTokenCredential) GetAccessKeyId() (*string, error) {
	c, err := o.GetCredential()
	if err != nil {
		return nil, err
	}
	return c.AccessKeyId, nil
}

func (o *ManagedTokenCredential) GetAccessKeySecret() (*string, error) {
	c, err := o.GetCredential()
	if err != nil {
		return nil, err
	}
	return c.AccessKeySecret, nil
}

func (o *ManagedTokenCredential) GetSecurityToken() (*string, error) {
	c, err := o.GetCredential()
	if err != nil {
		return nil, err
	}
	return c.SecurityToken, nil
}

func (o *ManagedTokenCredential) GetBearerToken() *string {
	c, err := o.GetCredential()
	if err != nil {
		return nil
	}
	return c.BearerToken
}
