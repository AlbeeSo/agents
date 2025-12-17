package credentials

import (
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestNewManagedTokenCredential(t *testing.T) {
	tests := []struct {
		name      string
		tokenType string
		wantErr   bool
	}{
		{
			name:      "ak",
			tokenType: "ak",
		}, {
			name:      "sts",
			tokenType: "sts",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			if tt.tokenType == "ak" {
				os.Setenv(EnvAccessKeyID, "test")
				os.Setenv(EnvAccessKeySecret, "test")
				defer func() {
					os.Unsetenv(EnvAccessKeyID)
					os.Unsetenv(EnvAccessKeySecret)
				}()
				cred, err := NewManagedTokenCredential()
				if err != nil {
					t.Errorf("NewManagedTokenCredential() error = %v", err)
					return
				}
				ak, err1 := cred.GetAccessKeyId()
				assert.Nil(t, err1)
				assert.Equal(t, "test", *ak)
				sk, err2 := cred.GetAccessKeySecret()
				assert.Nil(t, err2)
				assert.Equal(t, "test", *sk)
				token, err3 := cred.GetSecurityToken()
				assert.Nil(t, err3)
				assert.Nil(t, token)
				bearToken := cred.GetBearerToken()
				assert.Nil(t, bearToken)
			} else {
				cred, err := NewManagedTokenCredential()
				if err != nil {
					t.Errorf("NewManagedTokenCredential() error = %v", err)
					return
				}
				_, err1 := cred.GetAccessKeyId()
				assert.NotNil(t, err1)
				_, err2 := cred.GetAccessKeySecret()
				assert.NotNil(t, err2)
				token, err3 := cred.GetSecurityToken()
				assert.NotNil(t, err3)
				assert.Nil(t, token)
				bearToken := cred.GetBearerToken()
				assert.Nil(t, bearToken)
			}
		})
	}

}
