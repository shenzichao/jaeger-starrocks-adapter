package starrocks_test

import (
	"errors"
	"testing"

	"github.com/shenzichao/jaeger-starrocks-adapter/internal/storage/starrocks"
	"github.com/stretchr/testify/require"
)

func TestStarRocksConfigValidate(t *testing.T) {
	tests := []struct {
		name    string
		set     bool
		config  starrocks.Config
		wantErr error
		check   func(*testing.T, starrocks.Config)
	}{
		{
			name:    "missing block",
			wantErr: starrocks.ErrConfigMissing,
		},
		{
			name:    "present block without host",
			set:     true,
			wantErr: starrocks.ErrConfigInvalid,
		},
		{
			name: "defaults ports and user",
			set:  true,
			config: starrocks.Config{
				Host: "fe.internal",
			},
			check: func(t *testing.T, got starrocks.Config) {
				require.Equal(t, 9030, got.MySQLPort)
				require.Equal(t, 8030, got.HTTPPort)
				require.Equal(t, "root", got.User)
			},
		},
		{
			name: "rejects invalid mysql port",
			set:  true,
			config: starrocks.Config{
				Host:      "fe.internal",
				MySQLPort: 70000,
			},
			wantErr: starrocks.ErrConfigInvalid,
		},
		{
			name: "rejects identical ports",
			set:  true,
			config: starrocks.Config{
				Host:      "fe.internal",
				MySQLPort: 8030,
				HTTPPort:  8030,
			},
			wantErr: starrocks.ErrConfigInvalid,
		},
		{
			name: "rejects unsafe database identifier",
			set:  true,
			config: starrocks.Config{
				Host:     "fe.internal",
				Database: "jaeger`; DROP DATABASE jaeger",
			},
			wantErr: starrocks.ErrConfigInvalid,
		},
		{
			name: "rejects CA without TLS",
			set:  true,
			config: starrocks.Config{
				Host:                   "fe.internal",
				StarRocksTLSCAFile:     "/certs/ca.pem",
				StarRocksTLSEnabled:    false,
				StreamLoadMaxRedirects: 5,
			},
			wantErr: starrocks.ErrConfigInvalid,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.config
			err := got.Validate(tt.set)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			if tt.check != nil {
				tt.check(t, got)
			}
		})
	}
}

func TestConfigErrorsAreDistinct(t *testing.T) {
	require.False(t, errors.Is(starrocks.ErrConfigMissing, starrocks.ErrConfigInvalid))
}
