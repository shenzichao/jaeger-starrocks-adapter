package health_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/shenzichao/jaeger-starrocks-adapter/internal/server/health"
	"github.com/stretchr/testify/require"
)

func TestHealthEndpoints(t *testing.T) {
	tests := []struct {
		name           string
		path           string
		config         health.ConfigStatus
		downstream     health.DownstreamStatus
		wantCode       int
		wantBodyFields map[string]any
	}{
		{
			name:       "live is always 200 when alive",
			path:       "/healthz/live",
			config:     health.ConfigValid,
			downstream: health.DownstreamReady,
			wantCode:   http.StatusOK,
			wantBodyFields: map[string]any{
				"status": "alive",
			},
		},
		{
			name:       "config ready when valid",
			path:       "/healthz/ready/config",
			config:     health.ConfigValid,
			downstream: health.DownstreamReady,
			wantCode:   http.StatusOK,
			wantBodyFields: map[string]any{
				"status": "ready",
				"config": "valid",
			},
		},
		{
			name:       "config not ready when missing",
			path:       "/healthz/ready/config",
			config:     health.ConfigMissing,
			wantCode:   http.StatusServiceUnavailable,
			wantBodyFields: map[string]any{
				"status": "not_ready",
				"config": "missing",
			},
		},
		{
			name:       "config not ready when invalid",
			path:       "/healthz/ready/config",
			config:     health.ConfigInvalid,
			wantCode:   http.StatusServiceUnavailable,
			wantBodyFields: map[string]any{
				"status": "not_ready",
				"config": "invalid",
			},
		},
		{
			name:       "downstream ready",
			path:       "/healthz/ready/downstream",
			config:     health.ConfigValid,
			downstream: health.DownstreamReady,
			wantCode:   http.StatusOK,
			wantBodyFields: map[string]any{
				"status":     "ready",
				"downstream": "ready",
			},
		},
		{
			name:       "downstream unreachable is 503",
			path:       "/healthz/ready/downstream",
			config:     health.ConfigValid,
			downstream: health.DownstreamMySQLUnreachable,
			wantCode:   http.StatusServiceUnavailable,
			wantBodyFields: map[string]any{
				"status":     "not_ready",
				"downstream": "mysql_unreachable",
			},
		},
		{
			name:       "status aggregates all dimensions",
			path:       "/healthz/status",
			config:     health.ConfigInvalid,
			downstream: health.DownstreamFENotReady,
			wantCode:   http.StatusOK,
			wantBodyFields: map[string]any{
				"liveness":             "alive",
				"config_readiness":     "invalid",
				"downstream_readiness": "fe_not_ready",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := health.NewHealth()
			h.SetLive(true)
			h.SetConfig(tt.config)
			h.SetDownstream(tt.downstream)

			req := httptest.NewRequest(http.MethodGet, tt.path, nil)
			rec := httptest.NewRecorder()
			h.Handler().ServeHTTP(rec, req)

			require.Equal(t, tt.wantCode, rec.Code)

			var body map[string]any
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
			for k, v := range tt.wantBodyFields {
				require.Equal(t, v, body[k], "field %q", k)
			}
		})
	}
}

func TestHealthDistinctConfigStatesAreObservable(t *testing.T) {
	for _, status := range []health.ConfigStatus{health.ConfigValid, health.ConfigMissing, health.ConfigInvalid} {
		h := health.NewHealth()
		h.SetConfig(status)
		require.Equal(t, status, h.Status().Config)
	}
}
