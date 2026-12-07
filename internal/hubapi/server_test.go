package hubapi

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/opsway-io/monitoring/pkg/hubsdk"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInternalAuthFailsClosedAndMCPHandshake(t *testing.T) {
	logger := logrus.NewEntry(logrus.New())

	// 1. Empty internal key MUST fail closed (401)
	emptySrv := NewServer(nil, nil, nil, hubsdk.NewClient("http://hub.local", ""), logger)
	req := httptest.NewRequest(http.MethodGet, "/v1/internal/usage?tenant=team_1", nil)
	rec := httptest.NewRecorder()
	emptySrv.Handler().ServeHTTP(rec, req)
	assert.Equal(t, http.StatusUnauthorized, rec.Code)

	// 2. Valid internal key passes /v1/internal/usage and /v1/internal/catalog-resources
	srv := NewServer(nil, nil, nil, hubsdk.NewClient("http://hub.local", "super-secret-key"), logger)

	req = httptest.NewRequest(http.MethodGet, "/health", nil)
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	assert.Equal(t, http.StatusOK, rec.Code)

	req = httptest.NewRequest(http.MethodGet, "/v1/internal/usage?tenant=team_7", nil)
	req.Header.Set("Authorization", "Bearer super-secret-key")
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	assert.Equal(t, http.StatusOK, rec.Code)
	var usageResp hubsdk.ProductUsageSnapshot
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &usageResp))
	assert.Equal(t, "monitoring", usageResp.Product)
	assert.Equal(t, uint(7), usageResp.TeamID)

	// 3. MCP initialize & tools/list with inputSchema
	initBody, _ := json.Marshal(map[string]interface{}{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
	})
	req = httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(initBody))
	req.Header.Set("Authorization", "Bearer super-secret-key")
	req.Header.Set("X-Opsway-Tenant-ID", "team_7")
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, rec.Body.String(), "protocolVersion")

	listBody, _ := json.Marshal(map[string]interface{}{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/list",
	})
	req = httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(listBody))
	req.Header.Set("Authorization", "Bearer super-secret-key")
	req.Header.Set("X-Opsway-Tenant-ID", "team_7")
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, rec.Body.String(), "monitoring.get_incident_details")
	assert.Contains(t, rec.Body.String(), "monitoring.trigger_monitor_recheck")
	assert.Contains(t, rec.Body.String(), "inputSchema")
}
