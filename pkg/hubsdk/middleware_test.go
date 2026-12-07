package hubsdk

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAPIKeyScopeAndRoleEnforcement(t *testing.T) {
	hubSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/v1/internal/validate-api-key", r.URL.Path)
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		switch body["apiKey"] {
		case "opsway_readonly_key":
			_ = json.NewEncoder(w).Encode(ValidateAPIKeyResponse{
				Valid:  true,
				TeamID: 42,
				Tenant: "team_42",
				Scopes: []string{"read"},
				Entitlements: map[string]EntitlementClaim{
					"monitoring": {Enabled: true, Tier: "PRO"},
				},
			})
		case "opsway_admin_key":
			_ = json.NewEncoder(w).Encode(ValidateAPIKeyResponse{
				Valid:  true,
				TeamID: 42,
				Tenant: "team_42",
				Scopes: []string{"admin"},
				Entitlements: map[string]EntitlementClaim{
					"monitoring": {Enabled: true, Tier: "PRO"},
				},
			})
		case "opsway_disabled_product":
			_ = json.NewEncoder(w).Encode(ValidateAPIKeyResponse{
				Valid:  true,
				TeamID: 42,
				Tenant: "team_42",
				Scopes: []string{"all"},
				Entitlements: map[string]EntitlementClaim{
					"monitoring": {Enabled: false, Tier: "FREE"},
				},
			})
		default:
			_ = json.NewEncoder(w).Encode(ValidateAPIKeyResponse{Valid: false})
		}
	}))
	defer hubSrv.Close()

	client := NewClient(hubSrv.URL, "secret-internal-key")

	e := echo.New()
	g := e.Group("/v1/teams/:teamId", client.AuthMiddleware(), RequireProduct("monitoring"))
	g.GET("/read", func(c echo.Context) error { return c.String(http.StatusOK, "ok") }, RequireScope("read"))
	g.POST("/write", func(c echo.Context) error { return c.String(http.StatusOK, "written") }, RequireRole("ADMIN"))

	// Read-only API key can read, CANNOT write, CANNOT access another team
	req := httptest.NewRequest(http.MethodGet, "/v1/teams/42/read", nil)
	req.Header.Set("Authorization", "Bearer opsway_readonly_key")
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusOK, rec.Code)

	req = httptest.NewRequest(http.MethodPost, "/v1/teams/42/write", nil)
	req.Header.Set("Authorization", "Bearer opsway_readonly_key")
	rec = httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusForbidden, rec.Code)

	req = httptest.NewRequest(http.MethodGet, "/v1/teams/99/read", nil)
	req.Header.Set("Authorization", "Bearer opsway_readonly_key")
	rec = httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusForbidden, rec.Code)

	// Admin API key can write
	req = httptest.NewRequest(http.MethodPost, "/v1/teams/42/write", nil)
	req.Header.Set("Authorization", "Bearer opsway_admin_key")
	rec = httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusOK, rec.Code)

	// Disabled product entitlement returns 403 PRODUCT_DISABLED
	req = httptest.NewRequest(http.MethodGet, "/v1/teams/42/read", nil)
	req.Header.Set("Authorization", "Bearer opsway_disabled_product")
	rec = httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusForbidden, rec.Code)
	assert.Contains(t, rec.Body.String(), "PRODUCT_DISABLED")
}
