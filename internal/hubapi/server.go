package hubapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"github.com/opsway-io/monitoring/internal/check"
	"github.com/opsway-io/monitoring/internal/entities"
	"github.com/opsway-io/monitoring/pkg/hubsdk"
	"github.com/redis/go-redis/v9"
	"github.com/sirupsen/logrus"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type Server struct {
	echo   *echo.Echo
	db     *gorm.DB
	ch     *gorm.DB
	rdb    *redis.Client
	hubSDK *hubsdk.Client
	logger *logrus.Entry
}

func NewServer(
	db *gorm.DB,
	ch *gorm.DB,
	rdb *redis.Client,
	hubSDK *hubsdk.Client,
	logger *logrus.Entry,
) *Server {
	e := echo.New()
	e.HideBanner = true
	e.HidePort = true
	e.Use(middleware.Recover(), middleware.Logger())

	s := &Server{
		echo:   e,
		db:     db,
		ch:     ch,
		rdb:    rdb,
		hubSDK: hubSDK,
		logger: logger,
	}
	s.registerRoutes()
	return s
}

func (s *Server) StartLifecycleConsumer(ctx context.Context) {
	if s.hubSDK == nil || s.rdb == nil {
		return
	}
	s.hubSDK.SubscribeLifecycle(ctx, s.rdb, "monitoring", "monitoring-api", hubsdk.LifecycleHandlers{
		OnTeamDeleted: func(ctx context.Context, teamID uint, tenant string) error {
			return s.purgeTenantData(ctx, teamID)
		},
	})
}

func (s *Server) purgeTenantData(ctx context.Context, teamID uint) error {
	if s.db != nil {
		tables := []string{
			"monitor_assertions", "monitor_variables", "monitor_steps", "monitor_settings",
			"monitors", "heartbeats", "alert_triggers", "alert_rules",
			"escalation_jobs", "notification_jobs", "escalation_policies", "on_call_rotations",
			"incident_occurrences", "incident_comments", "incidents",
			"maintenance_comments", "maintenance_settings", "maintenances",
			"changelog_entries", "changelogs",
			"status_page_subscribers", "status_page_groups", "status_pages",
			"reports", "monitoring_tenant_settings",
		}
		for _, tbl := range tables {
			_ = s.db.WithContext(ctx).Exec(fmt.Sprintf("DELETE FROM %s WHERE team_id = ?", tbl), teamID).Error
		}
	}
	if s.ch != nil {
		_ = s.ch.WithContext(ctx).Exec("ALTER TABLE checks DELETE WHERE team_id = ?", teamID).Error
	}
	s.logger.WithField("teamId", teamID).Info("purged monitoring tenant data on hub.team.deleted")
	return nil
}

func (s *Server) registerRoutes() {
	s.echo.GET("/health", func(c echo.Context) error {
		return c.JSON(http.StatusOK, map[string]string{"status": "ok", "product": "monitoring"})
	})

	// Internal Hub Control-Plane Contracts (authenticated via Hub internal key)
	internal := s.echo.Group("/v1/internal", s.requireInternalAuth)
	internal.GET("/usage", s.handleInternalUsage)
	internal.GET("/catalog-resources", s.handleInternalCatalogResources)

	// Authenticated Product Routes (RS256 JWKS JWT or opsway_... API key)
	authed := s.echo.Group("/v1", s.hubSDK.AuthMiddleware())
	teamGroup := authed.Group("/teams/:teamId", hubsdk.RequireProduct("monitoring"))
	teamGroup.GET("/settings", s.handleGetTenantSettings)
	teamGroup.PUT("/settings", s.handlePutTenantSettings, hubsdk.RequireRole("ADMIN"))
	teamGroup.GET("/monitors", s.handleListMonitors)
	teamGroup.POST("/monitors", s.handleCreateMonitor)
	teamGroup.GET("/monitors/:monitorId", s.handleGetMonitor)
	teamGroup.PUT("/monitors/:monitorId", s.handleUpdateMonitor)
	teamGroup.DELETE("/monitors/:monitorId", s.handleDeleteMonitor)
	teamGroup.GET("/incidents", s.handleListIncidents)
	teamGroup.GET("/incidents/analytics", s.handleIncidentAnalytics)
	teamGroup.GET("/incidents/:incidentId", s.handleGetIncident)
	teamGroup.PATCH("/incidents/:incidentId/acknowledge", s.handleAcknowledgeIncident)
	teamGroup.PATCH("/incidents/:incidentId/resolved", s.handleResolveIncident)
	teamGroup.GET("/reports", s.handleListReports)
	teamGroup.POST("/reports", s.handleCreateReport)
	teamGroup.GET("/reports/:reportId", s.handleGetReport)
	teamGroup.DELETE("/reports/:reportId", s.handleDeleteReport)
	teamGroup.GET("/status-pages", s.handleListStatusPages)
	teamGroup.GET("/maintenance", s.handleListMaintenance)
	teamGroup.GET("/heartbeats", s.handleListHeartbeats)

	// Native Monitoring MCP Server (called directly or federated via Hub /v1/mcp)
	s.echo.POST("/mcp", s.handleMCP, s.hubSDK.AuthMiddleware(), hubsdk.RequireProduct("monitoring"))
}

func (s *Server) requireInternalAuth(next echo.HandlerFunc) echo.HandlerFunc {
	return func(c echo.Context) error {
		expected := s.hubSDK.InternalKey()
		if expected != "" && strings.TrimSpace(c.Request().Header.Get("Authorization")) != "Bearer "+expected {
			return echo.ErrUnauthorized
		}
		return next(c)
	}
}

func parseTenantParam(raw string) uint {
	t := strings.TrimSpace(raw)
	if strings.HasPrefix(t, "team_") {
		if parsed, err := strconv.ParseUint(strings.TrimPrefix(t, "team_"), 10, 64); err == nil {
			return uint(parsed)
		}
	} else if parsed, err := strconv.ParseUint(t, 10, 64); err == nil {
		return uint(parsed)
	}
	return 0
}

// handleInternalUsage implements Pillar 3: GET /v1/internal/usage?tenant=team_<id>&from=...&to=...
func (s *Server) handleInternalUsage(c echo.Context) error {
	tenant := strings.TrimSpace(c.QueryParam("tenant"))
	teamID := parseTenantParam(tenant)
	if teamID == 0 {
		return echo.ErrBadRequest
	}
	ctx := c.Request().Context()

	var monitorCount, statusPageCount, heartbeatCount, incidentCount, subscriberCount int64
	if s.db != nil {
		_ = s.db.WithContext(ctx).Table("monitors").Where("team_id = ?", teamID).Count(&monitorCount).Error
		_ = s.db.WithContext(ctx).Table("status_pages").Where("team_id = ?", teamID).Count(&statusPageCount).Error
		_ = s.db.WithContext(ctx).Table("heartbeats").Where("team_id = ?", teamID).Count(&heartbeatCount).Error
		_ = s.db.WithContext(ctx).Table("incidents").Where("team_id = ?", teamID).Count(&incidentCount).Error
		_ = s.db.WithContext(ctx).Table("status_page_subscribers").Where("team_id = ?", teamID).Count(&subscriberCount).Error
	}

	var probeExecutions int64
	dailySeries := []hubsdk.DailyProductMetric{}
	topConsumers := []map[string]interface{}{}
	if s.ch != nil {
		_ = s.ch.WithContext(ctx).Table("checks").Where("team_id = ?", teamID).Count(&probeExecutions).Error
		var rows []struct {
			Day    string `gorm:"column:day"`
			Probes int64  `gorm:"column:probes"`
		}
		_ = s.ch.WithContext(ctx).
			Raw(`SELECT toString(toDate(created_at)) AS day, count() AS probes FROM checks WHERE team_id = ? AND created_at >= now() - INTERVAL 30 DAY GROUP BY day ORDER BY day ASC`, teamID).
			Scan(&rows).Error
		for _, r := range rows {
			dailySeries = append(dailySeries, hubsdk.DailyProductMetric{
				Date:    r.Day,
				Metrics: map[string]int64{"probes": r.Probes},
			})
		}

		var topRows []struct {
			MonitorID uint64 `gorm:"column:monitor_id"`
			Probes    int64  `gorm:"column:probes"`
		}
		_ = s.ch.WithContext(ctx).
			Raw(`SELECT monitor_id, count() AS probes FROM checks WHERE team_id = ? AND created_at >= now() - INTERVAL 30 DAY GROUP BY monitor_id ORDER BY probes DESC LIMIT 10`, teamID).
			Scan(&topRows).Error
		for _, r := range topRows {
			topConsumers = append(topConsumers, map[string]interface{}{
				"monitorId": r.MonitorID,
				"probes":    r.Probes,
			})
		}
	}

	return c.JSON(http.StatusOK, hubsdk.ProductUsageSnapshot{
		Product: "monitoring",
		Tenant:  fmt.Sprintf("team_%d", teamID),
		TeamID:  teamID,
		UsedQuotas: map[string]float64{
			"monitors":     float64(monitorCount),
			"status_pages": float64(statusPageCount),
		},
		Stats: map[string]int64{
			"probeExecutions":       probeExecutions,
			"activeHeartbeats":      heartbeatCount,
			"incidentsOpened":       incidentCount,
			"statusPageSubscribers": subscriberCount,
		},
		DailySeries:  dailySeries,
		TopConsumers: topConsumers,
	})
}

// handleInternalCatalogResources implements Pillar 6: GET /v1/internal/catalog-resources?tenant=team_<id>
func (s *Server) handleInternalCatalogResources(c echo.Context) error {
	teamID := parseTenantParam(c.QueryParam("tenant"))
	if teamID == 0 {
		return echo.ErrBadRequest
	}
	var monitors []struct {
		ID   uint   `json:"id"`
		Name string `json:"name"`
	}
	if s.db != nil {
		_ = s.db.WithContext(c.Request().Context()).Table("monitors").Select("id, name").Where("team_id = ?", teamID).Order("name asc").Find(&monitors).Error
	}
	return c.JSON(http.StatusOK, map[string]interface{}{
		"product":   "monitoring",
		"teamId":    teamID,
		"resources": monitors,
	})
}

func (s *Server) handleGetTenantSettings(c echo.Context) error {
	id, _ := hubsdk.GetIdentity(c)
	var settings entities.MonitoringTenantSettings
	err := s.db.WithContext(c.Request().Context()).Where("team_id = ?", id.TeamID).First(&settings).Error
	if err != nil {
		settings = entities.MonitoringTenantSettings{
			TeamID:              id.TeamID,
			RetentionDays:       30,
			WeeklyReportEnabled: true,
		}
	}
	return c.JSON(http.StatusOK, settings)
}

func (s *Server) handlePutTenantSettings(c echo.Context) error {
	id, _ := hubsdk.GetIdentity(c)
	var req struct {
		RetentionDays       *int  `json:"retentionDays"`
		WeeklyReportEnabled *bool `json:"weeklyReportEnabled"`
	}
	if err := c.Bind(&req); err != nil {
		return echo.ErrBadRequest
	}

	maxRetention := 365
	if qs, err := s.hubSDK.GetQuotaState(c.Request().Context(), id.TenantID, "monitoring"); err == nil && qs != nil {
		if v, ok := qs.Limits["maxRetentionDays"].(float64); ok && int(v) > 0 {
			maxRetention = int(v)
		}
	}

	settings := entities.MonitoringTenantSettings{
		TeamID:              id.TeamID,
		RetentionDays:       30,
		WeeklyReportEnabled: true,
	}
	_ = s.db.WithContext(c.Request().Context()).Where("team_id = ?", id.TeamID).First(&settings).Error
	if req.RetentionDays != nil {
		if *req.RetentionDays < 1 || *req.RetentionDays > maxRetention {
			return c.JSON(http.StatusPaymentRequired, map[string]interface{}{
				"code":       "UPGRADE_REQUIRED",
				"message":    fmt.Sprintf("Retention exceeds your plan limit (%d days). Upgrade in Opsway Hub.", maxRetention),
				"upgradeUrl": "https://my.opsway.eu/billing?product=monitoring",
			})
		}
		settings.RetentionDays = *req.RetentionDays
	}
	if req.WeeklyReportEnabled != nil {
		settings.WeeklyReportEnabled = *req.WeeklyReportEnabled
	}

	if err := s.db.WithContext(c.Request().Context()).Clauses(clause.OnConflict{UpdateAll: true}).Create(&settings).Error; err != nil {
		return echo.ErrInternalServerError
	}
	return c.JSON(http.StatusOK, settings)
}

func (s *Server) handleListMonitors(c echo.Context) error {
	id, _ := hubsdk.GetIdentity(c)
	rows := []map[string]interface{}{}
	if s.db != nil {
		_ = s.db.WithContext(c.Request().Context()).Table("monitors").Where("team_id = ?", id.TeamID).Order("id desc").Limit(100).Find(&rows).Error
	}
	if rows == nil {
		rows = []map[string]interface{}{}
	}
	return c.JSON(http.StatusOK, map[string]interface{}{"monitors": rows, "totalCount": len(rows)})
}

func (s *Server) handleListIncidents(c echo.Context) error {
	id, _ := hubsdk.GetIdentity(c)
	rows := []map[string]interface{}{}
	if s.db != nil {
		_ = s.db.WithContext(c.Request().Context()).Table("incidents").Where("team_id = ?", id.TeamID).Order("id desc").Limit(100).Find(&rows).Error
	}
	if rows == nil {
		rows = []map[string]interface{}{}
	}
	return c.JSON(http.StatusOK, map[string]interface{}{"incidents": rows, "totalCount": len(rows)})
}

func (s *Server) handleMCP(c echo.Context) error {
	id, _ := hubsdk.GetIdentity(c)
	var rpc struct {
		JSONRPC string                 `json:"jsonrpc"`
		ID      interface{}            `json:"id"`
		Method  string                 `json:"method"`
		Params  map[string]interface{} `json:"params"`
	}
	if err := json.NewDecoder(c.Request().Body).Decode(&rpc); err != nil {
		return echo.ErrBadRequest
	}
	switch rpc.Method {
	case "tools/list":
		return c.JSON(http.StatusOK, map[string]interface{}{
			"jsonrpc": "2.0",
			"id":      rpc.ID,
			"result": map[string]interface{}{
				"tools": []map[string]interface{}{
					{"name": "monitoring.list_monitors", "description": "List uptime monitors for the active team"},
					{"name": "monitoring.get_incidents", "description": "List recent incidents for the active team"},
					{"name": "monitoring.get_checks", "description": "Fetch recent probe check telemetry from ClickHouse"},
				},
			},
		})
	case "tools/call":
		toolName, _ := rpc.Params["name"].(string)
		switch toolName {
		case "monitoring.list_monitors":
			var rows []map[string]interface{}
			if s.db != nil {
				_ = s.db.WithContext(c.Request().Context()).Table("monitors").Where("team_id = ?", id.TeamID).Limit(50).Find(&rows).Error
			}
			raw, _ := json.Marshal(rows)
			return c.JSON(http.StatusOK, map[string]interface{}{
				"jsonrpc": "2.0",
				"id":      rpc.ID,
				"result":  map[string]interface{}{"content": []map[string]string{{"type": "text", "text": string(raw)}}},
			})
		case "monitoring.get_incidents":
			var rows []map[string]interface{}
			if s.db != nil {
				_ = s.db.WithContext(c.Request().Context()).Table("incidents").Where("team_id = ?", id.TeamID).Order("id desc").Limit(25).Find(&rows).Error
			}
			raw, _ := json.Marshal(rows)
			return c.JSON(http.StatusOK, map[string]interface{}{
				"jsonrpc": "2.0",
				"id":      rpc.ID,
				"result":  map[string]interface{}{"content": []map[string]string{{"type": "text", "text": string(raw)}}},
			})
		case "monitoring.get_checks":
			var checks []check.Check
			if s.ch != nil {
				_ = s.ch.WithContext(c.Request().Context()).Table("checks").Where("team_id = ?", id.TeamID).Order("created_at desc").Limit(25).Find(&checks).Error
			}
			raw, _ := json.Marshal(checks)
			return c.JSON(http.StatusOK, map[string]interface{}{
				"jsonrpc": "2.0",
				"id":      rpc.ID,
				"result":  map[string]interface{}{"content": []map[string]string{{"type": "text", "text": string(raw)}}},
			})
		}
	}
	return c.JSON(http.StatusOK, map[string]interface{}{
		"jsonrpc": "2.0",
		"id":      rpc.ID,
		"error":   map[string]interface{}{"code": -32601, "message": "Method not found"},
	})
}

func (s *Server) Start(port int) error {
	if port <= 0 {
		port = 8080
	}
	return s.echo.Start(fmt.Sprintf(":%d", port))
}

func (s *Server) Shutdown(ctx context.Context) error {
	return s.echo.Shutdown(ctx)
}

var _ = time.Now
