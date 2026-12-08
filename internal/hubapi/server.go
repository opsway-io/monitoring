package hubapi

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"github.com/opsway-io/monitoring/internal/alerting"
	"github.com/opsway-io/monitoring/internal/changelog"
	"github.com/opsway-io/monitoring/internal/check"
	"github.com/opsway-io/monitoring/internal/entities"
	"github.com/opsway-io/monitoring/internal/escalation"
	"github.com/opsway-io/monitoring/internal/event"
	"github.com/opsway-io/monitoring/internal/event/events"
	"github.com/opsway-io/monitoring/internal/heartbeats"
	"github.com/opsway-io/monitoring/internal/incident"
	"github.com/opsway-io/monitoring/internal/k8s"
	"github.com/opsway-io/monitoring/internal/maintenance"
	"github.com/opsway-io/monitoring/internal/monitor"
	"github.com/opsway-io/monitoring/internal/notification/email"
	"github.com/opsway-io/monitoring/internal/prober"
	"github.com/opsway-io/monitoring/internal/report"
	ctrlAlerting "github.com/opsway-io/monitoring/internal/rest/controllers/alerting"
	ctrlChangelogs "github.com/opsway-io/monitoring/internal/rest/controllers/changelogs"
	ctrlEscalation "github.com/opsway-io/monitoring/internal/rest/controllers/escalation"
	ctrlHeartbeats "github.com/opsway-io/monitoring/internal/rest/controllers/heartbeats"
	ctrlIncidents "github.com/opsway-io/monitoring/internal/rest/controllers/incidents"
	ctrlMaintenance "github.com/opsway-io/monitoring/internal/rest/controllers/maintenance"
	ctrlMetrics "github.com/opsway-io/monitoring/internal/rest/controllers/metrics"
	ctrlMonitors "github.com/opsway-io/monitoring/internal/rest/controllers/monitors"
	ctrlProber "github.com/opsway-io/monitoring/internal/rest/controllers/prober"
	ctrlReports "github.com/opsway-io/monitoring/internal/rest/controllers/reports"
	ctrlStatusPages "github.com/opsway-io/monitoring/internal/rest/controllers/statuspages"
	"github.com/opsway-io/monitoring/internal/rest/helpers"
	"github.com/opsway-io/monitoring/internal/statuspage"
	"github.com/opsway-io/monitoring/pkg/hubsdk"
	"github.com/redis/go-redis/v9"
	"github.com/sirupsen/logrus"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type Server struct {
	echo         *echo.Echo
	db           *gorm.DB
	ch           *gorm.DB
	rdb          *redis.Client
	hubSDK       *hubsdk.Client
	eventService event.Service
	monitorSvc   monitor.Service
	checkSvc     check.Service
	incidentSvc  incident.Service
	logger       *logrus.Entry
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
	e.Validator = helpers.NewValidator()
	e.Use(
		middleware.Recover(),
		middleware.Logger(),
		middleware.CORSWithConfig(middleware.CORSConfig{
			AllowOrigins: []string{
				"http://localhost:3000",
				"http://localhost:5173",
				"http://localhost:5174",
				"https://monitoring.opsway.eu",
				"https://my.opsway.eu",
				"https://status.opsway.eu",
				"https://opsway.eu",
				"https://logs.opsway.eu",
				"https://agents.opsway.eu",
				"https://agent-context.opsway.eu",
			},
			AllowCredentials: true,
		}),
		middleware.SecureWithConfig(middleware.SecureConfig{
			XSSProtection:         "1; mode=block",
			ContentTypeNosniff:    "nosniff",
			XFrameOptions:         "DENY",
			HSTSMaxAge:            31536000,
			ContentSecurityPolicy: "default-src 'self'",
		}),
		middleware.BodyLimit("2M"),
		middleware.Gzip(),
	)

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

func (s *Server) Handler() http.Handler {
	return s.echo
}

func (s *Server) StartLifecycleConsumer(ctx context.Context) {
	if s.hubSDK == nil || s.rdb == nil {
		return
	}
	consumerName, err := os.Hostname()
	if err != nil || strings.TrimSpace(consumerName) == "" {
		consumerName = "monitoring-api"
	}
	s.hubSDK.SubscribeLifecycle(ctx, s.rdb, "monitoring", consumerName, hubsdk.LifecycleHandlers{
		OnTeamDeleted: func(ctx context.Context, teamID uint, tenant string) error {
			return s.purgeTenantData(ctx, teamID)
		},
		OnUserDeleted: func(ctx context.Context, userID uint) error {
			return s.purgeUserData(ctx, userID)
		},
	})
}

func (s *Server) purgeTenantData(ctx context.Context, teamID uint) error {
	if s.db != nil {
		err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			// Delete child / join tables that reference parent IDs rather than team_id directly.
			subDeletes := []string{
				"DELETE FROM monitor_assertions WHERE monitor_step_id IN (SELECT id FROM monitor_steps WHERE monitor_id IN (SELECT id FROM monitors WHERE team_id = ?))",
				"DELETE FROM monitor_variables WHERE monitor_step_id IN (SELECT id FROM monitor_steps WHERE monitor_id IN (SELECT id FROM monitors WHERE team_id = ?))",
				"DELETE FROM monitor_steps WHERE monitor_id IN (SELECT id FROM monitors WHERE team_id = ?)",
				"DELETE FROM monitor_settings WHERE monitor_id IN (SELECT id FROM monitors WHERE team_id = ?)",
				"DELETE FROM incident_occurrences WHERE incident_id IN (SELECT id FROM incidents WHERE team_id = ?)",
				"DELETE FROM incident_comments WHERE incident_id IN (SELECT id FROM incidents WHERE team_id = ?)",
				"DELETE FROM maintenance_comments WHERE maintenance_id IN (SELECT id FROM maintenance WHERE team_id = ?)",
				"DELETE FROM maintenance_settings WHERE maintenance_id IN (SELECT id FROM maintenance WHERE team_id = ?)",
				"DELETE FROM maintenance_monitors WHERE maintenance_id IN (SELECT id FROM maintenance WHERE team_id = ?)",
				"DELETE FROM changelog_entry_authors WHERE changelog_entry_id IN (SELECT id FROM changelog_entries WHERE changelog_id IN (SELECT id FROM changelogs WHERE team_id = ?))",
				"DELETE FROM changelog_entries WHERE changelog_id IN (SELECT id FROM changelogs WHERE team_id = ?)",
				"DELETE FROM status_page_subscribers WHERE status_page_id IN (SELECT id FROM status_pages WHERE team_id = ?)",
				"DELETE FROM status_page_group_monitors WHERE status_page_group_id IN (SELECT id FROM status_page_groups WHERE status_page_id IN (SELECT id FROM status_pages WHERE team_id = ?))",
				"DELETE FROM status_page_groups WHERE status_page_id IN (SELECT id FROM status_pages WHERE team_id = ?)",
				"DELETE FROM status_page_monitors WHERE status_page_id IN (SELECT id FROM status_pages WHERE team_id = ?)",
				"DELETE FROM on_call_rotations WHERE escalation_policy_id IN (SELECT id FROM escalation_policies WHERE team_id = ?)",
				"DELETE FROM notification_jobs WHERE incident_id IN (SELECT id FROM incidents WHERE team_id = ?)",
			}
			for _, q := range subDeletes {
				if err := tx.Exec(q, teamID).Error; err != nil {
					s.logger.WithError(err).WithField("query", q).Warn("sub-delete warning during tenant purge")
				}
			}

			// Delete top-level team-owned tables (note singular `maintenance`).
			topTables := []string{
				"alert_triggers",
				"alert_rules",
				"escalation_jobs",
				"escalation_policies",
				"incidents",
				"maintenance",
				"changelogs",
				"status_pages",
				"heartbeats",
				"monitors",
				"reports",
				"monitoring_tenant_settings",
			}
			for _, tbl := range topTables {
				if err := tx.Exec(fmt.Sprintf("DELETE FROM %s WHERE team_id = ?", tbl), teamID).Error; err != nil {
					return fmt.Errorf("purge %s for team %d: %w", tbl, teamID, err)
				}
			}
			return nil
		})
		if err != nil {
			s.logger.WithError(err).WithField("teamId", teamID).Error("failed to purge monitoring postgres tenant data")
			return err
		}
	}
	if s.ch != nil {
		if err := s.ch.WithContext(ctx).Exec("ALTER TABLE checks DELETE WHERE team_id = ?", teamID).Error; err != nil {
			s.logger.WithError(err).WithField("teamId", teamID).Error("failed to purge monitoring clickhouse tenant data")
			return err
		}
	}
	s.logger.WithField("teamId", teamID).Info("purged monitoring tenant data on hub.team.deleted")
	return nil
}

func (s *Server) purgeUserData(ctx context.Context, userID uint) error {
	if s.db == nil || userID == 0 {
		return nil
	}
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		_ = tx.Exec("DELETE FROM on_call_rotations WHERE user_id = ?", userID).Error
		_ = tx.Exec("DELETE FROM notification_jobs WHERE user_id = ?", userID).Error
		_ = tx.Exec("DELETE FROM changelog_entry_authors WHERE user_id = ?", userID).Error
		_ = tx.Exec("DELETE FROM incident_comments WHERE user_id = ?", userID).Error
		_ = tx.Exec("DELETE FROM maintenance_comments WHERE user_id = ?", userID).Error
		_ = tx.Exec("UPDATE incidents SET acknowledged_by = NULL WHERE acknowledged_by = ?", userID).Error
		_ = tx.Exec("UPDATE incidents SET resolved_by = NULL WHERE resolved_by = ?", userID).Error
		return nil
	})
}

func (s *Server) registerRoutes() {
	healthHandler := func(c echo.Context) error {
		return c.JSON(http.StatusOK, map[string]string{"status": "ok", "product": "monitoring"})
	}
	s.echo.GET("/health", healthHandler)
	s.echo.GET("/healthz", healthHandler)
	s.echo.GET("/readyz", func(c echo.Context) error {
		ctx, cancel := context.WithTimeout(c.Request().Context(), 2*time.Second)
		defer cancel()
		if s.db != nil {
			sqlDB, err := s.db.DB()
			if err != nil || sqlDB.PingContext(ctx) != nil {
				return c.JSON(http.StatusServiceUnavailable, map[string]string{"status": "postgres_unready"})
			}
		}
		if s.rdb != nil {
			if err := s.rdb.Ping(ctx).Err(); err != nil {
				return c.JSON(http.StatusServiceUnavailable, map[string]string{"status": "redis_unready"})
			}
		}
		return c.JSON(http.StatusOK, map[string]string{"status": "ready", "product": "monitoring"})
	})

	// Internal Hub Control-Plane Contracts (fail-closed internal key auth)
	internal := s.echo.Group("/v1/internal", s.requireInternalAuth)
	internal.GET("/usage", s.handleInternalUsage)
	internal.GET("/catalog-resources", s.handleInternalCatalogResources)

	// Wire full domain services when Postgres is initialized
	var (
		eventSvc       event.Service
		monitorSvc     monitor.Service
		checkSvc       check.Service
		incidentSvc    incident.Service
		alertingSvc    alerting.Service
		escalationSvc  escalation.Service
		heartbeatSvc   heartbeats.Service
		maintenanceSvc maintenance.Service
		statusPageSvc  statuspage.Service
		changelogSvc   changelog.Service
		reportSvc      report.Service
		proberSvc      prober.Service
	)

	if s.rdb != nil {
		if es, err := event.NewService(s.rdb, "monitoring-api"); err == nil {
			eventSvc = es
		} else {
			s.logger.WithError(err).Warn("event service unavailable")
		}
	}
	s.eventService = eventSvc

	if s.ch != nil {
		checkSvc = check.NewService(s.ch)
	}
	s.checkSvc = checkSvc

	fallbackLocs := []prober.LocationInfo{
		{ID: "opsway-dk", Name: "Denmark (opsway-dk)", CountryCode: "dk"},
	}
	proberSvc = prober.NewService(s.rdb, fallbackLocs)

	if s.db != nil {
		monitorSvc = monitor.NewService(s.db, s.rdb)
		incidentSvc = incident.NewService(incident.NewRepository(s.db), eventSvc)
		alertingSvc = alerting.NewService(alerting.NewRepository(s.db))
		escalationSvc = escalation.NewService(escalation.NewRepository(s.db))
		heartbeatSvc = heartbeats.NewService(heartbeats.NewRepository(s.db))
		maintenanceSvc = maintenance.NewService(maintenance.NewRepository(s.db), eventSvc)
		k8sSvc := k8s.NewService(s.logger.Logger)
		statusPageSvc = statuspage.NewService(statuspage.NewRepository(s.db), k8sSvc)
		changelogSvc = changelog.NewService(s.db)
		reportSvc = report.NewService(report.NewRepository(s.db))
	}
	s.monitorSvc = monitorSvc
	s.incidentSvc = incidentSvc

	// Public / unauthenticated /v1 endpoints
	v1Public := s.echo.Group("/v1")
	ctrlProber.Register(v1Public, s.logger.WithField("controller", "prober"), proberSvc)
	if heartbeatSvc != nil {
		ctrlHeartbeats.RegisterPublic(v1Public, heartbeatSvc)
	}
	if statusPageSvc != nil {
		statusPageBaseURL := os.Getenv("STATUS_PAGE_BASE_URL")
		if statusPageBaseURL == "" {
			statusPageBaseURL = "https://status.opsway.eu"
		}
		emailSender := email.NewSenderFromEnv(s.logger.WithField("component", "email"))
		ctrlStatusPages.RegisterPublic(
			v1Public,
			s.logger.WithField("controller", "statuspages_public"),
			statusPageBaseURL,
			statusPageSvc,
			incidentSvc,
			maintenanceSvc,
			checkSvc,
			emailSender,
		)
	}

	// Authenticated Product Routes (RS256 JWKS JWT, opsway_... API key, or internal service token)
	if s.hubSDK != nil {
		v1Authed := s.echo.Group("/v1", s.hubSDK.AuthMiddleware(), hubsdk.RequireProduct("monitoring"))

		// Product-owned tenant settings (retentionDays, weeklyReportEnabled)
		v1Authed.GET("/teams/:teamId/settings", s.handleGetTenantSettings)
		v1Authed.PUT("/teams/:teamId/settings", s.handlePutTenantSettings, hubsdk.RequireRole("ADMIN"))

		if s.db != nil {
			ctrlMonitors.Register(v1Authed, s.logger.WithField("controller", "monitors"), s.hubSDK, s.db, monitorSvc, checkSvc, maintenanceSvc)
			ctrlIncidents.Register(v1Authed, s.logger.WithField("controller", "incidents"), incidentSvc, eventSvc, alertingSvc, s.hubSDK, s.db)
			ctrlAlerting.Register(v1Authed, s.logger.WithField("controller", "alerting"), s.hubSDK, alertingSvc, eventSvc)
			ctrlEscalation.Register(v1Authed, s.logger.WithField("controller", "escalation"), escalationSvc, s.hubSDK)
			ctrlHeartbeats.Register(v1Authed, s.logger.WithField("controller", "heartbeats"), s.hubSDK, heartbeatSvc)
			ctrlMaintenance.Register(v1Authed, s.logger.WithField("controller", "maintenance"), maintenanceSvc, monitorSvc)
			ctrlStatusPages.Register(v1Authed, s.logger.WithField("controller", "statuspages"), s.hubSDK, s.db, statusPageSvc)
			ctrlChangelogs.Register(v1Authed, s.logger.WithField("controller", "changelogs"), changelogSvc, s.hubSDK)
			ctrlReports.Register(v1Authed, s.logger.WithField("controller", "reports"), reportSvc, checkSvc, eventSvc)
			ctrlMetrics.Register(v1Authed, s.logger.WithField("controller", "metrics"), checkSvc, s.db)
		}

		// Native Monitoring MCP Server (called directly or federated via Hub /v1/mcp)
		s.echo.POST("/mcp", s.handleMCP, s.hubSDK.AuthMiddleware(), hubsdk.RequireProduct("monitoring"), hubsdk.RequireScope("mcp"))
	}
}

func (s *Server) requireInternalAuth(next echo.HandlerFunc) echo.HandlerFunc {
	return func(c echo.Context) error {
		if s.hubSDK == nil {
			return echo.ErrUnauthorized
		}
		expected := strings.TrimSpace(s.hubSDK.InternalKey())
		if expected == "" {
			// Fail closed: never allow unauthenticated access to internal control-plane endpoints.
			return echo.ErrUnauthorized
		}
		authHeader := strings.TrimSpace(c.Request().Header.Get("Authorization"))
		want := "Bearer " + expected
		if subtle.ConstantTimeCompare([]byte(authHeader), []byte(want)) != 1 {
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

// handleInternalUsage implements Pillar 3: GET /v1/internal/usage?tenant=team_<id>&from=<RFC3339>&to=<RFC3339>
func (s *Server) handleInternalUsage(c echo.Context) error {
	tenant := strings.TrimSpace(c.QueryParam("tenant"))
	teamID := parseTenantParam(tenant)
	if teamID == 0 {
		return echo.ErrBadRequest
	}
	ctx := c.Request().Context()

	now := time.Now().UTC()
	fromTime := now.AddDate(0, 0, -30)
	toTime := now
	if rawFrom := strings.TrimSpace(c.QueryParam("from")); rawFrom != "" {
		if parsed, err := time.Parse(time.RFC3339, rawFrom); err == nil {
			fromTime = parsed.UTC()
		}
	}
	if rawTo := strings.TrimSpace(c.QueryParam("to")); rawTo != "" {
		if parsed, err := time.Parse(time.RFC3339, rawTo); err == nil {
			toTime = parsed.UTC()
		}
	}

	var monitorCount, statusPageCount, heartbeatCount, incidentCount, subscriberCount int64
	if s.db != nil {
		_ = s.db.WithContext(ctx).Table("monitors").Where("team_id = ?", teamID).Count(&monitorCount).Error
		_ = s.db.WithContext(ctx).Table("status_pages").Where("team_id = ?", teamID).Count(&statusPageCount).Error
		_ = s.db.WithContext(ctx).Table("heartbeats").Where("team_id = ?", teamID).Count(&heartbeatCount).Error
		_ = s.db.WithContext(ctx).Table("incidents").Where("team_id = ? AND created_at >= ? AND created_at <= ?", teamID, fromTime, toTime).Count(&incidentCount).Error
		// status_page_subscribers links via status_page_id -> status_pages.team_id
		_ = s.db.WithContext(ctx).
			Table("status_page_subscribers").
			Joins("INNER JOIN status_pages ON status_pages.id = status_page_subscribers.status_page_id").
			Where("status_pages.team_id = ?", teamID).
			Count(&subscriberCount).Error
	}

	var probeExecutions int64
	dailySeries := []hubsdk.DailyProductMetric{}
	topConsumers := []map[string]interface{}{}
	if s.ch != nil {
		_ = s.ch.WithContext(ctx).
			Table("checks").
			Where("team_id = ? AND created_at >= ? AND created_at <= ?", teamID, fromTime, toTime).
			Count(&probeExecutions).Error

		var rows []struct {
			Day    string `gorm:"column:day"`
			Probes int64  `gorm:"column:probes"`
		}
		_ = s.ch.WithContext(ctx).
			Raw(`SELECT toString(toDate(created_at)) AS day, count() AS probes FROM checks WHERE team_id = ? AND created_at >= ? AND created_at <= ? GROUP BY day ORDER BY day ASC`, teamID, fromTime, toTime).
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
			Raw(`SELECT monitor_id, count() AS probes FROM checks WHERE team_id = ? AND created_at >= ? AND created_at <= ? GROUP BY monitor_id ORDER BY probes DESC LIMIT 10`, teamID, fromTime, toTime).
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
			"heartbeats":   float64(heartbeatCount),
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
	monitors := []struct {
		ID   uint   `json:"id"`
		Name string `json:"name"`
	}{}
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
	limits := helpers.GetMonitoringLimits(c.Request().Context(), s.hubSDK, nil, id.TeamID)
	settings := entities.MonitoringTenantSettings{
		TeamID:              id.TeamID,
		RetentionDays:       limits.RetentionDays,
		WeeklyReportEnabled: true,
	}
	if s.db != nil {
		var existing entities.MonitoringTenantSettings
		if err := s.db.WithContext(c.Request().Context()).Where("team_id = ?", id.TeamID).First(&existing).Error; err == nil {
			settings = existing
		}
	}
	return c.JSON(http.StatusOK, map[string]interface{}{
		"teamId":              settings.TeamID,
		"retentionDays":       settings.RetentionDays,
		"maxRetentionDays":    limits.RetentionDays,
		"weeklyReportEnabled": settings.WeeklyReportEnabled,
	})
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

	// Resolve Hub plan retention ceiling (fail-closed to 7d free cap if Hub unreachable).
	maxRetention := 7
	if s.hubSDK != nil {
		if qs, err := s.hubSDK.GetQuotaState(c.Request().Context(), id.TenantID, "monitoring"); err == nil && qs != nil {
			if v, ok := qs.Limits["monitoringRetentionDays"].(float64); ok && int(v) > 0 {
				maxRetention = int(v)
			} else if v, ok := qs.Limits["maxRetentionDays"].(float64); ok && int(v) > 0 {
				maxRetention = int(v)
			}
		}
	}

	settings := entities.MonitoringTenantSettings{
		TeamID:              id.TeamID,
		RetentionDays:       maxRetention,
		WeeklyReportEnabled: true,
	}
	if s.db != nil {
		_ = s.db.WithContext(c.Request().Context()).Where("team_id = ?", id.TeamID).First(&settings).Error
	}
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

	if s.db != nil {
		if err := s.db.WithContext(c.Request().Context()).Clauses(clause.OnConflict{UpdateAll: true}).Create(&settings).Error; err != nil {
			return echo.ErrInternalServerError
		}
	}
	return c.JSON(http.StatusOK, map[string]interface{}{
		"teamId":              settings.TeamID,
		"retentionDays":       settings.RetentionDays,
		"maxRetentionDays":    maxRetention,
		"weeklyReportEnabled": settings.WeeklyReportEnabled,
	})
}

func argUint(args map[string]interface{}, key string) uint {
	if args == nil {
		return 0
	}
	switch v := args[key].(type) {
	case float64:
		if v > 0 {
			return uint(v)
		}
	case int:
		if v > 0 {
			return uint(v)
		}
	case string:
		if p, err := strconv.ParseUint(strings.TrimSpace(v), 10, 64); err == nil {
			return uint(p)
		}
	}
	return 0
}

func argInt(args map[string]interface{}, key string, fallback, maxVal int) int {
	v := int(argUint(args, key))
	if v <= 0 {
		return fallback
	}
	if v > maxVal {
		return maxVal
	}
	return v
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
	ctx := c.Request().Context()

	switch rpc.Method {
	case "initialize":
		return c.JSON(http.StatusOK, map[string]interface{}{
			"jsonrpc": "2.0",
			"id":      rpc.ID,
			"result": map[string]interface{}{
				"protocolVersion": "2024-11-05",
				"capabilities":    map[string]interface{}{"tools": map[string]interface{}{}},
				"serverInfo":      map[string]interface{}{"name": "opsway-monitoring", "version": "1.0.0"},
			},
		})
	case "notifications/initialized":
		return c.NoContent(http.StatusAccepted)
	case "tools/list":
		return c.JSON(http.StatusOK, map[string]interface{}{
			"jsonrpc": "2.0",
			"id":      rpc.ID,
			"result": map[string]interface{}{
				"tools": []map[string]interface{}{
					{
						"name":        "monitoring.list_monitors",
						"description": "List uptime monitors for the active team",
						"inputSchema": map[string]interface{}{
							"type": "object",
							"properties": map[string]interface{}{
								"limit": map[string]interface{}{"type": "integer", "description": "Maximum monitors to return (default 50, max 200)"},
								"query": map[string]interface{}{"type": "string", "description": "Optional monitor name substring filter"},
							},
						},
					},
					{
						"name":        "monitoring.list_active_incidents",
						"description": "List active (unresolved) incidents for the active team",
						"inputSchema": map[string]interface{}{
							"type": "object",
							"properties": map[string]interface{}{
								"limit": map[string]interface{}{"type": "integer", "description": "Maximum incidents to return (default 25, max 100)"},
							},
						},
					},
					{
						"name":        "monitoring.get_incidents",
						"description": "List recent incidents for the active team",
						"inputSchema": map[string]interface{}{
							"type": "object",
							"properties": map[string]interface{}{
								"limit":    map[string]interface{}{"type": "integer", "description": "Maximum incidents to return"},
								"resolved": map[string]interface{}{"type": "boolean", "description": "Optional resolved filter"},
							},
						},
					},
					{
						"name":        "monitoring.get_incident_details",
						"description": "Retrieve Opsway monitoring incident metadata, failure occurrences, monitor steps, and linked log-search services",
						"inputSchema": map[string]interface{}{
							"type": "object",
							"properties": map[string]interface{}{
								"incident_id": map[string]interface{}{"type": "integer", "description": "Incident ID"},
							},
							"required": []string{"incident_id"},
						},
					},
					{
						"name":        "monitoring.get_monitor_check_timings",
						"description": "Fetch recent probe check timings from ClickHouse for a monitor or team",
						"inputSchema": map[string]interface{}{
							"type": "object",
							"properties": map[string]interface{}{
								"monitor_id": map[string]interface{}{"type": "integer", "description": "Optional monitor ID"},
								"limit":      map[string]interface{}{"type": "integer", "description": "Maximum checks to return (default 25, max 100)"},
							},
						},
					},
					{
						"name":        "monitoring.get_checks",
						"description": "Alias for monitoring.get_monitor_check_timings",
						"inputSchema": map[string]interface{}{
							"type": "object",
							"properties": map[string]interface{}{
								"monitor_id": map[string]interface{}{"type": "integer"},
								"limit":      map[string]interface{}{"type": "integer"},
							},
						},
					},
					{
						"name":        "monitoring.trigger_monitor_recheck",
						"description": "Enqueue an immediate out-of-band probe check for a monitor",
						"inputSchema": map[string]interface{}{
							"type": "object",
							"properties": map[string]interface{}{
								"monitor_id": map[string]interface{}{"type": "integer", "description": "Monitor ID to recheck"},
							},
							"required": []string{"monitor_id"},
						},
					},
				},
			},
		})
	case "tools/call":
		toolName, _ := rpc.Params["name"].(string)
		args, _ := rpc.Params["arguments"].(map[string]interface{})
		mcpResult := func(v interface{}) error {
			raw, _ := json.Marshal(v)
			return c.JSON(http.StatusOK, map[string]interface{}{
				"jsonrpc": "2.0",
				"id":      rpc.ID,
				"result":  map[string]interface{}{"content": []map[string]string{{"type": "text", "text": string(raw)}}},
			})
		}

		switch toolName {
		case "monitoring.list_monitors":
			limit := argInt(args, "limit", 50, 200)
			rows := []map[string]interface{}{}
			if s.db != nil {
				q := s.db.WithContext(ctx).Table("monitors").Where("team_id = ?", id.TeamID)
				if query, ok := args["query"].(string); ok && strings.TrimSpace(query) != "" {
					q = q.Where("LOWER(name) LIKE ?", "%"+strings.ToLower(strings.TrimSpace(query))+"%")
				}
				_ = q.Order("id desc").Limit(limit).Find(&rows).Error
			}
			return mcpResult(rows)

		case "monitoring.list_active_incidents":
			limit := argInt(args, "limit", 25, 100)
			rows := []map[string]interface{}{}
			if s.db != nil {
				_ = s.db.WithContext(ctx).Table("incidents").Where("team_id = ? AND resolved = ?", id.TeamID, false).Order("id desc").Limit(limit).Find(&rows).Error
			}
			return mcpResult(rows)

		case "monitoring.get_incidents":
			limit := argInt(args, "limit", 25, 100)
			rows := []map[string]interface{}{}
			if s.db != nil {
				q := s.db.WithContext(ctx).Table("incidents").Where("team_id = ?", id.TeamID)
				if resolved, ok := args["resolved"].(bool); ok {
					q = q.Where("resolved = ?", resolved)
				}
				_ = q.Order("id desc").Limit(limit).Find(&rows).Error
			}
			return mcpResult(rows)

		case "monitoring.get_incident_details", "monitoring.get_incident":
			incID := argUint(args, "incident_id")
			if incID == 0 {
				incID = argUint(args, "incidentId")
			}
			if incID == 0 || s.db == nil {
				return mcpResult(map[string]interface{}{"error": "incident_id is required"})
			}
			var inc entities.Incident
			if err := s.db.WithContext(ctx).Preload("Occurrences").Where("id = ? AND team_id = ?", incID, id.TeamID).First(&inc).Error; err != nil {
				return mcpResult(map[string]interface{}{"error": "incident not found"})
			}
			result := map[string]interface{}{
				"incident": inc,
			}
			if inc.MonitorID != nil {
				var mon entities.Monitor
				if err := s.db.WithContext(ctx).Preload("Settings").Preload("Steps").Where("id = ? AND team_id = ?", *inc.MonitorID, id.TeamID).First(&mon).Error; err == nil {
					result["monitor"] = mon
				}
			}
			return mcpResult(result)

		case "monitoring.get_checks", "monitoring.get_monitor_check_timings", "monitoring.get_probe_history":
			limit := argInt(args, "limit", 25, 100)
			monID := argUint(args, "monitor_id")
			if monID == 0 {
				monID = argUint(args, "monitorId")
			}
			checks := []check.Check{}
			if s.ch != nil {
				q := s.ch.WithContext(ctx).Table("checks").Where("team_id = ?", id.TeamID)
				if monID > 0 {
					q = q.Where("monitor_id = ?", monID)
				}
				_ = q.Order("created_at desc").Limit(limit).Find(&checks).Error
			}
			return mcpResult(checks)

		case "monitoring.trigger_monitor_recheck":
			monID := argUint(args, "monitor_id")
			if monID == 0 {
				monID = argUint(args, "monitorId")
			}
			if monID == 0 || s.db == nil {
				return mcpResult(map[string]interface{}{"error": "monitor_id is required"})
			}
			var mon entities.Monitor
			if err := s.db.WithContext(ctx).Preload("Settings").Preload("Steps").Where("id = ? AND team_id = ?", monID, id.TeamID).First(&mon).Error; err != nil {
				return mcpResult(map[string]interface{}{"error": "monitor not found"})
			}
			if s.eventService == nil {
				return mcpResult(map[string]interface{}{"error": "event queue unavailable"})
			}
			loc := "opsway-dk"
			if len(mon.Settings.Locations) > 0 {
				loc = mon.Settings.Locations[0]
			}
			if err := s.eventService.Publish(events.ProberTask{
				Monitor:  &mon,
				Location: loc,
			}); err != nil {
				return mcpResult(map[string]interface{}{"error": err.Error()})
			}
			return mcpResult(map[string]interface{}{"queued": true, "monitorId": mon.ID, "location": loc})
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
