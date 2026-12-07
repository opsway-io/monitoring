package monitors

import (
	"github.com/labstack/echo/v4"
	"github.com/opsway-io/monitoring/internal/check"
	"github.com/opsway-io/monitoring/internal/maintenance"
	"github.com/opsway-io/monitoring/internal/monitor"
	"github.com/opsway-io/monitoring/internal/rest/handlers"
	"github.com/opsway-io/monitoring/pkg/hubsdk"
	"github.com/sirupsen/logrus"
	"gorm.io/gorm"
)

type Handlers struct {
	HubSDK             *hubsdk.Client
	DB                 *gorm.DB
	CheckService       check.Service
	MonitorService     monitor.Service
	MaintenanceService maintenance.Service
}

func Register(
	e *echo.Group,
	logger *logrus.Entry,
	hubSDK *hubsdk.Client,
	db *gorm.DB,
	monitorService monitor.Service,
	checkService check.Service,
	maintenanceService maintenance.Service,
) {
	h := &Handlers{
		HubSDK:             hubSDK,
		DB:                 db,
		MonitorService:     monitorService,
		CheckService:       checkService,
		MaintenanceService: maintenanceService,
	}

	AuthHandler := handlers.AuthenticatedHandlerFactory(logger)

	monitorsGroup := e.Group("/teams/:teamId/monitors")

	monitorsGroup.GET("", AuthHandler(h.GetMonitors))
	monitorsGroup.POST("", AuthHandler(h.PostMonitor), hubsdk.RequireRole("ADMIN"))
	monitorsGroup.POST("/bulk", AuthHandler(h.PostMonitorsBulk), hubsdk.RequireRole("ADMIN"))
	monitorsGroup.POST("/openapi/preview", AuthHandler(h.PreviewOpenAPI), hubsdk.RequireRole("ADMIN"))

	monitorsGroup.GET("/incidents", AuthHandler(h.GetMonitorIncidents))

	monitorsGroup.GET("/:monitorId", AuthHandler(h.GetMonitor))
	monitorsGroup.DELETE("/:monitorId", AuthHandler(h.DeleteMonitor), hubsdk.RequireRole("ADMIN"))
	monitorsGroup.PUT("/:monitorId", AuthHandler(h.PutMonitor), hubsdk.RequireRole("ADMIN"))

	monitorsGroup.PUT("/:monitorId/state", AuthHandler(h.PutMonitorState), hubsdk.RequireRole("ADMIN"))

	monitorsGroup.GET("/:monitorId/checks", AuthHandler(h.GetMonitorChecks))
	monitorsGroup.GET("/:monitorId/checks/failed/:monitorAssertionId", AuthHandler(h.GetFailedMonitorChecks))
	monitorsGroup.GET("/:monitorId/checks/:checkId", AuthHandler(h.GetMonitorCheck))

	monitorsGroup.GET("/:monitorId/metrics", AuthHandler(h.GetMonitorMetrics))
}
