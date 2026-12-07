package metrics

import (
	"github.com/labstack/echo/v4"
	"github.com/opsway-io/monitoring/internal/check"
	"github.com/opsway-io/monitoring/internal/rest/handlers"
	"github.com/opsway-io/monitoring/pkg/hubsdk"
	"github.com/sirupsen/logrus"
	"gorm.io/gorm"
)

func Register(
	e *echo.Group,
	logger *logrus.Entry,
	checkService check.Service,
	db *gorm.DB,
) {
	h := &Handlers{
		CheckService: checkService,
		DB:           db,
	}

	AuthHandler := handlers.AuthenticatedHandlerFactory(logger)
	metricsGroup := e.Group("/teams/:teamId/metrics", hubsdk.RequireScope("read"))
	metricsGroup.GET("/prometheus", AuthHandler(h.GetPrometheusMetrics))
}
