package reports

import (
	"github.com/labstack/echo/v4"
	"github.com/opsway-io/monitoring/internal/check"
	"github.com/opsway-io/monitoring/internal/event"
	"github.com/opsway-io/monitoring/internal/report"
	"github.com/opsway-io/monitoring/internal/rest/handlers"
	"github.com/opsway-io/monitoring/pkg/hubsdk"
	"github.com/sirupsen/logrus"
)

type Handlers struct {
	ReportService report.Service
	CheckService  check.Service
	EventService  event.Service
}

func Register(
	e *echo.Group,
	logger *logrus.Entry,
	reportService report.Service,
	checkService check.Service,
	eventService event.Service,
) {
	h := &Handlers{
		ReportService: reportService,
		CheckService:  checkService,
		EventService:  eventService,
	}

	AuthHandler := handlers.AuthenticatedHandlerFactory(logger)

	reportsGroup := e.Group("/teams/:teamId/reports")

	reportsGroup.GET("", AuthHandler(h.GetReports))
	reportsGroup.GET("/:reportId", AuthHandler(h.GetReport))
	reportsGroup.POST("", AuthHandler(h.CreateReport))
	reportsGroup.DELETE("/:reportId", AuthHandler(h.DeleteReport), hubsdk.RequireRole("ADMIN"))
}
