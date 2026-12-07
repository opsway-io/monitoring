package incidents

import (
	"github.com/labstack/echo/v4"
	"github.com/opsway-io/monitoring/internal/alerting"
	"github.com/opsway-io/monitoring/internal/event"
	"github.com/opsway-io/monitoring/internal/incident"
	"github.com/opsway-io/monitoring/internal/rest/handlers"
	"github.com/opsway-io/monitoring/pkg/hubsdk"
	"github.com/sirupsen/logrus"
	"gorm.io/gorm"
)

type Handlers struct {
	IncidentService incident.Service
	EventService    event.Service
	AlertingService alerting.Service
	HubSDK          *hubsdk.Client
	DB              *gorm.DB
}

func Register(
	e *echo.Group,
	logger *logrus.Entry,
	incidentService incident.Service,
	eventService event.Service,
	alertingService alerting.Service,
	hubSDK *hubsdk.Client,
	db *gorm.DB,
) {
	h := &Handlers{
		IncidentService: incidentService,
		EventService:    eventService,
		AlertingService: alertingService,
		HubSDK:          hubSDK,
		DB:              db,
	}

	AuthHandler := handlers.AuthenticatedHandlerFactory(logger)

	incidentsGroup := e.Group("/teams/:teamId/incidents")

	incidentsGroup.GET("", AuthHandler(h.GetIncidents))
	incidentsGroup.GET("/overview", AuthHandler(h.GetIncidents))
	incidentsGroup.GET("/analytics", AuthHandler(h.GetIncidentAnalytics))
	incidentsGroup.GET("/monitor/:monitorId", AuthHandler(h.GetMonitorIncidents))
	incidentsGroup.GET("/:incidentId", AuthHandler(h.GetIncident))
	incidentsGroup.PATCH("/:incidentId/resolved", AuthHandler(h.PatchSolveIncident))
	incidentsGroup.PATCH("/:incidentId/acknowledge", AuthHandler(h.PatchAcknowledgeIncident))
	incidentsGroup.PATCH("/:incidentId/root_cause", AuthHandler(h.PatchRootCauseIncident), hubsdk.RequireRole("ADMIN"))
	incidentsGroup.PATCH("/:incidentId/visibility", AuthHandler(h.PatchVisibilityIncident), hubsdk.RequireRole("ADMIN"))
	incidentsGroup.GET("/:incidentId/alerts", AuthHandler(h.GetIncidentAlerts))
	incidentsGroup.GET("/:incidentId/occurrences", AuthHandler(h.GetIncidentOccurrences))
	incidentsGroup.GET("/:incidentId/comments", AuthHandler(h.GetIncidentComments))
	incidentsGroup.POST("/:incidentId/comments", AuthHandler(h.PostIncidentComment))
	incidentsGroup.POST("/:incidentId/issue", AuthHandler(h.CreateIncidentIssue))
}
