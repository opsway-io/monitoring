package alerting

import (
	"fmt"
	"net/http"

	"github.com/labstack/echo/v4"
	"github.com/opsway-io/monitoring/internal/alerting"
	"github.com/opsway-io/monitoring/internal/entities"
	"github.com/opsway-io/monitoring/internal/event"
	"github.com/opsway-io/monitoring/internal/event/events"
	"github.com/opsway-io/monitoring/internal/rest/handlers"
	"github.com/opsway-io/monitoring/internal/rest/helpers"
	"github.com/opsway-io/monitoring/pkg/hubsdk"
	"github.com/sirupsen/logrus"
)

type Handlers struct {
	HubSDK          *hubsdk.Client
	AlertingService alerting.Service
	EventService    event.Service
}

func Register(
	e *echo.Group,
	logger *logrus.Entry,
	hubSDK *hubsdk.Client,
	alertingService alerting.Service,
	eventService event.Service,
) {
	h := &Handlers{
		HubSDK:          hubSDK,
		AlertingService: alertingService,
		EventService:    eventService,
	}

	AuthHandler := handlers.AuthenticatedHandlerFactory(logger)

	cg := e.Group("/teams/:teamId/alerting")

	cg.GET("", AuthHandler(h.GetAlertRules))
	cg.POST("", AuthHandler(h.PostAlertRule), hubsdk.RequireRole("ADMIN"))
	cg.POST("/test", AuthHandler(h.PostTestAlert), hubsdk.RequireRole("ADMIN"))
	cg.GET("/:ruleId", AuthHandler(h.GetAlertRule))
	cg.PUT("/:ruleId", AuthHandler(h.PutAlertRule), hubsdk.RequireRole("ADMIN"))
	cg.DELETE("/:ruleId", AuthHandler(h.DeleteAlertRule), hubsdk.RequireRole("ADMIN"))
	cg.GET("/:ruleId/triggers", AuthHandler(h.GetAlertRuleTriggers))
}

type PostTestAlertRequest struct {
	TeamID uint `param:"teamId" validate:"required,numeric,gte=0"`
}

func (h *Handlers) PostTestAlert(c handlers.AuthenticatedContext) error {
	req, err := helpers.Bind[PostTestAlertRequest](c)
	if err != nil {
		return echo.ErrBadRequest
	}
	if h.HubSDK == nil {
		return echo.NewHTTPError(http.StatusServiceUnavailable, "hub notification dispatch unavailable")
	}
	err = h.HubSDK.DispatchNotification(c.Request().Context(), hubsdk.NotificationEnvelope{
		TeamID:              req.TeamID,
		Tenant:              fmt.Sprintf("team_%d", req.TeamID),
		Product:             "monitoring",
		EventType:           "monitoring.test_alert",
		Severity:            "info",
		Title:               "[TEST] Opsway Monitoring Test Alert",
		Body:                "This is a test notification triggered from Opsway Monitoring to verify your team integrations and email alert delivery.",
		URL:                 "https://monitoring.opsway.eu/alerting",
		UseTeamIntegrations: true,
		Metadata:            map[string]interface{}{"isTest": true},
	})
	if err != nil {
		c.Log.WithError(err).Error("failed to dispatch test alert via Hub")
		return echo.NewHTTPError(http.StatusBadGateway, "failed to dispatch test alert")
	}
	return c.JSON(http.StatusOK, map[string]interface{}{"sent": true})
}

type GetAlertRulesRequest struct {
	TeamID uint `param:"teamId" validate:"required,numeric,gte=0"`
}

func (h *Handlers) GetAlertRules(c handlers.AuthenticatedContext) error {
	req, err := helpers.Bind[GetAlertRulesRequest](c)
	if err != nil {
		c.Log.WithError(err).Debug("failed to bind GetAlertRulesRequest")
		return echo.ErrBadRequest
	}

	rules, err := h.AlertingService.GetAllByTeamID(c.Request().Context(), req.TeamID)
	if err != nil {
		c.Log.WithError(err).Error("failed to get alert rules")
		return echo.ErrInternalServerError
	}

	return c.JSON(http.StatusOK, rules)
}

type GetAlertRuleRequest struct {
	TeamID uint `param:"teamId" validate:"required,numeric,gte=0"`
	RuleID uint `param:"ruleId" validate:"required,numeric,gte=0"`
}

func (h *Handlers) GetAlertRule(c handlers.AuthenticatedContext) error {
	req, err := helpers.Bind[GetAlertRuleRequest](c)
	if err != nil {
		c.Log.WithError(err).Debug("failed to bind GetAlertRuleRequest")
		return echo.ErrBadRequest
	}

	rule, err := h.AlertingService.GetByIDAndTeamID(c.Request().Context(), req.TeamID, req.RuleID)
	if err != nil {
		c.Log.WithError(err).Error("failed to get alert rule")
		return echo.ErrNotFound
	}

	return c.JSON(http.StatusOK, rule)
}

type PostAlertRuleRequest struct {
	TeamID    uint   `param:"teamId" validate:"required,numeric,gte=0"`
	Name      string `json:"name" validate:"required"`
	Condition string `json:"condition" validate:"required"`
	Channels  string `json:"channels" validate:"required"`
	Enabled   bool   `json:"enabled"`
}

func (h *Handlers) PostAlertRule(c handlers.AuthenticatedContext) error {
	req, err := helpers.Bind[PostAlertRuleRequest](c)
	if err != nil {
		c.Log.WithError(err).Debug("failed to bind PostAlertRuleRequest")
		return echo.ErrBadRequest
	}

	rule := &entities.AlertRule{
		TeamID:    req.TeamID,
		Name:      req.Name,
		Condition: req.Condition,
		Channels:  req.Channels,
		Enabled:   req.Enabled,
	}

	err = h.AlertingService.Create(c.Request().Context(), rule)
	if err != nil {
		c.Log.WithError(err).Error("failed to create alert rule")
		return echo.ErrInternalServerError
	}

	if rule.Enabled {
		_ = h.EventService.Publish(events.AlertRuleUpdatedEvent{
			Rule: rule,
		})
	}

	return c.JSON(http.StatusCreated, rule)
}

type PutAlertRuleRequest struct {
	TeamID    uint   `param:"teamId" validate:"required,numeric,gte=0"`
	RuleID    uint   `param:"ruleId" validate:"required,numeric,gte=0"`
	Name      string `json:"name" validate:"required"`
	Condition string `json:"condition" validate:"required"`
	Channels  string `json:"channels" validate:"required"`
	Enabled   bool   `json:"enabled"`
}

func (h *Handlers) PutAlertRule(c handlers.AuthenticatedContext) error {
	req, err := helpers.Bind[PutAlertRuleRequest](c)
	if err != nil {
		c.Log.WithError(err).Debug("failed to bind PutAlertRuleRequest")
		return echo.ErrBadRequest
	}

	rule, err := h.AlertingService.GetByIDAndTeamID(c.Request().Context(), req.TeamID, req.RuleID)
	if err != nil {
		c.Log.WithError(err).Error("failed to get alert rule for update")
		return echo.ErrNotFound
	}

	rule.Name = req.Name
	rule.Condition = req.Condition
	rule.Channels = req.Channels
	rule.Enabled = req.Enabled

	err = h.AlertingService.Update(c.Request().Context(), rule)
	if err != nil {
		c.Log.WithError(err).Error("failed to update alert rule")
		return echo.ErrInternalServerError
	}

	if rule.Enabled {
		_ = h.EventService.Publish(events.AlertRuleUpdatedEvent{
			Rule: rule,
		})
	}

	return c.JSON(http.StatusOK, rule)
}

type DeleteAlertRuleRequest struct {
	TeamID uint `param:"teamId" validate:"required,numeric,gte=0"`
	RuleID uint `param:"ruleId" validate:"required,numeric,gte=0"`
}

func (h *Handlers) DeleteAlertRule(c handlers.AuthenticatedContext) error {
	req, err := helpers.Bind[DeleteAlertRuleRequest](c)
	if err != nil {
		c.Log.WithError(err).Debug("failed to bind DeleteAlertRuleRequest")
		return echo.ErrBadRequest
	}

	rule, err := h.AlertingService.GetByIDAndTeamID(c.Request().Context(), req.TeamID, req.RuleID)
	if err != nil {
		c.Log.WithError(err).Error("failed to get alert rule for deletion")
		return echo.ErrNotFound
	}

	err = h.AlertingService.Delete(c.Request().Context(), rule)
	if err != nil {
		c.Log.WithError(err).Error("failed to delete alert rule")
		return echo.ErrInternalServerError
	}

	return c.NoContent(http.StatusNoContent)
}
