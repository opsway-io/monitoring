package escalation

import (
	"errors"
	"net/http"

	"github.com/labstack/echo/v4"
	"github.com/opsway-io/monitoring/internal/entities"
	esc "github.com/opsway-io/monitoring/internal/escalation"
	hs "github.com/opsway-io/monitoring/internal/rest/handlers"
	"github.com/opsway-io/monitoring/internal/rest/helpers"
	"github.com/opsway-io/monitoring/pkg/hubsdk"
	"github.com/sirupsen/logrus"
	"gorm.io/gorm"
)

type Handlers struct {
	EscalationService esc.Service
	HubSDK            *hubsdk.Client
}

func Register(e *echo.Group, logger *logrus.Entry, escalationService esc.Service, hubSDK *hubsdk.Client) {
	h := &Handlers{
		EscalationService: escalationService,
		HubSDK:            hubSDK,
	}
	AuthHandler := hs.AuthenticatedHandlerFactory(logger)
	e.GET("/teams/:teamId/escalation", AuthHandler(h.GetEscalationPolicy))
	e.PUT("/teams/:teamId/escalation", AuthHandler(h.PutEscalationPolicy), hubsdk.RequireRole("ADMIN"))
}

type EscalationPolicyRequest struct {
	TeamID uint `param:"teamId" validate:"required,numeric,gte=0"`
}

type OnCallRotationResponse struct {
	UserID uint `json:"userId"`
	Tier   int  `json:"tier"`
}

type EscalationPolicyResponse struct {
	Name                     string                   `json:"name"`
	EscalationTimeoutMinutes int                      `json:"escalationTimeoutMinutes"`
	EnforcedChannel          string                   `json:"enforcedChannel"`
	Rotations                []OnCallRotationResponse `json:"rotations"`
}

func (h *Handlers) GetEscalationPolicy(c hs.AuthenticatedContext) error {
	req, err := helpers.Bind[EscalationPolicyRequest](c)
	if err != nil {
		return echo.ErrBadRequest
	}
	ctx := c.Request().Context()
	policy, err := h.EscalationService.GetPolicyByTeamID(ctx, req.TeamID)
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return c.JSON(http.StatusOK, EscalationPolicyResponse{
				Name:                     "Default Escalation",
				EscalationTimeoutMinutes: 15,
				EnforcedChannel:          "",
				Rotations:                []OnCallRotationResponse{},
			})
		}
		return echo.ErrInternalServerError
	}

	rotations, err := h.EscalationService.GetRotationsByPolicyID(ctx, policy.ID)
	if err != nil {
		return echo.ErrInternalServerError
	}
	rotationResps := make([]OnCallRotationResponse, 0, len(rotations))
	for _, r := range rotations {
		rotationResps = append(rotationResps, OnCallRotationResponse{
			UserID: r.UserID,
			Tier:   r.Tier,
		})
	}
	return c.JSON(http.StatusOK, EscalationPolicyResponse{
		Name:                     policy.Name,
		EscalationTimeoutMinutes: policy.EscalationTimeoutMinutes,
		EnforcedChannel:          policy.EnforcedChannel,
		Rotations:                rotationResps,
	})
}

type PutEscalationPolicyRequest struct {
	TeamID                   uint                     `param:"teamId" validate:"required,numeric,gte=0"`
	Name                     string                   `json:"name" validate:"required"`
	EscalationTimeoutMinutes int                      `json:"escalationTimeoutMinutes" validate:"required,min=1"`
	EnforcedChannel          string                   `json:"enforcedChannel" validate:"omitempty,oneof=email sms voice"`
	Rotations                []OnCallRotationResponse `json:"rotations"`
}

func (h *Handlers) PutEscalationPolicy(c hs.AuthenticatedContext) error {
	req, err := helpers.Bind[PutEscalationPolicyRequest](c)
	if err != nil {
		return echo.ErrBadRequest
	}
	ctx := c.Request().Context()

	if req.EnforcedChannel != "" && h.HubSDK != nil {
		members, err := h.HubSDK.GetTeamMembers(ctx, req.TeamID)
		if err == nil {
			byID := map[uint]hubsdk.TeamMember{}
			for _, m := range members {
				byID[m.ID] = m
			}
			for _, r := range req.Rotations {
				u, ok := byID[r.UserID]
				if !ok {
					return echo.NewHTTPError(http.StatusBadRequest, "invalid user in rotation")
				}
				if req.EnforcedChannel == "email" && u.Email == "" {
					return echo.NewHTTPError(http.StatusBadRequest, "user "+u.Name+" does not have an email address")
				}
				if (req.EnforcedChannel == "sms" || req.EnforcedChannel == "voice") && (u.PhoneNumber == nil || *u.PhoneNumber == "") {
					return echo.NewHTTPError(http.StatusBadRequest, "user "+u.Name+" does not have a phone number configured")
				}
			}
		}
	}

	policy, err := h.EscalationService.GetPolicyByTeamID(ctx, req.TeamID)
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return echo.ErrInternalServerError
	}
	if errors.Is(err, gorm.ErrRecordNotFound) || policy == nil {
		policy = &entities.EscalationPolicy{
			TeamID:                   req.TeamID,
			Name:                     req.Name,
			EscalationTimeoutMinutes: req.EscalationTimeoutMinutes,
			EnforcedChannel:          req.EnforcedChannel,
		}
		if err := h.EscalationService.CreatePolicy(ctx, policy); err != nil {
			return echo.ErrInternalServerError
		}
	} else {
		policy.Name = req.Name
		policy.EscalationTimeoutMinutes = req.EscalationTimeoutMinutes
		policy.EnforcedChannel = req.EnforcedChannel
		if err := h.EscalationService.UpdatePolicy(ctx, policy); err != nil {
			return echo.ErrInternalServerError
		}
	}

	newRotations := make([]entities.OnCallRotation, 0, len(req.Rotations))
	for _, r := range req.Rotations {
		newRotations = append(newRotations, entities.OnCallRotation{
			EscalationPolicyID: policy.ID,
			UserID:             r.UserID,
			Tier:               r.Tier,
		})
	}
	if err := h.EscalationService.SetRotations(ctx, policy.ID, newRotations); err != nil {
		return echo.ErrInternalServerError
	}
	return c.NoContent(http.StatusOK)
}
