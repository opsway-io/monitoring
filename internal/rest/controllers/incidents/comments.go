package incidents

import (
	"context"
	"net/http"
	"strings"

	"github.com/labstack/echo/v4"
	"github.com/opsway-io/monitoring/internal/entities"
	hs "github.com/opsway-io/monitoring/internal/rest/handlers"
	"github.com/opsway-io/monitoring/internal/rest/helpers"
	"github.com/opsway-io/monitoring/pkg/hubsdk"
)

func (h *Handlers) loadTeamMemberMap(ctx context.Context, teamID uint) map[uint]hubsdk.TeamMember {
	out := map[uint]hubsdk.TeamMember{}
	if h.HubSDK == nil || teamID == 0 {
		return out
	}
	members, err := h.HubSDK.GetTeamMembers(ctx, teamID)
	if err != nil {
		return out
	}
	for _, m := range members {
		out[m.ID] = m
	}
	return out
}

func memberToIncidentUser(members map[uint]hubsdk.TeamMember, userID *uint) *IncidentUserResponse {
	if userID == nil {
		return nil
	}
	m, ok := members[*userID]
	if !ok {
		return &IncidentUserResponse{ID: *userID}
	}
	displayName := m.Name
	if m.DisplayName != nil && *m.DisplayName != "" {
		displayName = *m.DisplayName
	}
	return &IncidentUserResponse{
		ID:          m.ID,
		DisplayName: displayName,
		Email:       m.Email,
	}
}

func safeDerefString(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

type GetIncidentCommentsRequest struct {
	TeamID     uint `param:"teamId" validate:"required,numeric,gte=0"`
	IncidentID uint `param:"incidentId" validate:"required,numeric,gte=0"`
}

type PostIncidentCommentRequest struct {
	TeamID     uint   `param:"teamId" validate:"required,numeric,gte=0"`
	IncidentID uint   `param:"incidentId" validate:"required,numeric,gte=0"`
	Content    string `json:"content" validate:"required,min=1,max=4000"`
}

func (h *Handlers) GetIncidentComments(c hs.AuthenticatedContext) error {
	req, err := helpers.Bind[GetIncidentCommentsRequest](c)
	if err != nil {
		return echo.ErrBadRequest
	}
	if h.DB == nil {
		return c.JSON(http.StatusOK, map[string]interface{}{"comments": []interface{}{}})
	}
	ctx := c.Request().Context()
	in, err := h.IncidentService.GetByID(ctx, req.IncidentID)
	if err != nil || in == nil || in.TeamID != req.TeamID {
		return echo.ErrNotFound
	}
	var comments []entities.IncidentComment
	_ = h.DB.WithContext(ctx).Where("incident_id = ?", req.IncidentID).Order("created_at asc").Find(&comments).Error
	members := h.loadTeamMemberMap(ctx, req.TeamID)
	out := make([]map[string]interface{}, 0, len(comments))
	for _, cm := range comments {
		uid := cm.UserID
		out = append(out, map[string]interface{}{
			"id":         cm.ID,
			"incidentId": cm.IncidentID,
			"userId":     cm.UserID,
			"user":       memberToIncidentUser(members, &uid),
			"content":    cm.Content,
			"createdAt":  cm.CreatedAt.Format("2006-01-02T15:04:05Z07:00"),
		})
	}
	return c.JSON(http.StatusOK, map[string]interface{}{"comments": out})
}

func (h *Handlers) PostIncidentComment(c hs.AuthenticatedContext) error {
	req, err := helpers.Bind[PostIncidentCommentRequest](c)
	if err != nil {
		return echo.ErrBadRequest
	}
	if h.DB == nil {
		return echo.ErrInternalServerError
	}
	ctx := c.Request().Context()
	in, err := h.IncidentService.GetByID(ctx, req.IncidentID)
	if err != nil || in == nil || in.TeamID != req.TeamID {
		return echo.ErrNotFound
	}
	comment := entities.IncidentComment{
		IncidentID: req.IncidentID,
		UserID:     c.UserID,
		Content:    strings.TrimSpace(req.Content),
	}
	if err := h.DB.WithContext(ctx).Create(&comment).Error; err != nil {
		return echo.ErrInternalServerError
	}
	return c.JSON(http.StatusCreated, map[string]interface{}{
		"id":         comment.ID,
		"incidentId": comment.IncidentID,
		"userId":     comment.UserID,
		"content":    comment.Content,
		"createdAt":  comment.CreatedAt.Format("2006-01-02T15:04:05Z07:00"),
	})
}
