package statuspages

import (
	"net/http"

	"github.com/labstack/echo/v4"
	"github.com/opsway-io/monitoring/internal/entities"
	"github.com/opsway-io/monitoring/internal/rest/handlers"
	"github.com/opsway-io/monitoring/internal/rest/helpers"
)

type GetStatusPageSubscribersRequest struct {
	TeamID       uint `param:"teamId" validate:"required,numeric,gt=0"`
	StatusPageID uint `param:"statusPageId" validate:"required,numeric,gt=0"`
}

type DeleteStatusPageSubscriberRequest struct {
	TeamID       uint `param:"teamId" validate:"required,numeric,gt=0"`
	StatusPageID uint `param:"statusPageId" validate:"required,numeric,gt=0"`
	SubscriberID uint `param:"subscriberId" validate:"required,numeric,gt=0"`
}

func (h *Handlers) GetStatusPageSubscribers(c handlers.AuthenticatedContext) error {
	req, err := helpers.Bind[GetStatusPageSubscribersRequest](c)
	if err != nil {
		return echo.ErrBadRequest
	}
	ctx := c.Request().Context()
	if _, err := h.StatusPageService.GetByIDAndTeamID(ctx, req.StatusPageID, req.TeamID); err != nil {
		return echo.ErrNotFound
	}
	if h.DB == nil {
		return c.JSON(http.StatusOK, map[string]interface{}{"subscribers": []interface{}{}})
	}
	var subs []entities.StatusPageSubscriber
	if err := h.DB.WithContext(ctx).
		Where("status_page_id = ?", req.StatusPageID).
		Order("created_at desc").
		Find(&subs).Error; err != nil {
		return echo.ErrInternalServerError
	}
	out := make([]map[string]interface{}, 0, len(subs))
	for _, s := range subs {
		out = append(out, map[string]interface{}{
			"id":        s.ID,
			"email":     s.Email,
			"verified":  s.Verified,
			"createdAt": s.CreatedAt.Format("2006-01-02T15:04:05Z07:00"),
		})
	}
	return c.JSON(http.StatusOK, map[string]interface{}{"subscribers": out})
}

func (h *Handlers) DeleteStatusPageSubscriber(c handlers.AuthenticatedContext) error {
	req, err := helpers.Bind[DeleteStatusPageSubscriberRequest](c)
	if err != nil {
		return echo.ErrBadRequest
	}
	ctx := c.Request().Context()
	if _, err := h.StatusPageService.GetByIDAndTeamID(ctx, req.StatusPageID, req.TeamID); err != nil {
		return echo.ErrNotFound
	}
	if h.DB == nil {
		return echo.ErrInternalServerError
	}
	res := h.DB.WithContext(ctx).
		Where("id = ? AND status_page_id = ?", req.SubscriberID, req.StatusPageID).
		Delete(&entities.StatusPageSubscriber{})
	if res.Error != nil {
		return echo.ErrInternalServerError
	}
	if res.RowsAffected == 0 {
		return echo.ErrNotFound
	}
	return c.NoContent(http.StatusNoContent)
}
