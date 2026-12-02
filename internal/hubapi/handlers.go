package hubapi

import (
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/opsway-io/monitoring/internal/entities"
	"github.com/opsway-io/monitoring/pkg/hubsdk"
	"gorm.io/datatypes"
)

func parseUintParam(c echo.Context, name string) (uint, error) {
	v, err := strconv.ParseUint(c.Param(name), 10, 64)
	if err != nil {
		return 0, err
	}
	return uint(v), nil
}

// --- Monitors CRUD ---

func (s *Server) handleGetMonitor(c echo.Context) error {
	id, _ := hubsdk.GetIdentity(c)
	monID, err := parseUintParam(c, "monitorId")
	if err != nil {
		return echo.ErrBadRequest
	}
	var mon entities.Monitor
	if err := s.db.WithContext(c.Request().Context()).
		Preload("Settings").Preload("Steps").
		Where("id = ? AND team_id = ?", monID, id.TeamID).
		First(&mon).Error; err != nil {
		return echo.ErrNotFound
	}
	return c.JSON(http.StatusOK, mon)
}

func (s *Server) handleCreateMonitor(c echo.Context) error {
	id, _ := hubsdk.GetIdentity(c)
	var mon entities.Monitor
	if err := c.Bind(&mon); err != nil {
		return echo.ErrBadRequest
	}
	if strings.TrimSpace(mon.Name) == "" {
		return echo.NewHTTPError(http.StatusBadRequest, "name is required")
	}
	mon.ID = 0
	mon.TeamID = id.TeamID
	if err := s.db.WithContext(c.Request().Context()).Create(&mon).Error; err != nil {
		s.logger.WithError(err).Error("failed to create monitor")
		return echo.ErrInternalServerError
	}
	return c.JSON(http.StatusCreated, mon)
}

func (s *Server) handleUpdateMonitor(c echo.Context) error {
	id, _ := hubsdk.GetIdentity(c)
	monID, err := parseUintParam(c, "monitorId")
	if err != nil {
		return echo.ErrBadRequest
	}
	ctx := c.Request().Context()
	var existing entities.Monitor
	if err := s.db.WithContext(ctx).Where("id = ? AND team_id = ?", monID, id.TeamID).First(&existing).Error; err != nil {
		return echo.ErrNotFound
	}
	var patch entities.Monitor
	if err := c.Bind(&patch); err != nil {
		return echo.ErrBadRequest
	}
	patch.ID = existing.ID
	patch.TeamID = id.TeamID
	patch.CreatedAt = existing.CreatedAt
	if err := s.db.WithContext(ctx).Save(&patch).Error; err != nil {
		return echo.ErrInternalServerError
	}
	return c.JSON(http.StatusOK, patch)
}

func (s *Server) handleDeleteMonitor(c echo.Context) error {
	id, _ := hubsdk.GetIdentity(c)
	monID, err := parseUintParam(c, "monitorId")
	if err != nil {
		return echo.ErrBadRequest
	}
	res := s.db.WithContext(c.Request().Context()).Where("id = ? AND team_id = ?", monID, id.TeamID).Delete(&entities.Monitor{})
	if res.Error != nil {
		return echo.ErrInternalServerError
	}
	if res.RowsAffected == 0 {
		return echo.ErrNotFound
	}
	return c.NoContent(http.StatusNoContent)
}

// --- Incidents CRUD & DORA Analytics ---

func (s *Server) handleGetIncident(c echo.Context) error {
	id, _ := hubsdk.GetIdentity(c)
	incID, err := parseUintParam(c, "incidentId")
	if err != nil {
		return echo.ErrBadRequest
	}
	var inc entities.Incident
	if err := s.db.WithContext(c.Request().Context()).Where("id = ? AND team_id = ?", incID, id.TeamID).First(&inc).Error; err != nil {
		return echo.ErrNotFound
	}
	return c.JSON(http.StatusOK, inc)
}

func (s *Server) handleAcknowledgeIncident(c echo.Context) error {
	id, _ := hubsdk.GetIdentity(c)
	incID, err := parseUintParam(c, "incidentId")
	if err != nil {
		return echo.ErrBadRequest
	}
	ctx := c.Request().Context()
	var inc entities.Incident
	if err := s.db.WithContext(ctx).Where("id = ? AND team_id = ?", incID, id.TeamID).First(&inc).Error; err != nil {
		return echo.ErrNotFound
	}
	now := time.Now().UTC()
	inc.Acknowledged = true
	inc.AcknowledgedAt = &now
	if id.UserID > 0 {
		uid := id.UserID
		inc.AcknowledgedBy = &uid
	}
	if err := s.db.WithContext(ctx).Save(&inc).Error; err != nil {
		return echo.ErrInternalServerError
	}
	return c.NoContent(http.StatusOK)
}

func (s *Server) handleResolveIncident(c echo.Context) error {
	id, _ := hubsdk.GetIdentity(c)
	incID, err := parseUintParam(c, "incidentId")
	if err != nil {
		return echo.ErrBadRequest
	}
	var req struct {
		Resolved bool `json:"resolved"`
	}
	if err := c.Bind(&req); err != nil {
		return echo.ErrBadRequest
	}
	ctx := c.Request().Context()
	var inc entities.Incident
	if err := s.db.WithContext(ctx).Where("id = ? AND team_id = ?", incID, id.TeamID).First(&inc).Error; err != nil {
		return echo.ErrNotFound
	}
	inc.Resolved = req.Resolved
	if req.Resolved {
		now := time.Now().UTC()
		inc.ResolvedAt = &now
		if id.UserID > 0 {
			uid := id.UserID
			inc.ResolvedBy = &uid
		}
	}
	if err := s.db.WithContext(ctx).Save(&inc).Error; err != nil {
		return echo.ErrInternalServerError
	}
	return c.NoContent(http.StatusOK)
}

func (s *Server) handleIncidentAnalytics(c echo.Context) error {
	id, _ := hubsdk.GetIdentity(c)
	days, _ := strconv.Atoi(c.QueryParam("days"))
	if days <= 0 || days > 365 {
		days = 30
	}
	cutoff := time.Now().UTC().Add(-time.Duration(days) * 24 * time.Hour)
	var list []entities.Incident
	_ = s.db.WithContext(c.Request().Context()).
		Where("team_id = ? AND created_at >= ?", id.TeamID, cutoff).
		Find(&list).Error

	var total, resolved, acknowledged, mttrCount, mttaCount int
	var mttrSum, mttaSum float64
	for _, inc := range list {
		total++
		if inc.Resolved {
			resolved++
			if inc.ResolvedAt != nil && !inc.ResolvedAt.Before(inc.CreatedAt) {
				mttrSum += inc.ResolvedAt.Sub(inc.CreatedAt).Seconds()
				mttrCount++
			}
		}
		if inc.Acknowledged {
			acknowledged++
			if inc.AcknowledgedAt != nil && !inc.AcknowledgedAt.Before(inc.CreatedAt) {
				mttaSum += inc.AcknowledgedAt.Sub(inc.CreatedAt).Seconds()
				mttaCount++
			}
		}
	}
	mttr := 0.0
	if mttrCount > 0 {
		mttr = math.Round(mttrSum / float64(mttrCount))
	}
	mtta := 0.0
	if mttaCount > 0 {
		mtta = math.Round(mttaSum / float64(mttaCount))
	}
	windowSeconds := float64(days) * 86400.0
	mtbf := windowSeconds
	if total > 0 {
		mtbf = math.Round(windowSeconds / float64(total))
	}
	rating := "LOW"
	switch {
	case total == 0 || mttr < 3600:
		rating = "ELITE"
	case mttr < 86400:
		rating = "HIGH"
	case mttr < 7*86400:
		rating = "MEDIUM"
	}

	return c.JSON(http.StatusOK, map[string]interface{}{
		"windowDays":            days,
		"totalIncidents":        total,
		"resolvedIncidents":     resolved,
		"acknowledgedIncidents": acknowledged,
		"mttrSeconds":           mttr,
		"mttaSeconds":           mtta,
		"mtbfSeconds":           mtbf,
		"incidentRatePerDay":    math.Round((float64(total)/float64(days))*100) / 100,
		"doraRating":            rating,
	})
}

// --- Reports CRUD ---

func (s *Server) handleListReports(c echo.Context) error {
	id, _ := hubsdk.GetIdentity(c)
	var reps []entities.Report
	_ = s.db.WithContext(c.Request().Context()).Where("team_id = ?", id.TeamID).Order("id desc").Find(&reps).Error
	return c.JSON(http.StatusOK, map[string]interface{}{"reports": reps})
}

func (s *Server) handleGetReport(c echo.Context) error {
	id, _ := hubsdk.GetIdentity(c)
	repID, err := parseUintParam(c, "reportId")
	if err != nil {
		return echo.ErrBadRequest
	}
	var rep entities.Report
	if err := s.db.WithContext(c.Request().Context()).Where("id = ? AND team_id = ?", repID, id.TeamID).First(&rep).Error; err != nil {
		return echo.ErrNotFound
	}
	return c.JSON(http.StatusOK, map[string]interface{}{
		"id":        rep.ID,
		"teamId":    rep.TeamID,
		"type":      string(rep.Type),
		"status":    string(rep.Status),
		"createdAt": rep.CreatedAt.Format(time.RFC3339),
		"data":      rep.Report.Data(),
	})
}

func (s *Server) handleCreateReport(c echo.Context) error {
	id, _ := hubsdk.GetIdentity(c)
	var req struct {
		ReportType string   `json:"reportType"`
		Sections   []string `json:"sections,omitempty"`
		Start      string   `json:"start"`
		End        string   `json:"end"`
	}
	if err := c.Bind(&req); err != nil {
		return echo.ErrBadRequest
	}
	rt, err := entities.ReportFrom(req.ReportType)
	if err != nil {
		return echo.ErrBadRequest
	}
	rep := entities.Report{
		TeamID: id.TeamID,
		Type:   rt,
		Status: entities.ReportStatusPending,
		Report: datatypes.NewJSONType(entities.ReportData{}),
	}
	if err := s.db.WithContext(c.Request().Context()).Create(&rep).Error; err != nil {
		return echo.ErrInternalServerError
	}
	return c.JSON(http.StatusCreated, rep)
}

func (s *Server) handleDeleteReport(c echo.Context) error {
	id, _ := hubsdk.GetIdentity(c)
	repID, err := parseUintParam(c, "reportId")
	if err != nil {
		return echo.ErrBadRequest
	}
	res := s.db.WithContext(c.Request().Context()).Where("id = ? AND team_id = ?", repID, id.TeamID).Delete(&entities.Report{})
	if res.Error != nil {
		return echo.ErrInternalServerError
	}
	if res.RowsAffected == 0 {
		return echo.ErrNotFound
	}
	return c.NoContent(http.StatusNoContent)
}

// --- Status Pages, Maintenance & Heartbeats ---

func (s *Server) handleListStatusPages(c echo.Context) error {
	id, _ := hubsdk.GetIdentity(c)
	var list []entities.StatusPage
	_ = s.db.WithContext(c.Request().Context()).Where("team_id = ?", id.TeamID).Order("id desc").Find(&list).Error
	return c.JSON(http.StatusOK, map[string]interface{}{"statusPages": list})
}

func (s *Server) handleListMaintenance(c echo.Context) error {
	id, _ := hubsdk.GetIdentity(c)
	var list []entities.Maintenance
	_ = s.db.WithContext(c.Request().Context()).Preload("Settings").Where("team_id = ?", id.TeamID).Order("id desc").Find(&list).Error
	return c.JSON(http.StatusOK, map[string]interface{}{"maintenance": list})
}

func (s *Server) handleListHeartbeats(c echo.Context) error {
	id, _ := hubsdk.GetIdentity(c)
	var list []entities.Heartbeat
	_ = s.db.WithContext(c.Request().Context()).Where("team_id = ?", id.TeamID).Order("id desc").Find(&list).Error
	return c.JSON(http.StatusOK, map[string]interface{}{"heartbeats": list})
}
