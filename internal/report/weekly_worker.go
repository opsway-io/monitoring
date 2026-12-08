package report

import (
	"context"
	"fmt"
	"time"

	"github.com/opsway-io/monitoring/internal/check"
	"github.com/opsway-io/monitoring/internal/entities"
	"github.com/opsway-io/monitoring/internal/monitor"
	"github.com/opsway-io/monitoring/internal/notification/email"
	"github.com/opsway-io/monitoring/internal/notification/email/templates"
	"github.com/opsway-io/monitoring/pkg/hubsdk"
	"github.com/sirupsen/logrus"
)

type WeeklyWorker interface {
	Start(ctx context.Context) error
}

type weeklyWorker struct {
	logger         *logrus.Entry
	hubSDK         *hubsdk.Client
	reportRepo     Repository
	monitorService monitor.Service
	checkService   check.Service
	emailSender    email.Sender
	interval       time.Duration
	applicationURL string
}

func NewWeeklyWorker(
	logger *logrus.Entry,
	hubSDK *hubsdk.Client,
	reportRepo Repository,
	monitorService monitor.Service,
	checkService check.Service,
	emailSender email.Sender,
	interval time.Duration,
	applicationURL string,
) WeeklyWorker {
	return &weeklyWorker{
		logger:         logger.WithField("component", "weekly_report_worker"),
		hubSDK:         hubSDK,
		reportRepo:     reportRepo,
		monitorService: monitorService,
		checkService:   checkService,
		emailSender:    emailSender,
		interval:       interval,
		applicationURL: applicationURL,
	}
}

func (w *weeklyWorker) Start(ctx context.Context) error {
	w.logger.Info("starting weekly report worker")

	ticker := time.NewTicker(w.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			w.logger.Info("stopping weekly report worker")
			return nil
		case <-ticker.C:
			w.generateAndSendReports(ctx)
		}
	}
}

func (w *weeklyWorker) generateAndSendReports(ctx context.Context) {
	w.logger.Info("generating weekly reports for all teams")

	monitorsList, err := w.monitorService.GetMonitorsByStates(ctx, []entities.MonitorState{
		entities.MonitorStateActive,
		entities.MonitorStateInactive,
		entities.MonitorStateMaintenance,
	})
	if err != nil {
		w.logger.WithError(err).Error("failed to fetch monitors")
		return
	}

	if monitorsList == nil || len(*monitorsList) == 0 {
		return
	}

	teamMonitors := make(map[uint][]entities.Monitor)
	for _, m := range *monitorsList {
		teamMonitors[m.TeamID] = append(teamMonitors[m.TeamID], m)
	}

	end := time.Now()
	start := end.Add(-7 * 24 * time.Hour)
	startStr := start.Format(time.RFC3339)
	endStr := end.Format(time.RFC3339)

	for teamID, mList := range teamMonitors {
		w.sendReportForTeam(ctx, teamID, mList, startStr, endStr, start, end)
	}
}

func (w *weeklyWorker) sendReportForTeam(ctx context.Context, teamID uint, monitors []entities.Monitor, startStr, endStr string, start, end time.Time) {
	// Respect tenant policy opt-out (monitoring_tenant_settings.weekly_report_enabled)
	if w.reportRepo != nil && !w.reportRepo.IsWeeklyReportEnabled(ctx, teamID) {
		return
	}

	// 1. Gather stats
	uptimeStats, err := w.checkService.GetByTeamIDMonitorsUptime(ctx, teamID, startStr, endStr)
	if err != nil {
		w.logger.WithError(err).Error("failed to get uptime stats")
		return
	}

	incidentStats, err := w.reportRepo.GetIncidentStatsByTeamID(ctx, teamID, startStr, endStr)
	if err != nil {
		w.logger.WithError(err).Error("failed to get incident stats")
		return
	}

	// 2. Aggregate
	var totalUptime float64
	monitorsUp := 0
	monitorsDown := 0

	downMonitorIDs := make(map[uint]struct{})
	if activeMonitorIDs, err := w.reportRepo.GetUnresolvedIncidentMonitorIDsByTeamID(ctx, teamID); err != nil {
		w.logger.WithError(err).Warn("failed to get active incidents for weekly report")
	} else {
		for _, id := range activeMonitorIDs {
			downMonitorIDs[id] = struct{}{}
		}
	}

	for _, m := range monitors {
		if m.State == entities.MonitorStateActive {
			if _, isDown := downMonitorIDs[m.ID]; isDown {
				monitorsDown++
			} else {
				monitorsUp++
			}
		}
	}

	totalMonitorsWithData := 0
	if uptimeStats != nil {
		for _, u := range *uptimeStats {
			totalUptime += float64(u.UptimePercentage)
			totalMonitorsWithData++
		}
	}

	averageUptime := 100.0
	if totalMonitorsWithData > 0 {
		averageUptime = totalUptime / float64(totalMonitorsWithData)
	}

	totalIncidents := 0
	resolvedIncidents := 0
	if incidentStats != nil {
		for _, inc := range *incidentStats {
			totalIncidents += inc.Count
			resolvedIncidents += inc.ResolvedCount
		}
	}

	// 3. Get team users via Hub SDK
	if w.hubSDK == nil {
		return
	}
	members, err := w.hubSDK.GetTeamMembers(ctx, teamID)
	if err != nil || len(members) == 0 {
		return
	}

	teamName := fmt.Sprintf("Team #%d", teamID)
	if integ, intErr := w.hubSDK.GetTeamIntegrations(ctx, teamID); intErr == nil && integ != nil && integ.TeamName != "" {
		teamName = integ.TeamName
	}

	dashboardURL := fmt.Sprintf("%s/monitors", w.applicationURL)
	tpl := &templates.WeeklyReportTemplate{
		TeamName:          teamName,
		StartDate:         start.Format("Jan 02, 2006"),
		EndDate:           end.Format("Jan 02, 2006"),
		DashboardURL:      dashboardURL,
		TotalMonitors:     len(monitors),
		MonitorsUp:        monitorsUp,
		MonitorsDown:      monitorsDown,
		TotalIncidents:    totalIncidents,
		ResolvedIncidents: resolvedIncidents,
		AverageUptime:     fmt.Sprintf("%.2f", averageUptime),
	}

	// 4. Send emails
	for _, member := range members {
		if member.Email == "" {
			continue
		}
		if err := w.emailSender.Send(ctx, "", member.Email, tpl); err != nil {
			w.logger.WithError(err).Error("failed to send weekly report email")
		}
	}
}
