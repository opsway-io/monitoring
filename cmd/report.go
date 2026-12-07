package cmd

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/gammazero/workerpool"
	"github.com/opsway-io/monitoring/internal/check"
	"github.com/opsway-io/monitoring/internal/entities"
	"github.com/opsway-io/monitoring/internal/event"
	"github.com/opsway-io/monitoring/internal/event/events"
	"github.com/opsway-io/monitoring/internal/report"
	"github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
	"gorm.io/datatypes"
)

var reportCmd = &cobra.Command{
	Use:   "report",
	Short: "Run the Monitoring report generator worker",
	Run:   runReport,
}

func init() {
	rootCmd.AddCommand(reportCmd)
}

func runReport(cmd *cobra.Command, args []string) {
	ctx := cmd.Context()
	if ctx == nil {
		ctx = context.Background()
	}

	rootLogger := logrus.New()
	l := rootLogger.WithField("service", "opsway-monitoring-report")

	db := connectPostgres(ctx, l, false)
	chDB := connectClickHouse(ctx, l, true)
	redisClient := connectRedis(ctx, l, true)

	healthSrv := startWorkerHealthServer(ctx, rootLogger, func(checkCtx context.Context) error {
		return redisClient.Ping(checkCtx).Err()
	})
	defer healthSrv.SetReady(false)

	eventService, err := event.NewService(redisClient, "report_generator")
	if err != nil {
		l.WithError(err).Fatal("failed to create event service")
	}

	httpResultService := check.NewService(chDB)
	repo := report.NewRepository(db)
	reportService := report.NewService(repo)

	concurrency := envIntOrDefault("REPORT_CONCURRENCY", 4)
	if concurrency <= 0 {
		concurrency = 4
	}
	wp := workerpool.New(concurrency)

	healthSrv.SetReady(true)
	l.WithField("concurrency", concurrency).Info("Monitoring report generator started")

loop:
	for {
		if ctx.Err() != nil {
			break loop
		}

		messages, err := eventService.Subscribe(ctx, "ReportGenerateTask")
		if err != nil {
			l.WithError(err).Error("failed to subscribe to ReportGenerateTask, retrying in 2 seconds...")
			select {
			case <-ctx.Done():
				break loop
			case <-time.After(2 * time.Second):
				continue
			}
		}

		for msg := range messages {
			msg := msg

			wp.Submit(func() {
				var task events.ReportGenerateTask
				if err := json.Unmarshal(msg.Payload, &task); err != nil {
					l.WithError(err).Error("failed to unmarshal ReportGenerateTask")
					msg.Ack()
					return
				}

				l.WithField("task", task).Info("processing report task")

				rep, err := reportService.GetByID(ctx, task.ReportID)
				if err != nil {
					l.WithError(err).Error("failed to fetch report by ID")
					msg.Ack()
					return
				}

				if rep.Status != entities.ReportStatusPending {
					msg.Ack()
					return
				}

				var reportData entities.ReportData
				includeUptime, includePerformance, includeIncident := resolveReportSections(task.ReportType, task.Sections)

				if includeUptime {
					uptimeReport, err := httpResultService.GetByTeamIDMonitorsUptime(ctx, task.TeamID, task.Start, task.End)
					if err != nil {
						l.WithError(err).Error("failed to get uptime report")
						rep.Status = entities.ReportStatusFailed
						_ = reportService.Update(ctx, rep)
						msg.Ack()
						return
					}
					reportData.Uptime = uptimeReport
				}

				if includePerformance {
					performanceReport, err := httpResultService.GetByTeamIDMonitorsPerformance(ctx, task.TeamID, task.Start, task.End)
					if err != nil {
						l.WithError(err).Error("failed to get performance report")
						rep.Status = entities.ReportStatusFailed
						_ = reportService.Update(ctx, rep)
						msg.Ack()
						return
					}
					reportData.Performance = performanceReport
				}

				if includeIncident {
					incidentReport, err := repo.GetIncidentStatsByTeamID(ctx, task.TeamID, task.Start, task.End)
					if err != nil {
						l.WithError(err).Error("failed to get incident report")
						rep.Status = entities.ReportStatusFailed
						_ = reportService.Update(ctx, rep)
						msg.Ack()
						return
					}
					reportData.Incident = incidentReport
				}

				rep.Report = datatypes.NewJSONType(reportData)
				rep.Status = entities.ReportStatusCompleted

				if err := reportService.Update(ctx, rep); err != nil {
					l.WithError(err).Error("failed to update report status")
					msg.Ack()
					return
				}

				l.WithField("report_id", task.ReportID).Info("successfully generated report")
				msg.Ack()
			})
		}

		l.Warn("report generator subscriber channel closed, re-subscribing in 2 seconds...")
		select {
		case <-ctx.Done():
			break loop
		case <-time.After(2 * time.Second):
		}
	}

	l.Info("shutting down monitoring report generator...")
	wp.StopWait()
}

func resolveReportSections(reportType string, sections []string) (includeUptime, includePerformance, includeIncident bool) {
	switch strings.ToUpper(strings.TrimSpace(reportType)) {
	case "UPTIME":
		return true, false, false
	case "PERFORMANCE":
		return false, true, false
	case "INCIDENT":
		return false, false, true
	case "ALL":
		return true, true, true
	case "CUSTOM":
		if len(sections) == 0 {
			return true, true, true
		}
		for _, s := range sections {
			switch strings.ToUpper(strings.TrimSpace(s)) {
			case "UPTIME":
				includeUptime = true
			case "PERFORMANCE":
				includePerformance = true
			case "INCIDENT":
				includeIncident = true
			}
		}
		if !includeUptime && !includePerformance && !includeIncident {
			return true, true, true
		}
		return includeUptime, includePerformance, includeIncident
	default:
		return false, false, false
	}
}
