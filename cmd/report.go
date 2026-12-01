package cmd

import (
	"context"
	"encoding/json"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/gammazero/workerpool"
	"github.com/opsway-io/monitoring/internal/check"
	"github.com/opsway-io/monitoring/internal/connectors/clickhouse"
	"github.com/opsway-io/monitoring/internal/connectors/postgres"
	connectorRedis "github.com/opsway-io/monitoring/internal/connectors/redis"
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

	l := logrus.New().WithField("service", "opsway-monitoring-report")

	pgDSN := envOrDefault("POSTGRES_DSN", "host=localhost user=opsway_monitoring password=pass dbname=opsway_monitoring port=5432 sslmode=disable")
	db, err := postgres.NewClient(ctx, postgres.Config{DSN: pgDSN})
	if err != nil {
		l.WithError(err).Fatal("failed to connect to opsway_monitoring postgres")
	}
	_ = db.AutoMigrate(&entities.Report{})

	chDSN := envOrDefault("CLICKHOUSE_DSN", "")
	if chDSN == "" {
		l.Fatal("CLICKHOUSE_DSN is required for the report worker")
	}
	chDB, err := clickhouse.NewClient(ctx, clickhouse.Config{DSN: chDSN})
	if err != nil {
		l.WithError(err).Fatal("failed to connect to clickhouse")
	}

	redisHost := envOrDefault("REDIS_HOST", "redis-ha-s-hl.redis")
	redisPort, _ := strconv.Atoi(envOrDefault("REDIS_PORT", "26379"))
	redisDB, _ := strconv.Atoi(envOrDefault("REDIS_DB", "0"))
	redisClient, err := connectorRedis.NewClient(ctx, connectorRedis.Config{
		Host:         redisHost,
		Port:         uint32(redisPort),
		Password:     os.Getenv("REDIS_PASSWORD"),
		DB:           redisDB,
		SentinelMode: os.Getenv("REDIS_SENTINEL_MODE") == "true",
		MasterName:   envOrDefault("REDIS_MASTER_NAME", "mymaster"),
	})
	if err != nil {
		l.WithError(err).Fatal("failed to connect to redis")
	}

	eventService, err := event.NewService(redisClient, "report_generator")
	if err != nil {
		l.WithError(err).Fatal("failed to create event service")
	}

	httpResultService := check.NewService(chDB)
	repo := report.NewRepository(db)
	reportService := report.NewService(repo)

	concurrency, _ := strconv.Atoi(envOrDefault("REPORT_CONCURRENCY", "4"))
	if concurrency <= 0 {
		concurrency = 4
	}
	wp := workerpool.New(concurrency)

	l.WithField("concurrency", concurrency).Info("Monitoring report generator started")

	for {
		if ctx.Err() != nil {
			break
		}

		messages, err := eventService.Subscribe(ctx, "ReportGenerateTask")
		if err != nil {
			l.WithError(err).Error("failed to subscribe to ReportGenerateTask, retrying in 2 seconds...")
			select {
			case <-ctx.Done():
				break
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
			break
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
