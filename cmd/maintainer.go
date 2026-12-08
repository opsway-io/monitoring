package cmd

import (
	"context"
	"fmt"
	"time"

	"github.com/opsway-io/monitoring/internal/check"
	"github.com/opsway-io/monitoring/internal/entities"
	"github.com/opsway-io/monitoring/internal/event"
	"github.com/opsway-io/monitoring/internal/expiry"
	"github.com/opsway-io/monitoring/internal/forecaster"
	"github.com/opsway-io/monitoring/internal/maintenance"
	"github.com/opsway-io/monitoring/internal/monitor"
	"github.com/opsway-io/monitoring/internal/notification/email"
	"github.com/opsway-io/monitoring/internal/report"
	"github.com/opsway-io/monitoring/internal/rest/helpers"
	"github.com/opsway-io/monitoring/internal/statuspage"
	"github.com/opsway-io/monitoring/pkg/hubsdk"
	"github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
	"gorm.io/gorm"
)

var maintainerCmd = &cobra.Command{
	Use:   "maintainer",
	Short: "Run maintenance windows, forecaster trainer, SSL expiry, weekly reports & retention reaper",
	Run:   runMaintainer,
}

func init() {
	rootCmd.AddCommand(maintainerCmd)
}

func runMaintainer(cmd *cobra.Command, args []string) {
	ctx := cmd.Context()
	if ctx == nil {
		ctx = context.Background()
	}

	l := logrus.New()
	entry := l.WithField("service", "opsway-monitoring-maintainer")

	db := connectPostgres(ctx, entry, false)
	chDB := connectClickHouse(ctx, entry, false)
	redisClient := connectRedis(ctx, entry, true)
	hubSDK := newHubSDK(entry)

	healthSrv := startWorkerHealthServer(ctx, l, func(checkCtx context.Context) error {
		return redisClient.Ping(checkCtx).Err()
	})

	eventService, err := event.NewService(redisClient, "monitoring_maintainer")
	if err != nil {
		entry.WithError(err).Fatal("failed to create event service")
	}

	monitorSvc := monitor.NewService(db, redisClient)
	maintenanceSvc := maintenance.NewService(maintenance.NewRepository(db), eventService)
	statusPageSvc := statuspage.NewService(statuspage.NewRepository(db), nil)
	reportRepo := report.NewRepository(db)

	appURL := envOrDefault("APPLICATION_URL", "https://monitoring.opsway.eu")
	statusPageURL := envOrDefault("STATUS_PAGE_BASE_URL", "https://status.opsway.eu")
	emailSender := email.NewSenderFromEnv(entry.WithField("component", "email"))

	// 1. Maintenance window state transitions (every 10s)
	maintWorker := maintenance.NewWorker(entry, maintenanceSvc, monitorSvc, statusPageSvc, emailSender, 10*time.Second, statusPageURL)
	go func() {
		if err := maintWorker.Start(ctx); err != nil {
			entry.WithError(err).Error("maintenance worker exited")
		}
	}()

	// 2. Forecaster model training cron (every 24h)
	fcWorker := forecaster.NewWorker(monitorSvc, eventService, entry, 24*time.Hour)
	go func() {
		if err := fcWorker.Start(ctx); err != nil {
			entry.WithError(err).Error("forecaster cron exited")
		}
	}()

	if chDB != nil {
		checkSvc := check.NewService(chDB)

		// 3. SSL certificate expiry watchdog (every 1h, Hub Pillar-4 dispatch)
		expWorker := expiry.NewWorker(entry, monitorSvc, checkSvc, hubSDK, time.Hour, appURL)
		go func() {
			if err := expWorker.Start(ctx); err != nil {
				entry.WithError(err).Error("expiry worker exited")
			}
		}()

		// 4. Weekly SLA summary email worker
		weeklyWorker := report.NewWeeklyWorker(entry, hubSDK, reportRepo, monitorSvc, checkSvc, emailSender, 7*24*time.Hour, appURL)
		go func() {
			if err := weeklyWorker.Start(ctx); err != nil {
				entry.WithError(err).Error("weekly report worker exited")
			}
		}()

		// 5. ClickHouse per-tenant retention reaper (every 6h)
		go runRetentionReaper(ctx, db, chDB, hubSDK, entry, 6*time.Hour)
	}

	healthSrv.SetReady(true)
	entry.Info("Standalone monitoring maintainer running")
	<-ctx.Done()
	healthSrv.SetReady(false)
	entry.Info("Shutting down monitoring maintainer...")
}

func runRetentionReaper(ctx context.Context, db *gorm.DB, chDB *gorm.DB, hubSDK *hubsdk.Client, l *logrus.Entry, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	reap := func() {
		var teamIDs []uint
		if err := db.WithContext(ctx).Model(&entities.Monitor{}).Distinct("team_id").Pluck("team_id", &teamIDs).Error; err != nil {
			l.WithError(err).Warn("retention reaper failed to list team IDs")
			return
		}
		for _, tid := range teamIDs {
			limits := helpers.GetMonitoringLimits(ctx, hubSDK, db, tid)
			if limits.RetentionDays <= 0 || limits.RetentionDays >= 365 {
				continue
			}
			cutoff := time.Now().UTC().AddDate(0, 0, -limits.RetentionDays)
			q := fmt.Sprintf("ALTER TABLE checks DELETE WHERE team_id = %d AND created_at < toDateTime('%s')", tid, cutoff.Format("2006-01-02 15:04:05"))
			if err := chDB.WithContext(ctx).Exec(q).Error; err != nil {
				l.WithError(err).WithField("teamId", tid).Warn("clickhouse retention delete failed")
			}
		}
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			reap()
		}
	}
}
