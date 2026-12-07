package cmd

import (
	"context"

	"github.com/opsway-io/monitoring/internal/alerting"
	"github.com/opsway-io/monitoring/internal/escalation"
	"github.com/opsway-io/monitoring/internal/event"
	"github.com/opsway-io/monitoring/internal/incident"
	"github.com/opsway-io/monitoring/internal/monitor"
	"github.com/opsway-io/monitoring/internal/statuspage"
	"github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
)

var alerterCmd = &cobra.Command{
	Use:   "alerter",
	Short: "Run the Monitoring alerting & escalation daemon (Hub Pillar-4 dispatch)",
	Run:   runAlerter,
}

func init() {
	rootCmd.AddCommand(alerterCmd)
}

func runAlerter(cmd *cobra.Command, args []string) {
	ctx := cmd.Context()
	if ctx == nil {
		ctx = context.Background()
	}

	l := logrus.New()
	entry := l.WithField("service", "opsway-monitoring-alerter")

	redisClient := connectRedis(ctx, entry, true)
	db := connectPostgres(ctx, entry, false)
	hubSDK := newHubSDK(entry)

	healthSrv := startWorkerHealthServer(ctx, l, func(checkCtx context.Context) error {
		return redisClient.Ping(checkCtx).Err()
	})

	eventService, err := event.NewService(redisClient, "monitoring_alerter")
	if err != nil {
		entry.WithError(err).Fatal("failed to create event service")
	}

	alertingSvc := alerting.NewService(alerting.NewRepository(db))
	monitorSvc := monitor.NewService(db, redisClient)
	statusPageSvc := statuspage.NewService(statuspage.NewRepository(db), nil)
	escalationSvc := escalation.NewService(escalation.NewRepository(db))
	incidentSvc := incident.NewService(incident.NewRepository(db), eventService)

	workerCfg := alerting.WorkerConfig{
		ApplicationURL:    envOrDefault("APPLICATION_URL", "https://monitoring.opsway.eu"),
		StatusPageBaseURL: envOrDefault("STATUS_PAGE_BASE_URL", "https://status.opsway.eu"),
	}

	w := alerting.NewWorker(
		workerCfg,
		eventService,
		alertingSvc,
		hubSDK,
		monitorSvc,
		statusPageSvc,
		incidentSvc,
		escalationSvc,
		entry,
	)

	healthSrv.SetReady(true)
	entry.Info("Standalone monitoring alerter running")
	if err := w.Start(ctx); err != nil {
		healthSrv.SetReady(false)
		entry.WithError(err).Fatal("alerter exited with error")
	}
	healthSrv.SetReady(false)
}
