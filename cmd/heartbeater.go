package cmd

import (
	"context"
	"time"

	"github.com/opsway-io/monitoring/internal/event"
	"github.com/opsway-io/monitoring/internal/heartbeats"
	"github.com/opsway-io/monitoring/internal/incident"
	"github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
)

var heartbeaterCmd = &cobra.Command{
	Use:   "heartbeater",
	Short: "Run the Monitoring heartbeat watchdog daemon",
	Run:   runHeartbeater,
}

func init() {
	rootCmd.AddCommand(heartbeaterCmd)
}

func runHeartbeater(cmd *cobra.Command, args []string) {
	ctx := cmd.Context()
	if ctx == nil {
		ctx = context.Background()
	}

	l := logrus.New()
	entry := l.WithField("service", "opsway-monitoring-heartbeater")

	redisClient := connectRedis(ctx, entry, true)
	db := connectPostgres(ctx, entry, false)

	healthSrv := startWorkerHealthServer(ctx, l, func(checkCtx context.Context) error {
		return redisClient.Ping(checkCtx).Err()
	})

	eventService, err := event.NewService(redisClient, "heartbeater")
	if err != nil {
		entry.WithError(err).Fatal("failed to create event service")
	}

	heartbeatService := heartbeats.NewService(heartbeats.NewRepository(db))
	incidentService := incident.NewService(incident.NewRepository(db), eventService)

	worker := heartbeats.NewWorker(heartbeatService, incidentService, entry, 10*time.Second)
	worker.SetRedisClient(redisClient)

	healthSrv.SetReady(true)
	if err := worker.Start(ctx); err != nil {
		healthSrv.SetReady(false)
		entry.WithError(err).Fatal("heartbeater exited with error")
	}
	healthSrv.SetReady(false)
}
