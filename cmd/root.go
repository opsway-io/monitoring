package cmd

import (
	"context"
	"os"
	"strconv"

	"github.com/opsway-io/monitoring/internal/check"
	"github.com/opsway-io/monitoring/internal/connectors/clickhouse"
	"github.com/opsway-io/monitoring/internal/connectors/postgres"
	connectorRedis "github.com/opsway-io/monitoring/internal/connectors/redis"
	"github.com/opsway-io/monitoring/internal/entities"
	"github.com/opsway-io/monitoring/internal/hubapi"
	"github.com/opsway-io/monitoring/pkg/hubsdk"
	"github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
)

var rootCmd = &cobra.Command{
	Use:   "monitoring",
	Short: "Opsway Monitoring standalone product service",
}

var apiCmd = &cobra.Command{
	Use:   "api",
	Short: "Run the Monitoring REST & MCP API server",
	Run:   runAPI,
}

func init() {
	rootCmd.AddCommand(apiCmd)
}

func Execute() {
	if err := rootCmd.Execute(); err != nil {
		logrus.WithError(err).Fatal("monitoring command failed")
	}
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func runAPI(cmd *cobra.Command, args []string) {
	logger := logrus.New().WithField("service", "opsway-monitoring")
	ctx := context.Background()

	pgDSN := envOrDefault("POSTGRES_DSN", "host=localhost user=opsway_monitoring password=pass dbname=opsway_monitoring port=5432 sslmode=disable")
	db, err := postgres.NewClient(ctx, postgres.Config{DSN: pgDSN})
	if err != nil {
		logger.WithError(err).Fatal("failed to connect to opsway_monitoring postgres")
	}
	_ = db.AutoMigrate(
		&entities.MonitoringTenantSettings{},
		&entities.Monitor{},
		&entities.MonitorSettings{},
		&entities.MonitorStep{},
		&entities.Incident{},
		&entities.Report{},
		&entities.StatusPage{},
		&entities.Maintenance{},
		&entities.MaintenanceSettings{},
		&entities.Heartbeat{},
	)

	chDSN := os.Getenv("CLICKHOUSE_DSN")
	var chDB = db
	chDB = nil
	if chDSN != "" {
		if ch, chErr := clickhouse.NewClient(ctx, clickhouse.Config{DSN: chDSN}); chErr == nil {
			_ = ch.AutoMigrate(&check.Check{})
			chDB = ch
		} else {
			logger.WithError(chErr).Warn("clickhouse unavailable; running without telemetry queries")
		}
	}

	redisHost := envOrDefault("REDIS_HOST", "redis-ha-s-hl.redis")
	redisPort, _ := strconv.Atoi(envOrDefault("REDIS_PORT", "26379"))
	rdb, err := connectorRedis.NewClient(ctx, connectorRedis.Config{
		Host:         redisHost,
		Port:         uint32(redisPort),
		SentinelMode: os.Getenv("REDIS_SENTINEL_MODE") == "true",
		MasterName:   envOrDefault("REDIS_MASTER_NAME", "mymaster"),
	})
	if err != nil {
		logger.WithError(err).Warn("redis unavailable; lifecycle cache invalidation disabled")
	}

	hubURL := envOrDefault("OPSWAY_HUB_URL", "http://api.backend.svc.cluster.local:80")
	hubKey := envOrDefault("OPSWAY_HUB_INTERNAL_KEY", "valid_agent_key")
	hubSDK := hubsdk.NewClient(hubURL, hubKey)

	srv := hubapi.NewServer(db, chDB, rdb, hubSDK, logger)
	srv.StartLifecycleConsumer(ctx)

	port, _ := strconv.Atoi(envOrDefault("PORT", "8080"))
	logger.WithField("port", port).Info("starting standalone Opsway Monitoring API")
	if err := srv.Start(port); err != nil {
		logger.WithError(err).Fatal("monitoring server exited")
	}
}
