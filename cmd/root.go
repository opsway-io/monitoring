package cmd

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/opsway-io/monitoring/internal/check"
	"github.com/opsway-io/monitoring/internal/connectors/clickhouse"
	"github.com/opsway-io/monitoring/internal/connectors/postgres"
	connectorRedis "github.com/opsway-io/monitoring/internal/connectors/redis"
	"github.com/opsway-io/monitoring/internal/entities"
	"github.com/opsway-io/monitoring/internal/hubapi"
	"github.com/opsway-io/monitoring/pkg/hubsdk"
	"github.com/redis/go-redis/v9"
	"github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
	"gorm.io/gorm"

	_ "go.uber.org/automaxprocs"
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
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := rootCmd.ExecuteContext(ctx); err != nil {
		logrus.WithError(err).Fatal("monitoring command failed")
	}
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envIntOrDefault(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if parsed, err := strconv.Atoi(v); err == nil {
			return parsed
		}
	}
	return fallback
}

func connectPostgres(ctx context.Context, l *logrus.Entry, migrate bool) *gorm.DB {
	pgDSN := envOrDefault("POSTGRES_DSN", "host=localhost user=opsway_monitoring password=pass dbname=opsway_monitoring port=5432 sslmode=disable")
	db, err := postgres.NewClient(ctx, postgres.Config{DSN: pgDSN})
	if err != nil {
		l.WithError(err).Fatal("failed to connect to opsway_monitoring postgres")
	}
	if migrate {
		if err := autoMigrateAll(db); err != nil {
			l.WithError(err).Fatal("failed to auto-migrate opsway_monitoring schema")
		}
	}
	return db
}

func autoMigrateAll(db *gorm.DB) error {
	if err := db.SetupJoinTable(&entities.ChangelogEntry{}, "Authors", &entities.ChangelogEntryAuthor{}); err != nil {
		return err
	}
	return db.AutoMigrate(
		&entities.MonitoringTenantSettings{},
		&entities.Monitor{},
		&entities.MonitorSettings{},
		&entities.MonitorStep{},
		&entities.MonitorAssertion{},
		&entities.MonitorVariable{},
		&entities.Incident{},
		&entities.IncidentOccurrence{},
		&entities.IncidentComment{},
		&entities.AlertRule{},
		&entities.AlertTrigger{},
		&entities.EscalationPolicy{},
		&entities.OnCallRotation{},
		&entities.EscalationJob{},
		&entities.NotificationJob{},
		&entities.Heartbeat{},
		&entities.Maintenance{},
		&entities.MaintenanceSettings{},
		&entities.MaintenanceComment{},
		&entities.StatusPage{},
		&entities.StatusPageGroup{},
		&entities.StatusPageSubscriber{},
		&entities.Changelog{},
		&entities.ChangelogEntry{},
		&entities.ChangelogEntryAuthor{},
		&entities.Report{},
	)
}

func connectClickHouse(ctx context.Context, l *logrus.Entry, required bool, migrate ...bool) *gorm.DB {
	chDSN := os.Getenv("CLICKHOUSE_DSN")
	if chDSN == "" {
		if required {
			l.Fatal("CLICKHOUSE_DSN is required")
		}
		return nil
	}
	ch, err := clickhouse.NewClient(ctx, clickhouse.Config{DSN: chDSN})
	if err != nil {
		if required {
			l.WithError(err).Fatal("failed to connect to clickhouse")
		}
		l.WithError(err).Warn("clickhouse unavailable; running without telemetry queries")
		return nil
	}
	if len(migrate) > 0 && migrate[0] {
		if err := ch.AutoMigrate(&check.Check{}); err != nil {
			l.WithError(err).Warn("clickhouse checks AutoMigrate warning")
		}
	}
	return ch
}

func connectRedis(ctx context.Context, l *logrus.Entry, required bool) *redis.Client {
	redisHost := envOrDefault("REDIS_HOST", "redis-ha-s-hl.redis")
	redisPort := envIntOrDefault("REDIS_PORT", 26379)
	redisDB := envIntOrDefault("REDIS_DB", 0)
	rdb, err := connectorRedis.NewClient(ctx, connectorRedis.Config{
		Host:         redisHost,
		Port:         uint32(redisPort),
		User:         os.Getenv("REDIS_USER"),
		Password:     os.Getenv("REDIS_PASSWORD"),
		DB:           redisDB,
		SentinelMode: os.Getenv("REDIS_SENTINEL_MODE") == "true",
		MasterName:   envOrDefault("REDIS_MASTER_NAME", "mymaster"),
	})
	if err != nil {
		if required {
			l.WithError(err).Fatal("failed to connect to redis")
		}
		l.WithError(err).Warn("redis unavailable; event and lifecycle consumers disabled")
		return nil
	}
	return rdb
}

func newHubSDK(l *logrus.Entry) *hubsdk.Client {
	hubURL := envOrDefault("OPSWAY_HUB_URL", "http://api.backend.svc.cluster.local:80")
	hubKey := os.Getenv("OPSWAY_HUB_INTERNAL_KEY")
	if hubKey == "" {
		l.Warn("OPSWAY_HUB_INTERNAL_KEY is not set; internal control-plane endpoints will fail closed")
	}
	return hubsdk.NewClient(hubURL, hubKey)
}

func runAPI(cmd *cobra.Command, args []string) {
	ctx := cmd.Context()
	if ctx == nil {
		ctx = context.Background()
	}
	logger := logrus.New().WithField("service", "opsway-monitoring-api")

	db := connectPostgres(ctx, logger, true)
	chDB := connectClickHouse(ctx, logger, false, true)
	rdb := connectRedis(ctx, logger, false)
	hubSDK := newHubSDK(logger)

	srv := hubapi.NewServer(db, chDB, rdb, hubSDK, logger)
	srv.StartLifecycleConsumer(ctx)

	port := envIntOrDefault("PORT", 8080)
	errCh := make(chan error, 1)
	go func() {
		logger.WithField("port", port).Info("starting standalone Opsway Monitoring API")
		if err := srv.Start(port); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		logger.Info("received shutdown signal; draining HTTP server")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			logger.WithError(err).Error("graceful shutdown failed")
		}
	case err := <-errCh:
		if err != nil {
			logger.WithError(err).Fatal("monitoring API server exited with error")
		}
	}
}
