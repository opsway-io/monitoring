package cmd

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/opsway-io/monitoring/internal/entities"
	"github.com/opsway-io/monitoring/internal/event"
	"github.com/opsway-io/monitoring/internal/event/events"
	"github.com/opsway-io/monitoring/internal/monitor"
	proberPkg "github.com/opsway-io/monitoring/internal/prober"
	"github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
)

var schedulerCmd = &cobra.Command{
	Use:   "scheduler",
	Short: "Run the Monitoring probe scheduler daemon",
	Run:   runScheduler,
}

func init() {
	rootCmd.AddCommand(schedulerCmd)
}

func runScheduler(cmd *cobra.Command, args []string) {
	ctx := cmd.Context()
	if ctx == nil {
		ctx = context.Background()
	}

	l := logrus.New()
	entry := l.WithField("service", "opsway-monitoring-scheduler")

	redisClient := connectRedis(ctx, entry, true)
	db := connectPostgres(ctx, entry, false)

	healthSrv := startWorkerHealthServer(ctx, l, func(checkCtx context.Context) error {
		return redisClient.Ping(checkCtx).Err()
	})

	schedule := monitor.NewSchedule(redisClient)
	eventService, err := event.NewService(redisClient, "")
	if err != nil {
		entry.WithError(err).Fatal("failed to create event service")
	}

	proberLocation := envOrDefault("PROBER_LOCATION", monitor.DefaultLocation)
	var availableLocations []string
	if raw := strings.TrimSpace(os.Getenv("PROBER_AVAILABLE_LOCATIONS")); raw != "" {
		for _, part := range strings.Split(raw, ",") {
			if p := strings.TrimSpace(part); p != "" {
				availableLocations = append(availableLocations, p)
			}
		}
	}

	hostname, _ := os.Hostname()
	instanceID := fmt.Sprintf("%s-%d", hostname, time.Now().UnixNano())

	syncActiveMonitors := func() {
		acquired, err := redisClient.SetNX(ctx, "scheduler:sync:lock", instanceID, 60*time.Second).Result()
		if err != nil || !acquired {
			return
		}
		defer func() {
			unlockCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if val, err := redisClient.Get(unlockCtx, "scheduler:sync:lock").Result(); err == nil && val == instanceID {
				_ = redisClient.Del(unlockCtx, "scheduler:sync:lock").Err()
			}
		}()

		var monitors []entities.Monitor
		if err := db.WithContext(ctx).
			Preload("Settings").
			Preload("Steps").
			Preload("Steps.Assertions").
			Preload("Steps.Variables").
			Where("state = ?", entities.MonitorStateActive).
			Find(&monitors).Error; err != nil {
			entry.WithError(err).Error("failed to query active monitors for schedule")
			return
		}

		entry.Infof("Syncing %d active monitors to schedule", len(monitors))
		for _, m := range monitors {
			if len(m.Steps) == 0 {
				continue
			}
			mCopy := m
			if len(mCopy.Settings.Locations) == 0 {
				mCopy.Settings.Locations = []string{monitor.DefaultLocation}
				if mCopy.Settings.ID != 0 {
					_ = db.WithContext(ctx).Model(&mCopy.Settings).Update("locations", mCopy.Settings.Locations).Error
				}
			}
			if err := schedule.Add(ctx, &mCopy); err != nil {
				entry.WithError(err).Errorf("failed to add monitor %d to schedule", m.ID)
			}
		}
	}

	syncActiveMonitors()

	go func() {
		ticker := time.NewTicker(5 * time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				syncActiveMonitors()
			}
		}
	}()

	proberService := proberPkg.NewService(redisClient, nil)
	runningLocations := make(map[string]bool)
	var mu sync.Mutex

	startLocationWorker := func(loc string) {
		mu.Lock()
		if runningLocations[loc] {
			mu.Unlock()
			return
		}
		runningLocations[loc] = true
		mu.Unlock()

		entry.Infof("Starting scheduler worker for location: %s", loc)
		go func(loc string) {
			for {
				if ctx.Err() != nil {
					return
				}
				if err := schedule.On(ctx, loc, func(ctx context.Context, m *entities.Monitor) {
					targetLoc := resolveTargetLocation(ctx, proberService, loc, proberLocation)
					backoffs := []time.Duration{150 * time.Millisecond, 400 * time.Millisecond}
					var pubErr error
					for attempt := 0; attempt <= len(backoffs); attempt++ {
						if pubErr = eventService.Publish(events.ProberTask{
							Monitor:  m,
							Location: targetLoc,
						}); pubErr == nil {
							break
						}
						if attempt < len(backoffs) {
							time.Sleep(backoffs[attempt])
						}
					}
					if pubErr != nil {
						entry.WithError(pubErr).WithField("monitor_id", m.ID).Error("failed to publish prober task")
					}
				}); err != nil {
					entry.WithError(err).Errorf("schedule for %s exited, retrying in 2s", loc)
					select {
					case <-ctx.Done():
						return
					case <-time.After(2 * time.Second):
					}
				}
			}
		}(loc)
	}

	initialLocations := []string{monitor.DefaultLocation, monitor.LegacyLocation, proberLocation}
	initialLocations = append(initialLocations, availableLocations...)
	for _, loc := range initialLocations {
		if loc != "" {
			startLocationWorker(loc)
		}
	}

	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				activeLocs, err := proberService.GetActiveLocations(ctx)
				if err != nil {
					continue
				}
				for _, loc := range activeLocs {
					startLocationWorker(loc.ID)
				}
			}
		}
	}()

	healthSrv.SetReady(true)
	entry.Info("Standalone monitoring scheduler running")
	<-ctx.Done()
	healthSrv.SetReady(false)
	entry.Info("Shutting down monitoring scheduler...")
}

func resolveTargetLocation(ctx context.Context, proberService proberPkg.Service, loc string, configuredLoc string) string {
	if proberService != nil {
		if activeLocs, err := proberService.GetActiveLocations(ctx); err == nil && len(activeLocs) > 0 {
			for _, active := range activeLocs {
				if active.ID == loc {
					return loc
				}
			}
			if loc == monitor.LegacyLocation || loc == monitor.DefaultLocation {
				return activeLocs[0].ID
			}
		}
	}
	if loc == monitor.LegacyLocation {
		if configuredLoc != "" && configuredLoc != monitor.LegacyLocation {
			return configuredLoc
		}
		return monitor.DefaultLocation
	}
	return loc
}
