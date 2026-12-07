package hubsdk

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const LifecycleStreamName = "hub.lifecycle"

type LifecycleHandlers struct {
	OnTeamDeleted        func(ctx context.Context, teamID uint, tenant string) error
	OnUserDeleted        func(ctx context.Context, userID uint) error
	OnEntitlementChanged func(ctx context.Context, evt LifecycleEvent) error
	OnAPIKeyRevoked      func(ctx context.Context, evt LifecycleEvent) error
}

// SubscribeLifecycle starts:
// 1. A durable shared Redis Streams consumer group ("product-<productGroup>") for destructive
//    once-per-product hooks (hub.team.deleted, hub.user.deleted), only ACKing on success.
// 2. A per-instance consumer loop (using consumerName as an independent group) for local
//    in-memory cache invalidation (hub.entitlement.changed, hub.apikey.revoked) so EVERY replica
//    immediately evicts its cache on multi-replica deployments.
func (c *Client) SubscribeLifecycle(ctx context.Context, rdb *redis.Client, productGroup string, consumerName string, handlers LifecycleHandlers) {
	if rdb == nil || strings.TrimSpace(productGroup) == "" {
		return
	}
	if strings.TrimSpace(consumerName) == "" {
		consumerName = productGroup + "-1"
	}
	sharedGroup := "product-" + strings.TrimSpace(productGroup)
	_ = rdb.XGroupCreateMkStream(ctx, LifecycleStreamName, sharedGroup, "$").Err()

	// Durable shared consumer for destructive lifecycle actions (team/user deletion).
	go func() {
		for {
			if ctx.Err() != nil {
				return
			}
			streams, err := rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
				Group:    sharedGroup,
				Consumer: consumerName,
				Streams:  []string{LifecycleStreamName, ">"},
				Count:    20,
				Block:    5 * time.Second,
			}).Result()
			if err != nil {
				if err != redis.Nil && ctx.Err() == nil {
					time.Sleep(2 * time.Second)
				}
				continue
			}

			for _, st := range streams {
				for _, msg := range st.Messages {
					rawPayload, _ := msg.Values["payload"].(string)
					var evt LifecycleEvent
					if jsonErr := json.Unmarshal([]byte(rawPayload), &evt); jsonErr != nil {
						// Malformed payload cannot be retried meaningfully.
						_ = rdb.XAck(ctx, LifecycleStreamName, sharedGroup, msg.ID).Err()
						continue
					}
					if err := c.handleDurableEvent(ctx, evt, handlers); err == nil {
						_ = rdb.XAck(ctx, LifecycleStreamName, sharedGroup, msg.ID).Err()
					}
				}
			}
		}
	}()

	// Per-replica tailer for in-memory cache invalidation so all replicas stay consistent.
	go func() {
		lastID := "$"
		for {
			if ctx.Err() != nil {
				return
			}
			streams, err := rdb.XRead(ctx, &redis.XReadArgs{
				Streams: []string{LifecycleStreamName, lastID},
				Count:   50,
				Block:   5 * time.Second,
			}).Result()
			if err != nil {
				if err != redis.Nil && ctx.Err() == nil {
					time.Sleep(2 * time.Second)
				}
				continue
			}
			for _, st := range streams {
				for _, msg := range st.Messages {
					lastID = msg.ID
					rawPayload, _ := msg.Values["payload"].(string)
					var evt LifecycleEvent
					if jsonErr := json.Unmarshal([]byte(rawPayload), &evt); jsonErr == nil {
						c.handleCacheInvalidation(ctx, evt, handlers)
					}
				}
			}
		}
	}()
}

func (c *Client) handleCacheInvalidation(ctx context.Context, evt LifecycleEvent, handlers LifecycleHandlers) {
	tenant := evt.Tenant
	if tenant == "" && evt.TeamID > 0 {
		tenant = fmt.Sprintf("team_%d", evt.TeamID)
	}
	switch evt.Type {
	case "hub.entitlement.changed":
		if tenant != "" {
			c.InvalidateTenant(tenant)
		}
		if handlers.OnEntitlementChanged != nil {
			_ = handlers.OnEntitlementChanged(ctx, evt)
		}
	case "hub.apikey.revoked":
		c.InvalidateAPIKeyPrefix(evt.KeyPrefix)
		if handlers.OnAPIKeyRevoked != nil {
			_ = handlers.OnAPIKeyRevoked(ctx, evt)
		}
	case "hub.team.deleted":
		if tenant != "" {
			c.InvalidateTenant(tenant)
		}
	}
}

func (c *Client) handleDurableEvent(ctx context.Context, evt LifecycleEvent, handlers LifecycleHandlers) error {
	tenant := evt.Tenant
	if tenant == "" && evt.TeamID > 0 {
		tenant = fmt.Sprintf("team_%d", evt.TeamID)
	}
	switch evt.Type {
	case "hub.team.deleted":
		if handlers.OnTeamDeleted != nil && evt.TeamID > 0 {
			return handlers.OnTeamDeleted(ctx, evt.TeamID, tenant)
		}
	case "hub.user.deleted":
		if handlers.OnUserDeleted != nil && evt.UserID > 0 {
			return handlers.OnUserDeleted(ctx, evt.UserID)
		}
	}
	return nil
}
