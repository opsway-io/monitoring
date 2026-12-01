package entities

// ChannelType represents a Hub notification delivery channel requested by Monitoring.
type ChannelType string

const (
	ChannelTypeEmail   ChannelType = "email"
	ChannelTypeSMS     ChannelType = "sms"
	ChannelTypeVoice   ChannelType = "voice"
	ChannelTypeSlack   ChannelType = "slack"
	ChannelTypeWebhook ChannelType = "webhook"
)

// User is a lightweight read-only external reference to a Hub user ID.
// Authoritative user records live exclusively in opsway_hub.
type User struct {
	ID uint `gorm:"primaryKey"`
}
