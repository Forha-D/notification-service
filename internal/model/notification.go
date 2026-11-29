package model

import (
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

// NotificationChannel — which channel was used
type NotificationChannel string

const (
	ChannelSMS   NotificationChannel = "SMS"
	ChannelEmail NotificationChannel = "EMAIL"
	ChannelPush  NotificationChannel = "PUSH"
)

// NotificationStatus — delivery status
type NotificationStatus string

const (
	StatusPending NotificationStatus = "PENDING"
	StatusSent    NotificationStatus = "SENT"
	StatusFailed  NotificationStatus = "FAILED"
)

// NotificationEvent — which Kafka event triggered it
type NotificationEvent string

const (
	EventOrderCreated      NotificationEvent = "order.created"
	EventOrderConfirmed    NotificationEvent = "order.confirmed"
	EventOrderCancelled    NotificationEvent = "order.cancelled"
	EventWalletDebited     NotificationEvent = "wallet.debited"
	EventWalletDebitFailed NotificationEvent = "wallet.debit.failed"
	EventWalletCredited    NotificationEvent = "wallet.credited"
	EventTopupConfirmed    NotificationEvent = "topup.confirmed"
	EventTopupFailed       NotificationEvent = "topup.failed"
)

// Notification — stored in MongoDB
type Notification struct {
	ID primitive.ObjectID `bson:"_id,omitempty" json:"id"`

	// ...all existing fields stay the same...

	// dedup key: prevents duplicate sends when Kafka redelivers
	// format: {event}:{entityID}:{channel}
	DedupKey string `bson:"dedup_key,omitempty" json:"-"`

	// who receives this notification
	UserID string `bson:"user_id" json:"user_id"`

	// which channel — SMS, EMAIL, PUSH
	Channel NotificationChannel `bson:"channel" json:"channel"`

	// which Kafka event triggered this
	EventSource NotificationEvent `bson:"event_source" json:"event_source"`

	// notification content
	Title   string `bson:"title" json:"title"`
	Message string `bson:"message" json:"message"`

	// delivery status
	Status NotificationStatus `bson:"status" json:"status"`

	// recipient details
	PhoneNumber string `bson:"phone_number,omitempty" json:"phone_number,omitempty"`
	Email       string `bson:"email,omitempty" json:"email,omitempty"`
	DeviceToken string `bson:"device_token,omitempty" json:"device_token,omitempty"`

	// error message if failed
	ErrorMessage string `bson:"error_message,omitempty" json:"error_message,omitempty"`

	// retry count
	RetryCount int `bson:"retry_count" json:"retry_count"`

	// raw Kafka payload for debugging
	RawPayload map[string]interface{} `bson:"raw_payload" json:"raw_payload"`

	CreatedAt time.Time  `bson:"created_at" json:"created_at"`
	SentAt    *time.Time `bson:"sent_at,omitempty" json:"sent_at,omitempty"`
}

// NotificationTemplate — maps event to title and message
type NotificationTemplate struct {
	Title   string
	Message string
}

// BuildTemplate — builds title and message from Kafka payload
func BuildTemplate(
	event NotificationEvent,
	payload map[string]interface{},
) NotificationTemplate {

	switch event {

	case EventOrderCreated:
		return NotificationTemplate{
			Title:   "Order Placed",
			Message: "Your order has been placed successfully.",
		}

	case EventOrderConfirmed:
		amount := getStr(payload, "total_amount")
		return NotificationTemplate{
			Title:   "Order Confirmed",
			Message: "Payment of " + amount + " BDT successful. Your order is confirmed.",
		}

	case EventOrderCancelled:
		return NotificationTemplate{
			Title:   "Order Cancelled",
			Message: "Your order has been cancelled.",
		}

	case EventWalletDebited:
		amount := getStr(payload, "amount")
		after := getStr(payload, "balance_after")
		return NotificationTemplate{
			Title:   "Wallet Debited",
			Message: amount + " BDT debited from your EKTA wallet. Balance: " + after + " BDT.",
		}

	case EventWalletDebitFailed:
		return NotificationTemplate{
			Title:   "Payment Failed",
			Message: "Payment failed due to insufficient wallet balance. Please top up and try again.",
		}

	case EventWalletCredited:
		amount := getStr(payload, "amount")
		after := getStr(payload, "balance_after")
		return NotificationTemplate{
			Title:   "Wallet Credited",
			Message: amount + " BDT credited to your EKTA wallet. Balance: " + after + " BDT.",
		}

	case EventTopupConfirmed:
		amount := getStr(payload, "amount")
		gateway := getStr(payload, "gateway")
		return NotificationTemplate{
			Title:   "Top-up Successful",
			Message: amount + " BDT added to your EKTA wallet via " + gateway + ".",
		}

	case EventTopupFailed:
		amount := getStr(payload, "amount")
		gateway := getStr(payload, "gateway")
		return NotificationTemplate{
			Title:   "Top-up Failed",
			Message: "Top-up of " + amount + " BDT via " + gateway + " failed. Please try again.",
		}

	default:
		return NotificationTemplate{
			Title:   "EKTA Notification",
			Message: "You have a new notification from EKTA.",
		}
	}
}

// getStr — safely extract string from payload
func getStr(payload map[string]interface{}, key string) string {
	if val, ok := payload[key]; ok && val != nil {
		switch value := val.(type) {
		case string:
			return value
		case fmt.Stringer:
			return value.String()
		default:
			return fmt.Sprint(value)
		}
	}
	return ""
}
