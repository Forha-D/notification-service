package repository

import (
	"context"
	"errors"
	"time"

	"notification-service/internal/model"

	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var (
	// returned when the same event+channel was already processed
	ErrDuplicateNotification = errors.New("notification already exists for dedup key")
)

type NotificationRepository struct {
	collection *mongo.Collection
}

func NewNotificationRepository(db *mongo.Database) *NotificationRepository {
	return &NotificationRepository{
		collection: db.Collection("notifications"),
	}
}

// ─────────────────────────────────────────
// CREATE
// ─────────────────────────────────────────
func (r *NotificationRepository) Create(
	ctx context.Context,
	n *model.Notification,
) error {
	n.CreatedAt = time.Now().UTC()
	if n.Status == "" {
		n.Status = model.StatusPending
	}

	res, err := r.collection.InsertOne(ctx, n)
	if err != nil {
		if mongo.IsDuplicateKeyError(err) {
			return ErrDuplicateNotification
		}
		return err
	}

	if id, ok := res.InsertedID.(primitive.ObjectID); ok {
		n.ID = id
	}
	return nil
}

// ─────────────────────────────────────────
// MARK SENT
// ─────────────────────────────────────────
func (r *NotificationRepository) MarkSent(
	ctx context.Context,
	id bson.ObjectID,
) error {
	now := time.Now().UTC()

	_, err := r.collection.UpdateOne(
		ctx,
		bson.M{"_id": id},
		bson.M{"$set": bson.M{
			"status":  model.StatusSent,
			"sent_at": now,
		}},
	)
	return err
}

// ─────────────────────────────────────────
// RECORD FAILED ATTEMPT
// called after each failed send, notification stays PENDING
// ─────────────────────────────────────────
func (r *NotificationRepository) RecordAttemptFailure(
	ctx context.Context,
	id bson.ObjectID,
	errMsg string,
) error {
	_, err := r.collection.UpdateOne(
		ctx,
		bson.M{"_id": id},
		bson.M{
			"$set": bson.M{"error_message": errMsg},
			"$inc": bson.M{"retry_count": 1},
		},
	)
	return err
}

// ─────────────────────────────────────────
// MARK FAILED
// called once retries are exhausted
// ─────────────────────────────────────────
func (r *NotificationRepository) MarkFailed(
	ctx context.Context,
	id bson.ObjectID,
	errMsg string,
) error {
	_, err := r.collection.UpdateOne(
		ctx,
		bson.M{"_id": id},
		bson.M{"$set": bson.M{
			"status":        model.StatusFailed,
			"error_message": errMsg,
		}},
	)
	return err
}

// ─────────────────────────────────────────
// FIND BY USER ID — paginated history
// ─────────────────────────────────────────
func (r *NotificationRepository) FindByUserID(
	ctx context.Context,
	userID string,
	page, size int64,
) ([]model.Notification, int64, error) {

	filter := bson.M{"user_id": userID}

	total, err := r.collection.CountDocuments(ctx, filter)
	if err != nil {
		return nil, 0, err
	}

	opts := options.Find().
		SetSort(bson.D{{Key: "created_at", Value: -1}}).
		SetSkip(page * size).
		SetLimit(size)

	cursor, err := r.collection.Find(ctx, filter, opts)
	if err != nil {
		return nil, 0, err
	}
	defer cursor.Close(ctx)

	notifications := make([]model.Notification, 0, size)
	if err := cursor.All(ctx, &notifications); err != nil {
		return nil, 0, err
	}

	return notifications, total, nil
}

// ─────────────────────────────────────────
// COUNT BY STATUS — for health check
// ─────────────────────────────────────────
func (r *NotificationRepository) CountByStatus(
	ctx context.Context,
	status model.NotificationStatus,
) (int64, error) {
	return r.collection.CountDocuments(ctx, bson.M{"status": status})
}

// ─────────────────────────────────────────
// ENSURE INDEXES — call once on startup
// ─────────────────────────────────────────
func (r *NotificationRepository) EnsureIndexes(ctx context.Context) error {
	indexes := []mongo.IndexModel{
		// history query: user_id + newest first
		{
			Keys: bson.D{
				{Key: "user_id", Value: 1},
				{Key: "created_at", Value: -1},
			},
			Options: options.Index().SetName("idx_notif_user_created"),
		},
		// idempotency: one notification per event+channel
		// partial filter so documents without a dedup_key are not constrained
		{
			Keys: bson.D{{Key: "dedup_key", Value: 1}},
			Options: options.Index().
				SetName("idx_notif_dedup").
				SetUnique(true).
				SetPartialFilterExpression(bson.D{
					{Key: "dedup_key", Value: bson.D{{Key: "$type", Value: "string"}}},
				}),
		},
		// monitoring: count pending/failed quickly
		{
			Keys:    bson.D{{Key: "status", Value: 1}},
			Options: options.Index().SetName("idx_notif_status"),
		},
		// TTL: delete notification history after 90 days
		{
			Keys: bson.D{{Key: "created_at", Value: 1}},
			Options: options.Index().
				SetName("idx_notif_ttl").
				SetExpireAfterSeconds(90 * 24 * 60 * 60),
		},
	}

	_, err := r.collection.Indexes().CreateMany(ctx, indexes)
	return err
}
