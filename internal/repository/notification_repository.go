package repository

import (
	"context"
	"errors"
	"time"

	"notification-service/internal/model"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

var ErrDuplicateNotification = errors.New("notification already exists for dedup key")

type NotificationRepository struct {
	collection *mongo.Collection
}

func NewNotificationRepository(db *mongo.Database) *NotificationRepository {
	return &NotificationRepository{
		collection: db.Collection("notifications"),
	}
}

func (r *NotificationRepository) Create(ctx context.Context, n *model.Notification) error {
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

func (r *NotificationRepository) MarkSent(ctx context.Context, id primitive.ObjectID) error {
	_, err := r.collection.UpdateOne(
		ctx,
		bson.M{"_id": id},
		bson.M{"$set": bson.M{
			"status":  model.StatusSent,
			"sent_at": time.Now().UTC(),
		}},
	)
	return err
}

func (r *NotificationRepository) RecordAttemptFailure(
	ctx context.Context,
	id primitive.ObjectID,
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

func (r *NotificationRepository) MarkFailed(
	ctx context.Context,
	id primitive.ObjectID,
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

	findOptions := options.Find().
		SetSort(bson.D{{Key: "created_at", Value: -1}}).
		SetSkip(page * size).
		SetLimit(size)

	cursor, err := r.collection.Find(ctx, filter, findOptions)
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

func (r *NotificationRepository) CountByStatus(
	ctx context.Context,
	status model.NotificationStatus,
) (int64, error) {
	return r.collection.CountDocuments(ctx, bson.M{"status": status})
}

func (r *NotificationRepository) EnsureIndexes(ctx context.Context) error {
	indexes := []mongo.IndexModel{
		{
			Keys: bson.D{
				{Key: "user_id", Value: 1},
				{Key: "created_at", Value: -1},
			},
			Options: options.Index().SetName("idx_notif_user_created"),
		},
		{
			Keys: bson.D{{Key: "dedup_key", Value: 1}},
			Options: options.Index().
				SetName("idx_notif_dedup").
				SetUnique(true).
				SetPartialFilterExpression(bson.D{
					{Key: "dedup_key", Value: bson.D{{Key: "$type", Value: "string"}}},
				}),
		},
		{
			Keys:    bson.D{{Key: "status", Value: 1}},
			Options: options.Index().SetName("idx_notif_status"),
		},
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
