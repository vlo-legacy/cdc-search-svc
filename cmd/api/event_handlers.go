package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/segmentio/kafka-go"
	"gitlab.osdev.cloud/f19/vlo/be/cdc-search-svc/internal/consts"
)

type PhoneNumberData struct {
	ID             string   `json:"id"`
	Classification int      `json:"classification"`
	Phone          string   `json:"phone"`
	Type           int      `json:"type"`
	UserID         *string  `json:"user_id"`
	Name           *string  `json:"name"`
	CountryCode    *string  `json:"country_code"`
	Business       *bool    `json:"business"`
	Priority       *bool    `json:"priority"`
	Verified       *bool    `json:"verified"`
	SpamScore      *float64 `json:"spam_score"`
}

type PhoneNumberEventPayload struct {
	Before *PhoneNumberData `json:"before"`
	After  *PhoneNumberData `json:"after"`
	Op     string           `json:"op"` // "c", "u", "d"
}

type PhoneProfile struct {
	ID             string   `json:"phone_id"`
	UserID         *string  `json:"user_id"`
	Number         string   `json:"number"`
	Name           *string  `json:"name"`
	Classification string   `json:"classification"`
	PhoneType      string   `json:"phone_type"`
	Type           string   `json:"type"`
	SpamScore      *float64 `json:"spam_score"`
}

func (app *application) handlePhoneNumberMessage(ctx context.Context, m kafka.Message) error {
	var wrapper struct {
		Payload PhoneNumberEventPayload `json:"payload"`
	}

	if err := json.Unmarshal(m.Value, &wrapper); err != nil {
		app.logger.Errorf("failed to parse Kafka message: %v", err)
		return err
	}

	switch wrapper.Payload.Op {
	case "c", "u":
		if wrapper.Payload.After == nil {
			app.logger.Warnf("op=%s but after is nil", wrapper.Payload.Op)
			return nil
		}

		profile := PhoneProfile{
			ID:             wrapper.Payload.After.ID,
			UserID:         wrapper.Payload.After.UserID,
			Number:         wrapper.Payload.After.Phone,
			Name:           wrapper.Payload.After.Name,
			Classification: strconv.Itoa(wrapper.Payload.After.Classification),
			PhoneType:      strconv.Itoa(wrapper.Payload.After.Type),
			Type:           "1", // fixed for phone profile
			SpamScore:      wrapper.Payload.After.SpamScore,
		}

		data, err := json.Marshal(profile)
		if err != nil {
			app.logger.Errorf("failed to marshal identity profile: %v", err)
			return err
		}

		redisKey := fmt.Sprintf("%s:%s", consts.PHONE_REDIS_KEY_PREFIX, wrapper.Payload.After.ID)
		err = app.redisClient.Do(ctx, "JSON.SET", redisKey, "$", string(data)).Err()
		if err != nil {
			app.logger.Errorf("failed to write to Redis: %v", err)
			return err
		}

	case "d":
		// Delete: only `before` is present
		if wrapper.Payload.Before == nil {
			app.logger.Warn("op=d but before is nil")
			return nil
		}

		redisKey := fmt.Sprintf("%s:%s", consts.PHONE_REDIS_KEY_PREFIX, wrapper.Payload.Before.ID)
		err := app.redisClient.Del(ctx, redisKey).Err()
		if err != nil {
			app.logger.Errorf("failed to delete Redis key %s: %v", redisKey, err)
			return err
		}

	default:
		app.logger.Warnf("Unknown operation type: %s", wrapper.Payload.Op)
	}

	return nil
}
