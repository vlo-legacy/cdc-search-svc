package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"gitlab.osdev.cloud/f19/vlo/be/cdc-search-svc/internal/consts"
	"gitlab.osdev.cloud/f19/vlo/be/cdc-search-svc/internal/store"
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
	Source         int      `json:"source"`
}

type PhoneNumberEventPayload struct {
	Before *PhoneNumberData `json:"before"`
	After  *PhoneNumberData `json:"after"`
	Op     string           `json:"op"` // "c", "u", "d"
}

type BankAccountData struct {
	ID             string   `json:"id"`
	AccountName    *string  `json:"account_name"`
	AccountNumber  string   `json:"account_number"`
	Status         int      `json:"status"`
	BankID         string   `json:"bank_id"`
	CountryCode    *string  `json:"country_code"`
	SpamScore      *float64 `json:"spam_score"`
	Verified       *bool    `json:"verified"`
	Classification int      `json:"classification"`
	Type           int      `json:"type"`
}

type BankAccountEventPayload struct {
	Before *BankAccountData `json:"before"`
	After  *BankAccountData `json:"after"`
	Op     string           `json:"op"` // "c", "u", "d"
}

type BankEventPayload struct {
	Before *BankData `json:"before"`
	After  *BankData `json:"after"`
	Op     string    `json:"op"` // "c", "u", "d"
}

type PhoneProfile struct {
	ID             string   `json:"phone_id"`
	UserID         *string  `json:"user_id"`
	Number         string   `json:"number"`
	Name           *string  `json:"name"`
	NormalizedName *string  `json:"normalized_name"`
	Classification string   `json:"classification"`
	PhoneType      string   `json:"phone_type"`
	Type           string   `json:"type"`
	SpamScore      *float64 `json:"spam_score"`
	Avatar         *string  `json:"avatar"`
}

type BankAccountProfile struct {
	ID             string   `json:"bank_account_id"`
	Name           string   `json:"name"`
	NormalizedName *string  `json:"normalized_name"`
	Number         string   `json:"number"`
	BankCode       string   `json:"bank_code"`
	BankName       string   `json:"bank_name"`
	BankImageUrl   string   `json:"bank_image_url"`
	CountryCode    *string  `json:"country_code"`
	SpamScore      *float64 `json:"spam_score"`
	Verified       *bool    `json:"verified"`
	Classification int      `json:"classification"`
	Type           int      `json:"type"`
}

type BankData struct {
	ID          string  `json:"id"`
	CreatedAt   int64   `json:"created_at"`
	UpdatedAt   int64   `json:"updated_at"`
	Code        string  `json:"code"`
	ImageUrl    string  `json:"image_url"`
	Name        string  `json:"name"`
	Status      int     `json:"status"`
	SwiftCode   string  `json:"swift_code"`
	Description *string `json:"description"`
}

// func (app *application) handleBankMessage(ctx context.Context, m kafka.Message) error {
// 	var wrapper struct {
// 		Payload BankEventPayload `json:"payload"`
// 	}

// 	if err := json.Unmarshal(m.Value, &wrapper); err != nil {
// 		app.logger.Errorf("failed to parse Kafka message: %v", err)
// 		return err
// 	}

// 	switch wrapper.Payload.Op {
// 	case "c", "u":
// 		if wrapper.Payload.After == nil {
// 			app.logger.Warnf("op=%s but after is nil", wrapper.Payload.Op)
// 			return nil
// 		}

// 		afterData := wrapper.Payload.After

// 		bank := &store.Bank{
// 			ID:          afterData.ID,
// 			CreatedAt:   afterData.CreatedAt,
// 			UpdatedAt:   afterData.UpdatedAt,
// 			Code:        afterData.Code,
// 			ImageUrl:    afterData.ImageUrl,
// 			Name:        afterData.Name,
// 			Status:      afterData.Status,
// 			SwiftCode:   afterData.SwiftCode,
// 			Description: afterData.Description,
// 		}

// 		existingBank, err := app.store.Banks.GetByID(ctx, afterData.ID)
// 		if err != nil && !errors.Is(err, store.ErrNotFound) {
// 			app.logger.Errorf("failed to get bank: %v", err)
// 			return err
// 		}

// 		if existingBank == nil {
// 			err := app.store.Banks.Create(ctx, bank)
// 			if err != nil {
// 				atomic.AddInt64(&app.bankErrorCount, 1)
// 				return err
// 			}
// 		} else {
// 			err := app.store.Banks.Update(ctx, bank)
// 			if err != nil {
// 				atomic.AddInt64(&app.bankErrorCount, 1)
// 				return err
// 			}
// 		}
// 		atomic.AddInt64(&app.bankSuccessCount, 1)

// 	case "d":
// 		// Delete: only `before` is present
// 		if wrapper.Payload.Before == nil {
// 			app.logger.Warn("op=d but before is nil")
// 			return nil
// 		}

// 		err := app.store.Banks.Delete(ctx, wrapper.Payload.Before.ID)
// 		if err != nil {
// 			atomic.AddInt64(&app.bankErrorCount, 1)
// 			return err
// 		}
// 		atomic.AddInt64(&app.bankSuccessCount, 1)

// 	default:
// 		app.logger.Warnf("Unknown operation type: %s", wrapper.Payload.Op)
// 	}

// 	return nil
// }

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

		var normalizedName *string
		if wrapper.Payload.After.Name != nil {
			n := normalizeVietnameseName(*wrapper.Payload.After.Name)
			normalizedName = &n
		}

		var avatar *string

		if wrapper.Payload.After.Type != 3 && wrapper.Payload.After.UserID != nil {
			user, err := app.store.Users.GetByID(ctx, *wrapper.Payload.After.UserID)
			if err != nil {
				app.logger.Errorf("failed to get user: %v", err)
			}

			if user != nil && user.Avatar != nil && *user.Avatar != "" {
				avatar = user.Avatar
			}
		}

		profile := PhoneProfile{
			ID:             wrapper.Payload.After.ID,
			UserID:         wrapper.Payload.After.UserID,
			Number:         wrapper.Payload.After.Phone,
			Name:           wrapper.Payload.After.Name,
			NormalizedName: normalizedName,
			Classification: strconv.Itoa(wrapper.Payload.After.Classification),
			PhoneType:      strconv.Itoa(wrapper.Payload.After.Type),
			Type:           "1", // fixed for phone profile
			SpamScore:      wrapper.Payload.After.SpamScore,
			Avatar:         avatar,
		}

		if wrapper.Payload.After.Type == 3 {
			app.createHotlineRedis(ctx, profile)
		} else {

			// Create pipe-separated string for search indexing
			searchString := buildPhoneProfileIDString(profile)

			newRedisKey := fmt.Sprintf("%s:%s", consts.NEW_PHONE_REDIS_KEY_PREFIX, wrapper.Payload.After.Phone)

			// Store the search string as a regular string value
			err := app.redisClient.Set(ctx, newRedisKey, searchString, time.Duration(app.config.redisCfg.searchTtl)*time.Minute).Err()
			if err != nil {
				app.logger.Errorf("failed to write search string to Redis: %v", err)
				atomic.AddInt64(&app.phoneNumberErrorCount, 1)
				return err
			}

			phoneNumberChange, changeCount := app.checkPhoneNumberChange(wrapper.Payload)

			if phoneNumberChange != nil && changeCount > 0 {
				phoneNumberData := phoneNumberChange.(*PhoneNumberData)
				phoneNumberHistory := app.convertToPhoneNumberHistory(phoneNumberData, changeCount)
				app.savePhoneNumberChange(ctx, phoneNumberHistory)
			}

			atomic.AddInt64(&app.phoneNumberSuccessCount, 1)
		}

	case "d":
		// Delete: only `before` is present
		if wrapper.Payload.Before == nil {
			app.logger.Warn("op=d but before is nil")
			return nil
		}

		newRedisKey := fmt.Sprintf("%s:%s", consts.NEW_PHONE_REDIS_KEY_PREFIX, wrapper.Payload.Before.Phone)

		err := app.redisClient.Del(ctx, newRedisKey).Err()
		if err != nil {
			app.logger.Errorf("failed to delete Redis key %s: %v", newRedisKey, err)
			atomic.AddInt64(&app.phoneNumberErrorCount, 1)
			// return err
		}

		phoneNumberChange, changeCount := app.checkPhoneNumberChange(wrapper.Payload)

		if phoneNumberChange != nil && changeCount < 0 {
			phoneNumberData := phoneNumberChange.(*PhoneNumberData)
			phoneNumberHistory := app.convertToPhoneNumberHistory(phoneNumberData, changeCount)
			app.savePhoneNumberChange(ctx, phoneNumberHistory)
		}

		atomic.AddInt64(&app.phoneNumberSuccessCount, 1)
	default:
		app.logger.Warnf("Unknown operation type: %s", wrapper.Payload.Op)
	}

	return nil
}

func (app *application) handleBankAccountMessage(ctx context.Context, m kafka.Message) error {
	var wrapper struct {
		Payload BankAccountEventPayload `json:"payload"`
	}

	if err := json.Unmarshal(m.Value, &wrapper); err != nil {
		app.logger.Errorf("failed to parse Kafka message: %v", err)
		return err
	}

	var normalizedName *string
	if wrapper.Payload.After.AccountName != nil {
		n := normalizeVietnameseName(*wrapper.Payload.After.AccountName)
		normalizedName = &n
	}

	switch wrapper.Payload.Op {
	case "c", "u":
		if wrapper.Payload.After == nil {
			app.logger.Warnf("op=%s but after is nil", wrapper.Payload.Op)
			return nil
		}

		// TODO Call API to get bank
		bank, err := app.store.Banks.GetByID(ctx, wrapper.Payload.After.BankID)
		if err != nil {
			app.logger.Errorf("failed to get bank: %v", err)
			bank = &store.Bank{
				ID:       wrapper.Payload.After.BankID,
				Code:     "",
				ImageUrl: nil,
				Name:     "",
			}
		}

		var bankImageUrl *string
		if bank.ImageUrl != nil {
			bankImageUrl = bank.ImageUrl
		}

		profile := BankAccountProfile{
			ID:             wrapper.Payload.After.ID,
			Name:           *wrapper.Payload.After.AccountName,
			NormalizedName: normalizedName,
			Number:         wrapper.Payload.After.AccountNumber,
			CountryCode:    wrapper.Payload.After.CountryCode,
			SpamScore:      wrapper.Payload.After.SpamScore,
			BankCode:       bank.Code,
			BankName:       bank.Name,
			BankImageUrl:   concatPathImage(bankImageUrl),
			Verified:       wrapper.Payload.After.Verified,
			Classification: wrapper.Payload.After.Classification,
			Type:           wrapper.Payload.After.Type,
		}

		// Create pipe-separated string for search indexing
		searchString := buildBankAccountProfileIDString(profile)

		// Store the search string as a regular string value
		searchRedisKey := fmt.Sprintf("%s:%s", consts.NEW_BANK_ACCOUNT_REDIS_KEY_PREFIX, wrapper.Payload.After.AccountNumber)
		err = app.redisClient.Set(ctx, searchRedisKey, searchString, time.Duration(app.config.redisCfg.searchTtl)*time.Minute).Err()
		if err != nil {
			app.logger.Errorf("failed to write search string to Redis: %v", err)
			atomic.AddInt64(&app.bankAccountErrorCount, 1)
			return err
		}
		atomic.AddInt64(&app.bankAccountSuccessCount, 1)

	case "d":
		// Delete: only `before` is present
		if wrapper.Payload.Before == nil {
			app.logger.Warn("op=d but before is nil")
			return nil
		}

		// Delete the search string as well
		searchRedisKey := fmt.Sprintf("%s:%s", consts.NEW_BANK_ACCOUNT_REDIS_KEY_PREFIX, wrapper.Payload.Before.AccountNumber)
		err := app.redisClient.Del(ctx, searchRedisKey).Err()
		if err != nil {
			app.logger.Errorf("failed to delete search Redis key %s: %v", searchRedisKey, err)
			atomic.AddInt64(&app.bankAccountErrorCount, 1)
			return err
		}
		atomic.AddInt64(&app.bankAccountSuccessCount, 1)

	default:
		app.logger.Warnf("Unknown operation type: %s", wrapper.Payload.Op)
	}

	return nil
}

func (app *application) createHotlineRedis(ctx context.Context, profile PhoneProfile) error {
	if profile.PhoneType != "3" {
		return nil
	}
	// Create pipe-separated string for search indexing
	searchString := buildPhoneProfileIDString(profile)

	newRedisKey := fmt.Sprintf("%s:%s", consts.NEW_HOTLINE_REDIS_KEY_PREFIX, profile.Number)

	// Store the search string as a regular string value
	err := app.redisClient.Set(ctx, newRedisKey, searchString, time.Duration(app.config.redisCfg.searchTtl)*time.Minute).Err()
	if err != nil {
		app.logger.Errorf("failed to write search string to Redis: %v", err)
		atomic.AddInt64(&app.phoneNumberErrorCount, 1)
		return err
	}
	atomic.AddInt64(&app.phoneNumberSuccessCount, 1)

	return nil
}

func (app *application) checkPhoneNumberChange(payload PhoneNumberEventPayload) (any, int) {

	if payload.Op == "d" {
		return payload.Before, -1
	}

	if payload.Before == nil {
		return payload.After, 99
	}

	if payload.Before != nil && payload.After != nil {
		count := 0
		if payload.Before.Classification != payload.After.Classification {
			count++
		}

		if payload.Before.Type != payload.After.Type {
			count++
		}

		if payload.Before.Phone != payload.After.Phone {
			count++
		}

		if payload.Before.Name != payload.After.Name {
			count++
		}

		if int(*payload.Before.SpamScore) != int(*payload.After.SpamScore) {
			count++
		}

		if count > 0 {
			return payload.After, count
		}
	}

	return nil, 0
}

func (app *application) convertToPhoneNumberHistory(data *PhoneNumberData, changeCount int) *store.PhoneNumberHistory {
	name := ""
	if data.Name != nil {
		name = *data.Name
	}

	var spamScore float64
	if data.SpamScore != nil {
		spamScore = *data.SpamScore
	} else {
		spamScore = 0.0
	}

	var userID *uuid.UUID
	if data.UserID != nil && *data.UserID != "" {
		if parsedUUID, err := uuid.Parse(*data.UserID); err == nil {
			userID = &parsedUUID
		}
	}

	return &store.PhoneNumberHistory{
		ID:             uuid.New(),
		Phone:          data.Phone,
		Name:           name,
		Classification: data.Classification,
		Type:           data.Type,
		SpamScore:      &spamScore,
		ChangeCount:    changeCount,
		UserID:         userID,
		Source:         data.Source,
		UpdatedAt:      time.Now(),
	}
}

func (app *application) savePhoneNumberChange(ctx context.Context, phoneNumberChange *store.PhoneNumberHistory) {
	app.storeContact.PhoneNumberHistories.Create(ctx, phoneNumberChange)
}
