package main

import (
	"context"
	"encoding/json"
	"fmt"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/nyaruka/phonenumbers"
	"gitlab.osdev.cloud/f19/vlo/be/cdc-search-svc/internal/consts"
	"gitlab.osdev.cloud/f19/vlo/be/cdc-search-svc/internal/env"
)

func (app *application) background(fn func()) {
	app.wg.Add(1)

	go func() {
		defer app.wg.Done()

		defer func() {
			if err := recover(); err != nil {
				app.logger.Errorw("background goroutine panicked",
					"error", err,
					"stacktrace", string(debug.Stack()),
				)
			}
		}()
		fn()
	}()
}

func GetOrSetCache[T any](ctx context.Context, app *application, key string, ttl time.Duration, loader func() (T, error)) (T, error) {
	var zero T

	val, err := app.redisClient.Get(ctx, key).Result()
	if err == nil {
		var result T
		if unmarshalErr := json.Unmarshal([]byte(val), &result); unmarshalErr == nil {
			return result, nil
		} else {
			app.logger.Errorf("Error unmarshaling cache key %s: %v. Removing bad cache entry.", key, unmarshalErr)
			app.redisClient.Del(ctx, key)
		}
	} else if err != redis.Nil {
		app.logger.Errorf("Error getting cache key %s from Redis: %v", key, err)
		return zero, err
	}

	// Cache miss or unmarshal failure: Load data using the provided loader function
	result, loadErr := loader()
	if loadErr != nil {
		app.logger.Errorf("Error loading data for cache key %s: %v", key, loadErr)
		return zero, loadErr
	}

	data, marshalErr := json.Marshal(result)
	if marshalErr == nil {
		setErr := app.redisClient.Set(ctx, key, data, ttl).Err()
		if setErr != nil {
			app.logger.Errorf("Error setting cache key %s in Redis: %v", key, setErr)
		}
	} else {
		app.logger.Errorf("Error marshaling data for cache key %s: %v. Data will not be cached.", key, marshalErr)
	}

	return result, nil
}

func normalizePhoneNumber(raw string) (string, error) {
	num, err := phonenumbers.Parse(raw, "VN")
	if err != nil {
		return "", fmt.Errorf("invalid phone number format")
	}
	if !phonenumbers.IsValidNumber(num) {
		return "", fmt.Errorf("not a valid phone number")
	}
	return phonenumbers.Format(num, phonenumbers.E164), nil
}

func concatPathImage(path *string) string {
	if path == nil {
		return ""
	}

	originUrl := env.GetString("ORIGIN_URL", "https://api6-vlo.osdev.cloud")

	return fmt.Sprintf("%s%s%s", originUrl, consts.FILE_PATH_PREFIX, *path)
}

func normalizeVietnameseName(name string) string {
	// Loại bỏ dấu để search nhanh hơn
	normalized := strings.Map(func(r rune) rune {
		switch r {
		case 'à', 'á', 'ạ', 'ả', 'ã', 'â', 'ầ', 'ấ', 'ậ', 'ẩ', 'ẫ', 'ă', 'ằ', 'ắ', 'ặ', 'ẳ', 'ẵ':
			return 'a'
		case 'è', 'é', 'ẹ', 'ẻ', 'ẽ', 'ê', 'ề', 'ế', 'ệ', 'ể', 'ễ':
			return 'e'
		case 'ì', 'í', 'ị', 'ỉ', 'ĩ':
			return 'i'
		case 'ò', 'ó', 'ọ', 'ỏ', 'õ', 'ô', 'ồ', 'ố', 'ộ', 'ổ', 'ỗ', 'ơ', 'ờ', 'ớ', 'ợ', 'ở', 'ỡ':
			return 'o'
		case 'ù', 'ú', 'ụ', 'ủ', 'ũ', 'ư', 'ừ', 'ứ', 'ự', 'ử', 'ữ':
			return 'u'
		case 'ỳ', 'ý', 'ỵ', 'ỷ', 'ỹ':
			return 'y'
		case 'đ':
			return 'd'
		default:
			return r
		}
	}, strings.ToLower(name))

	return strings.TrimSpace(normalized)
}

// buildProfileIDString creates a pipe-separated string from profile fields
// Format: ID|UserID|Number|Name|...
func buildProfileIDString(fields ...string) string {
	var result strings.Builder
	for i, field := range fields {
		if i > 0 {
			result.WriteString("|")
		}
		if field != "" {
			result.WriteString(field)
		}
	}
	return result.String()
}

// buildPhoneProfileIDString creates a pipe-separated string for phone profile
func buildPhoneProfileIDString(profile PhoneProfile) string {
	userID := ""
	if profile.UserID != nil {
		userID = *profile.UserID
	}

	name := ""
	if profile.Name != nil {
		name = *profile.Name
	}

	avatar := ""
	if profile.Avatar != nil && *profile.Avatar != "" {
		avatar = *profile.Avatar
	}

	result := buildProfileIDString(
		profile.ID,
		userID,
		profile.Number,
		name,
		profile.Classification,
		profile.PhoneType,
		profile.Type,
	)

	spamScore := "0"
	if profile.SpamScore != nil {
		spamScore = strconv.FormatFloat(*profile.SpamScore, 'f', -1, 64)
	}

	if avatar != "" {
		result = result + "|" + spamScore + "|" + avatar
	} else {
		result = result + "|" + spamScore
	}

	return result

}

// buildBankAccountProfileIDString creates a pipe-separated string for bank account profile
func buildBankAccountProfileIDString(profile BankAccountProfile) string {
	spamScore := "0"
	if profile.SpamScore != nil {
		spamScore = strconv.FormatFloat(*profile.SpamScore, 'f', -1, 64)
	}

	verified := "0"
	if profile.Verified != nil && *profile.Verified {
		verified = "1"
	} else {
		verified = "0"
	}

	return buildProfileIDString(
		profile.ID,
		profile.Name,
		profile.Number,
		profile.BankCode,
		profile.BankName,
		profile.BankImageUrl,
		*profile.CountryCode,
		verified,
		strconv.Itoa(profile.Classification),
		strconv.Itoa(profile.Type),
	) + "|" + spamScore
}
