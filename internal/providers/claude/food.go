package claude

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"event/ingestion-service/internal/config"
	"event/ingestion-service/internal/logging"

	"github.com/anthropics/anthropic-sdk-go"
)

const (
	// FoodMaxTokens fits a roundup of some thirty shops. LLM_MAX_TOKENS is sized
	// for one event and would cut the list short.
	FoodMaxTokens = 8192
	// maxPlaceQueries bounds the geocoding calls one shop can cost.
	maxPlaceQueries = 3
)

// FoodShop is one branch of a shop that a post talks about.
type FoodShop struct {
	Name   string  `json:"name"`
	NameTH *string `json:"name_th"`
	// Branch is the mall, building or soi. nil when the post does not say.
	Branch *string `json:"branch"`
	// AllBranches means the post is about every branch, so none in particular.
	AllBranches bool    `json:"all_branches"`
	AddressText *string `json:"address_text"`
	// PlaceQueries are the places to geocode, best first. Never the shop name.
	PlaceQueries []string `json:"place_queries"`
	InBangkok    *bool    `json:"in_bangkok"`
	Categories   []string `json:"categories"`
	PriceMin     *int     `json:"price_min"`
	PriceMax     *int     `json:"price_max"`
	PriceText    *string  `json:"price_text"`
}

// FoodResult is one post's outcome. No shops and no error means the post is not
// about a place to eat.
type FoodResult struct {
	RawPostID int64
	Shops     []FoodShop
	Error     error
	// Call is the raw request outcome, for the admin call log.
	Call CallInfo
}

// FoodClient is the shop extraction contract.
type FoodClient interface {
	SubmitFood(ctx context.Context, reqs []ExtractionRequest) (batchID string, err error)
	Poll(ctx context.Context, batchID string) (status BatchStatus, err error)
	FetchFoodResults(ctx context.Context, batchID string) ([]FoodResult, error)
}

// Food is the Message Batches client for the food map. It runs on LLM_MODEL,
// like event extraction, and shares its polling.
type Food struct {
	*Claude
	logger *logging.TLogger
}

var _ FoodClient = (*Food)(nil)

func NewFood(cfg config.Source) *Food {
	return &Food{Claude: New(cfg), logger: logging.New(logging.LayerProvider)}
}

var foodPrompt = NewPrompt(foodSystemPrompt)

// FoodPrompt is the system prompt the food job runs with.
func FoodPrompt() Prompt { return foodPrompt }

// SubmitFood sends every post as one batch, with the raw post id as custom_id.
func (p *Food) SubmitFood(ctx context.Context, reqs []ExtractionRequest) (string, error) {
	logger := p.logger.SetContext("provider.claude.submitFood", logging.SetContextOptions{Silent: true})

	if len(reqs) == 0 {
		return "", fmt.Errorf("submitFood: refusing to create an empty batch")
	}

	requests := make([]anthropic.MessageBatchNewParamsRequest, 0, len(reqs))
	for _, req := range reqs {
		requests = append(requests, anthropic.MessageBatchNewParamsRequest{
			CustomID: strconv.FormatInt(req.RawPostID, 10),
			Params: anthropic.MessageBatchNewParamsRequestParams{
				Model:     anthropic.Model(p.cfg().LLM.Model),
				MaxTokens: FoodMaxTokens,
				System: []anthropic.TextBlockParam{{
					Text:         foodSystemPrompt,
					CacheControl: anthropic.NewCacheControlEphemeralParam(),
				}},
				Messages: []anthropic.MessageParam{
					anthropic.NewUserMessage(anthropic.NewTextBlock(
						userMessage(req.PostedAt.In(bangkokTZ).Format(time.RFC3339), req.Caption),
					)),
				},
			},
		})
	}

	batch, err := p.client().Messages.Batches.New(ctx, anthropic.MessageBatchNewParams{Requests: requests})
	if err != nil {
		logger.Error(logging.Meta{Message: "Failed to submit food batch", Data: map[string]any{"requests": len(requests)}, Error: err})
		return "", fmt.Errorf("submit food message batch: %w", err)
	}
	return batch.ID, nil
}

// FetchFoodResults streams the batch's .jsonl output and decodes every line. A
// per-item failure is carried in FoodResult.Error rather than returned.
func (p *Food) FetchFoodResults(ctx context.Context, batchID string) ([]FoodResult, error) {
	logger := p.logger.SetContext("provider.claude.fetchFoodResults", logging.SetContextOptions{Silent: true})

	stream := p.client().Messages.Batches.ResultsStreaming(ctx, batchID)
	defer stream.Close()

	results := make([]FoodResult, 0)
	for stream.Next() {
		entry := stream.Current()

		rawPostID, err := strconv.ParseInt(entry.CustomID, 10, 64)
		if err != nil {
			logger.Error(logging.Meta{
				Message: "food batch result has an unusable custom_id",
				Data:    map[string]any{"batch_id": batchID, "custom_id": entry.CustomID},
				Error:   err,
			})
			continue
		}

		result := FoodResult{RawPostID: rawPostID, Call: callInfo(entry)}
		if entry.Result.Type == "succeeded" {
			result.Shops, result.Error = decodeFoodShops(result.Call.Text)
		} else {
			result.Error = fmt.Errorf("batch request %s: %s", entry.Result.Type, entry.Result.Error.Error.Message)
		}
		results = append(results, result)
	}
	if err := stream.Err(); err != nil {
		logger.Error(logging.Meta{Message: "Failed to read food batch results", Data: map[string]any{"batch_id": batchID}, Error: err})
		return nil, fmt.Errorf("read results of food message batch %s: %w", batchID, err)
	}
	return results, nil
}

// decodeFoodShops reads the model's answer and drops what it had no business
// saying, such as an unknown category.
func decodeFoodShops(text string) ([]FoodShop, error) {
	var payload struct {
		// A pointer, so an answer in another shape is not read as "no shops".
		Shops *[]FoodShop `json:"shops"`
	}
	if err := json.Unmarshal([]byte(stripCodeFence(text)), &payload); err != nil {
		return nil, fmt.Errorf("invalid json: %w (response: %s)", err, truncate(text, rawResponseLogLimit))
	}
	if payload.Shops == nil {
		return nil, fmt.Errorf("answer has no shops list (response: %s)", truncate(text, rawResponseLogLimit))
	}

	shops := make([]FoodShop, 0, len(*payload.Shops))
	for _, shop := range *payload.Shops {
		shop.Name = strings.TrimSpace(shop.Name)
		if shop.Name == "" {
			continue
		}
		shop.NameTH = trimmed(shop.NameTH)
		shop.Branch = trimmed(shop.Branch)
		shop.AddressText = trimmed(shop.AddressText)
		shop.PriceText = trimmed(shop.PriceText)
		shop.PriceMin = sanitizePrice(shop.PriceMin)
		shop.PriceMax = sanitizePrice(shop.PriceMax)
		if shop.PriceMin != nil && shop.PriceMax != nil && *shop.PriceMin > *shop.PriceMax {
			shop.PriceMin, shop.PriceMax = shop.PriceMax, shop.PriceMin
		}
		shop.Categories = keepAllowed(shop.Categories, allowedFoodCategories)
		shop.PlaceQueries = cleanTags(shop.PlaceQueries)
		if len(shop.PlaceQueries) > maxPlaceQueries {
			shop.PlaceQueries = shop.PlaceQueries[:maxPlaceQueries]
		}
		shops = append(shops, shop)
	}
	return shops, nil
}

// allowedFoodCategories is the list in Core-Service's src/libs/food.ts.
var allowedFoodCategories = map[string]bool{
	"bakery":    true,
	"ice_cream": true,
	"dessert":   true,
	"drinks":    true,
	"cafe":      true,
	"thai":      true,
	"japanese":  true,
	"korean":    true,
	"chinese":   true,
	"western":   true,
}

func trimmed(value *string) *string {
	if value == nil {
		return nil
	}
	text := strings.TrimSpace(*value)
	if text == "" || strings.EqualFold(text, "null") {
		return nil
	}
	return &text
}
