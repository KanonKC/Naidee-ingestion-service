package food

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"event/ingestion-service/internal/logging"
	"event/ingestion-service/internal/providers/claude"
	"event/ingestion-service/internal/repositories/foodplace"
	"event/ingestion-service/internal/repositories/foodrun"
	"event/ingestion-service/internal/repositories/igrawpost"
	"event/ingestion-service/internal/repositories/llmcall"
)

// extract puts every pending post through one batch and lands the shops.
func (s *Service) extract(ctx context.Context, logger *logging.TLogger, runID int64, limit int, counters *foodrun.Counters) error {
	posts, err := s.posts.ListUnprocessedFood(ctx, limit)
	if err != nil {
		return err
	}
	if len(posts) == 0 {
		logger.Info(logging.Meta{Message: "no new posts to read"})
		return nil
	}

	requests := make([]claude.ExtractionRequest, len(posts))
	for i, post := range posts {
		requests[i] = claude.ExtractionRequest{RawPostID: post.ID, PostedAt: post.PostedAt, Caption: post.Caption}
	}
	batchID, err := s.model.SubmitFood(ctx, requests)
	if err != nil {
		return err
	}
	counters.PostsSubmitted = len(posts)
	logger.Info(logging.Meta{Message: "batch submitted", Data: map[string]any{"batch_id": batchID, "requests": len(posts)}})
	if err := s.runs.SetBatch(ctx, runID, batchID, len(posts)); err != nil {
		return err
	}

	if err := s.waitForBatch(ctx, logger, batchID); err != nil {
		return err
	}
	results, err := s.model.FetchFoodResults(ctx, batchID)
	if err != nil {
		return err
	}
	logger.Info(logging.Meta{Message: "batch completed", Data: map[string]any{"batch_id": batchID, "results": len(results)}})

	s.recordCalls(ctx, logger, runID, batchID, posts, results)
	return s.land(ctx, logger, posts, results, counters)
}

// waitForBatch polls until the batch ends or BATCH_POLL_TIMEOUT passes. The posts
// of a batch given up on stay pending for the next run.
func (s *Service) waitForBatch(ctx context.Context, logger *logging.TLogger, batchID string) error {
	timeout := s.cfg().LLM.PollTimeout
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(s.cfg().LLM.PollInterval)
	defer ticker.Stop()
	for {
		status, err := s.model.Poll(ctx, batchID)
		if err != nil {
			logger.Warn(logging.Meta{Message: "batch poll attempt failed", Data: map[string]any{"batch_id": batchID}, Error: err})
		} else if status.Ended {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("batch %s did not end within %s", batchID, timeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// land writes the shops of every post.
//
// Shops with a known branch go first, over all posts: a post that names a shop
// without saying where can then be linked to the shop's only branch, also when
// that branch comes from another post of the same batch.
func (s *Service) land(ctx context.Context, logger *logging.TLogger, posts []igrawpost.UnprocessedPost, results []claude.FoodResult, counters *foodrun.Counters) error {
	byID := make(map[int64]claude.FoodResult, len(results))
	for _, result := range results {
		byID[result.RawPostID] = result
	}

	placeIDs := make(map[int64][]int64, len(posts))
	failed := make(map[int64]bool)
	fail := func(post igrawpost.UnprocessedPost, err error) {
		logger.Warn(logging.Meta{Message: "post failed, it stays pending", Data: map[string]any{"raw_post_id": post.ID}, Error: err})
		failed[post.ID] = true
		counters.PostsFailed++
	}

	for _, post := range posts {
		result, ok := byID[post.ID]
		if !ok {
			result.Error = fmt.Errorf("batch returned no result")
		}
		if result.Error != nil {
			fail(post, result.Error)
			continue
		}
		for _, shop := range result.Shops {
			if branchOf(shop) == nil {
				continue
			}
			if err := s.landShop(ctx, post.ID, shop, placeIDs, counters); err != nil {
				fail(post, err)
				break
			}
		}
	}

	for _, post := range posts {
		if failed[post.ID] {
			continue
		}
		if err := s.landUnplaced(ctx, logger, post, byID[post.ID].Shops, placeIDs, counters); err != nil {
			fail(post, err)
			continue
		}
		if err := s.places.FinishPost(ctx, post.ID, placeIDs[post.ID]); err != nil {
			fail(post, err)
			continue
		}
		counters.PostsSucceeded++
	}
	return ctx.Err()
}

func (s *Service) landShop(ctx context.Context, postID int64, shop claude.FoodShop, placeIDs map[int64][]int64, counters *foodrun.Counters) error {
	nameKey := key(shop.Name)
	if nameKey == "" {
		return nil
	}
	branch := branchOf(shop)
	branchKey := ""
	if branch != nil {
		branchKey = key(*branch)
	}
	id, created, err := s.places.Upsert(ctx, foodplace.UpsertFoodPlace{
		Name: shop.Name, NameTH: shop.NameTH, Branch: branch,
		NameKey: nameKey, BranchKey: branchKey,
		PlaceQueries: shop.PlaceQueries, AddressText: shop.AddressText, InBangkok: shop.InBangkok,
		Categories: shop.Categories, PriceMin: shop.PriceMin, PriceMax: shop.PriceMax, PriceText: shop.PriceText,
	})
	if err != nil {
		return err
	}
	if created {
		counters.PlacesNew++
	}
	placeIDs[postID] = append(placeIDs[postID], id)
	return nil
}

// landUnplaced handles the shops a post names without a branch. "Every branch"
// belongs to each branch we know. Otherwise the shop's only known branch is meant;
// with none or several there is no telling, so an admin gets to decide.
func (s *Service) landUnplaced(ctx context.Context, logger *logging.TLogger, post igrawpost.UnprocessedPost, shops []claude.FoodShop, placeIDs map[int64][]int64, counters *foodrun.Counters) error {
	for _, shop := range shops {
		nameKey := key(shop.Name)
		if nameKey == "" || branchOf(shop) != nil {
			continue
		}
		branches, err := s.places.ListBranches(ctx, nameKey)
		if err != nil {
			return err
		}
		switch {
		case shop.AllBranches || len(branches) == 1:
			placeIDs[post.ID] = append(placeIDs[post.ID], branches...)
			if len(branches) == 0 {
				logger.Info(logging.Meta{Message: "every branch of a shop we have no branch of, not pinned", Data: map[string]any{"raw_post_id": post.ID, "shop": shop.Name}})
			}
		default:
			if err := s.landShop(ctx, post.ID, shop, placeIDs, counters); err != nil {
				return err
			}
		}
	}
	return nil
}

// branchOf is what tells a shop's places apart: the branch, or failing that the
// place to search for.
func branchOf(shop claude.FoodShop) *string {
	if shop.AllBranches {
		return nil
	}
	if shop.Branch != nil && key(*shop.Branch) != "" {
		return shop.Branch
	}
	if len(shop.PlaceQueries) > 0 && key(shop.PlaceQueries[0]) != "" {
		return &shop.PlaceQueries[0]
	}
	return nil
}

// key drops the differences that do not make another shop: case, spacing and
// punctuation.
func key(name string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsLetter(r) || unicode.IsMark(r) || unicode.IsNumber(r) {
			return unicode.ToLower(r)
		}
		return -1
	}, name)
}

// recordCalls writes one llm_call_logs row per post. A logging failure is a
// warning, never a failed run.
func (s *Service) recordCalls(ctx context.Context, logger *logging.TLogger, runID int64, batchID string, posts []igrawpost.UnprocessedPost, results []claude.FoodResult) {
	prompt := claude.FoodPrompt()
	if err := s.callLog.EnsurePrompt(ctx, prompt.Hash, "food", prompt.Body); err != nil {
		logger.Warn(logging.Meta{Message: "Failed to store food prompt for call log", Error: err})
	}

	model := s.cfg().LLM.Model
	calls := make([]llmcall.CreateLLMCall, 0, len(posts))
	for _, post := range posts {
		customID := strconv.FormatInt(post.ID, 10)
		call := llmcall.CreateLLMCall{
			Step: "food", RunID: runID, RawPostID: post.ID, Provider: "claude", Model: model,
			BatchID: &batchID, CustomID: &customID, PromptHash: &prompt.Hash,
			Request: map[string]any{
				"model":        model,
				"max_tokens":   claude.FoodMaxTokens,
				"user_message": claude.UserMessage(post.PostedAt, post.Caption),
			},
			Result: llmcall.ResultMissing,
		}
		index := slices.IndexFunc(results, func(result claude.FoodResult) bool { return result.RawPostID == post.ID })
		if index < 0 {
			message := "batch returned no result for this post"
			call.Error = &message
		} else {
			fillCall(&call, results[index])
		}
		calls = append(calls, call)
	}
	if err := s.callLog.InsertMany(ctx, calls); err != nil {
		logger.Warn(logging.Meta{Message: "Failed to write food call logs", Data: map[string]any{"calls": len(calls)}, Error: err})
	}
}

func fillCall(call *llmcall.CreateLLMCall, result claude.FoodResult) {
	info := result.Call
	if info.Model != "" {
		call.Model = info.Model
	}
	call.ResponseRaw = optional(info.Raw)
	call.ResponseText = optional(info.Text)
	call.Result = info.ResultType
	if info.ResultType == llmcall.ResultSucceeded {
		call.InputTokens, call.OutputTokens = &info.InputTokens, &info.OutputTokens
	}
	if result.Error != nil {
		message := result.Error.Error()
		call.Error = &message
		if info.ResultType == llmcall.ResultSucceeded {
			call.Result = llmcall.ResultParseFailed
		}
		return
	}
	call.Parsed = map[string]any{"shops": result.Shops}
}
