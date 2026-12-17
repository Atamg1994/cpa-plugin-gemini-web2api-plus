package gemini

import (
	"context"
	"encoding/json"
)

// onboardTask sets preference 222 to true via the web Continue button flow if the account has not completed Task onboarding; returns true if terms acceptance must also be sent after the generate request.
func (c *Client) onboardTask(ctx context.Context, bootstrap Bootstrap, model Model, level ThinkingLevel) (bool, error) {
	if bootstrap.Preferences.Bool(preferenceTaskOnboarded) {
		return false, nil
	}
	message := make([]any, preferenceTaskOnboarded)
	message[preferenceTaskOnboarded-1] = 1
	request, err := json.Marshal([]any{message, nil, []int{preferenceTaskOnboarded}})
	if err != nil {
		return false, err
	}
	if _, err := c.batchExecute(ctx, bootstrap, batchRequest{
		rpcID: "L5adhe", payload: string(request), sourcePath: "/app", language: bootstrap.Language, extension: "[0]", mode: model.Mode, variant: model.Variant, level: level,
	}); err != nil {
		return false, err
	}
	c.bootstrapMu.Lock()
	if c.bootstrap != nil {
		c.bootstrap.Preferences = c.bootstrap.Preferences.with(preferenceTaskOnboarded, true)
	}
	c.bootstrapMu.Unlock()
	return true, nil
}

// acceptTaskTerms sends UVb0T terms acceptance for Task onboarding: terms version 0, UI language, home page thykhd token, terms category 12.
func (c *Client) acceptTaskTerms(ctx context.Context, bootstrap Bootstrap, model Model, level ThinkingLevel) error {
	request, err := json.Marshal([]any{0, bootstrap.Language, bootstrap.TermsToken, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, 12, nil, nil, 2})
	if err != nil {
		return err
	}
	_, err = c.batchExecute(ctx, bootstrap, batchRequest{
		rpcID: "UVb0T", payload: string(request), sourcePath: "/app", language: bootstrap.Language, extension: "[0]", mode: model.Mode, variant: model.Variant, level: level,
	})
	return err
}
