package gemini

import (
	"context"
	"encoding/base64"
)

// speechRPC is the batchexecute RPC used by the web response menu's Listen action.
const speechRPC = "XqA3Ic"

// SpeechFormat is the container format for synthesized speech, written to slot 4 of the XqA3Ic request.
type SpeechFormat int

const (
	// SpeechMP3 is 24 kHz mono MPEG-2 Layer III.
	SpeechMP3 SpeechFormat = 1
	// SpeechOggOpus is the Ogg Opus format used by web playback.
	SpeechOggOpus SpeechFormat = 2
)

// SpeechTextLimit is the maximum character count accepted by a single speech synthesis request.
const SpeechTextLimit = 4096

// Speech synthesizes text into audio via the Gemini Web speech RPC, defaulting language to the account UI language when empty; caller must hold an account request slot.
func (c *Client) Speech(ctx context.Context, text string, language string, format SpeechFormat) ([]byte, error) {
	bootstrap, err := c.bootstrapSnapshot()
	if err != nil {
		return nil, err
	}
	if language == "" {
		language = bootstrap.Language
	}
	payload, err := pageJSON([]any{nil, text, language, nil, int(format)})
	if err != nil {
		return nil, err
	}
	var mode int
	if model, err := bootstrap.Catalog.Default(); err == nil {
		mode = model.Mode
	}
	result, err := c.batchExecute(ctx, bootstrap, batchRequest{
		rpcID: speechRPC, payload: payload, sourcePath: "/app", language: bootstrap.Language, extension: "[0]", mode: mode, level: ThinkingLow,
	})
	if err != nil {
		return nil, err
	}
	encoded, _ := stringAt(result, 0)
	audio, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(audio) < 16 {
		return nil, retryableProtocolError("upstream returned no audio", err)
	}
	return audio, nil
}
