// Package tokencount counts tokens for visible text using an embedded Gemma 3 SentencePiece model.
package tokencount

import (
	"bytes"
	_ "embed"
	"fmt"
	"hash/maphash"
	"strings"
	"sync"
	"unicode/utf8"

	sentencepiece "github.com/Mag1cFall/go-sentencepiece"
	"github.com/klauspost/compress/zstd"
)

//go:embed gemma3.model.zst
var modelData []byte

// processor lazily loads the embedded Gemini tokenizer model on first count or decode.
var processor = sync.OnceValue(loadProcessor)

func loadProcessor() *sentencepiece.Processor {
	decoder, _ := zstd.NewReader(nil)
	model, err := decoder.DecodeAll(modelData, nil)
	decoder.Close()
	if err != nil {
		panic(err)
	}
	processor, err := sentencepiece.NewProcessor(bytes.NewReader(model))
	if err != nil {
		panic(err)
	}
	return processor
}

const (
	// chunkBytes is the target byte size per chunk when counting tokens.
	chunkBytes = 4096
	// maxChunkBytes is the hard per-chunk byte limit for long lines without newlines, preventing single-line JSON/Base64 from degrading into whole-string encoding.
	maxChunkBytes = 16384
	// chunkLimit is the maximum number of cached chunks before clearing.
	chunkLimit = 1 << 16
)

// chunks caches token counts per chunk so repeated conversation history turns avoid re-encoding identical chunks.
var chunks = struct {
	sync.RWMutex
	seed   maphash.Seed
	tokens map[uint64]int32
}{seed: maphash.MakeSeed(), tokens: make(map[uint64]int32)}

// Text returns the token count for Gemini visible text, splitting long text on line boundaries.
func Text(value string) int {
	total := 0
	for value != "" {
		end := chunkEnd(value)
		total += chunkTokens(value[:end])
		value = value[end:]
	}
	return total
}

// chunkEnd returns the end offset of the first chunk: after the last newline within chunkBytes, or after the first newline beyond chunkBytes, or at the end of the text.
func chunkEnd(value string) int {
	if len(value) <= chunkBytes {
		return len(value)
	}
	if newline := strings.LastIndexByte(value[:chunkBytes], '\n'); newline >= 0 {
		return newline + 1
	}
	searchWindow := value[chunkBytes:]
	if len(searchWindow) > maxChunkBytes-chunkBytes {
		searchWindow = searchWindow[:maxChunkBytes-chunkBytes]
	}
	if newline := strings.IndexByte(searchWindow, '\n'); newline >= 0 {
		return chunkBytes + newline + 1
	}
	if len(value) <= maxChunkBytes {
		return len(value)
	}
	end := maxChunkBytes
	for end > chunkBytes && !utf8.RuneStart(value[end]) {
		end--
	}
	return end
}

// chunkTokens returns the token count for a chunk, encoding identical content only once.
func chunkTokens(chunk string) int {
	key := maphash.String(chunks.seed, chunk)
	chunks.RLock()
	count, ok := chunks.tokens[key]
	chunks.RUnlock()
	if ok {
		return int(count)
	}
	count = int32(len(processor().Encode(chunk)))
	chunks.Lock()
	if len(chunks.tokens) >= chunkLimit {
		clear(chunks.tokens)
	}
	chunks.tokens[key] = count
	chunks.Unlock()
	return int(count)
}

// Content returns the token count for a single Gemini Content block.
func Content(parts ...string) int {
	total := 1
	for _, part := range parts {
		total += Text(part)
	}
	return total
}

// Decode converts Gemini tokenizer token IDs back to text, returning an error if any ID is out of vocabulary.
func Decode(ids []int) (string, error) {
	vocabularySize := processor().ModelInfo().VocabularySize
	for _, id := range ids {
		if id < 0 || id >= vocabularySize {
			return "", fmt.Errorf("token %d is not in the Gemini tokenizer vocabulary of %d tokens", id, vocabularySize)
		}
	}
	return processor().Decode(ids), nil
}
