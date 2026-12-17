// Package tokencount counts visible-text tokens using the embedded Gemma 3 SentencePiece model.
package tokencount

import (
	_ "embed"
	"encoding/binary"
	"fmt"
	"hash/maphash"
	"math"
	"math/bits"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/klauspost/compress/zstd"
)

//go:embed gemma3.model.zst
var modelData []byte

// idleTimeout is the inactivity duration after which the tokenizer vocabulary is evicted from memory.
var idleTimeout = 5 * time.Minute

const (
	pieceNormal      uint8 = 1
	pieceUnknown     uint8 = 2
	pieceControl     uint8 = 3
	pieceUserDefined uint8 = 4
	pieceUnused      uint8 = 5
	pieceByte        uint8 = 6

	defaultUnkSurface = " ⁇ "
)

// compactBPE is a compact in-memory representation of the Gemma 3 SentencePiece BPE vocabulary supporting both counting and ID decoding.
type compactBPE struct {
	blob          string
	offs          []uint32
	lens          []uint16
	scores        []float32
	types         []uint8
	hashTable     []uint32
	hashMask      uint32
	reserved      map[string]bool
	userDefined   map[string]bool
	userFirstByte [256]bool
	userMinLen    int
	userMaxLen    int
	byteFallback  bool
	unknownID     int
	unkSurface    string
	idToByte      map[int]byte
}

func fnv64a(s string) uint64 {
	var h uint64 = 14695981039346656037
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return h
}

func (c *compactBPE) piece(id uint32) string {
	o := c.offs[id]
	return c.blob[o : o+uint32(c.lens[id])]
}

func (c *compactBPE) lookup(s string) (uint32, bool) {
	h := uint32(fnv64a(s)) & c.hashMask
	for {
		slot := c.hashTable[h]
		if slot == 0 {
			return 0, false
		}
		id := slot - 1
		if c.piece(id) == s {
			return id, true
		}
		h = (h + 1) & c.hashMask
	}
}

var tokenizerState struct {
	mu       sync.Mutex
	loadMu   sync.Mutex
	bpe      *compactBPE
	lastUsed time.Time
	timer    *time.Timer
}

// tokenizer returns the loaded compact BPE vocabulary and schedules eviction after idleTimeout of inactivity.
func tokenizer() *compactBPE {
	now := time.Now()
	tokenizerState.mu.Lock()
	if bpe := tokenizerState.bpe; bpe != nil {
		tokenizerState.lastUsed = now
		tokenizerState.mu.Unlock()
		return bpe
	}
	tokenizerState.mu.Unlock()

	tokenizerState.loadMu.Lock()
	defer tokenizerState.loadMu.Unlock()

	tokenizerState.mu.Lock()
	if bpe := tokenizerState.bpe; bpe != nil {
		tokenizerState.lastUsed = time.Now()
		tokenizerState.mu.Unlock()
		return bpe
	}
	tokenizerState.mu.Unlock()

	loaded := loadCompactBPE()

	tokenizerState.mu.Lock()
	tokenizerState.bpe = loaded
	tokenizerState.lastUsed = time.Now()
	if tokenizerState.timer == nil {
		tokenizerState.timer = time.AfterFunc(idleTimeout, evictTokenizer)
	} else {
		tokenizerState.timer.Reset(idleTimeout)
	}
	tokenizerState.mu.Unlock()
	return loaded
}

// evictTokenizer releases the vocabulary reference once idle for idleTimeout, or resets the timer for the remaining duration.
func evictTokenizer() {
	tokenizerState.mu.Lock()
	defer tokenizerState.mu.Unlock()
	if tokenizerState.bpe == nil {
		return
	}
	if remaining := idleTimeout - time.Since(tokenizerState.lastUsed); remaining > 0 {
		tokenizerState.timer.Reset(remaining)
		return
	}
	tokenizerState.bpe = nil
	tokenizerState.timer = nil
}

func readProtoVarint(b []byte, i int) (uint64, int) {
	var v uint64
	var shift uint
	for i < len(b) {
		c := b[i]
		i++
		v |= uint64(c&0x7f) << shift
		if c < 0x80 {
			return v, i
		}
		shift += 7
	}
	return v, i
}

func parseBytePiece(piece string) (byte, bool) {
	if !strings.HasPrefix(piece, "<0x") || !strings.HasSuffix(piece, ">") {
		return 0, false
	}
	n, err := strconv.ParseInt(piece[3:len(piece)-1], 16, 32)
	if err != nil || n < 0 || n >= 256 {
		return 0, false
	}
	return byte(n), true
}

// loadCompactBPE decodes the SentencePiece ModelProto binary wire format directly without a protobuf runtime.
func loadCompactBPE() *compactBPE {
	decoder, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	if err != nil {
		panic(err)
	}
	raw, err := decoder.DecodeAll(modelData, nil)
	decoder.Close()
	if err != nil {
		panic(err)
	}

	var blob strings.Builder
	blob.Grow(len(raw) / 2)
	offs := make([]uint32, 0, 262144)
	lens := make([]uint16, 0, 262144)
	scores := make([]float32, 0, 262144)
	types := make([]uint8, 0, 262144)
	byteFallback := false
	unkSurface := defaultUnkSurface

	for i := 0; i < len(raw); {
		tag, ni := readProtoVarint(raw, i)
		i = ni
		fn, wt := tag>>3, tag&7
		switch wt {
		case 0:
			_, i = readProtoVarint(raw, i)
		case 1:
			i += 8
		case 5:
			i += 4
		case 2:
			ln, ni := readProtoVarint(raw, i)
			i = ni
			sub := raw[i : i+int(ln)]
			i += int(ln)
			if fn == 1 {
				var pieceBytes []byte
				var score float32
				pieceType := pieceNormal
				for j := 0; j < len(sub); {
					st, nj := readProtoVarint(sub, j)
					j = nj
					sfn, swt := st>>3, st&7
					switch swt {
					case 0:
						v, nj := readProtoVarint(sub, j)
						j = nj
						if sfn == 3 {
							pieceType = uint8(v)
						}
					case 5:
						if sfn == 2 {
							score = math.Float32frombits(binary.LittleEndian.Uint32(sub[j : j+4]))
						}
						j += 4
					case 1:
						j += 8
					case 2:
						sln, nj := readProtoVarint(sub, j)
						j = nj
						if sfn == 1 {
							pieceBytes = sub[j : j+int(sln)]
						}
						j += int(sln)
					}
				}
				offs = append(offs, uint32(blob.Len()))
				lens = append(lens, uint16(len(pieceBytes)))
				blob.Write(pieceBytes)
				scores = append(scores, score)
				types = append(types, pieceType)
			} else if fn == 2 {
				for j := 0; j < len(sub); {
					st, nj := readProtoVarint(sub, j)
					j = nj
					sfn, swt := st>>3, st&7
					switch swt {
					case 0:
						v, nj := readProtoVarint(sub, j)
						j = nj
						if sfn == 35 {
							byteFallback = v != 0
						}
					case 1:
						j += 8
					case 5:
						j += 4
					case 2:
						sln, nj := readProtoVarint(sub, j)
						j = nj
						if sfn == 44 {
							unkSurface = string(sub[j : j+int(sln)])
						}
						j += int(sln)
					}
				}
			}
		}
	}

	blobStr := blob.String()
	n := len(offs)
	capPow := uint32(1) << bits.Len(uint(n*2))
	if capPow < 16 {
		capPow = 16
	}
	table := make([]uint32, capPow)
	mask := capPow - 1
	userDefined := map[string]bool{}
	reserved := map[string]bool{}
	idToByte := map[int]byte{}
	var userFirst [256]bool
	uMin, uMax := math.MaxInt, 0
	unknownID := -1

	for id := 0; id < n; id++ {
		tp := types[id]
		p := blobStr[offs[id] : offs[id]+uint32(lens[id])]
		switch tp {
		case pieceNormal, pieceUserDefined, pieceUnused:
			h := uint32(fnv64a(p)) & mask
			for table[h] != 0 {
				h = (h + 1) & mask
			}
			table[h] = uint32(id + 1)
			if tp == pieceUserDefined {
				userDefined[p] = true
				if len(p) > 0 {
					userFirst[p[0]] = true
				}
				if len(p) < uMin {
					uMin = len(p)
				}
				if len(p) > uMax {
					uMax = len(p)
				}
			}
		case pieceUnknown:
			unknownID = id
		default:
			reserved[p] = true
			if tp == pieceByte {
				if bv, ok := parseBytePiece(p); ok {
					idToByte[id] = bv
				}
			}
		}
	}

	return &compactBPE{
		blob:          blobStr,
		offs:          offs,
		lens:          lens,
		scores:        scores,
		types:         types,
		hashTable:     table,
		hashMask:      mask,
		reserved:      reserved,
		userDefined:   userDefined,
		userFirstByte: userFirst,
		userMinLen:    uMin,
		userMaxLen:    uMax,
		byteFallback:  byteFallback,
		unknownID:     unknownID,
		unkSurface:    unkSurface,
		idToByte:      idToByte,
	}
}

// count returns the number of tokens produced by Gemma 3 SentencePiece BPE for text.
func (c *compactBPE) count(text string) int {
	if text == "" {
		return 0
	}
	text = strings.ReplaceAll(text, " ", "\u2581")
	type sym struct {
		prev, next int32
		noMerge    bool
		start, end int32
	}
	syms := make([]sym, 0, len(text))
	for pos := 0; pos < len(text); {
		rem := text[pos:]
		found, slen := false, 0
		if len(c.userDefined) > 0 && c.userFirstByte[rem[0]] && len(rem) >= c.userMinLen {
			for l := min(c.userMaxLen, len(rem)); l >= c.userMinLen; l-- {
				if c.userDefined[rem[:l]] {
					slen, found = l, true
					break
				}
			}
		}
		if !found {
			_, slen = utf8.DecodeRuneInString(rem)
		}
		idx := int32(len(syms))
		syms = append(syms, sym{prev: idx - 1, next: idx + 1, noMerge: found, start: int32(pos), end: int32(pos + slen)})
		pos += slen
	}
	syms[len(syms)-1].next = -1

	type cand struct {
		left, right, length int32
		score               float32
	}
	heap := make([]cand, 0, len(syms))
	less := func(a, b cand) bool {
		if a.score != b.score {
			return a.score > b.score
		}
		return a.left < b.left
	}
	push := func(v cand) {
		heap = append(heap, v)
		for i := len(heap) - 1; i > 0; {
			p := (i - 1) >> 1
			if !less(heap[i], heap[p]) {
				break
			}
			heap[i], heap[p] = heap[p], heap[i]
			i = p
		}
	}
	pop := func() cand {
		top, last := heap[0], heap[len(heap)-1]
		heap = heap[:len(heap)-1]
		if len(heap) > 0 {
			heap[0] = last
			for i, n := 0, len(heap); ; {
				l, r, best := 2*i+1, 2*i+2, i
				if l < n && less(heap[l], heap[best]) {
					best = l
				}
				if r < n && less(heap[r], heap[best]) {
					best = r
				}
				if best == i {
					break
				}
				heap[i], heap[best] = heap[best], heap[i]
				i = best
			}
		}
		return top
	}
	maybeAdd := func(left, right int32) {
		if left < 0 || right < 0 || syms[left].noMerge || syms[right].noMerge {
			return
		}
		merged := text[syms[left].start:syms[right].end]
		if id, ok := c.lookup(merged); ok {
			push(cand{left: left, right: right, length: int32(len(merged)), score: c.scores[id]})
		}
	}
	for i := int32(1); i < int32(len(syms)); i++ {
		maybeAdd(i-1, i)
	}
	for len(heap) > 0 {
		m := pop()
		l, r := &syms[m.left], &syms[m.right]
		if l.end == l.start || r.end == r.start || (l.end-l.start)+(r.end-r.start) != m.length {
			continue
		}
		l.end, r.end, l.next = r.end, r.start, r.next
		if r.next >= 0 {
			syms[r.next].prev = m.left
		}
		maybeAdd(l.prev, m.left)
		maybeAdd(m.left, l.next)
	}
	total := 0
	for i := int32(0); i >= 0; i = syms[i].next {
		s := text[syms[i].start:syms[i].end]
		if c.reserved[s] {
			total++
		} else if _, ok := c.lookup(s); ok {
			total++
		} else if c.byteFallback {
			total += len(s)
		} else {
			total++
		}
	}
	return total
}

// decode restores a sequence of token IDs back to text, omitting control tokens and decoding byte-fallback runs as UTF-8.
func (c *compactBPE) decode(ids []int) string {
	var sb strings.Builder
	for i := 0; i < len(ids); {
		nextNonByte := i
		for nextNonByte < len(ids) && c.types[ids[nextNonByte]] == pieceByte {
			nextNonByte++
		}
		if numBytes := nextNonByte - i; numBytes > 0 {
			buf := make([]byte, 0, numBytes)
			for bi := i; bi < nextNonByte; bi++ {
				buf = append(buf, c.idToByte[ids[bi]])
			}
			for len(buf) > 0 {
				r, size := utf8.DecodeRune(buf)
				sb.WriteRune(r)
				buf = buf[size:]
			}
		}
		if nextNonByte >= len(ids) {
			break
		}
		id := ids[nextNonByte]
		switch {
		case c.types[id] == pieceControl:
		case id == c.unknownID:
			sb.WriteString(c.unkSurface)
		default:
			sb.WriteString(strings.ReplaceAll(c.piece(uint32(id)), "\u2581", " "))
		}
		i = nextNonByte + 1
	}
	return sb.String()
}

const (
	// chunkBytes is the target byte length for segmented token counting.
	chunkBytes = 4096
	// maxChunkBytes is the hard single-chunk byte cap for newline-free text, preventing single-line JSON/Base64 from degrading to full-string encoding.
	maxChunkBytes = 16384
	// chunkLimit is the maximum number of cached chunks before the cache is cleared.
	chunkLimit = 1 << 16
)

// chunks caches token counts per text chunk so repeated conversation history segments are not re-encoded across turns.
var chunks = struct {
	sync.RWMutex
	seed   maphash.Seed
	tokens map[uint64]int32
}{seed: maphash.MakeSeed(), tokens: make(map[uint64]int32)}

// Text returns the token count for visible Gemini text, splitting long inputs on newlines.
func Text(value string) int {
	total := 0
	for value != "" {
		end := chunkEnd(value)
		total += chunkTokens(value[:end])
		value = value[end:]
	}
	return total
}

// chunkEnd returns the end offset of the first chunk: after the last newline within chunkBytes, or after the first newline beyond chunkBytes, or the end of text.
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

// chunkTokens returns the token count for a single chunk, encoding identical content only once.
func chunkTokens(chunk string) int {
	key := maphash.String(chunks.seed, chunk)
	chunks.RLock()
	count, ok := chunks.tokens[key]
	chunks.RUnlock()
	if ok {
		return int(count)
	}
	count = int32(tokenizer().count(chunk))
	chunks.Lock()
	if len(chunks.tokens) >= chunkLimit {
		clear(chunks.tokens)
	}
	chunks.tokens[key] = count
	chunks.Unlock()
	return int(count)
}

// Content returns the token count for a single Gemini Content item.
func Content(parts ...string) int {
	total := 1
	for _, part := range parts {
		total += Text(part)
	}
	return total
}

// Decode restores Gemini tokenizer token IDs back to text, returning an error if any ID is outside the vocabulary.
func Decode(ids []int) (string, error) {
	bpe := tokenizer()
	vocabularySize := len(bpe.offs)
	for _, id := range ids {
		if id < 0 || id >= vocabularySize {
			return "", fmt.Errorf("token %d is not in the Gemini tokenizer vocabulary of %d tokens", id, vocabularySize)
		}
	}
	return bpe.decode(ids), nil
}
