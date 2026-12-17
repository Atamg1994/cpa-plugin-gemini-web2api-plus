package adapter

import (
	"bytes"
	"encoding/binary"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"math"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/tokencount"
)

// Official Gemini API token counting rules: images with both dimensions <= 384px count as 258 tokens; larger images are tiled into 768×768 blocks at 258 tokens per tile; audio is 32/s; video is 263/s; PDF is 1 image per page
const (
	imageTileTokens     = 258
	imageSmallEdge      = 384
	imageTileEdge       = 768
	audioTokensPerSec   = 32
	videoTokensPerSec   = 263
	unknownAudioBitRate = 128000
	unknownVideoBitRate = 1000000
)

// mediaModality is the modality name in Gemini promptTokensDetails
type mediaModality string

const (
	modalityText     mediaModality = "TEXT"
	modalityImage    mediaModality = "IMAGE"
	modalityAudio    mediaModality = "AUDIO"
	modalityVideo    mediaModality = "VIDEO"
	modalityDocument mediaModality = "DOCUMENT"
)

// mediaTokenCount summarizes estimated token counts of attachments grouped by modality
func mediaTokenCount(files []gemini.FileData) map[mediaModality]int {
	counts := make(map[mediaModality]int)
	for _, file := range files {
		modality, tokens := fileTokens(file)
		counts[modality] += tokens
	}
	return counts
}

// mediaTokens returns the total estimated tokens of attachments using the official counting rules
func mediaTokens(files []gemini.FileData) int {
	total := 0
	for _, tokens := range mediaTokenCount(files) {
		total += tokens
	}
	return total
}

// fileTokens returns the modality and estimated token count for a single attachment
func fileTokens(file gemini.FileData) (mediaModality, int) {
	mimeType := strings.ToLower(strings.TrimSpace(strings.Split(file.MimeType, ";")[0]))
	if mimeType == "" || mimeType == "application/octet-stream" {
		mimeType = strings.ToLower(strings.Split(http.DetectContentType(file.Data), ";")[0])
	}
	switch {
	case strings.HasPrefix(mimeType, "image/"):
		return modalityImage, imageTokens(file.Data)
	case strings.HasPrefix(mimeType, "audio/"):
		return modalityAudio, int(math.Ceil(audioSeconds(file.Data) * audioTokensPerSec))
	case strings.HasPrefix(mimeType, "video/"):
		return modalityVideo, int(math.Ceil(videoSeconds(file.Data) * videoTokensPerSec))
	case mimeType == "application/pdf":
		return modalityDocument, pdfPages(file.Data) * imageTileTokens
	case strings.HasPrefix(mimeType, "text/") || utf8.Valid(file.Data):
		return modalityText, tokencount.Text(string(file.Data))
	}
	return modalityDocument, imageTileTokens
}

// imageTokens computes token count from image dimensions, treating unrecognized dimensions as one tile
func imageTokens(data []byte) int {
	width, height := imageSize(data)
	if width <= 0 || height <= 0 || width <= imageSmallEdge && height <= imageSmallEdge {
		return imageTileTokens
	}
	tiles := int(math.Ceil(float64(width)/imageTileEdge) * math.Ceil(float64(height)/imageTileEdge))
	return tiles * imageTileTokens
}

// imageSize returns the width and height of a PNG, JPEG, GIF, or WebP image
func imageSize(data []byte) (int, int) {
	if config, _, err := image.DecodeConfig(bytes.NewReader(data)); err == nil {
		return config.Width, config.Height
	}
	if len(data) < 30 || string(data[:4]) != "RIFF" || string(data[8:12]) != "WEBP" {
		return 0, 0
	}
	switch string(data[12:16]) {
	case "VP8 ":
		return int(binary.LittleEndian.Uint16(data[26:28]) & 0x3fff), int(binary.LittleEndian.Uint16(data[28:30]) & 0x3fff)
	case "VP8L":
		bits := binary.LittleEndian.Uint32(data[21:25])
		return int(bits&0x3fff) + 1, int(bits>>14&0x3fff) + 1
	case "VP8X":
		width := int(data[24]) | int(data[25])<<8 | int(data[26])<<16
		height := int(data[27]) | int(data[28])<<8 | int(data[29])<<16
		return width + 1, height + 1
	}
	return 0, 0
}

// audioSeconds returns audio duration: reads headers for WAV and FLAC, last page position for Ogg Opus, first-frame bit rate for MP3, and estimates at 128 kbps otherwise
func audioSeconds(data []byte) float64 {
	if seconds, ok := wavSeconds(data); ok {
		return seconds
	}
	if seconds, ok := opusSeconds(data); ok {
		return seconds
	}
	if len(data) >= 26 && string(data[:4]) == "fLaC" {
		info := data[8:]
		rate := int(info[10])<<12 | int(info[11])<<4 | int(info[12])>>4
		samples := uint64(info[13]&0x0f)<<32 | uint64(binary.BigEndian.Uint32(info[14:18]))
		if rate > 0 && samples > 0 {
			return float64(samples) / float64(rate)
		}
	}
	if bitRate := mp3BitRate(data); bitRate > 0 {
		return float64(len(data)) * 8 / float64(bitRate)
	}
	return float64(len(data)) * 8 / unknownAudioBitRate
}

// wavSeconds returns the duration of a RIFF WAVE data chunk
func wavSeconds(data []byte) (float64, bool) {
	if len(data) < 12 || string(data[:4]) != "RIFF" || string(data[8:12]) != "WAVE" {
		return 0, false
	}
	byteRate := 0
	for offset := 12; offset+8 <= len(data); {
		kind := string(data[offset : offset+4])
		size := int(binary.LittleEndian.Uint32(data[offset+4 : offset+8]))
		body := offset + 8
		if kind == "fmt " && body+12 <= len(data) {
			byteRate = int(binary.LittleEndian.Uint32(data[body+8 : body+12]))
		}
		if kind == "data" && byteRate > 0 {
			return float64(min(size, len(data)-body)) / float64(byteRate), true
		}
		offset = body + size + size%2
	}
	return 0, false
}

// opusSeconds returns the duration of an Ogg Opus stream computed from the last page granule position minus pre-skip at 48 kHz
func opusSeconds(data []byte) (float64, bool) {
	if len(data) < 47 || string(data[:4]) != "OggS" || string(data[28:36]) != "OpusHead" {
		return 0, false
	}
	last := bytes.LastIndex(data, []byte("OggS"))
	if last+14 > len(data) {
		return 0, false
	}
	granule := int64(binary.LittleEndian.Uint64(data[last+6 : last+14]))
	samples := granule - int64(binary.LittleEndian.Uint16(data[38:40]))
	return float64(samples) / 48000, samples > 0
}

// mp3BitRate returns the bit rate of the first MPEG audio frame, skipping any ID3v2 tag
func mp3BitRate(data []byte) int {
	offset := 0
	if len(data) >= 10 && string(data[:3]) == "ID3" {
		offset = 10 + (int(data[6]&0x7f)<<21 | int(data[7]&0x7f)<<14 | int(data[8]&0x7f)<<7 | int(data[9]&0x7f))
	}
	mpeg1 := []int{0, 32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320}
	mpeg2 := []int{0, 8, 16, 24, 32, 40, 48, 56, 64, 80, 96, 112, 128, 144, 160}
	for ; offset+4 <= len(data) && offset < 1<<16; offset++ {
		if data[offset] != 0xff || data[offset+1]&0xe0 != 0xe0 || data[offset+1]&0x06 != 0x02 {
			continue
		}
		index := int(data[offset+2] >> 4)
		if index == 0 || index == 15 {
			continue
		}
		if data[offset+1]&0x18 == 0x18 {
			return mpeg1[index] * 1000
		}
		return mpeg2[index] * 1000
	}
	return 0
}

// mvhdSeconds returns the duration in seconds recorded in an MP4/QuickTime mvhd box, or ok=false if mvhd is missing or timescale is 0
func mvhdSeconds(data []byte) (seconds float64, ok bool) {
	index := bytes.Index(data, []byte("mvhd"))
	if index < 4 || index+24 > len(data) {
		return 0, false
	}
	box := data[index+4:]
	var scale uint32
	var duration uint64
	switch {
	case box[0] == 1 && len(box) >= 32:
		scale, duration = binary.BigEndian.Uint32(box[20:24]), binary.BigEndian.Uint64(box[24:32])
	case box[0] == 0:
		scale, duration = binary.BigEndian.Uint32(box[12:16]), uint64(binary.BigEndian.Uint32(box[16:20]))
	}
	if scale == 0 {
		return 0, false
	}
	return float64(duration) / float64(scale), true
}

// videoSeconds returns the duration from the MP4/QuickTime mvhd box, or estimates at 1 Mbps otherwise
func videoSeconds(data []byte) float64 {
	if seconds, ok := mvhdSeconds(data); ok {
		return seconds
	}
	return float64(len(data)) * 8 / unknownVideoBitRate
}

// pdfPages counts PDF page objects, returning at least 1
func pdfPages(data []byte) int {
	pages := bytes.Count(data, []byte("/Type /Page")) - bytes.Count(data, []byte("/Type /Pages"))
	pages += bytes.Count(data, []byte("/Type/Page")) - bytes.Count(data, []byte("/Type/Pages"))
	return max(pages, 1)
}
