package adapter

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
)

// samplePNG is the PNG file signature and start of the IHDR chunk
var samplePNG = base64.StdEncoding.EncodeToString([]byte("\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR"))

// TestDataURLParameters verifies that base64 data URLs with parameters such as charset between the MIME type and ;base64 parse to a parameter-free MIME type for images, files, and embedded Markdown images (RFC 2397)
func TestDataURLParameters(t *testing.T) {
	url := "data:image/png;charset=utf-8;base64," + samplePNG
	quoted, _ := json.Marshal(url)
	_, image, err := decodeImagePart(context.Background(), map[string]json.RawMessage{"image_url": quoted}, nil)
	if err != nil || image.MimeType != "image/png" || !strings.HasSuffix(image.FileName, ".png") {
		t.Errorf("image part = %+v, %v", image, err)
	}
	_, file, err := decodeFilePart(context.Background(), map[string]json.RawMessage{"file_data": quoted}, nil)
	if err != nil || file.MimeType != "image/png" || !strings.HasSuffix(file.FileName, ".png") {
		t.Errorf("file part = %+v, %v", file, err)
	}
	text, files, err := decodeMarkdownImages(context.Background(), "see ![cube]("+url+") here", nil)
	if err != nil || text != "see [Image] here" || len(files) != 1 || files[0].MimeType != "image/png" {
		t.Errorf("markdown = %q %+v, %v", text, files, err)
	}
	if mimeType, data, ok := splitDataURL(url); !ok || mimeType != "image/png" || data != samplePNG {
		t.Errorf("splitDataURL = %q %q %v", mimeType, data, ok)
	}
}

// TestDataURLWithoutMIME verifies that images and files without a declared MIME type infer their extension from content
func TestDataURLWithoutMIME(t *testing.T) {
	quoted, _ := json.Marshal("data:;base64," + samplePNG)
	_, image, err := decodeImagePart(context.Background(), map[string]json.RawMessage{"image_url": quoted}, nil)
	if err != nil || !strings.HasSuffix(image.FileName, ".png") {
		t.Errorf("image part = %+v, %v", image, err)
	}
	_, file, err := decodeFilePart(context.Background(), map[string]json.RawMessage{"file_data": quoted}, nil)
	if err != nil || !strings.HasSuffix(file.FileName, ".png") {
		t.Errorf("file part = %+v, %v", file, err)
	}
	source, _ := json.Marshal(map[string]string{"type": "base64", "data": samplePNG})
	_, image, err = decodeImagePart(context.Background(), map[string]json.RawMessage{"source": source}, nil)
	if err != nil || !strings.HasSuffix(image.FileName, ".png") {
		t.Errorf("source without media_type = %+v, %v", image, err)
	}
}
