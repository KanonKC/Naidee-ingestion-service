package postimage

import (
	"bytes"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	_ "image/png" // decoders for image.Decode

	"golang.org/x/image/draw"
	_ "golang.org/x/image/webp"
)

const (
	// maxWidth is twice the width the site shows a post at on a phone, enough
	// for a sharp picture on a dense screen.
	maxWidth    = 800
	jpegQuality = 80
	// maxPixels refuses an image that would take too much memory to decode.
	maxPixels = 40_000_000
)

// shrink returns the picture as a JPEG at most widest pixels wide. Storage and
// traffic are both limited, and Instagram's originals average 0.6 MB.
func shrink(data []byte, widest int) ([]byte, error) {
	header, format, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("not an image we store: %w", err)
	}
	if header.Width < 1 || header.Height < 1 || header.Width*header.Height > maxPixels {
		return nil, fmt.Errorf("image size %dx%d is not supported", header.Width, header.Height)
	}
	src, _, err := image.Decode(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("decode image: %w", err)
	}

	width, height := header.Width, header.Height
	if width > widest {
		height = max(1, height*widest/width)
		width = widest
	}
	dst := image.NewRGBA(image.Rect(0, 0, width, height))
	// JPEG has no transparency; without this a see-through PNG turns black.
	draw.Draw(dst, dst.Bounds(), image.NewUniform(color.White), image.Point{}, draw.Src)
	draw.CatmullRom.Scale(dst, dst.Bounds(), src, src.Bounds(), draw.Over, nil)

	var out bytes.Buffer
	if err := jpeg.Encode(&out, dst, &jpeg.Options{Quality: jpegQuality}); err != nil {
		return nil, fmt.Errorf("encode image: %w", err)
	}
	// A small original can come out larger than it went in.
	if format == "jpeg" && width == header.Width && out.Len() >= len(data) {
		return data, nil
	}
	return out.Bytes(), nil
}
