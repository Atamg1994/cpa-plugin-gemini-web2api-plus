package requestdb

import (
	"encoding/binary"
	"errors"
	"math"
)

// histogramBase is the ratio between adjacent bucket upper bounds, giving ~0.5% relative quantile error.
const histogramBase = 1.01

// histogramLimit is the number of buckets; durations over ~1 day land in the final bucket.
const histogramLimit = 1840

// histogramLogBase is the natural logarithm of histogramBase.
var histogramLogBase = math.Log(histogramBase)

// bucketCount holds a single bucket index and its count.
type bucketCount struct {
	bucket int32
	count  int64
}

// counts is a sparse latency distribution sorted ascending by bucket; bucket 0 holds values <= 0.
type counts []bucketCount

// histogramBucket returns the bucket index for a millisecond duration.
func histogramBucket(milliseconds int64) int32 {
	if milliseconds <= 0 {
		return 0
	}
	return min(int32(math.Floor(math.Log(float64(milliseconds))/histogramLogBase))+1, histogramLimit-1)
}

// histogramValue returns the representative value for a bucket as the geometric midpoint of its bounds.
func histogramValue(bucket int32) float64 {
	if bucket == 0 {
		return 0
	}
	return math.Exp((float64(bucket) - 0.5) * histogramLogBase)
}

// single returns a distribution containing a single millisecond sample.
func single(milliseconds int64) counts {
	return counts{{bucket: histogramBucket(milliseconds), count: 1}}
}

// mergeCounts merges two sorted sparse distributions.
func mergeCounts(left, right counts) counts {
	merged := make(counts, 0, len(left)+len(right))
	for len(left) > 0 && len(right) > 0 {
		switch {
		case left[0].bucket < right[0].bucket:
			merged, left = append(merged, left[0]), left[1:]
		case left[0].bucket > right[0].bucket:
			merged, right = append(merged, right[0]), right[1:]
		default:
			merged = append(merged, bucketCount{bucket: left[0].bucket, count: left[0].count + right[0].count})
			left, right = left[1:], right[1:]
		}
	}
	return append(append(merged, left...), right...)
}

// encode encodes the distribution as a varint sequence of (bucketDelta, count) pairs.
func (values counts) encode() []byte {
	data := make([]byte, 0, len(values)*4)
	previous := int32(0)
	for _, value := range values {
		data = binary.AppendUvarint(data, uint64(value.bucket-previous))
		data = binary.AppendUvarint(data, uint64(value.count))
		previous = value.bucket
	}
	return data
}

// decodeCounts decodes a distribution produced by encode.
func decodeCounts(data []byte) (counts, error) {
	values := make(counts, 0, len(data)/2)
	bucket := int32(0)
	for len(data) > 0 {
		delta, size := binary.Uvarint(data)
		if size <= 0 {
			return nil, errors.New("invalid latency histogram encoding")
		}
		data = data[size:]
		count, size := binary.Uvarint(data)
		if size <= 0 {
			return nil, errors.New("invalid latency histogram encoding")
		}
		data = data[size:]
		bucket += int32(delta)
		values = append(values, bucketCount{bucket: bucket, count: int64(count)})
	}
	return values, nil
}

// dense is a dense distribution used for query aggregation, covering contiguous buckets from low and growing on demand.
type dense struct {
	low    int32
	counts []int64
}

// add accumulates a sparse distribution into the dense distribution.
func (distribution *dense) add(values counts) {
	if len(values) == 0 {
		return
	}
	first, last := values[0].bucket, values[len(values)-1].bucket
	if distribution.counts == nil {
		distribution.low, distribution.counts = first, make([]int64, last-first+1)
	} else if high := distribution.low + int32(len(distribution.counts)); first < distribution.low || last >= high {
		low := min(first, distribution.low)
		grown := make([]int64, max(last+1, high)-low)
		copy(grown[distribution.low-low:], distribution.counts)
		distribution.low, distribution.counts = low, grown
	}
	for _, value := range values {
		distribution.counts[value.bucket-distribution.low] += value.count
	}
}

// quantiles returns representative values at the given fractions using nearest-rank, or 0 if empty.
func (distribution *dense) quantiles(fractions ...float64) []float64 {
	result := make([]float64, len(fractions))
	total := int64(0)
	for _, count := range distribution.counts {
		total += count
	}
	if total == 0 {
		return result
	}
	for index, fraction := range fractions {
		rank := max(int64(math.Ceil(fraction*float64(total))), 1)
		seen := int64(0)
		for offset, count := range distribution.counts {
			seen += count
			if seen >= rank {
				result[index] = histogramValue(distribution.low + int32(offset))
				break
			}
		}
	}
	return result
}
