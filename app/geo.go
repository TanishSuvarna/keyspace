package main

import (
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
)

const maxLatitude = 85.05112878
const geoScale = 1 << 26

// geoDistance returns the great-circle distance in meters for coordinates in degrees.
func geoDistance(lon1, lat1, lon2, lat2 float64) float64 {
	const earthRadius = 6372797.560856 // Redis's spherical Earth model
	const radians = math.Pi / 180

	// Haversine formula. Meridians converge toward the poles, so the
	// longitude term depends on the latitudes of both points.
	sinLat := math.Sin((lat2 - lat1) * radians / 2)
	sinLon := math.Sin((lon2 - lon1) * radians / 2)
	a := sinLat*sinLat + math.Cos(lat1*radians)*math.Cos(lat2*radians)*sinLon*sinLon

	// Rounding can push a just above 1 for points on opposite sides of Earth.
	angle := 2 * math.Asin(math.Sqrt(min(1, a)))
	return earthRadius * angle
}

func writeGeoDistance(w io.Writer, members map[string]float64, args []string) {
	if len(args) != 2 && len(args) != 3 {
		writeArgumentError(w, "geodist")
		return
	}
	metersPerUnit := 1.0
	if len(args) == 3 {
		switch strings.ToLower(args[2]) {
		case "m":
		case "km":
			metersPerUnit = 1000
		case "ft":
			metersPerUnit = 0.3048
		case "mi":
			metersPerUnit = 1609.34
		default:
			writeError(w, "unsupported unit provided. please use M, KM, FT, MI")
			return
		}
	}

	first, firstOK := members[args[0]]
	second, secondOK := members[args[1]]
	if !firstOK || !secondOK {
		_, _ = io.WriteString(w, "$-1\r\n")
		return
	}
	lon1, lat1 := geoCoordinates(first)
	lon2, lat2 := geoCoordinates(second)
	distance := geoDistance(lon1, lat1, lon2, lat2) / metersPerUnit
	writeBulkString(w, strconv.FormatFloat(distance, 'f', 4, 64))
}

func geoScore(lon, lat float64) float64 {
	// Normalize longitude from [-180, 180] to [0, 1], then scale it
	// to a cell index. Converting to uint64 drops the fractional part.
	x := uint64((lon + 180) / 360 * geoScale)

	// Do the same for latitude using Redis's narrower latitude range.
	y := uint64((lat + maxLatitude) / (2 * maxLatitude) * geoScale)

	// At the upper limit, the index equals 2^26. Preserve bit 26
	// because the loop below only reads bits 25 through 0.
	lonHigh := x >> 26
	latHigh := y >> 26
	hash := (lonHigh << 1) | latHigh

	// Read the most significant bits first. Each pair picks a quadrant
	// within the region selected by the preceding pairs.
	for i := 25; i >= 0; i-- {
		lonBit := (x >> i) & 1
		latBit := (y >> i) & 1

		// Make room for two bits, then append longitude and latitude.
		hash = hash << 2
		hash = hash | (lonBit << 1) | latBit
	}

	// Sorted sets store scores as float64.
	return float64(hash)
}

func geoCoordinates(score float64) (lon, lat float64) {
	hash := uint64(score)
	var x, y uint64
	// Read each pair backwards, including the extra upper-bound pair.
	for i := 0; i <= 26; i++ {
		latBit := hash & 1
		lonBit := (hash >> 1) & 1
		x |= lonBit << i
		y |= latBit << i
		hash >>= 2
	}

	// Encoding discarded the position within the cell. Return its center,
	// keeping the inclusive upper boundaries inside the supported range.
	lon = (float64(x)+0.5)/geoScale*360 - 180
	lat = (float64(y)+0.5)/geoScale*(2*maxLatitude) - maxLatitude
	return min(lon, 180), min(lat, maxLatitude)
}

func writeGeoPositions(w io.Writer, members map[string]float64, names []string) {
	_, _ = fmt.Fprintf(w, "*%d\r\n", len(names))
	for _, name := range names {
		score, ok := members[name]
		if !ok {
			_, _ = io.WriteString(w, "*-1\r\n")
			continue
		}
		lon, lat := geoCoordinates(score)
		_, _ = io.WriteString(w, "*2\r\n")
		writeBulkString(w, strconv.FormatFloat(lon, 'f', -1, 64))
		writeBulkString(w, strconv.FormatFloat(lat, 'f', -1, 64))
	}
}

func (s *storeState) geoAdd(w io.Writer, key string, args []string) {
	var opts addOptions
options:
	for len(args) > 0 {
		switch strings.ToUpper(args[0]) {
		case "NX":
			opts.nx = true
		case "XX":
			opts.xx = true
		case "CH":
			opts.ch = true
		default:
			break options
		}
		args = args[1:]
	}
	if opts.nx && opts.xx {
		writeError(w, "XX and NX options at the same time are not compatible")
		return
	}
	if len(args) == 0 || len(args)%3 != 0 {
		writeArgumentError(w, "geoadd")
		return
	}
	entries := make([]scoredMember, 0, len(args)/3)
	for len(args) > 0 {
		lon, lonErr := strconv.ParseFloat(args[0], 64)
		lat, latErr := strconv.ParseFloat(args[1], 64)
		if lonErr != nil || latErr != nil || math.IsNaN(lon) || math.IsNaN(lat) {
			writeError(w, "value is not a valid float")
			return
		}
		if math.Abs(lon) > 180 || math.Abs(lat) > maxLatitude {
			writeError(w, fmt.Sprintf("invalid longitude,latitude pair %f,%f", lon, lat))
			return
		}
		entries = append(entries, scoredMember{args[2], geoScore(lon, lat)})
		args = args[3:]
	}
	writeInteger(w, s.addScores(key, entries, opts))
}
