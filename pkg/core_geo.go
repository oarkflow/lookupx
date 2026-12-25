package lookupx

import (
	"fmt"
	"math"
	"strconv"
	"strings"
)

type geoPoint struct{ lat, lon float64 }

// GeoDistance matches geo points within RadiusKm of (Lat, Lon).
type GeoDistance struct {
	Field    string
	Lat, Lon float64
	RadiusKm float64
}

// GeoBBox matches geo points inside a latitude/longitude box.
type GeoBBox struct {
	Field          string
	MinLat, MaxLat float64
	MinLon, MaxLon float64
}

func haversineKm(lat1, lon1, lat2, lon2 float64) float64 {
	const R = 6371.0088
	p1, p2 := lat1*math.Pi/180, lat2*math.Pi/180
	dp := (lat2 - lat1) * math.Pi / 180
	dl := (lon2 - lon1) * math.Pi / 180
	a := math.Sin(dp/2)*math.Sin(dp/2) + math.Cos(p1)*math.Cos(p2)*math.Sin(dl/2)*math.Sin(dl/2)
	return 2 * R * math.Asin(math.Min(1, math.Sqrt(a)))
}

// parseGeoValue accepts [lat,lon], []any{lat,lon}, map with lat/lon keys,
// or "lat,lon".
func parseGeoValue(v any) (geoPoint, bool) {
	switch x := v.(type) {
	case []float64:
		if len(x) == 2 {
			return geoPoint{x[0], x[1]}, validLatLon(x[0], x[1])
		}
	case []any:
		if len(x) == 2 {
			lat, ok1 := toFloatScalar(x[0])
			lon, ok2 := toFloatScalar(x[1])
			return geoPoint{lat, lon}, ok1 && ok2 && validLatLon(lat, lon)
		}
	case map[string]any:
		lat, ok1 := toFloatScalar(firstOf(x, "lat", "latitude"))
		lon, ok2 := toFloatScalar(firstOf(x, "lon", "lng", "longitude"))
		return geoPoint{lat, lon}, ok1 && ok2 && validLatLon(lat, lon)
	case Document:
		return parseGeoValue(map[string]any(x))
	case string:
		parts := strings.Split(x, ",")
		if len(parts) == 2 {
			lat, e1 := strconv.ParseFloat(strings.TrimSpace(parts[0]), 64)
			lon, e2 := strconv.ParseFloat(strings.TrimSpace(parts[1]), 64)
			return geoPoint{lat, lon}, e1 == nil && e2 == nil && validLatLon(lat, lon)
		}
	}
	return geoPoint{}, false
}

func firstOf(m map[string]any, keys ...string) any {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			return v
		}
	}
	return nil
}

func validLatLon(lat, lon float64) bool {
	return !math.IsNaN(lat) && !math.IsNaN(lon) && !math.IsInf(lat, 0) && !math.IsInf(lon, 0) &&
		lat >= -90 && lat <= 90 && lon >= -180 && lon <= 180
}

func (ix *Index) setGeoLocked(field string, id DocID, p geoPoint) {
	if ix.geo == nil {
		ix.geo = map[string]map[DocID]geoPoint{}
	}
	if ix.geo[field] == nil {
		ix.geo[field] = map[DocID]geoPoint{}
	}
	ix.geo[field][id] = p
}

func (ix *Index) geoPointLocked(field string, id DocID) (geoPoint, bool) {
	p, ok := ix.geo[field][id]
	return p, ok
}

func (q GeoDistance) eval(ix *Index) *Bitmap {
	out := NewBitmap()
	if q.RadiusKm < 0 || !validLatLon(q.Lat, q.Lon) {
		return out
	}
	// Bounding-box prefilter, then exact haversine.
	latDelta := q.RadiusKm / 110.574
	lonDelta := 180.0
	if c := math.Cos(q.Lat * math.Pi / 180); c > 0.01 {
		lonDelta = q.RadiusKm / (111.320 * c)
	}
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	for id, p := range ix.geo[q.Field] {
		if ix.isDeletedOrExpiredLocked(id) {
			continue
		}
		if math.Abs(p.lat-q.Lat) > latDelta || math.Abs(p.lon-q.Lon) > lonDelta {
			continue
		}
		if haversineKm(q.Lat, q.Lon, p.lat, p.lon) <= q.RadiusKm {
			out.Add(id)
		}
	}
	return out
}

func (q GeoBBox) eval(ix *Index) *Bitmap {
	out := NewBitmap()
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	for id, p := range ix.geo[q.Field] {
		if ix.isDeletedOrExpiredLocked(id) {
			continue
		}
		if p.lat >= q.MinLat && p.lat <= q.MaxLat && p.lon >= q.MinLon && p.lon <= q.MaxLon {
			out.Add(id)
		}
	}
	return out
}

var _ = fmt.Sprint
