package yolink

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Reading is what a sensor reported at one moment. Exactly one of Open and
// TemperatureCelsius is set.
type Reading struct {
	Time time.Time // when the sensor reported

	Open *bool // door sensors
	// ChangedAt is when the door last opened or closed, or zero if the report
	// did not say. It can be well before Time.
	ChangedAt time.Time

	TemperatureCelsius *float64
	HumidityPercent    *float64 // nil for temperature-only models

	Battery *int32 // 0 (empty) to 4 (full); nil when not reported
}

// String describes the measurement, e.g. "open" or "-18.2°C".
func (r Reading) String() string {
	switch {
	case r.Open != nil && *r.Open:
		return "open"
	case r.Open != nil:
		return "closed"
	case r.TemperatureCelsius != nil && r.HumidityPercent != nil:
		return fmt.Sprintf("%.1f°C %.0f%%", *r.TemperatureCelsius, *r.HumidityPercent)
	case r.TemperatureCelsius != nil:
		return fmt.Sprintf("%.1f°C", *r.TemperatureCelsius)
	default:
		return "no reading"
	}
}

// Temperatures outside this range are a failed or disconnected probe, not a
// measurement. Reporting one would make a dead freezer probe look very cold.
const (
	minPlausibleCelsius = -60
	maxPlausibleCelsius = 125
)

// parseTopic returns the device ID from an MQTT topic of the form
// yl-home/<home id>/<device id>/report.
func parseTopic(topic string) (deviceID string, ok bool) {
	parts := strings.Split(topic, "/")
	if len(parts) != 4 || parts[3] != "report" || parts[2] == "" {
		return "", false
	}
	return parts[2], true
}

// parseReport decodes an MQTT report, oldest reading first. It returns no
// readings, and no error, for reports that carry no door state or temperature,
// such as the acknowledgement of a settings change.
func parseReport(msg []byte) ([]Reading, error) {
	var rep struct {
		Event string          `json:"event"` // e.g. "THSensor.Report"
		Time  flexTime        `json:"time"`
		Data  json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(msg, &rep); err != nil {
		return nil, fmt.Errorf("decode report: %w", err)
	}
	// Check the type before decoding data, which other device types shape
	// differently.
	name, _, _ := strings.Cut(rep.Event, ".")
	deviceType := DeviceType(name)
	if deviceType != DeviceTypeDoorSensor && deviceType != DeviceTypeTHSensor {
		return nil, nil
	}
	var data payload
	if err := json.Unmarshal(rep.Data, &data); err != nil {
		return nil, fmt.Errorf("decode %s: %w", rep.Event, err)
	}
	if !data.hasMeasurement(deviceType) {
		return nil, nil
	}
	if rep.Time.IsZero() {
		return nil, fmt.Errorf("%s has no usable time", rep.Event)
	}
	readings, err := data.readings(deviceType, rep.Time.Time)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", rep.Event, err)
	}
	return readings, nil
}

// payload is the measurements part of a getState response or an MQTT report.
type payload struct {
	State          string     `json:"state"` // door: "open", "closed" or "error"
	StateChangedAt flexTime   `json:"stateChangedAt"`
	Battery        *flexFloat `json:"battery"`
	Temperature    *flexFloat `json:"temperature"`
	Humidity       *flexFloat `json:"humidity"`
	// Records is a batch of stored readings (THSensor.DataRecord).
	Records []struct {
		Time        flexTime   `json:"time"`
		Temperature *flexFloat `json:"temperature"`
		Humidity    *flexFloat `json:"humidity"`
	} `json:"records"`
}

func (p *payload) hasMeasurement(deviceType DeviceType) bool {
	if deviceType == DeviceTypeDoorSensor {
		return p.State != ""
	}
	return p.Temperature != nil || len(p.Records) > 0
}

// readings returns what p says, oldest first. It is at least one reading if err
// is nil. at is when it was reported.
func (p *payload) readings(deviceType DeviceType, at time.Time) ([]Reading, error) {
	var battery *int32
	if b := p.Battery; b != nil && *b >= 0 && *b <= 4 {
		battery = new(int32(*b))
	}
	if deviceType == DeviceTypeDoorSensor {
		if p.State != "open" && p.State != "closed" {
			return nil, fmt.Errorf("door state is %q, want open or closed", p.State)
		}
		return []Reading{{Time: at, Open: new(p.State == "open"), ChangedAt: p.StateChangedAt.Time, Battery: battery}}, nil
	}

	var out []Reading
	add := func(t time.Time, temp, humidity *flexFloat) error {
		celsius := float64(*temp)
		if celsius < minPlausibleCelsius || celsius > maxPlausibleCelsius {
			return fmt.Errorf("temperature %g°C is not plausible; the probe may be disconnected", celsius)
		}
		r := Reading{Time: t, TemperatureCelsius: &celsius, Battery: battery}
		// Temperature-only models report humidity as 0.
		if humidity != nil && *humidity > 0 {
			r.HumidityPercent = new(float64(*humidity))
		}
		out = append(out, r)
		return nil
	}
	for _, rec := range p.Records {
		if rec.Temperature == nil || rec.Time.IsZero() {
			continue
		}
		if err := add(rec.Time.Time, rec.Temperature, rec.Humidity); err != nil {
			return nil, err
		}
	}
	if p.Temperature != nil {
		if err := add(at, p.Temperature, p.Humidity); err != nil {
			return nil, err
		}
	}
	if len(out) == 0 {
		return nil, errors.New("no temperature")
	}
	slices.SortStableFunc(out, func(a, b Reading) int { return a.Time.Compare(b.Time) })
	return out, nil
}

// flexFloat is a number that may arrive as a JSON string. The documentation
// types battery as a string and the API sends a number.
type flexFloat float64

func (f *flexFloat) UnmarshalJSON(b []byte) error {
	v, err := strconv.ParseFloat(string(bytes.Trim(b, `"`)), 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return fmt.Errorf("%s is not a number", b)
	}
	*f = flexFloat(v)
	return nil
}

// flexTime is a timestamp in any form the API is known to use: unix
// milliseconds or seconds, as a number or string, or RFC 3339. The
// documentation does not say which fields use which.
type flexTime struct{ time.Time }

func (t *flexTime) UnmarshalJSON(b []byte) error {
	s := string(bytes.Trim(b, `"`))
	if s == "" || s == "null" {
		return nil
	}
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		switch {
		case n <= 0:
		case n >= 1e11: // as seconds, the year 5138
			t.Time = time.UnixMilli(n)
		default:
			t.Time = time.Unix(n, 0)
		}
		return nil
	}
	parsed, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return fmt.Errorf("%s is not a timestamp", b)
	}
	t.Time = parsed
	return nil
}
