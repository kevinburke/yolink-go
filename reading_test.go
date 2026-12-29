package yolink

import (
	"strings"
	"testing"
	"time"
)

const reportMillis = 1798000000123

var reportTime = time.UnixMilli(reportMillis)

func TestParseReportTemperature(t *testing.T) {
	rs, err := parseReport([]byte(`{"event":"THSensor.Report","time":1798000000123,"deviceId":"d1",
		"data":{"state":"normal","alarm":{"lowTemp":false},"battery":4,"mode":"f","temperature":-18.3,"humidity":0}}`))
	if err != nil {
		t.Fatal(err)
	}
	if len(rs) != 1 {
		t.Fatalf("got %d readings, want 1", len(rs))
	}
	r := rs[0]
	if !r.Time.Equal(reportTime) || r.TemperatureCelsius == nil || *r.TemperatureCelsius != -18.3 {
		t.Errorf("reading = %+v", r)
	}
	if r.HumidityPercent != nil {
		t.Errorf("humidity = %v, want nil for a temperature-only model", *r.HumidityPercent)
	}
	if r.Battery == nil || *r.Battery != 4 {
		t.Errorf("battery = %v, want 4", r.Battery)
	}
}

func TestParseReportZeroDegreesIsAReading(t *testing.T) {
	rs, err := parseReport([]byte(`{"event":"THSensor.Report","time":1798000000123,"data":{"temperature":0,"humidity":55.5}}`))
	if err != nil {
		t.Fatal(err)
	}
	if len(rs) != 1 || *rs[0].TemperatureCelsius != 0 || *rs[0].HumidityPercent != 55.5 {
		t.Errorf("readings = %+v, want one of 0°C and 55.5%%", rs)
	}
}

func TestParseReportDoor(t *testing.T) {
	for _, state := range []string{"open", "closed"} {
		rs, err := parseReport([]byte(`{"event":"DoorSensor.Alert","time":1798000000123,
			"data":{"state":"` + state + `","alertType":"normal","battery":"3","stateChangedAt":1798000000000}}`))
		if err != nil {
			t.Fatal(err)
		}
		if len(rs) != 1 || rs[0].Open == nil || *rs[0].Open != (state == "open") {
			t.Fatalf("%s: readings = %+v", state, rs)
		}
		if !rs[0].ChangedAt.Equal(time.UnixMilli(1798000000000)) {
			t.Errorf("%s: ChangedAt = %v", state, rs[0].ChangedAt)
		}
		if *rs[0].Battery != 3 {
			t.Errorf("%s: battery sent as a string = %d, want 3", state, *rs[0].Battery)
		}
	}
}

func TestParseReportRecords(t *testing.T) {
	rs, err := parseReport([]byte(`{"event":"THSensor.DataRecord","time":1798000000123,"data":{"records":[
		{"time":1798000100000,"temperature":-16},{"time":1797999400000,"temperature":-18}],"temperature":-17}}`))
	if err != nil {
		t.Fatal(err)
	}
	if len(rs) != 3 || *rs[0].TemperatureCelsius != -18 || *rs[1].TemperatureCelsius != -17 || *rs[2].TemperatureCelsius != -16 {
		t.Errorf("readings = %+v, want -18, -17, -16 (oldest first)", rs)
	}
}

// Reports with nothing to read must not be errors: they arrive routinely, and
// an error is logged as one.
func TestParseReportNothingToRead(t *testing.T) {
	for _, msg := range []string{
		`{"event":"DoorSensor.setOpenRemind","time":1798000000123,"data":{"alertInterval":5}}`,
		`{"event":"THSensor.setAlarm","time":1798000000123,"data":{"tempLimit":{"max":5,"min":-30}}}`,
		// Another type of device, with state in a different shape.
		`{"event":"Hub.StatusChange","time":1798000000123,"data":{"state":{"wifi":{"enable":true}}}}`,
	} {
		rs, err := parseReport([]byte(msg))
		if err != nil || len(rs) != 0 {
			t.Errorf("parseReport(%s) = %v, %v; want nothing", msg, rs, err)
		}
	}
}

func TestParseReportErrors(t *testing.T) {
	for _, tt := range []struct{ msg, want string }{
		{`not json`, "decode"},
		{`{"event":"DoorSensor.Report","time":1798000000123,"data":{"state":"error"}}`, `"error"`},
		{`{"event":"THSensor.Report","data":{"temperature":5}}`, "no usable time"},
		// What a disconnected probe can send. It must not look like a very
		// cold freezer.
		{`{"event":"THSensor.Report","time":1798000000123,"data":{"temperature":-127}}`, "not plausible"},
		{`{"event":"THSensor.Report","time":1798000000123,"data":{"temperature":"warm"}}`, "not a number"},
		{`{"event":"THSensor.Report","time":1798000000123,"data":{"temperature":"NaN"}}`, "not a number"},
	} {
		_, err := parseReport([]byte(tt.msg))
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("parseReport(%s): err = %v, want one containing %q", tt.msg, err, tt.want)
		}
	}
}

func TestParseStateReportAt(t *testing.T) {
	want := time.Date(2026, 12, 20, 4, 5, 6, 0, time.UTC)
	for _, at := range []string{`"2026-12-20T04:05:06.000Z"`, `1797739506000`, `"1797739506000"`, `1797739506`} {
		st, err := parseState(DeviceTypeTHSensor, []byte(`{"online":true,"reportAt":`+at+`,"state":{"temperature":3}}`))
		if err != nil {
			t.Errorf("reportAt %s: %v", at, err)
			continue
		}
		if !st.Reading.Time.Equal(want) || !st.Online {
			t.Errorf("reportAt %s: state = %+v, want time %v", at, st, want)
		}
	}
	for _, tt := range []struct{ body, want string }{
		// Without a report time an old reading would pass for a new one.
		{`{"online":true,"state":{"temperature":3}}`, "reportAt"},
		{`{"online":true,"reportAt":null,"state":{"temperature":3}}`, "reportAt"},
		{`{"reportAt":1797739506000,"state":{"temperature":3}}`, "online"},
	} {
		_, err := parseState(DeviceTypeTHSensor, []byte(tt.body))
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("parseState(%s): err = %v, want one about %s", tt.body, err, tt.want)
		}
	}
}

func TestParseTopic(t *testing.T) {
	if id, ok := parseTopic("yl-home/home1/dev1/report"); !ok || id != "dev1" {
		t.Errorf("got %q, %v", id, ok)
	}
	for _, topic := range []string{"", "yl-home/home1/dev1/response", "yl-home/home1/report", "yl-home/home1//report"} {
		if id, ok := parseTopic(topic); ok {
			t.Errorf("parseTopic(%q) = %q, want not ok", topic, id)
		}
	}
}
