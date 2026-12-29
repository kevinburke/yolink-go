package yolink

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
)

// DeviceType is a kind of device, as the API names it.
type DeviceType string

// Device types this package can read.
const (
	DeviceTypeDoorSensor DeviceType = "DoorSensor"
	DeviceTypeTHSensor   DeviceType = "THSensor" // temperature, and on some models humidity
)

// Device is one device on the account, as returned by DeviceService.List. It
// carries a private token that reading its state needs, which encoding it as
// JSON leaves out, so a decoded Device cannot be read.
type Device struct {
	ID    string     `json:"deviceId"`
	Name  string     `json:"name"` // as set in the YoLink app
	Type  DeviceType `json:"type"`
	Model string     `json:"modelName"` // e.g. "YS8003-UC"

	token string
}

// String identifies d without its token, e.g. "Freezer (d88b4c0100000001)".
func (d Device) String() string { return fmt.Sprintf("%s (%s)", d.Name, d.ID) }

// Supported reports whether this package can read the device.
func (d Device) Supported() bool {
	return d.Type == DeviceTypeDoorSensor || d.Type == DeviceTypeTHSensor
}

// State is the last thing the cloud heard from a sensor.
type State struct {
	// Online is false when YoLink considers the sensor unreachable.
	Online  bool
	Reading Reading
}

// DeviceService reads the devices on an account. Use it as Client.Devices.
type DeviceService struct {
	client *Client
}

// List returns every device on the account, including ones this package cannot
// read, such as the hub.
func (s *DeviceService) List(ctx context.Context) ([]Device, error) {
	const method = "Home.getDeviceList"
	var data struct {
		Devices []struct {
			Device
			Token string `json:"token"`
		} `json:"devices"`
	}
	if err := s.client.call(ctx, request{Method: method}, &data); err != nil {
		return nil, err
	}
	if data.Devices == nil {
		return nil, fmt.Errorf("yolink: %s: response has no device list", method)
	}
	devices := make([]Device, len(data.Devices))
	for i, d := range data.Devices {
		devices[i] = d.Device
		devices[i].token = d.Token
	}
	return devices, nil
}

// GetState returns the last report from a sensor that List returned. It does
// not wake the sensor: Reading.Time is when it last reported, which may be
// hours ago.
func (s *DeviceService) GetState(ctx context.Context, d Device) (State, error) {
	if !d.Supported() {
		return State{}, fmt.Errorf("yolink: reading device type %q is not supported", d.Type)
	}
	raw, err := s.GetRawState(ctx, d)
	if err != nil {
		return State{}, err
	}
	st, err := parseState(d.Type, raw)
	if err != nil {
		return State{}, fmt.Errorf("yolink: %s.getState: %w", d.Type, err)
	}
	return st, nil
}

// GetRawState returns the state of a device that List returned, as undecoded
// JSON. It works for device types GetState does not support.
func (s *DeviceService) GetRawState(ctx context.Context, d Device) (json.RawMessage, error) {
	if d.token == "" {
		return nil, fmt.Errorf("yolink: device %q has no token; use one from Devices.List", d.ID)
	}
	var raw json.RawMessage
	err := s.client.call(ctx, request{Method: string(d.Type) + ".getState", TargetDevice: d.ID, Token: d.token}, &raw)
	return raw, err
}

// parseState decodes the data of a getState response.
func parseState(deviceType DeviceType, raw []byte) (State, error) {
	var data struct {
		Online   *bool    `json:"online"`
		ReportAt flexTime `json:"reportAt"`
		State    payload  `json:"state"`
	}
	if err := json.Unmarshal(raw, &data); err != nil {
		return State{}, fmt.Errorf("decode: %w", err)
	}
	if data.Online == nil {
		return State{}, errors.New("response does not say whether the device is online")
	}
	if data.ReportAt.IsZero() {
		// Without it an old reading would pass for a new one, and a dead sensor
		// would look alive forever.
		return State{}, errors.New("response has no usable reportAt")
	}
	readings, err := data.State.readings(deviceType, data.ReportAt.Time)
	if err != nil {
		return State{}, err
	}
	return State{Online: *data.Online, Reading: readings[len(readings)-1]}, nil
}
