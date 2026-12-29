# yolink-go

A Go client for the [YoLink](https://shop.yosmart.com) (YoSmart) cloud API. It
reads door sensors and temperature sensors, and streams their reports as they
happen.

Requests go over HTTPS to `api.yosmart.com`. Reports arrive over MQTT with TLS
from the same host. You need a YoLink hub and an account. There is no support
yet for controlling devices, for other kinds of sensor, or for YoLink's local
hub API.

## Credentials

Create a User Access Credential in the YoLink app, under Account > Advanced
Settings > Personal Access Credentials. It has two parts, a UAID and a secret
key. It can control every device on the account, so treat it like a password.

## Install

```
go get github.com/kevinburke/yolink-go
go install github.com/kevinburke/yolink-go/cmd/yolink@latest
```

It needs Go 1.26 or later.

## Library use

```go
ctx := context.Background()
client, err := yolink.Connect(ctx, os.Getenv("YOLINK_UAID"), os.Getenv("YOLINK_SECRET_KEY"), nil)
if err != nil {
    log.Fatal(err)
}
defer client.Close()

devices, err := client.Devices.List(ctx)
if err != nil {
    log.Fatal(err)
}
for _, d := range devices {
    if !d.Supported() {
        continue // the hub, for one
    }
    st, err := client.Devices.GetState(ctx, d)
    if err != nil {
        log.Printf("%s: %v", d.Name, err)
        continue
    }
    log.Printf("%s: %s at %s", d.Name, st.Reading, st.Reading.Time)
}

// Print reports for an hour. The channel closes when the context is done.
ctx, cancel := context.WithTimeout(ctx, time.Hour)
defer cancel()
events, err := client.Subscribe(ctx)
if err != nil {
    log.Fatal(err)
}
for ev := range events {
    for _, r := range ev.Readings {
        log.Printf("%s: %s", ev.DeviceID, r)
    }
}
```

`GetState` returns the last report the cloud has, which may be hours old, so check
`Reading.Time`. YoLink sensors report when something changes and otherwise only
every few hours.

The MQTT session reconnects by itself. Reports sent while it was down are not
delivered later, so call `GetState` for each sensor after an `EventConnected` if
you need to catch up. That gets the latest report, not the ones in between. The
[example](example_test.go) does this.

Match errors with `errors.Is(err, yolink.ErrInvalidCredentials)` for a bad UAID or
secret key, and `errors.AsType[*yolink.Error](err)` for any other request YoLink
refused, which has YoLink's [code](https://doc.yosmart.com/docs/protocol/Code).
Network failures give other errors.

See the [package docs](https://pkg.go.dev/github.com/kevinburke/yolink-go) for
the full API, [YoLink's docs](https://doc.yosmart.com) for the API underneath,
and the [changelog](CHANGELOG.md) for what is new.

## Command-line tool

```
export YOLINK_UAID='ua_...'
export YOLINK_SECRET_KEY='sec_v1_...'

yolink login      # verify credentials
yolink devices    # list every device, with its ID
yolink state      # last report from each door and temperature sensor
yolink raw        # undecoded state JSON, for any type of device
yolink watch      # stream reports until ^C
```

## Notes on the protocol

- YoLink's broker has a plaintext port, 8003, and a TLS port, 8883. The username
  is an access token, so this package only connects with TLS. The broker requires
  a client certificate there, which the package requests from the API by itself.
- YoLink ties a UAC to the first certificate key it sees. The package derives
  that key from the UAC, so there is nothing to store. If you have already
  requested a certificate for a UAC with another tool, make a new UAC.
- The documentation does not give a unit for temperature. It is Celsius, even
  from a sensor set to display Fahrenheit.
- Tried with a YS1603-UC hub, a YS7704-UC door sensor and YS8017-UC temperature
  sensors. Other door and temperature models should work but have not been tried.
- Setting `DEBUG_HTTP_TRAFFIC=true` prints whole HTTP requests, including the
  secret key and access tokens.

## License

MIT
