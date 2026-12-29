// Command yolink is a small CLI around the yolink-go client.
//
// Subcommands:
//
//	login    Verify credentials and print the home ID.
//	devices  List every device on the account.
//	state    Print the last report from each door and temperature sensor.
//	raw      Print the undecoded state JSON of each device.
//	watch    Stream reports until interrupted.
//
// Credentials come from the environment, so that they stay out of shell history
// and process listings: YOLINK_UAID and YOLINK_SECRET_KEY. Create them in the
// YoLink app.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"text/tabwriter"
	"time"

	yolink "github.com/kevinburke/yolink-go"
)

func main() {
	var (
		device   = flag.String("device", "", "for 'state', 'raw' and 'watch': only this device ID")
		timeout  = flag.Duration("timeout", 15*time.Second, "per-operation network timeout")
		watchDur = flag.Duration("watch-duration", 0, "for 'watch': exit after this long (0 = forever)")
		watchRaw = flag.Bool("raw", false, "for 'watch': also print each report's undecoded JSON")
		printVer = flag.Bool("version", false, "print version and exit")
		verbose  = flag.Bool("v", false, "verbose logging")
	)
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "Usage: %s [flags] <login|devices|state|raw|watch>\n\n", os.Args[0])
		fmt.Fprintf(os.Stderr, "Requires YOLINK_UAID and YOLINK_SECRET_KEY in the environment.\n\n")
		flag.PrintDefaults()
	}
	flag.Parse()
	if *printVer {
		fmt.Println(yolink.Version)
		return
	}
	level := slog.LevelWarn
	if *verbose {
		level = slog.LevelDebug
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})))

	if flag.NArg() != 1 {
		flag.Usage()
		os.Exit(2)
	}
	uaid, secret := os.Getenv("YOLINK_UAID"), os.Getenv("YOLINK_SECRET_KEY")
	if uaid == "" || secret == "" {
		fmt.Fprintln(os.Stderr, "error: YOLINK_UAID and YOLINK_SECRET_KEY must be set")
		os.Exit(2)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	client, err := yolink.Connect(ctx, uaid, secret, &yolink.Config{
		UserAgent:   "yolink-cli/" + yolink.Version,
		HTTPTimeout: *timeout,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "connect: %v\n", err)
		os.Exit(1)
	}
	defer client.Close()

	switch cmd := flag.Arg(0); cmd {
	case "login":
		fmt.Printf("Authenticated. Home ID: %s\n", client.HomeID())
	case "devices":
		err = runDevices(ctx, os.Stdout, client)
	case "state":
		err = runState(ctx, os.Stdout, client, *device)
	case "raw":
		err = runRaw(ctx, os.Stdout, client, *device)
	case "watch":
		err = runWatch(ctx, os.Stdout, client, *device, *watchDur, *watchRaw)
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n", cmd)
		flag.Usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		os.Exit(1)
	}
}

// pickDevices returns the device with the given ID, or all of them for "".
func pickDevices(ctx context.Context, c *yolink.Client, id string) ([]yolink.Device, error) {
	devices, err := c.Devices.List(ctx)
	if err != nil || id == "" {
		return devices, err
	}
	for _, d := range devices {
		if d.ID == id {
			return []yolink.Device{d}, nil
		}
	}
	return nil, fmt.Errorf("no device with ID %q", id)
}

func runDevices(ctx context.Context, w io.Writer, c *yolink.Client) error {
	devices, err := c.Devices.List(ctx)
	if err != nil {
		return err
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "DEVICE ID\tNAME\tTYPE\tMODEL")
	for _, d := range devices {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", d.ID, d.Name, d.Type, d.Model)
	}
	return tw.Flush()
}

func runState(ctx context.Context, w io.Writer, c *yolink.Client, id string) error {
	devices, err := pickDevices(ctx, c, id)
	if err != nil {
		return err
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "DEVICE ID\tNAME\tREADING\tBATTERY\tONLINE\tREPORTED")
	var errs []error
	for _, d := range devices {
		if id == "" && !d.Supported() {
			continue
		}
		st, err := c.Devices.GetState(ctx, d)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s (%s): %w", d.Name, d.ID, err))
			continue
		}
		battery := "-"
		if b := st.Reading.Battery; b != nil {
			battery = fmt.Sprintf("%d/4", *b)
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%v\t%s\n", d.ID, d.Name, display(st.Reading), battery,
			st.Online, st.Reading.Time.Local().Format("Jan 2 3:04 PM MST"))
	}
	return errors.Join(append(errs, tw.Flush())...)
}

func runRaw(ctx context.Context, w io.Writer, c *yolink.Client, id string) error {
	devices, err := pickDevices(ctx, c, id)
	if err != nil {
		return err
	}
	var errs []error
	for _, d := range devices {
		raw, err := c.Devices.GetRawState(ctx, d)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s (%s): %w", d.Name, d.ID, err))
			continue
		}
		var pretty bytes.Buffer
		if err := json.Indent(&pretty, raw, "", "  "); err != nil {
			errs = append(errs, err)
			continue
		}
		fmt.Fprintf(w, "%s (%s, %s %s)\n%s\n\n", d.Name, d.ID, d.Type, d.Model, pretty.Bytes())
	}
	return errors.Join(errs...)
}

func runWatch(ctx context.Context, w io.Writer, c *yolink.Client, id string, limit time.Duration, raw bool) error {
	devices, err := pickDevices(ctx, c, id)
	if err != nil {
		return err
	}
	names := make(map[string]string, len(devices))
	for _, d := range devices {
		names[d.ID] = d.Name
	}
	if limit > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, limit)
		defer cancel()
	}
	events, err := c.Subscribe(ctx)
	if err != nil {
		return err
	}
	connected := false
	for ev := range events {
		ts := ev.At.Format(time.TimeOnly)
		if ev.Kind != yolink.EventReport {
			connected = connected || ev.Kind == yolink.EventConnected
			fmt.Fprintf(w, "[%s] %s\n", ts, ev.Kind)
			continue
		}
		name, ok := names[ev.DeviceID]
		if !ok {
			if id != "" {
				continue
			}
			name = ev.DeviceID
		}
		for _, r := range ev.Readings {
			fmt.Fprintf(w, "[%s] %s: %s at %s\n", ts, name, display(r), r.Time.Local().Format(time.TimeOnly))
		}
		if raw {
			fmt.Fprintf(w, "[%s] %s: %s\n", ts, name, ev.Raw)
		}
	}
	if !connected {
		return errors.New("never connected to the MQTT broker")
	}
	return nil
}

// display adds Fahrenheit to a temperature.
func display(r yolink.Reading) string {
	if r.TemperatureCelsius == nil {
		return r.String()
	}
	return fmt.Sprintf("%s (%.1f°F)", r, *r.TemperatureCelsius*9/5+32)
}
