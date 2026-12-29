package yolink_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"time"

	yolink "github.com/kevinburke/yolink-go"
)

func ExampleDeviceService_GetState() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	client, err := yolink.Connect(ctx, os.Getenv("YOLINK_UAID"), os.Getenv("YOLINK_SECRET_KEY"), nil)
	if errors.Is(err, yolink.ErrInvalidCredentials) {
		log.Fatal("check the UAID and secret key in the YoLink app")
	}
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
		if apiErr, ok := errors.AsType[*yolink.Error](err); ok {
			log.Printf("%s: YoLink refused with code %s", d.Name, apiErr.Code)
			continue
		}
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("%s: %s at %s\n", d.Name, st.Reading, st.Reading.Time)
	}
}

func ExampleClient_Subscribe() {
	client, err := yolink.Connect(context.Background(), os.Getenv("YOLINK_UAID"), os.Getenv("YOLINK_SECRET_KEY"), nil)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	// The channel closes on ^C, which ends the loop.
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	devices, err := client.Devices.List(ctx)
	if err != nil {
		log.Fatal(err)
	}
	events, err := client.Subscribe(ctx)
	if err != nil {
		log.Fatal(err)
	}
	for ev := range events {
		switch ev.Kind {
		case yolink.EventConnected:
			// Catch up on anything reported while disconnected.
			for _, d := range devices {
				if !d.Supported() {
					continue
				}
				st, err := client.Devices.GetState(ctx, d)
				if err != nil {
					log.Printf("%s: %v", d, err)
					continue
				}
				fmt.Printf("%s: %s\n", d.ID, st.Reading)
			}
		case yolink.EventReport:
			for _, r := range ev.Readings {
				fmt.Printf("%s: %s\n", ev.DeviceID, r)
			}
		}
	}
}
