// Package yolink is a Go client for the YoLink (YoSmart) cloud API. It reads
// door sensors and temperature sensors, and streams their reports as they
// happen.
//
// Requests go over HTTPS to api.yosmart.com and reports arrive over MQTT with
// TLS from the same host. You need a YoLink hub, an account, and a User Access
// Credential (UAC), which you create in the YoLink app.
//
// Connect checks the credentials and returns a long-lived Client. Its context
// bounds the setup only. Client.Devices lists the account's devices and reads
// each sensor's last report, and Client.Subscribe streams new ones over an MQTT
// session that reconnects until Close.
//
// Match errors with errors.Is and errors.AsType. Credentials YoLink refuses give
// ErrInvalidCredentials, and any other request it refuses gives an *Error with
// its code. Network failures and responses that make no sense give other errors.
//
// YoSmart documents the API at https://doc.yosmart.com, but leaves out several
// payload details. Those follow YoSmart's own Python client,
// https://github.com/YoSmart-Inc/yolink-api.
package yolink
