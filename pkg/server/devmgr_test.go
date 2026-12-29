/*
Copyright 2026 Richard Kosegi

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package server

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rkosegi/tuya-device2rest-bridge/pkg/api"
	"github.com/rkosegi/tuya-proto/proto"
)

var testKey = []byte("0123456789abcdef")

// fakeDevice emulates switch: performs session negotiation (v3.4+), answers heartbeats, DP queries
// and control commands (ACK immediately followed by STATUS).
type fakeDevice struct {
	t     *testing.T
	ver   proto.Version
	ln    net.Listener
	conns atomic.Int32
	hbs   atomic.Int32
	// when true, STATUS is sent before ACK of control command (observed on v3.5 bulbs)
	statusFirst bool
}

func newFakeDevice(t *testing.T, ver proto.Version) *fakeDevice {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	d := &fakeDevice{t: t, ver: ver, ln: ln}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			d.conns.Add(1)
			go d.serve(conn)
		}
	}()
	return d
}

func (d *fakeDevice) serve(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	r := bufio.NewReader(conn)
	mb := proto.NewBuilder(d.ver)
	key := testKey
	var seq uint32 = 100

	read := func() (*proto.Packet, error) {
		buf, err := proto.ReadFrame(r, d.ver)
		if err != nil {
			return nil, err
		}
		pkt := &proto.Packet{Version: d.ver}
		return pkt, pkt.Decode(buf, key)
	}
	reply := func(cmd proto.CmdIdType, payload string) []byte {
		seq++
		pkt, err := mb.ResponseAny(key, payload, seq, cmd)
		if err != nil {
			d.t.Error(err)
			return nil
		}
		return pkt.Encoded()
	}

	if d.ver == proto.Version34 || d.ver == proto.Version35 {
		mb34 := mb.(proto.MessageBuilder34)
		devNonce := []byte("fedcba9876543210")
		start, err := read()
		if err != nil {
			return
		}
		res, err := mb34.SessKeyNegResult(key, devNonce, start.DecryptedPayload, seq)
		if err != nil {
			d.t.Error(err)
			return
		}
		_, _ = conn.Write(res.Encoded())
		if _, err = read(); err != nil {
			return
		}
		if key, err = mb34.MakeSessionKey(start.DecryptedPayload, devNonce, key); err != nil {
			d.t.Error(err)
			return
		}
	}

	for {
		pkt, err := read()
		if err != nil {
			return
		}
		switch pkt.CmdId {
		case proto.CmdIdTypeHeartBeat:
			d.hbs.Add(1)
			_, _ = conn.Write(reply(proto.CmdIdTypeHeartBeat, ""))
		case proto.CmdIdTypeDpQuery, proto.CmdIdTypeDpQueryNew:
			// unsolicited status push right before response must not confuse bridge
			out := append(reply(proto.CmdIdTypeStatus, `{"dps":{"17":5}}`),
				reply(pkt.CmdId, `{"dps":{"1":true,"20":2301}}`)...)
			_, _ = conn.Write(out)
		case proto.CmdIdTypeControl, proto.CmdIdTypeControlNew:
			ack, status := reply(pkt.CmdId, ""), reply(proto.CmdIdTypeStatus, `{"dps":{"1":false}}`)
			if d.statusFirst {
				ack, status = status, ack
			}
			_, _ = conn.Write(append(ack, status...))
			// real devices report changed DPs once more, in separate packets
			time.Sleep(10 * time.Millisecond)
			_, _ = conn.Write(append(reply(proto.CmdIdTypeStatus, `{"dps":{"26":0}}`),
				reply(proto.CmdIdTypeStatus, `{"dps":{"1":false}}`)...))
		}
	}
}

// countingHandler counts log records by message.
type countingHandler struct {
	mu     sync.Mutex
	counts map[string]int
}

func (h *countingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *countingHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.counts[r.Message]++
	return nil
}
func (h *countingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *countingHandler) WithGroup(string) slog.Handler      { return h }
func (h *countingHandler) count(msg string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.counts[msg]
}

func newTestServer(t *testing.T, devs api.DeviceMap) *impl {
	return newTestServerWithLog(t, devs, &countingHandler{counts: map[string]int{}})
}

func newTestServerWithLog(t *testing.T, devs api.DeviceMap, h slog.Handler) *impl {
	for name, dev := range devs {
		dev.Name = name
		dev.Key = string(testKey)
		dev.Normalize()
		devs[name] = dev
	}
	srv, err := New(&api.AppConfig{Devices: devs}, WithLogger(slog.New(h)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	return srv.(*impl)
}

func waitConnected(t *testing.T, i *impl, name string) {
	deadline := time.Now().Add(2 * time.Second)
	for !i.lookupDevice(name).sess.Connected() {
		if time.Now().After(deadline) {
			t.Fatalf("device %s did not connect", name)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func sendCommand(t *testing.T, i *impl, name string, cmd proto.CmdIdType, body string) (int, map[string]any) {
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	i.SendCommand(w, r, name, int(cmd))
	var m map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &m)
	return w.Code, m
}

func TestSendCommand(t *testing.T) {
	for _, tc := range []struct {
		proto   api.DeviceProtocol
		ver     proto.Version
		query   proto.CmdIdType
		control proto.CmdIdType
		// device sends STATUS before ACK
		statusFirst bool
	}{
		{api.Tuya31, proto.Version31, proto.CmdIdTypeDpQuery, proto.CmdIdTypeControl, false},
		{api.Tuya34, proto.Version34, proto.CmdIdTypeDpQueryNew, proto.CmdIdTypeControlNew, false},
		{api.Tuya35, proto.Version35, proto.CmdIdTypeDpQueryNew, proto.CmdIdTypeControlNew, false},
		{api.Tuya35, proto.Version35, proto.CmdIdTypeDpQueryNew, proto.CmdIdTypeControlNew, true},
	} {
		t.Run(fmt.Sprintf("%s/statusFirst=%v", tc.proto, tc.statusFirst), func(t *testing.T) {
			d := newFakeDevice(t, tc.ver)
			d.statusFirst = tc.statusFirst
			logs := &countingHandler{counts: map[string]int{}}
			i := newTestServerWithLog(t, api.DeviceMap{"plug": {
				Id:                "bf27c19ef5c8278ad83tbh",
				Address:           d.ln.Addr().String(),
				Protocol:          tc.proto,
				ReadTimeout:       time.Second,
				HeartbeatInterval: 50 * time.Millisecond,
			}}, logs)
			waitConnected(t, i, "plug")

			code, m := sendCommand(t, i, "plug", tc.query, `{"defaultRequest":true}`)
			if code != http.StatusOK {
				t.Fatalf("query: unexpected status %d: %v", code, m)
			}
			if dps, _ := m["dps"].(map[string]any); dps["20"] != 2301.0 {
				t.Errorf("query: unexpected response %v", m)
			}

			start := time.Now()
			code, m = sendCommand(t, i, "plug", tc.control,
				`{"payload":{"protocol":5,"t":1,"data":{"dps":{"1":false}}}}`)
			if took := time.Since(start); took > 500*time.Millisecond {
				t.Errorf("control: response took %v, status update was not used as response", took)
			}
			if code != http.StatusOK {
				t.Fatalf("control: unexpected status %d: %v", code, m)
			}
			if dps, _ := m["dps"].(map[string]any); dps["1"] != false {
				t.Errorf("control: expected status update, got %v", m)
			}

			// ACK arriving after STATUS (which was used as response) is consumed silently
			dev := i.lookupDevice("plug")
			deadline := time.Now().Add(time.Second)
			for {
				dev.mu.Lock()
				pending := dev.hasPendingAck
				dev.mu.Unlock()
				if !pending {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("late ACK was not consumed")
				}
				time.Sleep(5 * time.Millisecond)
			}

			// session is kept alive by heartbeats and reused for all commands
			time.Sleep(200 * time.Millisecond)
			// all packets caused by control command are attributed to it
			if n := logs.count("unsolicited packet"); n != 0 {
				t.Errorf("expected no unsolicited packets, got %d", n)
			}
			if n := logs.count("status update following command"); n < 2 {
				t.Errorf("expected follow-up status updates to be logged, got %d", n)
			}
			if c := d.conns.Load(); c != 1 {
				t.Errorf("expected single connection, got %d", c)
			}
			st := i.lookupDevice("plug").Stats()
			if !st.Connected || st.HeartbeatsSent < 3 || st.HeartbeatsReceived < 2 {
				t.Errorf("unexpected stats: %+v", st)
			}
		})
	}
}

func TestSendCommandErrors(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	i := newTestServer(t, api.DeviceMap{"down": {Address: addr, Protocol: api.Tuya35, ConnectTimeout: 100 * time.Millisecond}})

	if code, _ := sendCommand(t, i, "missing", proto.CmdIdTypeDpQueryNew, `{}`); code != http.StatusNotFound {
		t.Errorf("unknown device: expected 404, got %d", code)
	}
	if code, _ := sendCommand(t, i, "down", proto.CmdIdTypeDpQueryNew, `{}`); code != http.StatusServiceUnavailable {
		t.Errorf("unreachable device: expected 503, got %d", code)
	}
}

func TestCreateDeleteDevice(t *testing.T) {
	d := newFakeDevice(t, proto.Version35)
	i := newTestServer(t, api.DeviceMap{})

	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(
		`{"name":"plug","id":"x","key":"`+string(testKey)+`","protocol":"tuya3.5","address":"`+d.ln.Addr().String()+`"}`))
	r.Header.Set("Content-Type", "application/json")
	i.CreateDevice(w, r)
	if w.Code != http.StatusCreated || strings.Contains(w.Body.String(), string(testKey)) {
		t.Fatalf("create: unexpected response %d: %s", w.Code, w.Body.String())
	}
	waitConnected(t, i, "plug")
	if code, _ := sendCommand(t, i, "plug", proto.CmdIdTypeDpQueryNew, `{}`); code != http.StatusOK {
		t.Errorf("query: unexpected status %d", code)
	}

	dev := i.lookupDevice("plug")
	w = httptest.NewRecorder()
	i.DeleteDevice(w, httptest.NewRequest(http.MethodDelete, "/", nil), "plug")
	if w.Code != http.StatusNoContent || i.lookupDevice("plug") != nil || dev.sess.Connected() {
		t.Errorf("delete: device was not removed (status %d)", w.Code)
	}
	if _, exists := i.cfg.Devices["plug"]; exists {
		t.Error("delete: device still present in config")
	}
}
