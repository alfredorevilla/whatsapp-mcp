package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waMmsRetry"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

// mediaRetryTimeout bounds how long we wait for the linked phone to respond
// to a SendMediaRetryReceipt request before giving up.
const mediaRetryTimeout = 20 * time.Second

// mediaRetryWaiters tracks in-flight SendMediaRetryReceipt requests, keyed by
// message ID, so the events.MediaRetry handler (registered in main's event
// loop) can deliver the response back to the goroutine waiting on it.
var (
	mediaRetryMu      sync.Mutex
	mediaRetryWaiters = make(map[types.MessageID]chan *events.MediaRetry)
)

// handleMediaRetryEvent routes an incoming events.MediaRetry to whichever
// requestMediaRetry call is waiting on that message ID, if any. Called from
// the client.AddEventHandler switch in main.go.
func handleMediaRetryEvent(evt *events.MediaRetry) {
	mediaRetryMu.Lock()
	ch, ok := mediaRetryWaiters[evt.MessageID]
	if ok {
		delete(mediaRetryWaiters, evt.MessageID)
	}
	mediaRetryMu.Unlock()
	if ok {
		ch <- evt
	}
}

// requestMediaRetry asks the account's linked phone to re-upload media that
// has expired on WhatsApp's CDN (a Download failure with a 404 or 410 status
// code), then waits for the async response and returns a refreshed
// DirectPath on success. The phone must still have the media cached locally
// and be online/reachable, or this fails or times out.
func requestMediaRetry(ctx context.Context, client *whatsmeow.Client, info *types.MessageInfo, mediaKey []byte) (string, error) {
	ch := make(chan *events.MediaRetry, 1)
	mediaRetryMu.Lock()
	mediaRetryWaiters[info.ID] = ch
	mediaRetryMu.Unlock()

	if err := client.SendMediaRetryReceipt(ctx, info, mediaKey); err != nil {
		mediaRetryMu.Lock()
		delete(mediaRetryWaiters, info.ID)
		mediaRetryMu.Unlock()
		return "", fmt.Errorf("failed to send media retry receipt: %w", err)
	}

	select {
	case evt := <-ch:
		notif, err := whatsmeow.DecryptMediaRetryNotification(evt, mediaKey)
		if err != nil {
			return "", fmt.Errorf("failed to decrypt media retry notification: %w", err)
		}
		if notif.GetResult() != waMmsRetry.MediaRetryNotification_SUCCESS {
			return "", fmt.Errorf("media retry failed: result=%v (phone may no longer have this media)", notif.GetResult())
		}
		return notif.GetDirectPath(), nil
	case <-time.After(mediaRetryTimeout):
		mediaRetryMu.Lock()
		delete(mediaRetryWaiters, info.ID)
		mediaRetryMu.Unlock()
		return "", errors.New("timed out waiting for media retry response from phone (is it online?)")
	case <-ctx.Done():
		mediaRetryMu.Lock()
		delete(mediaRetryWaiters, info.ID)
		mediaRetryMu.Unlock()
		return "", ctx.Err()
	}
}
