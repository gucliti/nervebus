package main

import (
	"bytes"
	"context"
	"encoding/json"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
)

// printPublished publishes env and prints the bridge's response with the sent metadata added,
// so the caller sees the effective routing and thread without a second lookup. The bridge's
// own fields keep their names and order; the added ones follow.
func printPublished(ctx context.Context, cli *client.Client, env *bus.Envelope) error {
	var raw json.RawMessage
	res, err := cli.PublishEvent(client.WithRawSink(ctx, &raw), env)
	if err != nil {
		return err
	}
	if len(raw) == 0 {
		if raw, err = json.Marshal(res); err != nil {
			return err
		}
	}
	return printRawJSON(withPublishedEcho(raw, env))
}

type echoField struct {
	key string
	val any
}

// publishedEcho lists the sent envelope fields worth echoing, each only when set (hop and
// max_hops when above 0, no_reply when true).
func publishedEcho(env *bus.Envelope) []echoField {
	var out []echoField
	add := func(key string, val any, set bool) {
		if set {
			out = append(out, echoField{key, val})
		}
	}
	add("kind", env.Kind, env.Kind != "")
	add("delivery", env.Delivery, env.Delivery != "")
	add("to_team", env.ToTeam, env.ToTeam != "")
	add("to_ws", env.ToWS, env.ToWS != "")
	add("to", env.To, env.To != "")
	add("trace_id", env.TraceID, env.TraceID != "")
	add("corr_id", env.CorrID, env.CorrID != "")
	add("parent_id", env.ParentID, env.ParentID != "")
	add("hop", env.Hop, env.Hop > 0)
	add("max_hops", env.MaxHops, env.MaxHops > 0)
	add("reply_to", env.ReplyTo, env.ReplyTo != nil)
	add("no_reply", true, env.NoReply)
	return out
}

// withPublishedEcho appends the echo fields to the response object without reordering it.
// A response that is not a JSON object, and any key the bridge already returned, are left alone.
func withPublishedEcho(raw json.RawMessage, env *bus.Envelope) json.RawMessage {
	var have map[string]json.RawMessage
	body := bytes.TrimSpace(raw)
	if json.Unmarshal(body, &have) != nil || len(body) < 2 || body[len(body)-1] != '}' {
		return raw
	}
	out := append([]byte(nil), bytes.TrimRight(body[:len(body)-1], " \t\r\n")...)
	sep := len(have) > 0
	fields := publishedEcho(env)
	if env.State == bus.StatePendingReview {
		// The bridge's id of a held artifact is the draft id that `review withdraw` takes.
		fields = append(fields, echoField{"review_required", true})
		if id, ok := have["id"]; ok {
			fields = append(fields, echoField{"draft_id", id})
		}
	}
	for _, f := range fields {
		if _, dup := have[f.key]; dup {
			continue
		}
		val, err := json.Marshal(f.val)
		if err != nil {
			continue
		}
		key, _ := json.Marshal(f.key)
		if sep {
			out = append(out, ',')
		}
		out = append(out, key...)
		out = append(out, ':')
		out = append(out, val...)
		sep = true
	}
	return append(out, '}')
}
