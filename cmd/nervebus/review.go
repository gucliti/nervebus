package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/gucliti/nervebus/internal/client"
)

const reviewUsage = `Usage: nervebus review <verb> [flags] [args]

Verbs:
  withdraw [-url URL] [-token T | -token-file F] [-env-file FILE] <draftId>
           Withdraw a pending L2 review draft (DELETE /api/reviews/<draftId>).
           Allowed for an agent of the draft's team+ws, or an operator whose scope covers it.
           Exit 1 on 403 (out of scope), 404 (unknown) or 409 (already decided).`

func cmdReview(ctx context.Context, args []string) error {
	if isHelpArg(args) {
		fmt.Fprintln(os.Stderr, reviewUsage)
		return flag.ErrHelp
	}
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, reviewUsage)
		return errors.New("review needs a verb")
	}
	switch args[0] {
	case "withdraw":
		return reviewWithdraw(ctx, args[1:])
	default:
		fmt.Fprintln(os.Stderr, reviewUsage)
		return fmt.Errorf("unknown review command %q", args[0])
	}
}

func reviewWithdraw(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("review withdraw", flag.ContinueOnError)
	opts := &commonOpts{fs: fs, url: envOrDefault("MSGBUS_URL", defaultBridgeURL)}
	fs.StringVar(&opts.url, "url", opts.url, "bus-bridge URL")
	fs.StringVar(&opts.token, "token", "", "Bearer token (overrides -token-file and MSGBUS_TOKEN)")
	fs.StringVar(&opts.tokenFile, "token-file", "", "file containing the Bearer token")
	bindEnvFileFlag(fs)
	return runByID(ctx, fs, opts, args, "usage: nervebus review withdraw [flags] <draftId>", 15*time.Second,
		func(ctx context.Context, cli *client.Client, id string) error {
			_, err := cli.WithdrawReview(ctx, id)
			return err
		})
}

// isHelpArg reports whether the first argument asks for help.
func isHelpArg(args []string) bool {
	return len(args) > 0 && (args[0] == "-h" || args[0] == "--help" || args[0] == "help")
}
