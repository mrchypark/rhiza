package client

import (
	"context"
	"encoding/hex"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"net/http"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
)

// MigrationSelector identifies one version's canonical managed SQL request.
// It is not evidence that the request was submitted or committed. Retain the
// complete original plan along with these selectors before calling Migrate.
type MigrationSelector struct {
	Version   int64  `json:"version"`
	RequestID string `json:"request_id"`
}

// MigrationSelectors validates a complete contiguous plan and derives exactly
// the selectors used by managedsql.Host.Migrate. It performs no network call.
// Callers must not modify the plan concurrently or change it between deriving
// selectors and submission.
func MigrationSelectors(plan []types.Migration) ([]MigrationSelector, error) {
	selectors := make([]MigrationSelector, 0, len(plan))
	for i, migration := range plan {
		if migration.Version != int64(i+1) {
			return nil, fmt.Errorf("migrations require contiguous versions starting at 1")
		}
		id, err := managedsql.MigrationRequestID(migration)
		if err != nil {
			return nil, fmt.Errorf("migration %d: %w", migration.Version, err)
		}
		selectors = append(selectors, MigrationSelector{Version: migration.Version, RequestID: id})
	}
	return selectors, nil
}

func validateMigrationSelector(selector MigrationSelector) error {
	if selector.Version <= 0 || len(selector.RequestID) != 64 {
		return errors.New("invalid migration selector")
	}
	decoded, err := hex.DecodeString(selector.RequestID)
	if err != nil || hex.EncodeToString(decoded) != selector.RequestID {
		return errors.New("invalid migration selector")
	}
	return nil
}

// MigrationStatus observes one selected request on one host. Its result is a
// local observation, not proof of remote durability, complete-plan success,
// or payload identity. unknown_or_expired is not proof of non-submission.
// It does not retry or choose another host for this observation.
func (c *Client) MigrationStatus(ctx context.Context, selector MigrationSelector) (network.RequestStatusResponse, error) {
	var out network.RequestStatusResponse
	if err := validateMigrationSelector(selector); err != nil {
		return out, err
	}
	if err := c.requireManagedReset(); err != nil {
		return out, err
	}
	body, err := json.Marshal(network.RequestStatusRequest{Kind: "sql", RequestID: selector.RequestID})
	if err != nil {
		return out, err
	}
	state := c.preferred.Load()
	endpoint := c.endpoints[int(uint32(state))%len(c.endpoints)]
	response, err := c.call(ctx, endpoint, "/v1/sql/status", body)
	if err != nil {
		c.http.CloseIdleConnections()
		return out, fmt.Errorf("%w: %w", ErrReadUnavailable, err)
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		c.http.CloseIdleConnections()
		if response.StatusCode == http.StatusRequestTimeout || response.StatusCode >= 500 {
			return out, fmt.Errorf("%w: HTTP %d", ErrReadUnavailable, response.StatusCode)
		}
		return out, fmt.Errorf("%w: HTTP %d", ErrReadRejected, response.StatusCode)
	}
	if err := jsonv2.Unmarshal(response.Body, &out); err != nil {
		return network.RequestStatusResponse{}, fmt.Errorf("invalid request status: %w", err)
	}
	switch out.State {
	case "unknown_or_expired":
		if out.Receipt != nil {
			return network.RequestStatusResponse{}, errors.New("invalid unknown request status")
		}
	case "committed", "rejected":
		if out.Receipt == nil || string(out.Receipt.Status) != out.State || out.Receipt.Slot == 0 || out.Receipt.RetryThroughSlot < out.Receipt.Slot {
			return network.RequestStatusResponse{}, errors.New("invalid request status receipt")
		}
	default:
		return network.RequestStatusResponse{}, errors.New("invalid request status state")
	}
	return out, nil
}

// ReconcileMigration resolves the engine-retained original selected by ID,
// without submitting SQL. It resolves one version only, not a whole plan.
// This endpoint accepts a selector, not the caller's original payload; retain
// the plan and do not interpret a response as independent payload comparison.
// An error, including ErrOutcomeUnknown, does not establish non-application.
func (c *Client) ReconcileMigration(ctx context.Context, selector MigrationSelector) (network.ExecuteResponse, error) {
	if err := validateMigrationSelector(selector); err != nil {
		return network.ExecuteResponse{}, err
	}
	return c.RecoverManagedSQL(ctx, selector.RequestID)
}
