package main

import (
	"github.com/mrchypark/rhiza/internal/hainit"
	"github.com/mrchypark/rhiza/pkg/managedbootstrap"
)

// identityFile binds a persisted secret to the exact execution identity.
type identityFile = managedbootstrap.IdentityFile

func prepareIdentityFile(filename, clusterID, nodeID string) (string, error) {
	return hainit.PrepareIdentityFile(filename, clusterID, nodeID)
}

func prepareIdentityFileWithHook(filename, clusterID, nodeID string, hook func(string) error) (string, error) {
	return hainit.PrepareIdentityFileWithHook(filename, clusterID, nodeID, hook)
}

func readIdentityFile(filename, clusterID, nodeID string) (string, error) {
	return managedbootstrap.ReadIdentityFile(filename, clusterID, nodeID)
}
