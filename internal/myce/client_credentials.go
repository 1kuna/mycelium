package myce

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
)

// IssueCredentialFile creates a private, non-overwriting credential file.
func (c Client) IssueCredentialFile(ctx context.Context, request QueueCredentialRequest, path string) (string, error) {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return "", fmt.Errorf("cannot create private credential output: %w", err)
	}
	var issue QueueCredentialIssue
	if err := c.Call(ctx, http.MethodPost, "/api/credentials", request, &issue); err != nil {
		return "", errors.Join(err, file.Close(), os.Remove(path))
	}
	if !ValidQueueCredentialID(issue.ID) || !IsScopedQueueCredential(issue.Token) {
		return "", errors.Join(errors.New("invalid queue credential receipt"), file.Close(), os.Remove(path))
	}
	_, err = io.WriteString(file, issue.Token+"\n")
	if err = errors.Join(err, file.Sync(), file.Close()); err != nil {
		return "", errors.Join(fmt.Errorf("cannot save credential. Revoke ID %s", issue.ID), os.Remove(path))
	}
	return issue.ID, nil
}
